/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package attachbackfill holds the attach-state backfill. It converts the existing attachment CRs
// into PVC annotations. This file registers the field indexes that find the CRs of a PVC, the
// priority feed that moves the PVC of a new VolumeSnapshot to the front of the backfill queue, and
// the workers that drain the queue. When the queue has run out of work, the workers record that the
// backfill has finished and stop, together with the feed.
package attachbackfill

import (
	"context"
	"fmt"
	"time"

	snapclientset "github.com/kubernetes-csi/external-snapshotter/client/v8/clientset/versioned"
	cnstypes "github.com/vmware/govmomi/cns/types"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

const (
	// backfillClientQPS and backfillClientBurst limit the requests of the backfill's own clients, so
	// that the backfill cannot starve the rest of the syncer.
	backfillClientQPS   = 20
	backfillClientBurst = 20
)

// doneChecker reports whether the backfill has finished.
type doneChecker interface {
	IsDone(ctx context.Context) bool
}

// isFeatureOn reports whether attached-disk snapshot protection is on: the capability and the
// attached-volume-snapshot-protection FSS. The feature needs batch attach, so it counts as on only
// when the shared disk FSS is on too.
func isFeatureOn(ctx context.Context) bool {
	orch := commonco.ContainerOrchestratorUtility
	return orch.IsFSSEnabled(ctx, common.SupportsAttachedDiskSnapshotProtection) &&
		orch.IsFSSEnabled(ctx, common.AttachedVolumeSnapshotProtection) &&
		orch.IsFSSEnabled(ctx, common.SharedDiskFss)
}

// Add registers the attachment field indexes, the VolumeSnapshot priority feed and the workers with
// the manager. It registers nothing unless this is a Supervisor, the attached-disk snapshot protection capability
// and the shared disk FSS are on, and the backfill has not finished. Add runs before the manager
// starts, which is when indexes must be registered.
func Add(mgr manager.Manager, clusterFlavor cnstypes.CnsClusterFlavor,
	_ *config.ConfigurationInfo, _ volumes.Manager) error {
	ctx, log := logger.GetNewContextWithLogger()
	if clusterFlavor != cnstypes.CnsClusterFlavorWorkload {
		log.Debug("Not registering the attach-state backfill indexes as this is a non-WCP CSI deployment")
		return nil
	}
	capabilityOn := isFeatureOn(ctx)

	// The reader is only needed when the capability is on, so the client is not built otherwise.
	var done doneChecker
	var k8sClient kubernetes.Interface
	if capabilityOn {
		var err error
		k8sClient, err = k8s.NewClient(ctx)
		if err != nil {
			log.Errorf("Creating Kubernetes client failed. Err: %v", err)
			return err
		}
		done = attachintent.NewBackfillDoneReader(k8sClient, config.GetCSINamespace())
	}
	if !shouldRegisterIndexes(ctx, clusterFlavor, capabilityOn, done) {
		return nil
	}
	if err := registerIndexes(ctx, mgr.GetFieldIndexer()); err != nil {
		log.Errorf("Failed to register the attach-state backfill indexes. Err: %v", err)
		return err
	}
	log.Infof("Registered the attach-state backfill indexes %q and %q",
		BatchAttachmentClaimNameIndex, LegacyAttachmentVolumeNameIndex)

	// The queue is shared with the workers that drain it.
	queue := NewQueue()
	// The runner closes this channel once the backfill has finished, which stops the feed.
	finished := make(chan struct{})
	snapClient, err := newBackfillSnapshotClient(mgr.GetConfig())
	if err != nil {
		log.Errorf("Failed to create the VolumeSnapshot client for the attach-state backfill. Err: %v", err)
		return err
	}
	if err := mgr.Add(newSnapshotFeed(snapClient, queue, finished)); err != nil {
		log.Errorf("Failed to add the backfill priority feed to the manager. Err: %v", err)
		return err
	}
	log.Info("Added the backfill priority feed from VolumeSnapshots")

	if err := addRunner(ctx, mgr, k8sClient, queue, finished); err != nil {
		log.Errorf("Failed to add the backfill workers to the manager. Err: %v", err)
		return err
	}
	log.Info("Added the backfill workers")
	return nil
}

// addRunner adds the workers that drain the queue. The workers use their own rate-limited clients, so
// the backfill cannot use up the request budget of the rest of the syncer. The PVC and PV reads that
// need no API call come from the shared syncer informers, which the metadata syncer starts.
func addRunner(ctx context.Context, mgr manager.Manager, defaultClient kubernetes.Interface,
	queue *Queue, finished chan struct{}) error {
	cfg := newBackfillRestConfig(mgr.GetConfig())
	clientset, crClient, err := newResolverClients(cfg, mgr.GetScheme())
	if err != nil {
		return fmt.Errorf("failed to create the backfill clients: %w", err)
	}
	// The informer manager is a process-wide singleton. It must be created with the default client,
	// not with the rate-limited one, because other syncer components share it.
	informers := k8s.NewInformer(ctx, defaultClient)
	pvLister := informers.GetPVLister()
	pvLookup := func(_ context.Context, pvName string) (*v1.PersistentVolume, error) {
		return pvLister.Get(pvName)
	}
	resolver, err := NewResolver(mgr.GetCache(), crClient, crClient, clientset, pvLookup)
	if err != nil {
		return err
	}
	waitForCaches := func(ctx context.Context) bool {
		return waitForBackfillCaches(ctx, mgr, informers)
	}
	markDone := func(ctx context.Context) error {
		return attachintent.MarkBackfillDone(ctx, clientset, config.GetCSINamespace())
	}
	return mgr.Add(newRunner(queue, resolver, mgr.GetCache(), informers.GetPVCLister(), waitForCaches,
		markDone, finished))
}

// waitForBackfillCaches waits for the manager cache and for the PVC and PV informers. The informers
// are started by the metadata syncer, which can start after the manager, so this polls until they
// have synced. It returns false if the context ended first.
func waitForBackfillCaches(ctx context.Context, mgr manager.Manager, informers *k8s.InformerManager) bool {
	log := logger.GetLogger(ctx)
	if !mgr.GetCache().WaitForCacheSync(ctx) {
		return false
	}
	pvcSynced, pvSynced := informers.PVCInformerSynced(), informers.PVInformerSynced()
	logged := false
	err := wait.PollUntilContextCancel(ctx, time.Second, true, func(context.Context) (bool, error) {
		if pvcSynced() && pvSynced() {
			return true, nil
		}
		if !logged {
			log.Info("The attach-state backfill is waiting for the PVC and PV informers to sync")
			logged = true
		}
		return false, nil
	})
	return err == nil
}

// newBackfillSnapshotClient returns a VolumeSnapshot client with its own rate limit. The feed's
// startup scan lists every VolumeSnapshot, so it must not share the limit of the default client.
func newBackfillSnapshotClient(base *rest.Config) (snapclientset.Interface, error) {
	cfg := rest.CopyConfig(base)
	cfg.QPS = backfillClientQPS
	cfg.Burst = backfillClientBurst
	return snapclientset.NewForConfig(cfg)
}

// shouldRegisterIndexes decides whether the indexes are needed. They are needed only on a
// Supervisor with the capability on, and only until the backfill has finished. An error while
// reading the done marker is reported by the checker as "not done", so the indexes are registered,
// which is the safe side. The done checker may be nil when the capability is off.
func shouldRegisterIndexes(ctx context.Context, clusterFlavor cnstypes.CnsClusterFlavor,
	capabilityOn bool, done doneChecker) bool {
	log := logger.GetLogger(ctx)
	if clusterFlavor != cnstypes.CnsClusterFlavorWorkload {
		log.Infof("Not registering the attach-state backfill indexes: cluster flavor is %q", clusterFlavor)
		return false
	}
	if !capabilityOn {
		log.Infof("Not registering the attach-state backfill indexes: capability %s or FSS %s or %s is off",
			common.SupportsAttachedDiskSnapshotProtection, common.AttachedVolumeSnapshotProtection,
			common.SharedDiskFss)
		return false
	}
	if done != nil && done.IsDone(ctx) {
		log.Infof("Not registering the attach-state backfill indexes: the backfill has already finished")
		return false
	}
	return true
}
