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
// into PVC annotations. This file registers the field indexes that find the CRs of a PVC, and the
// priority feed that moves the PVC of a new VolumeSnapshot to the front of the backfill queue.
package attachbackfill

import (
	"context"

	snapclientset "github.com/kubernetes-csi/external-snapshotter/client/v8/clientset/versioned"
	cnstypes "github.com/vmware/govmomi/cns/types"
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

// isFeatureOn reports whether the attached-disk snapshot protection capability is on. The feature
// needs batch attach, so it counts as on only when the shared disk FSS is on too.
func isFeatureOn(ctx context.Context) bool {
	orch := commonco.ContainerOrchestratorUtility
	return orch.IsFSSEnabled(ctx, common.SupportsAttachedDiskSnapshotProtection) &&
		orch.IsFSSEnabled(ctx, common.SharedDiskFss)
}

// Add registers the attachment field indexes and the VolumeSnapshot priority feed with the manager.
// It registers nothing unless this is a Supervisor, the attached-disk snapshot protection capability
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
	if capabilityOn {
		k8sClient, err := k8s.NewClient(ctx)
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
	snapClient, err := newBackfillSnapshotClient(mgr.GetConfig())
	if err != nil {
		log.Errorf("Failed to create the VolumeSnapshot client for the attach-state backfill. Err: %v", err)
		return err
	}
	if err := mgr.Add(newSnapshotFeed(snapClient, queue)); err != nil {
		log.Errorf("Failed to add the backfill priority feed to the manager. Err: %v", err)
		return err
	}
	log.Info("Added the backfill priority feed from VolumeSnapshots")
	return nil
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
		log.Infof("Not registering the attach-state backfill indexes: capability %s or %s is off",
			common.SupportsAttachedDiskSnapshotProtection, common.SharedDiskFss)
		return false
	}
	if done != nil && done.IsDone(ctx) {
		log.Infof("Not registering the attach-state backfill indexes: the backfill has already finished")
		return false
	}
	return true
}
