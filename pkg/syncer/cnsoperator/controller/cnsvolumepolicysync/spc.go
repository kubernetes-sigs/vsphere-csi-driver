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

package cnsvolumepolicysync

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apigate"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const (
	spcByPVCIndex       = "spc-by-pvc"
	spcNotServedTTL     = 30 * time.Second
	spcCacheSyncTimeout = 30 * time.Second
)

// spcTracker discovers and indexes Mobility Operator StoragePolicyChange CRs (when served) and
// reads VolumeMigration / VirtualMachineInfraMigration CRs on demand for managed-by-spc checks
// and StillWaiting diagnostics.
type spcTracker struct {
	dynamicClient   dynamic.Interface
	discoveryClient discovery.DiscoveryInterface
	stopCh          <-chan struct{}

	mu              sync.Mutex
	informer        cache.SharedIndexInformer
	notServedAt     time.Time
	indexer         cache.Indexer
	servedCheckFunc func(
		ctx context.Context,
		disc discovery.DiscoveryInterface,
		gvr schema.GroupVersionResource,
	) (bool, error)
}

func newSPCTracker(
	dynamicClient dynamic.Interface,
	discoveryClient discovery.DiscoveryInterface,
	stopCh <-chan struct{},
) *spcTracker {
	return &spcTracker{
		dynamicClient:   dynamicClient,
		discoveryClient: discoveryClient,
		stopCh:          stopCh,
		servedCheckFunc: apigate.Served,
	}
}

// indexSPCByPVC indexes an unstructured StoragePolicyChange by "<namespace>/<pvcName>" for every
// entry in spec.volumes[].name.
func indexSPCByPVC(obj interface{}) ([]string, error) {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok || u == nil {
		return nil, nil
	}
	ns := u.GetNamespace()
	if ns == "" {
		return nil, nil
	}
	volumes, found, err := unstructured.NestedSlice(u.Object, "spec", "volumes")
	if err != nil || !found || len(volumes) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(volumes))
	seen := make(map[string]struct{}, len(volumes))
	for _, entry := range volumes {
		m, ok := entry.(map[string]interface{})
		if !ok {
			continue
		}
		name, _ := m["name"].(string)
		if name == "" {
			continue
		}
		k := pvcKey(ns, name)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		keys = append(keys, k)
	}
	return keys, nil
}

// ensureStarted lazily discovers whether StoragePolicyChange is served and starts a dynamic
// informer indexed by PVC when it is. Because mobility-operator can be installed after CSI,
// discovering lazily avoids both a startup failure when the CRD is absent and a pod restart
// when it appears later.
func (t *spcTracker) ensureStarted(ctx context.Context) (cache.Indexer, error) {
	if t == nil || t.dynamicClient == nil {
		return nil, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.indexer != nil {
		return t.indexer, nil
	}
	if !t.notServedAt.IsZero() && time.Since(t.notServedAt) < spcNotServedTTL {
		return nil, nil
	}

	if t.discoveryClient != nil && t.servedCheckFunc != nil {
		served, err := t.servedCheckFunc(ctx, t.discoveryClient, apigate.StoragePolicyChangesGVR)
		if err != nil {
			return nil, fmt.Errorf("failed to discover StoragePolicyChange API: %w", err)
		}
		if !served {
			t.notServedAt = time.Now()
			return nil, nil
		}
	}

	// The informer lives until controller shutdown. If a scan times out waiting
	// for its initial list, the next scan waits on the same informer.
	if t.informer == nil || t.informer.IsStopped() {
		factory := dynamicinformer.NewDynamicSharedInformerFactory(t.dynamicClient, 0)
		inf := factory.ForResource(apigate.StoragePolicyChangesGVR).Informer()
		if err := inf.AddIndexers(cache.Indexers{spcByPVCIndex: indexSPCByPVC}); err != nil {
			return nil, fmt.Errorf("failed to add StoragePolicyChange indexer: %w", err)
		}
		stopCh := t.stopCh
		if stopCh == nil {
			stopCh = ctx.Done()
		}
		t.informer = inf
		factory.Start(stopCh)
	}

	syncCtx, cancel := context.WithTimeout(ctx, spcCacheSyncTimeout)
	defer cancel()
	if !cache.WaitForCacheSync(syncCtx.Done(), t.informer.HasSynced) {
		return nil, fmt.Errorf("timed out waiting for StoragePolicyChange informer cache sync")
	}

	t.indexer = t.informer.GetIndexer()
	t.notServedAt = time.Time{}
	logger.GetLogger(ctx).Info("Started StoragePolicyChange dynamic informer for CnsVolumePolicySync")
	return t.indexer, nil
}

// lookupSPC checks whether pvc is covered by a StoragePolicyChange (either via a migration CR
// pair labeled mobility-operator.vmware.com/managed-by-spc or via an SPC's spec.volumes[].name).
// It also reports whether the PVC carries the cns.vmware.com/migration-cr-* annotations.
func (t *spcTracker) lookupSPC(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (
	spcName string, hasMigrationPair bool, err error,
) {
	return t.lookupSPCWith(ctx, pvc, t.cachedSPCName)
}

func (t *spcTracker) lookupSPCFresh(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (
	spcName string, hasMigrationPair bool, err error,
) {
	return t.lookupSPCWith(ctx, pvc, t.liveSPCName)
}

func (t *spcTracker) lookupSPCWith(ctx context.Context, pvc *corev1.PersistentVolumeClaim,
	lookup func(context.Context, *corev1.PersistentVolumeClaim) (string, error),
) (spcName string, hasMigrationPair bool, err error) {
	if pvc == nil {
		return "", false, nil
	}

	// Case 1: check the migration-cr pair annotations on the PVC.
	kind := strings.TrimSpace(pvc.Annotations[common.AnnMigrationCRKind])
	crName := strings.TrimSpace(pvc.Annotations[common.AnnMigrationCRName])
	if kind != "" || crName != "" {
		hasMigrationPair = true
	}
	if kind != "" && crName != "" && t != nil && t.dynamicClient != nil {
		if gvr, ok := migrationGVRForKind(kind); ok {
			cr, getErr := t.dynamicClient.Resource(gvr).Namespace(pvc.Namespace).Get(ctx, crName, metav1.GetOptions{})
			if getErr == nil {
				if managedBy := strings.TrimSpace(cr.GetLabels()[common.LabelManagedBySPC]); managedBy != "" {
					return managedBy, true, nil
				}
			} else if !apierrors.IsNotFound(getErr) && !meta.IsNoMatchError(getErr) {
				return "", hasMigrationPair, fmt.Errorf("failed to get %s %s/%s: %w", kind, pvc.Namespace, crName, getErr)
			}
		}
	}

	// Case 2: match spec.volumes[].name.
	spcName, err = lookup(ctx, pvc)
	return spcName, hasMigrationPair, err
}

func (t *spcTracker) cachedSPCName(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (string, error) {
	indexer, err := t.ensureStarted(ctx)
	if err != nil || indexer == nil {
		return "", err
	}
	objs, err := indexer.ByIndex(spcByPVCIndex, pvcKey(pvc.Namespace, pvc.Name))
	if err != nil {
		return "", fmt.Errorf("failed to query StoragePolicyChange index for %s/%s: %w",
			pvc.Namespace, pvc.Name, err)
	}
	names := make([]string, 0, len(objs))
	for _, obj := range objs {
		if u, ok := obj.(*unstructured.Unstructured); ok && u.GetName() != "" {
			names = append(names, u.GetName())
		}
	}
	if len(names) == 0 {
		return "", nil
	}
	sort.Strings(names)
	return names[0], nil
}

// liveSPCName bypasses the informer and its negative discovery cache before a PVC write.
func (t *spcTracker) liveSPCName(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (string, error) {
	if t == nil || t.dynamicClient == nil {
		return "", nil
	}
	gvr := apigate.StoragePolicyChangesGVR
	list, err := t.dynamicClient.Resource(gvr).Namespace(pvc.Namespace).List(ctx, metav1.ListOptions{})
	if apierrors.IsNotFound(err) && t.discoveryClient != nil {
		served, discoveryErr := t.servedCheckFunc(ctx, t.discoveryClient, gvr)
		if discoveryErr != nil {
			return "", discoveryErr
		}
		if !served {
			return "", nil
		}
	}
	if err != nil {
		return "", err
	}
	key := pvcKey(pvc.Namespace, pvc.Name)
	var name string
	for i := range list.Items {
		spc := &list.Items[i]
		keys, _ := indexSPCByPVC(spc)
		if slices.Contains(keys, key) && (name == "" || spc.GetName() < name) {
			name = spc.GetName()
		}
	}
	return name, nil
}

func migrationGVRForKind(kind string) (schema.GroupVersionResource, bool) {
	switch kind {
	case common.MigrationCRKindVolume:
		return apigate.VolumeMigrationsGVR, true
	case common.MigrationCRKindVMInfra:
		return apigate.VirtualMachineInfraMigrationsGVR, true
	default:
		return schema.GroupVersionResource{}, false
	}
}

// getMigrationWaitingDetail reads the named migration CR by direct dynamic GET and returns a
// human-readable summary of its Ready condition for StillWaiting messages. Returns "" if the CR
// cannot be read or has no Ready condition.
func (t *spcTracker) getMigrationWaitingDetail(ctx context.Context, namespace, kind, crName string) string {
	if t == nil || t.dynamicClient == nil || namespace == "" || kind == "" || crName == "" {
		return ""
	}
	gvr, ok := migrationGVRForKind(kind)
	if !ok {
		return ""
	}
	cr, err := t.dynamicClient.Resource(gvr).Namespace(namespace).Get(ctx, crName, metav1.GetOptions{})
	if err != nil {
		return ""
	}
	conditions, found, err := unstructured.NestedSlice(cr.Object, "status", "conditions")
	if err != nil || !found {
		return ""
	}
	for _, entry := range conditions {
		cm, ok := entry.(map[string]interface{})
		if !ok {
			continue
		}
		if condType, _ := cm["type"].(string); condType != "Ready" {
			continue
		}
		status, _ := cm["status"].(string)
		reason, _ := cm["reason"].(string)
		message, _ := cm["message"].(string)
		var parts []string
		if reason != "" {
			parts = append(parts, reason)
		}
		if message != "" {
			parts = append(parts, message)
		}
		detail := strings.Join(parts, ": ")
		if detail != "" {
			return fmt.Sprintf("%s %s/%s Ready=%s: %s", kind, namespace, crName, status, detail)
		}
		return fmt.Sprintf("%s %s/%s Ready=%s", kind, namespace, crName, status)
	}
	return ""
}
