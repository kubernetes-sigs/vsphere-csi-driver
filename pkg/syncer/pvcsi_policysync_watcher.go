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

package syncer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	policy "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/prometheus"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/runtimeconfig"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

const (
	guestPolicySyncWorkers  = 5
	guestPolicySyncPVIndex  = "policySyncSupervisorPVC"
	guestPolicySyncDeadline = 30 * time.Second
	guestPVCPatchOperation  = "patch guest PVC"
)

type guestItemKey struct {
	client.ObjectKey
	uid types.UID
}

type guestPolicySyncWatcher struct {
	guest, supervisor                  clientset.Interface
	patchPVC                           guestPVCPatcher
	items                              client.WithWatch
	namespace, clusterName, clusterUID string

	pvIndexer, itemIndexer cache.Indexer
	guestPVs               corelisters.PersistentVolumeLister
	queue                  workqueue.TypedRateLimitingInterface[guestItemKey]
	recorder               record.EventRecorder

	// A watch notification can bypass a delayed queue entry. Keep the
	// server's Retry-After bound until this generation next processes the key.
	retryAfter sync.Map // guestItemKey -> time.Time

	pvLists         guestPolicySyncLists[guestPolicySyncPVMatch]
	attachmentLists guestPolicySyncLists[bool]
	vacLists        guestPolicySyncLists[guestPolicySyncVACSelection]
}

func startGuestPolicySync(ctx context.Context, stop <-chan struct{}, policySync, mutability bool,
	run func(context.Context)) func() {
	if !policySync || !mutability {
		return func() {}
	}
	select {
	case <-stop:
		return func() {}
	default:
	}
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() {
		select {
		case <-ctx.Done():
		case <-stop:
			cancel()
		}
	})
	wg.Go(func() { run(ctx) })
	return func() {
		cancel()
		wg.Wait()
	}
}

// Discovery and the item informer run independently of metadata sync. On reload
// join the previous generation before starting workers with the new identity.
func runGuestPolicySync(ctx context.Context, syncer *metadataSyncInformer,
	discover func(context.Context, clientset.Interface) (bool, error),
	readNamespace func(context.Context) (string, error), patch guestPVCPatcher, retry time.Duration) {
	log := logger.GetLogger(ctx)
	lastFailure := ""
	delay := retry
	for ctx.Err() == nil {
		probe, cancel := context.WithTimeout(ctx, guestPolicySyncDeadline)
		served, err := discover(probe, syncer.guestClient)
		cancel()
		if err == nil && served {
			var watcher *guestPolicySyncWatcher
			var runCtx context.Context
			watcher, runCtx, cancel, err = newGuestPolicySyncWatcher(ctx, syncer, readNamespace)
			if err == nil {
				watcher.patchPVC = patch
				err = watcher.run(runCtx, syncer.k8sInformerManager)
				cancel()
				if err == nil {
					lastFailure = ""
					delay = min(time.Second, retry)
					continue
				}
			}
		}
		if err == nil {
			err = errors.New("guest storage.k8s.io/v1 VolumeAttributesClass API is not served")
		}
		if ctx.Err() == nil && lastFailure != err.Error() {
			lastFailure = err.Error()
			log.Warnf("Guest policy sync unavailable, will retry: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
			delay = min(2*delay, retry)
		}
	}
}

func guestPolicySyncVACServed(ctx context.Context, guest clientset.Interface) (bool, error) {
	list := &metav1.APIResourceList{}
	err := guest.Discovery().RESTClient().Get().AbsPath("/apis", storagev1.SchemeGroupVersion.String()).
		Do(ctx).Into(list)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	for _, resource := range list.APIResources {
		if resource.Name == common.VolumeAttributesClassResourceName {
			return true, nil
		}
	}
	return false, nil
}

func newGuestPolicySyncWatcher(ctx context.Context, syncer *metadataSyncInformer,
	readNamespace func(context.Context) (string, error)) (
	*guestPolicySyncWatcher, context.Context, context.CancelFunc, error) {
	defer runtimeconfig.LockReload()()
	sv, err := syncer.guestSupervisorLocked(ctx, readNamespace)
	if err != nil {
		return nil, nil, nil, err
	}
	cfg := sv.gc
	items, ok := sv.cns.(client.WithWatch)
	if !ok || cfg.TanzuKubernetesClusterName == "" || cfg.TanzuKubernetesClusterUID == "" {
		return nil, nil, nil, errors.New("missing item watch client or guest cluster identity")
	}
	runCtx, cancel := context.WithCancel(ctx)
	syncer.guestPolicySyncCancel = cancel
	return &guestPolicySyncWatcher{
		guest: syncer.guestClient, supervisor: sv.core, items: items,
		namespace: sv.namespace, clusterName: cfg.TanzuKubernetesClusterName,
		clusterUID: cfg.TanzuKubernetesClusterUID,
	}, runCtx, cancel, nil
}

// The state label is for Supervisor tracking. Only status.state determines
// whether guest work is active, including late failures after Applied.
func (w *guestPolicySyncWatcher) active(item *policy.CnsVolumePolicySyncItem) bool {
	s, st := item.Spec, item.Status
	owner := metav1.GetControllerOf(item)
	if item.Namespace != w.namespace || item.UID == "" || item.DeletionTimestamp != nil ||
		s.GuestCluster == "" || s.GuestClusterID == "" ||
		s.GuestCluster != w.clusterName || s.GuestClusterID != w.clusterUID ||
		s.GuestPVCUID == "" || s.PVCUID == "" || s.PVCName == "" || s.TargetVAC == "" || s.ToStoragePolicyID == "" ||
		s.SyncName == "" || s.SyncUID == "" || item.Name != policy.ItemName(s.SyncUID, s.PVCUID) ||
		item.Labels[policy.LabelGuestCluster] != s.GuestCluster || item.Labels[policy.LabelSyncUID] != s.SyncUID ||
		owner == nil || owner.APIVersion != apis.SchemeGroupVersion.String() || owner.Kind != "CnsVolumePolicySync" ||
		owner.Name != s.SyncName || string(owner.UID) != s.SyncUID ||
		st.NativePatch != nil || st.GuestRequestedTime.IsZero() {
		return false
	}
	g := st.Guest
	if g == nil {
		return st.State == policy.VolumeSyncStateAwaitingGuest
	}
	if g.PVUID == "" || g.PVCResourceVersion == "" || g.TargetVAC == "" || g.TargetVACUID == "" ||
		g.LastTransitionTime.IsZero() {
		return false
	}
	return (st.State == policy.VolumeSyncStateAwaitingGuest && g.Phase == policy.GuestSyncPhasePrepared) ||
		(st.State.HoldsSlot() && g.Phase == policy.GuestSyncPhaseApplied)
}

func (w *guestPolicySyncWatcher) itemInformer() (cache.SharedIndexInformer, error) {
	selector, err := labels.ValidatedSelectorFromSet(labels.Set{policy.LabelGuestCluster: w.clusterName})
	if err != nil {
		return nil, fmt.Errorf("invalid guest cluster selector: %w", err)
	}
	options := func(o metav1.ListOptions) *client.ListOptions {
		return &client.ListOptions{Namespace: w.namespace, LabelSelector: selector, Raw: &o,
			Limit: o.Limit, Continue: o.Continue}
	}
	var unavailable atomic.Bool
	lw := &cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, o metav1.ListOptions) (runtime.Object, error) {
			list := &policy.CnsVolumePolicySyncItemList{}
			err := w.items.List(ctx, list, options(o))
			return list, err
		},
		WatchFuncWithContext: func(ctx context.Context, o metav1.ListOptions) (watch.Interface, error) {
			stream, err := w.items.Watch(ctx, &policy.CnsVolumePolicySyncItemList{}, options(o))
			if err == nil && unavailable.Swap(false) {
				logger.GetLogger(ctx).Info("Guest policy sync item watch recovered")
			}
			return stream, err
		},
	}
	informer := cache.NewSharedIndexInformer(cache.ToListWatcherWithWatchListSemantics(lw, w.items),
		&policy.CnsVolumePolicySyncItem{}, 0, cache.Indexers{
			guestPolicySyncPVIndex: func(obj any) ([]string, error) {
				item := obj.(*policy.CnsVolumePolicySyncItem)
				if !w.active(item) {
					return nil, nil
				}
				return []string{item.Spec.PVCName}, nil
			},
		})
	if err := informer.SetTransform(k8s.TransformStripManagedFields); err != nil {
		return nil, err
	}
	err = informer.SetWatchErrorHandlerWithContext(func(ctx context.Context, _ *cache.Reflector, err error) {
		if !unavailable.Swap(true) {
			logger.GetLogger(ctx).Warnf("Guest policy sync item watch unavailable: %v", err)
		}
		if apierrors.IsForbidden(err) || apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			select {
			case <-ctx.Done():
			case <-time.After(time.Minute):
			}
		}
	})
	return informer, err
}

func (w *guestPolicySyncWatcher) run(ctx context.Context, shared *k8s.InformerManager) error {
	items, err := w.itemInformer()
	if err != nil {
		return err
	}
	w.itemIndexer = items.GetIndexer()
	pvs, pvcs := shared.GetPVInformer(), shared.GetPVCInformer()
	w.guestPVs = shared.GetPVLister()
	w.pvIndexer = pvs.GetIndexer()
	if w.pvIndexer.GetIndexers()[guestPolicySyncPVIndex] == nil {
		if err := pvs.AddIndexers(cache.Indexers{guestPolicySyncPVIndex: indexGuestPolicySyncPV}); err != nil {
			return err
		}
	}
	w.queue = workqueue.NewTypedRateLimitingQueue(workqueue.NewTypedItemExponentialFailureRateLimiter[guestItemKey](
		500*time.Millisecond, time.Minute))
	defer w.queue.ShutDown()
	if _, err := items.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: w.enqueueItem, UpdateFunc: func(_, obj any) { w.enqueueItem(obj) },
	}); err != nil {
		return err
	}
	for _, informer := range []cache.SharedIndexInformer{pvs, pvcs} {
		handle, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc: w.enqueueGuestVolume, DeleteFunc: w.enqueueGuestVolume,
			UpdateFunc: func(_, obj any) { w.enqueueGuestVolume(obj) },
		})
		if err != nil {
			return err
		}
		defer func() {
			if err := cache.ShutDownEventHandler(informer, handle); err != nil {
				logger.GetLogger(ctx).Warnf("Removing guest policy sync listener: %v", err)
			}
		}()
	}
	var group sync.WaitGroup
	group.Go(func() { items.RunWithContext(ctx) })
	if !cache.WaitForCacheSync(ctx.Done(), items.HasSynced, pvs.HasSynced, pvcs.HasSynced) {
		group.Wait()
		return nil
	}

	broadcaster := record.NewBroadcaster(record.WithContext(ctx))
	defer broadcaster.Shutdown()
	broadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: w.guest.CoreV1().Events("")})
	w.recorder = broadcaster.NewRecorder(scheme.Scheme, corev1.EventSource{Component: "guest-policy-sync"})
	logger.GetLogger(ctx).Info("Started guest policy sync watcher")
	for range guestPolicySyncWorkers {
		group.Go(func() {
			for w.processNext(ctx) {
			}
		})
	}
	<-ctx.Done()
	w.queue.ShutDown()
	group.Wait()
	return nil
}

func (w *guestPolicySyncWatcher) enqueueItem(obj any) {
	item := obj.(*policy.CnsVolumePolicySyncItem)
	if w.active(item) {
		w.queue.Add(guestItemKey{client.ObjectKeyFromObject(item), item.UID})
	}
}

func (w *guestPolicySyncWatcher) enqueueGuestVolume(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	var pv *corev1.PersistentVolume
	switch volume := obj.(type) {
	case *corev1.PersistentVolume:
		pv = volume
	case *corev1.PersistentVolumeClaim:
		if volume.Spec.VolumeName == "" {
			return
		}
		pv, _ = w.guestPVs.Get(volume.Spec.VolumeName)
	}
	if pv == nil || !isGuestPolicySyncPV(pv) {
		return
	}
	items, err := w.itemIndexer.ByIndex(guestPolicySyncPVIndex, pv.Spec.CSI.VolumeHandle)
	if err == nil {
		for _, item := range items {
			w.enqueueItem(item)
		}
	}
}

func (w *guestPolicySyncWatcher) processNext(ctx context.Context) bool {
	key, shutdown := w.queue.Get()
	if shutdown {
		return false
	}
	defer w.queue.Done(key)
	if ctx.Err() != nil {
		return false
	}
	if until, ok := w.retryAfter.Load(key); ok {
		if delay := time.Until(until.(time.Time)); delay > 0 {
			w.queue.AddAfter(key, delay)
			return true
		}
		w.retryAfter.Delete(key)
	}
	retries := w.queue.NumRequeues(key)
	err := w.reconcile(ctx, key)
	if err == nil || ctx.Err() != nil {
		w.queue.Forget(key)
		if retries > 0 && ctx.Err() == nil {
			logger.GetLogger(ctx).Infof("Guest policy sync retry complete for %s (attempts: %d)",
				key.ObjectKey, retries)
		}
		return true
	}
	if seconds, ok := apierrors.SuggestsClientDelay(err); ok && seconds > 0 {
		w.retryAfter.Store(key, time.Now().Add(time.Duration(seconds)*time.Second))
	}
	// Warn initially and at exponentially spaced intervals during a persistent outage.
	if retries == 0 || (retries >= 8 && retries&(retries-1) == 0) {
		logger.GetLogger(ctx).Warnf("Guest policy sync for %s after %d retries: %v", key.ObjectKey, retries, err)
	}
	recordGuestPolicySyncRetry(err)
	w.queue.AddRateLimited(key)
	return true
}

func recordGuestPolicySyncRetry(err error) {
	stage := "reconcile"
	if step, ok := errors.AsType[*guestStepError](err); ok {
		stage = step.operation
	}
	category := "other"
	switch {
	case stage == guestPVCPatchOperation && guestResourceQuotaName(err) != "":
		category = "quota"
	case apierrors.IsForbidden(err), apierrors.IsUnauthorized(err):
		category = "access"
	case apierrors.IsConflict(err):
		category = "conflict"
	case apierrors.IsTooManyRequests(err):
		category = "throttled"
	case apierrors.IsTimeout(err), apierrors.IsServerTimeout(err), errors.Is(err, context.DeadlineExceeded):
		category = "timeout"
	case apierrors.IsInvalid(err), apierrors.IsBadRequest(err):
		category = "invalid"
	}
	prometheus.GuestPolicySyncRetries.WithLabelValues(stage, category).Inc()
}

type guestStepError struct {
	operation string
	err       error
}

func (e *guestStepError) Error() string { return e.operation + ": " + e.err.Error() }
func (e *guestStepError) Unwrap() error { return e.err }

// Operation names must be fixed strings because they are also metric labels.
func guestStep(operation string, err error) error {
	if err == nil {
		return nil
	}
	return &guestStepError{operation, err}
}
