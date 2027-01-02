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
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	cnstypes "github.com/vmware/govmomi/cns/types"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	apitypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	clientset "k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	storagelistersv1 "k8s.io/client-go/listers/storage/v1"
	restclient "k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/flowcontrol"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	apis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	policysyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	commonconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

const (
	controllerName           = "cnsvolumepolicysync-controller"
	eventChannelBuffer       = 512
	pendingRequeuePeriod     = 30 * time.Second
	blockedRetirementRequeue = 30 * time.Second
	// Separates the blocked-retirement note from the rest of the Ready message.
	retirementBlockedMarker = ". Retirement blocked"
	maxScanRetries          = 5
	initialScanBackoff      = 5 * time.Second
)

// Add registers the CnsVolumePolicySync controller with the Manager on Workload clusters when
// both supports_CNS_batch_relocate_policy_sync and supports_VM_PVC_storage_policy_mutability are
// enabled and the VolumeAttributesClass v1 API is served.
func Add(
	mgr manager.Manager,
	clusterFlavor cnstypes.CnsClusterFlavor,
	configInfo *commonconfig.ConfigurationInfo,
	volumeManager volumes.Manager,
) error {
	ctx, log := logger.GetNewContextWithLogger()
	if clusterFlavor != cnstypes.CnsClusterFlavorWorkload {
		log.Debug("Not initializing CnsVolumePolicySync controller: unsupported cluster flavor")
		return nil
	}
	if !syncer.IsCNSBatchRelocatePolicySyncEnabled {
		log.Infof("Not initializing CnsVolumePolicySync controller: capability %q is not enabled",
			common.CNSBatchRelocatePolicySync)
		return nil
	}
	if !syncer.IsVMPVCStoragePolicyMutabilityEnabled {
		log.Infof("Not initializing CnsVolumePolicySync controller: capability %q is not enabled",
			common.VMPVCStoragePolicyMutability)
		return nil
	}

	restCfg := mgr.GetConfig()
	vacSupported, vacErr := volumeAttributesClassAPIAvailable(restCfg)
	if vacErr != nil {
		log.Errorf("Failed to discover VolumeAttributesClass API for CnsVolumePolicySync controller: %v", vacErr)
		return vacErr
	}
	if !vacSupported {
		log.Infof("Not initializing CnsVolumePolicySync controller: VolumeAttributesClass API is not served")
		return nil
	}

	k8sClient, err := k8s.NewClient(ctx)
	if err != nil {
		log.Errorf("Failed to create Kubernetes client for CnsVolumePolicySync controller: %v", err)
		return err
	}

	// On the Supervisor, InitCommonModules initializes the Kubernetes orchestrator,
	// which registers both PV and PVC listeners and calls Listen() to wait for their
	// caches to sync before InitCnsOperator starts. These listers use the same shared
	// informer manager.
	informerMgr := k8s.NewInformer(ctx, k8sClient)
	pvLister := informerMgr.GetPVLister()
	pvcLister := informerMgr.GetPVCLister()
	var vaLister storagelistersv1.VolumeAttachmentLister
	if informerMgr.GetVolumeAttachmentInformer() != nil {
		vaLister = informerMgr.GetVolumeAttachmentLister()
	}

	vmOperatorClient, err := k8s.NewClientForGroup(ctx, restCfg, vmoperatortypes.GroupName)
	if err != nil {
		log.Errorf("Failed to create vm-operator client for CnsVolumePolicySync controller: %v", err)
		return err
	}
	dynamicClient, err := dynamic.NewForConfig(restCfg)
	if err != nil {
		log.Errorf("Failed to create dynamic client for CnsVolumePolicySync controller: %v", err)
		return err
	}
	discoveryClient, err := discovery.NewDiscoveryClientForConfig(restCfg)
	if err != nil {
		log.Errorf("Failed to create discovery client for CnsVolumePolicySync controller: %v", err)
		return err
	}

	eventBroadcaster := record.NewBroadcaster()
	eventBroadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{
		Interface: k8sClient.CoreV1().Events(""),
	})
	recorder := eventBroadcaster.NewRecorder(mgr.GetScheme(), corev1.EventSource{Component: apis.GroupName})

	stopCh := make(chan struct{})
	eventCh := make(chan event.GenericEvent, eventChannelBuffer)

	r := &Reconciler{
		client:               mgr.GetClient(),
		apiReader:            mgr.GetAPIReader(),
		scheme:               mgr.GetScheme(),
		configInfo:           configInfo,
		volumeManager:        volumeManager,
		k8sClient:            k8sClient,
		pvLister:             pvLister,
		pvcLister:            pvcLister,
		vaLister:             vaLister,
		vmOperatorClient:     vmOperatorClient,
		spcTracker:           newSPCTracker(dynamicClient, discoveryClient, stopCh),
		recorder:             recorder,
		csiNamespace:         commonconfig.GetCSINamespace(),
		eventCh:              eventCh,
		allowVKSPath:         false, // Enable when Supervisor and guest item handling are both implemented.
		statusUpdateThrottle: defaultStatusUpdateThrottle,
		nowFunc:              time.Now,
		patchPVC: func(ctx context.Context, pvc *corev1.PersistentVolumeClaim, patch []byte) error {
			return patchPVCOnce(ctx, k8sClient.CoreV1().RESTClient(), pvc, patch)
		},
		lastStatusWrite:    make(map[apitypes.UID]time.Time),
		scanAttempts:       make(map[apitypes.UID]int),
		quotaEventsEmitted: make(map[string]struct{}),
	}

	if err := mgr.Add(manager.RunnableFunc(func(mgrCtx context.Context) error {
		<-mgrCtx.Done()
		close(stopCh)
		return nil
	})); err != nil {
		return err
	}

	if err := informerMgr.AddPVCListener(
		ctx,
		nil,
		func(oldObj, newObj interface{}) {
			r.onPVCUpdate(oldObj, newObj)
		},
		func(obj interface{}) {
			r.onPVCDelete(obj)
		},
	); err != nil {
		return fmt.Errorf("failed to register PVC listener for CnsVolumePolicySync controller: %w", err)
	}

	return ctrl.NewControllerManagedBy(mgr).
		Named(controllerName).
		For(&policysyncv1alpha1.CnsVolumePolicySync{},
			builder.WithPredicates(sweepWatchPredicate())).
		Owns(&policysyncv1alpha1.CnsVolumePolicySyncItem{}).
		WatchesRawSource(source.Channel(eventCh, &handler.EnqueueRequestForObject{})).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: 1}).
		Complete(r)
}

func volumeAttributesClassAPIAvailable(cfg *restclient.Config) (bool, error) {
	if cfg == nil {
		return false, fmt.Errorf("REST config is nil")
	}
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return false, err
	}
	resources, err := dc.ServerResourcesForGroupVersion(storagev1.SchemeGroupVersion.String())
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	for i := range resources.APIResources {
		if resources.APIResources[i].Name == common.VolumeAttributesClassResourceName {
			return true, nil
		}
	}
	return false, nil
}

// Reconciler reconciles CnsVolumePolicySync objects.
type Reconciler struct {
	client           client.Client
	apiReader        client.Reader
	scheme           *runtime.Scheme
	configInfo       *commonconfig.ConfigurationInfo
	volumeManager    volumes.Manager
	k8sClient        clientset.Interface
	patchPVC         func(context.Context, *corev1.PersistentVolumeClaim, []byte) error
	pvLister         corelisters.PersistentVolumeLister
	pvcLister        corelisters.PersistentVolumeClaimLister
	vaLister         storagelistersv1.VolumeAttachmentLister
	vmOperatorClient client.Client
	spcTracker       *spcTracker
	recorder         record.EventRecorder
	csiNamespace     string
	eventCh          chan event.GenericEvent

	// allowVKSPath controls whether VKS-backed PVCs are planned or skipped with
	// ReasonGuestClusterUnavailable.
	allowVKSPath bool

	// Injectable knobs for unit tests.
	itemCreateLimiter    flowcontrol.RateLimiter
	statusUpdateThrottle time.Duration
	nowFunc              func() time.Time

	// Only Reconcile accesses these retries, and the controller has one worker.
	itemRecheckRetries map[apitypes.UID]map[string]itemRecheckRetry

	mu                 sync.Mutex
	watchedSweepUID    apitypes.UID
	watchedSweepName   string
	activePVCs         map[client.ObjectKey]struct{} // namespace and PVC UID
	lastStatusWrite    map[apitypes.UID]time.Time
	scanAttempts       map[apitypes.UID]int
	quotaEventsEmitted map[string]struct{}
}

var _ reconcile.Reconciler = &Reconciler{}

func (r *Reconciler) now() time.Time {
	if r.nowFunc != nil {
		return r.nowFunc()
	}
	return time.Now()
}

// Deletion and loss of the cleanup finalizer both need reconciliation
// even when the object's generation did not change.
func sweepWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld != nil && e.ObjectNew != nil &&
				(e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() ||
					(e.ObjectOld.GetDeletionTimestamp().IsZero() && !e.ObjectNew.GetDeletionTimestamp().IsZero()) ||
					(controllerutil.ContainsFinalizer(e.ObjectOld, cnsoperatortypes.CNSVolumePolicySyncFinalizer) &&
						!controllerutil.ContainsFinalizer(e.ObjectNew, cnsoperatortypes.CNSVolumePolicySyncFinalizer)))
		},
	}
}

func (r *Reconciler) watchActivePVCs(
	syncCR *policysyncv1alpha1.CnsVolumePolicySync, items []policysyncv1alpha1.CnsVolumePolicySyncItem,
) {
	active := make(map[client.ObjectKey]struct{})
	for i := range items {
		item := &items[i]
		if item.Status.State.HoldsSlot() {
			active[client.ObjectKey{Namespace: item.Namespace, Name: item.Spec.PVCUID}] = struct{}{}
		}
	}
	r.mu.Lock()
	r.watchedSweepUID, r.watchedSweepName, r.activePVCs = syncCR.UID, syncCR.Name, active
	r.mu.Unlock()
}

func (r *Reconciler) cleanupSyncMemory(syncUID apitypes.UID) {
	delete(r.itemRecheckRetries, syncUID)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.watchedSweepUID == syncUID {
		r.watchedSweepUID, r.watchedSweepName, r.activePVCs = "", "", nil
	}
	delete(r.lastStatusWrite, syncUID)
	delete(r.scanAttempts, syncUID)
	prefix := string(syncUID) + ":"
	for k := range r.quotaEventsEmitted {
		if strings.HasPrefix(k, prefix) {
			delete(r.quotaEventsEmitted, k)
		}
	}
}

// Reconcile drives the CnsVolumePolicySync lifecycle: finalizer, singleton arbitration,
// Scanning, Modifying (tracking + throttled patching), completion, and TTL deletion.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx).With("sync", req.Name)

	syncCR := &policysyncv1alpha1.CnsVolumePolicySync{}
	if err := r.apiReader.Get(ctx, req.NamespacedName, syncCR); err != nil {
		if apierrors.IsNotFound(err) {
			return reconcile.Result{}, nil
		}
		return reconcile.Result{}, err
	}

	// 1. Handle deletion via finalizer.
	if !syncCR.DeletionTimestamp.IsZero() {
		if controllerutil.ContainsFinalizer(syncCR, cnsoperatortypes.CNSVolumePolicySyncFinalizer) {
			if _, err := r.retireSweepItems(ctx, syncCR, "sweep was deleted"); err != nil {
				log.Errorf("Failed to retire items for deleting sweep %q: %v", syncCR.Name, err)
				return retirementFailure(err)
			}
			updated := syncCR.DeepCopy()
			controllerutil.RemoveFinalizer(updated, cnsoperatortypes.CNSVolumePolicySyncFinalizer)
			if err := r.client.Update(ctx, updated); err != nil {
				return reconcile.Result{}, err
			}
		}
		r.cleanupSyncMemory(syncCR.UID)
		r.enqueueNextPendingSync(ctx, syncCR.UID)
		return reconcile.Result{}, nil
	}

	// 2. Ensure cleanup finalizer is registered on live sweeps.
	if !controllerutil.ContainsFinalizer(syncCR, cnsoperatortypes.CNSVolumePolicySyncFinalizer) {
		updated := syncCR.DeepCopy()
		controllerutil.AddFinalizer(updated, cnsoperatortypes.CNSVolumePolicySyncFinalizer)
		if err := r.client.Update(ctx, updated); err != nil {
			return reconcile.Result{}, err
		}
		// The watch predicate ignores metadata-only finalizer additions.
		return reconcile.Result{RequeueAfter: time.Millisecond}, nil
	}

	// 3. Terminal phases: enforce TTL if configured, otherwise do not reconcile again.
	if syncCR.Status.Phase.IsTerminal() {
		r.cleanupSyncMemory(syncCR.UID)
		return r.handleTTL(ctx, syncCR)
	}

	// Once retirement starts, a restored tracking label must never resume work.
	if syncCR.IsAborting() {
		return r.finishInventoryAbort(ctx, syncCR)
	}

	// 4. Defensive spec check (normally enforced by CRD CEL).
	if syncCR.Spec.AllVolumes == (len(syncCR.Spec.VolumeIDs) > 0) {
		return r.failSweep(ctx, syncCR, policysyncv1alpha1.ReasonInvalidSpec,
			"spec must set exactly one of allVolumes=true or a non-empty volumeIDs")
	}

	// 5. Singleton arbitration: at most one sweep may be Scanning or Modifying at a time;
	// waiting sweeps are served oldest creationTimestamp first (tie-broken by name).
	resumingScan := syncCR.Status.Phase == policysyncv1alpha1.SyncPhaseScanning
	if syncCR.Status.Phase == "" || syncCR.Status.Phase == policysyncv1alpha1.SyncPhasePending {
		blockedBy, err := r.findBlockingSweep(ctx, syncCR)
		if err != nil {
			return reconcile.Result{}, err
		}
		if blockedBy != "" {
			if err := r.markPending(ctx, syncCR, blockedBy); err != nil {
				return reconcile.Result{}, err
			}
			return reconcile.Result{RequeueAfter: pendingRequeuePeriod}, nil
		}

		if err := r.enterScanning(ctx, syncCR); err != nil {
			return reconcile.Result{}, err
		}
	}

	// 6. Scanning phase.
	if !meta.IsStatusConditionTrue(syncCR.Status.Conditions, policysyncv1alpha1.ConditionScanComplete) {
		if err := r.runScan(ctx, syncCR, resumingScan); err != nil {
			return r.handleScanError(ctx, syncCR, err)
		}
		r.mu.Lock()
		delete(r.scanAttempts, syncCR.UID)
		r.mu.Unlock()
	}

	// Track from the cache. A full count can still hide a recent start, so
	// always count slots from a live snapshot before starting more work.
	items, err := listItemsForSync(ctx, r.client, syncCR, 0)
	if err != nil {
		return reconcile.Result{}, err
	}
	items = nonDeletingItems(items)
	cacheLagged := len(items) != expectedItemCount(syncCR)
	live := cacheLagged || syncCR.Spec.DryRun || canStartItems(syncCR, items) || hasAbortedItem(items)
	var mismatch *inventoryMismatch
	if live {
		items, mismatch, err = r.liveInventory(ctx, syncCR)
		if err != nil {
			return reconcile.Result{}, err
		}
		if mismatch != nil {
			return r.beginInventoryAbort(ctx, syncCR, mismatch)
		}
		if syncCR.Spec.DryRun && cacheLagged {
			return reconcile.Result{RequeueAfter: cacheLagCompletionRequeue}, nil
		}
	}

	var trackRequeue time.Duration
	if !syncCR.Spec.DryRun {
		r.watchActivePVCs(syncCR, items)
		trackRequeue, err = r.trackInProgressItems(ctx, syncCR, items)
		if errors.Is(err, errSweepStopped) || errors.Is(err, errItemChanged) {
			return reconcile.Result{RequeueAfter: time.Millisecond}, nil
		}
		if ctx.Err() != nil {
			return reconcile.Result{}, ctx.Err()
		}
		// A PVC may have finished during cached tracking and freed a slot.
		if !live && canStartItems(syncCR, items) {
			current, mismatch, listErr := r.liveInventory(ctx, syncCR)
			if listErr != nil {
				return reconcile.Result{}, listErr
			}
			if mismatch != nil {
				return r.beginInventoryAbort(ctx, syncCR, mismatch)
			}
			items = current
			live = true
		}
		var startRequeue time.Duration
		var startErr error
		if live {
			startRequeue, startErr = r.startPlannedItems(ctx, syncCR, items)
		}
		r.watchActivePVCs(syncCR, items)
		if errors.Is(startErr, errSweepStopped) || errors.Is(startErr, errItemChanged) {
			return reconcile.Result{RequeueAfter: time.Millisecond}, nil
		}
		if itemErrors := errors.Join(err, startErr); itemErrors != nil {
			return reconcile.Result{}, itemErrors
		}
		trackRequeue = minPositiveDuration(trackRequeue, startRequeue)
	}
	// Item deletions during tracking do not change the parent's resource version.
	// Confirm the final inventory before committing a terminal summary.
	if !syncCR.Spec.DryRun && allItemsTerminal(items) {
		items, mismatch, err = r.liveInventory(ctx, syncCR)
		if err != nil {
			return reconcile.Result{}, err
		}
		if mismatch != nil {
			return r.beginInventoryAbort(ctx, syncCR, mismatch)
		}
		if !allItemsTerminal(items) {
			return reconcile.Result{RequeueAfter: time.Millisecond}, nil
		}
	}
	completedNow, statusRequeue, err := r.syncParentStatus(ctx, syncCR, items)
	if err != nil {
		return reconcile.Result{}, err
	}
	if completedNow {
		r.cleanupSyncMemory(syncCR.UID)
		r.enqueueNextPendingSync(ctx, syncCR.UID)
		return r.handleTTL(ctx, syncCR)
	}

	// Ensure newly started InProgress items also schedule a modifyWaitMinutes deadline requeue.
	now := r.now()
	for i := range items {
		if items[i].Status.State != policysyncv1alpha1.VolumeSyncStateInProgress {
			continue
		}
		rem := nativeModifyDeadline(syncCR, &items[i]).Sub(now)
		if rem < time.Second {
			rem = time.Second
		}
		trackRequeue = minPositiveDuration(trackRequeue, rem)
	}

	requeueAfter := minPositiveDuration(trackRequeue, statusRequeue)
	if requeueAfter > 0 {
		return reconcile.Result{RequeueAfter: requeueAfter}, nil
	}
	return reconcile.Result{}, nil
}

func canStartItems(syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	items []policysyncv1alpha1.CnsVolumePolicySyncItem,
) bool {
	free := effectiveMaxConcurrentModifications(syncCR)
	planned := false
	for i := range items {
		state := items[i].Status.State
		if state.HoldsSlot() {
			free--
			if free == 0 {
				return false
			}
		}
		planned = planned || state == policysyncv1alpha1.VolumeSyncStatePlanned
	}
	return planned
}

func allItemsTerminal(items []policysyncv1alpha1.CnsVolumePolicySyncItem) bool {
	for i := range items {
		if !items[i].Status.State.IsTerminal() {
			return false
		}
	}
	return true
}

func minPositiveDuration(a, b time.Duration) time.Duration {
	if a <= 0 {
		return b
	}
	if b <= 0 {
		return a
	}
	if a < b {
		return a
	}
	return b
}

// findBlockingSweep returns the name of another sweep that prevents syncCR from starting: either
// an already-active (Scanning/Modifying) sweep or an older Pending sweep.
func (r *Reconciler) findBlockingSweep(
	ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
) (string, error) {
	list := &policysyncv1alpha1.CnsVolumePolicySyncList{}
	// The cache may still show a sweep as Pending after the previous reconcile started it.
	if err := r.apiReader.List(ctx, list); err != nil {
		return "", fmt.Errorf("failed to list CnsVolumePolicySync objects: %w", err)
	}
	var earlierPending *policysyncv1alpha1.CnsVolumePolicySync
	for i := range list.Items {
		other := &list.Items[i]
		if other.UID == syncCR.UID {
			continue
		}
		active := other.Status.Phase == policysyncv1alpha1.SyncPhaseScanning ||
			other.Status.Phase == policysyncv1alpha1.SyncPhaseModifying
		if active && (other.DeletionTimestamp.IsZero() ||
			controllerutil.ContainsFinalizer(other, cnsoperatortypes.CNSVolumePolicySyncFinalizer)) {
			return other.Name, nil
		}
		if other.Status.Phase.IsTerminal() || !other.DeletionTimestamp.IsZero() {
			continue
		}
		if isEarlierSweep(other, syncCR) {
			if earlierPending == nil || isEarlierSweep(other, earlierPending) {
				earlierPending = other
			}
		}
	}
	if earlierPending != nil {
		return earlierPending.Name, nil
	}
	return "", nil
}

func isEarlierSweep(a, b *policysyncv1alpha1.CnsVolumePolicySync) bool {
	if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return a.CreationTimestamp.Before(&b.CreationTimestamp)
	}
	return a.Name < b.Name
}

func (r *Reconciler) markPending(
	ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	blockingName string,
) error {
	updated := syncCR.DeepCopy()
	updated.Status.Phase = policysyncv1alpha1.SyncPhasePending
	now := metav1.NewTime(r.now())
	meta.SetStatusCondition(&updated.Status.Conditions, metav1.Condition{
		Type:               policysyncv1alpha1.ConditionReady,
		Status:             metav1.ConditionFalse,
		ObservedGeneration: updated.Generation,
		LastTransitionTime: now,
		Reason:             policysyncv1alpha1.ReasonAnotherSyncInProgress,
		Message:            fmt.Sprintf("waiting for CnsVolumePolicySync %q to finish", blockingName),
	})
	if syncCR.Status.Phase == updated.Status.Phase &&
		meta.IsStatusConditionFalse(syncCR.Status.Conditions, policysyncv1alpha1.ConditionReady) {
		return nil
	}
	if err := r.client.Status().Update(ctx, updated); err != nil {
		return err
	}
	*syncCR = *updated
	return nil
}

func (r *Reconciler) enterScanning(ctx context.Context, syncCR *policysyncv1alpha1.CnsVolumePolicySync) error {
	updated := syncCR.DeepCopy()
	now := metav1.NewTime(r.now())
	updated.Status.Phase = policysyncv1alpha1.SyncPhaseScanning
	if updated.Status.StartTime == nil {
		updated.Status.StartTime = &now
	}
	meta.SetStatusCondition(&updated.Status.Conditions, metav1.Condition{
		Type:               policysyncv1alpha1.ConditionScanComplete,
		Status:             metav1.ConditionFalse,
		ObservedGeneration: updated.Generation,
		LastTransitionTime: now,
		Reason:             policysyncv1alpha1.ReasonScanning,
		Message:            "scanning CNS volumes and Supervisor PVCs",
	})
	meta.SetStatusCondition(&updated.Status.Conditions, metav1.Condition{
		Type:               policysyncv1alpha1.ConditionReady,
		Status:             metav1.ConditionFalse,
		ObservedGeneration: updated.Generation,
		LastTransitionTime: now,
		Reason:             policysyncv1alpha1.ReasonScanning,
		Message:            "scanning CNS volumes and Supervisor PVCs",
	})
	if err := r.client.Status().Update(ctx, updated); err != nil {
		return err
	}
	*syncCR = *updated
	return nil
}

func (r *Reconciler) handleScanError(
	ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	scanErr error,
) (reconcile.Result, error) {
	log := logger.GetLogger(ctx).With("sync", syncCR.Name)
	r.mu.Lock()
	if r.scanAttempts == nil {
		r.scanAttempts = make(map[apitypes.UID]int)
	}
	r.scanAttempts[syncCR.UID]++
	attempts := r.scanAttempts[syncCR.UID]
	r.mu.Unlock()

	if attempts >= maxScanRetries {
		log.Errorf("Scan failed after %d attempts; marking sweep Failed: %v", attempts, scanErr)
		return r.failSweep(ctx, syncCR, policysyncv1alpha1.ReasonScanFailed, scanErr.Error())
	}
	backoff := initialScanBackoff * time.Duration(1<<(attempts-1))
	log.Warnf("Scan attempt %d/%d failed, retrying in %s: %v", attempts, maxScanRetries, backoff, scanErr)
	return reconcile.Result{RequeueAfter: backoff}, nil
}

// Persist the decision before changing any item. Keep the active phase so
// the singleton queue stays blocked until retirement has been verified.
func (r *Reconciler) beginInventoryAbort(ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync, mismatch *inventoryMismatch,
) (reconcile.Result, error) {
	if err := r.persistInventoryAbort(ctx, syncCR, *mismatch); err != nil {
		return reconcile.Result{}, err
	}
	return r.finishInventoryAbort(ctx, syncCR)
}

func (r *Reconciler) finishInventoryAbort(ctx context.Context, syncCR *policysyncv1alpha1.CnsVolumePolicySync,
) (reconcile.Result, error) {
	items, err := r.retireSweepItems(ctx, syncCR, "item inventory does not match the completed scan")
	if err != nil {
		logger.GetLogger(ctx).Errorf("Failed to retire items for aborting sweep %q: %v", syncCR.Name, err)
		return retirementFailure(err)
	}
	items = nonDeletingItems(items)
	expected := expectedItemCount(syncCR)
	status := &syncCR.Status
	ready := meta.FindStatusCondition(status.Conditions, policysyncv1alpha1.ConditionReady)
	cause, _, _ := strings.Cut(ready.Message, retirementBlockedMarker)
	message := fmt.Sprintf("%s and %d by sweep UID after retirement", cause, len(items))
	if meta.IsStatusConditionTrue(status.Conditions, policysyncv1alpha1.ConditionInventoryAmbiguous) {
		// Without a record of the original PVC set, we cannot tell which
		// outcomes belong to the scan. Preserve its totals and avoid guessing.
		message += ". Excess items make the scanned outcomes uncertain"
		items = nil
	} else if !syncCR.Spec.AllVolumes {
		// An out-of-scope request must be retired but cannot account for a scanned PVC.
		inScope := volumeFilter(syncCR)
		items = slices.DeleteFunc(items, func(item policysyncv1alpha1.CnsVolumePolicySyncItem) bool {
			return !inScope(item.Spec.VolumeID)
		})
	}
	status.Summary, status.GuestClusters, status.GuestClustersTruncated, _ =
		computeSummaryAndGuestClusters(status.Summary, items, syncCR.Spec.DryRun)
	status.Summary.Unresolved += int32(expected - len(items))
	return r.failSweep(ctx, syncCR, policysyncv1alpha1.ReasonItemsMissing, message)
}

func (r *Reconciler) failSweep(
	ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	reason, message string,
) (reconcile.Result, error) {
	updated := syncCR.DeepCopy()
	now := metav1.NewTime(r.now())
	updated.Status.Phase = policysyncv1alpha1.SyncPhaseFailed
	if updated.Status.StartTime == nil {
		updated.Status.StartTime = &now
	}
	updated.Status.CompletionTime = &now
	meta.SetStatusCondition(&updated.Status.Conditions, metav1.Condition{
		Type:               policysyncv1alpha1.ConditionReady,
		Status:             metav1.ConditionFalse,
		ObservedGeneration: updated.Generation,
		LastTransitionTime: now,
		Reason:             reason,
		Message:            policysyncv1alpha1.TruncateMessage(message),
	})
	if err := r.client.Status().Update(ctx, updated); err != nil {
		return reconcile.Result{}, err
	}
	*syncCR = *updated
	r.cleanupSyncMemory(syncCR.UID)
	r.enqueueNextPendingSync(ctx, syncCR.UID)
	return r.handleTTL(ctx, syncCR)
}

func (r *Reconciler) handleTTL(
	ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
) (reconcile.Result, error) {
	if syncCR.Spec.TTLSecondsAfterFinished == nil {
		return reconcile.Result{}, nil
	}
	ttl := time.Duration(*syncCR.Spec.TTLSecondsAfterFinished) * time.Second
	completionTime := r.now()
	if syncCR.Status.CompletionTime != nil && !syncCR.Status.CompletionTime.IsZero() {
		completionTime = syncCR.Status.CompletionTime.Time
	}
	expireAt := completionTime.Add(ttl)
	now := r.now()
	if !now.Before(expireAt) {
		if err := r.client.Delete(ctx, syncCR); err != nil && !apierrors.IsNotFound(err) {
			return reconcile.Result{}, fmt.Errorf("failed to delete expired CnsVolumePolicySync %q: %w",
				syncCR.Name, err)
		}
		return reconcile.Result{}, nil
	}
	return reconcile.Result{RequeueAfter: expireAt.Sub(now)}, nil
}

// enqueueNextPendingSync wakes the oldest non-terminal Pending sweep when the active sweep finishes
// or is deleted, so queued sweeps start immediately instead of waiting for periodic requeue.
func (r *Reconciler) enqueueNextPendingSync(ctx context.Context, finishedUID apitypes.UID) {
	if r.eventCh == nil {
		return
	}
	list := &policysyncv1alpha1.CnsVolumePolicySyncList{}
	if err := r.client.List(ctx, list); err != nil {
		return
	}
	var next *policysyncv1alpha1.CnsVolumePolicySync
	for i := range list.Items {
		s := &list.Items[i]
		if s.UID == finishedUID || !s.DeletionTimestamp.IsZero() || s.Status.Phase.IsTerminal() {
			continue
		}
		if s.Status.Phase == "" || s.Status.Phase == policysyncv1alpha1.SyncPhasePending {
			if next == nil || isEarlierSweep(s, next) {
				next = s
			}
		}
	}
	if next != nil {
		r.enqueueSyncName(next.Name)
	}
}

func (r *Reconciler) enqueueSyncName(name string) {
	if r.eventCh == nil || name == "" {
		return
	}
	obj := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: name},
	}
	select {
	case r.eventCh <- event.GenericEvent{Object: obj}:
	default:
	}
}

func (r *Reconciler) onPVCUpdate(oldObj, newObj interface{}) {
	oldName := r.activeSweepForPVC(extractPVC(oldObj))
	newName := r.activeSweepForPVC(extractPVC(newObj))
	r.enqueueSyncName(newName)
	if oldName != newName {
		r.enqueueSyncName(oldName)
	}
}

func (r *Reconciler) onPVCDelete(obj interface{}) {
	r.enqueueSyncName(r.activeSweepForPVC(extractPVC(obj)))
}

func (r *Reconciler) activeSweepForPVC(pvc *corev1.PersistentVolumeClaim) string {
	if pvc == nil {
		return ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.activePVCs[client.ObjectKey{Namespace: pvc.Namespace, Name: string(pvc.UID)}]; ok {
		return r.watchedSweepName
	}
	return ""
}

func extractPVC(obj interface{}) *corev1.PersistentVolumeClaim {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	pvc, _ := obj.(*corev1.PersistentVolumeClaim)
	return pvc
}

// Record the first excess count. A later list with the expected count cannot
// establish that the survivors are the original items.
func (r *Reconciler) markExcessItems(syncCR *policysyncv1alpha1.CnsVolumePolicySync, observed int) bool {
	expected := expectedItemCount(syncCR)
	if observed <= expected || meta.IsStatusConditionTrue(syncCR.Status.Conditions,
		policysyncv1alpha1.ConditionInventoryAmbiguous) {
		return false
	}
	return meta.SetStatusCondition(&syncCR.Status.Conditions, metav1.Condition{
		Type:               policysyncv1alpha1.ConditionInventoryAmbiguous,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: syncCR.Generation,
		LastTransitionTime: metav1.NewTime(r.now()),
		Reason:             policysyncv1alpha1.ReasonExcessItems,
		Message:            fmt.Sprintf("expected %d items, found %d by sweep UID", expected, observed),
	})
}

// Excess items can first appear on either retirement list. Save the evidence
// before an item update or verification failure can force a retry.
func (r *Reconciler) listRetirementItems(ctx context.Context, syncCR *policysyncv1alpha1.CnsVolumePolicySync,
) ([]policysyncv1alpha1.CnsVolumePolicySyncItem, error) {
	items, err := r.listItemsBySyncUID(ctx, syncCR)
	if err != nil {
		return nil, err
	}
	if syncCR.DeletionTimestamp.IsZero() && len(items) > expectedItemCount(syncCR) {
		obs := inventoryMismatch{observed: len(items)}
		if err := r.persistInventoryAbort(ctx, syncCR, obs); err != nil {
			return nil, err
		}
	}
	return items, nil
}

// retireSweepItems returns the verified inventory for failure accounting.
// Neither a failed sweep nor a released finalizer may leave active requests.
func (r *Reconciler) retireSweepItems(
	ctx context.Context, syncCR *policysyncv1alpha1.CnsVolumePolicySync, message string,
) ([]policysyncv1alpha1.CnsVolumePolicySyncItem, error) {
	items, err := r.listRetirementItems(ctx, syncCR)
	if err != nil {
		return nil, err
	}
	blocked, err := r.retireItems(ctx, syncCR, items, message)
	if len(blocked) > 0 {
		if noteErr := r.noteBlockedRetirement(ctx, syncCR, blocked); noteErr != nil {
			return nil, errors.Join(err, noteErr)
		}
	}
	if err != nil {
		// TODO(next PR): define how to recover from a permanently unwritable
		// item without releasing the finalizer while a guest can still act.
		return nil, err
	}
	if len(blocked) > 0 {
		return nil, fmt.Errorf("%w for sweep %q: %s", errRetirementBlocked, syncCR.Name, strings.Join(blocked, ", "))
	}
	items, err = r.listRetirementItems(ctx, syncCR)
	if err != nil {
		return nil, err
	}
	for i := range items {
		if needsRetirement(syncCR, &items[i]) {
			return nil, fmt.Errorf("sweep %q still has nonfinal item %s/%s", syncCR.Name,
				items[i].Namespace, items[i].Name)
		}
	}
	return items, nil
}

// An item pending deletion counts as missing, but may still hold an active
// request. Leave deleting plans alone unless finalizing the sweep itself.
func needsRetirement(syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	item *policysyncv1alpha1.CnsVolumePolicySyncItem,
) bool {
	if syncCR.DeletionTimestamp.IsZero() && !item.DeletionTimestamp.IsZero() {
		return item.Status.State.HoldsSlot()
	}
	return !item.Status.State.IsFinal(syncCR.Spec.DryRun)
}

var errRetirementBlocked = errors.New("cannot verify ownership of active guest requests")

// Repairing the item enqueues its current owner, so poll the blocked sweep.
func retirementFailure(err error) (reconcile.Result, error) {
	if errors.Is(err, errRetirementBlocked) {
		return reconcile.Result{RequeueAfter: blockedRetirementRequeue}, nil
	}
	return reconcile.Result{}, err
}

// noteBlockedRetirement tells the sweep's owner which items hold up the queue.
// The reason is unchanged because an abort is recognized by it.
func (r *Reconciler) noteBlockedRetirement(ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync, blocked []string,
) error {
	updated := syncCR.DeepCopy()
	ready := meta.FindStatusCondition(updated.Status.Conditions, policysyncv1alpha1.ConditionReady)
	if ready == nil {
		return nil
	}
	cause, _, _ := strings.Cut(ready.Message, retirementBlockedMarker)
	message := policysyncv1alpha1.TruncateMessage(cause + retirementBlockedMarker +
		" by active guest requests with conflicting ownership: " +
		strings.Join(blocked, ", "))
	if message == ready.Message {
		return nil
	}
	ready.Message = message
	if err := r.client.Status().Update(ctx, updated); err != nil {
		return err
	}
	*syncCR = *updated
	return nil
}

// retireItems withdraws authorization while preserving outcomes and dry-run plans.
// It returns the active items it must not touch because their ownership conflicts.
func (r *Reconciler) retireItems(ctx context.Context, syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	items []policysyncv1alpha1.CnsVolumePolicySyncItem, message string,
) ([]string, error) {
	var blocked []string
	var failures []error
	for i := range items {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		item := &items[i]
		if !needsRetirement(syncCR, item) {
			continue
		}
		if !itemBelongsToSweep(item, syncCR) && !orphanForRetirement(item, syncCR) {
			// An active request with conflicting ownership must block release,
			// but must not prevent retirement of other verified requests.
			blocked = append(blocked, item.Namespace+"/"+item.Name)
			continue
		}
		state := policysyncv1alpha1.VolumeSyncStateSkipped
		if item.Status.State.HoldsSlot() {
			state = policysyncv1alpha1.VolumeSyncStateUnresolved
		}
		// GC can win the update race. The second live list verifies any survivors.
		if err := r.transitionItem(ctx, syncCR, item, nil, state, policysyncv1alpha1.ReasonSweepAborted,
			message, nil); err != nil && !apierrors.IsNotFound(err) {
			failures = append(failures, err)
		}
	}

	return blocked, errors.Join(failures...)
}
