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
	"encoding/json"
	"errors"
	"fmt"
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
	"k8s.io/apimachinery/pkg/labels"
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
	"k8s.io/client-go/util/retry"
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
	controllerName       = "cnsvolumepolicysync-controller"
	eventChannelBuffer   = 512
	pendingRequeuePeriod = 30 * time.Second
	maxScanRetries       = 5
	initialScanBackoff   = 5 * time.Second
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
		allowVKSPath:         false, // Keep disabled until the Supervisor publishes and tracks guest hints.
		statusUpdateThrottle: defaultStatusUpdateThrottle,
		nowFunc:              time.Now,
		inFlightStarts:       make(map[apitypes.UID]map[string]struct{}),
		lastStatusWrite:      make(map[apitypes.UID]time.Time),
		scanAttempts:         make(map[apitypes.UID]int),
		quotaEventsEmitted:   make(map[string]struct{}),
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
			builder.WithPredicates(predicate.GenerationChangedPredicate{})).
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
	pvLister         corelisters.PersistentVolumeLister
	pvcLister        corelisters.PersistentVolumeClaimLister
	vaLister         storagelistersv1.VolumeAttachmentLister
	vmOperatorClient client.Client
	spcTracker       *spcTracker
	recorder         record.EventRecorder
	csiNamespace     string
	eventCh          chan event.GenericEvent

	// allowVKSPath permits planning guest items with a verified claim identity.
	// The guest watcher can be installed before Supervisor publication is enabled.
	allowVKSPath bool

	// Injectable knobs for unit tests.
	itemCreateLimiter    flowcontrol.RateLimiter
	statusUpdateThrottle time.Duration
	nowFunc              func() time.Time

	// Only Reconcile accesses these retries, and the controller has one worker.
	itemRecheckRetries map[apitypes.UID]map[string]itemRecheckRetry

	mu                 sync.Mutex
	inFlightStarts     map[apitypes.UID]map[string]struct{}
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

func (r *Reconciler) markInFlightStart(syncUID apitypes.UID, item *policysyncv1alpha1.CnsVolumePolicySyncItem) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.inFlightStarts == nil {
		r.inFlightStarts = make(map[apitypes.UID]map[string]struct{})
	}
	if r.inFlightStarts[syncUID] == nil {
		r.inFlightStarts[syncUID] = make(map[string]struct{})
	}
	r.inFlightStarts[syncUID][item.Namespace+"/"+item.Name] = struct{}{}
}

func (r *Reconciler) unmarkInFlightStart(syncUID apitypes.UID, item *policysyncv1alpha1.CnsVolumePolicySyncItem) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if m := r.inFlightStarts[syncUID]; m != nil {
		delete(m, item.Namespace+"/"+item.Name)
	}
}

func (r *Reconciler) clearObservedInFlightStarts(
	syncUID apitypes.UID,
	items []policysyncv1alpha1.CnsVolumePolicySyncItem,
) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m := r.inFlightStarts[syncUID]
	if len(m) == 0 {
		return
	}
	for i := range items {
		if items[i].Status.State != policysyncv1alpha1.VolumeSyncStatePlanned {
			delete(m, items[i].Namespace+"/"+items[i].Name)
		}
	}
}

func (r *Reconciler) cleanupSyncMemory(syncUID apitypes.UID) {
	delete(r.itemRecheckRetries, syncUID)
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.inFlightStarts, syncUID)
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
			if err := r.cleanupHintsForSweep(ctx, syncCR); err != nil {
				log.Errorf("Failed to clean up hints for deleting sweep %q: %v", syncCR.Name, err)
				return reconcile.Result{}, err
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
		// Requeue immediately because GenerationChangedPredicate suppresses the metadata-only
		// finalizer update event.
		return reconcile.Result{RequeueAfter: time.Millisecond}, nil
	}

	// 3. Terminal phases: enforce TTL if configured, otherwise do not reconcile again.
	if syncCR.Status.Phase.IsTerminal() {
		r.cleanupSyncMemory(syncCR.UID)
		return r.handleTTL(ctx, syncCR)
	}

	// 4. Defensive spec check (normally enforced by CRD CEL).
	if syncCR.Spec.AllVolumes == (len(syncCR.Spec.VolumeIDs) > 0) {
		return r.failSweep(ctx, syncCR, policysyncv1alpha1.ReasonInvalidSpec,
			"spec must set exactly one of allVolumes=true or a non-empty volumeIDs")
	}

	// 5. Singleton arbitration: at most one sweep may be Scanning or Modifying at a time;
	// waiting sweeps are served oldest creationTimestamp first (tie-broken by name).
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
		if err := r.runScan(ctx, syncCR); err != nil {
			return r.handleScanError(ctx, syncCR, err)
		}
		r.mu.Lock()
		delete(r.scanAttempts, syncCR.UID)
		r.mu.Unlock()
	}

	items, err := listItemsForSync(ctx, r.client, syncCR)
	if err != nil {
		return reconcile.Result{}, err
	}
	if expected := expectedItemCount(syncCR); len(items) < expected {
		// ScanComplete is written after all Creates returned. A consistent API list can
		// distinguish informer lag from permanent loss, such as namespace deletion.
		liveItems, err := listItemsForSync(ctx, r.apiReader, syncCR)
		if err != nil {
			return reconcile.Result{}, err
		}
		if len(liveItems) < expected {
			return r.failSweepForMissingItems(ctx, syncCR, liveItems, expected)
		}
		return reconcile.Result{RequeueAfter: cacheLagCompletionRequeue}, nil
	}

	var trackRequeue time.Duration
	if !syncCR.Spec.DryRun {
		r.clearObservedInFlightStarts(syncCR.UID, items)
		trackRequeue, err = r.trackInProgressItems(ctx, syncCR, items)
		if errors.Is(err, errSweepStopped) {
			return reconcile.Result{RequeueAfter: time.Millisecond}, nil
		}
		if ctx.Err() != nil {
			return reconcile.Result{}, ctx.Err()
		}
		startRequeue, startErr := r.startPlannedItems(ctx, syncCR, items)
		if errors.Is(startErr, errSweepStopped) {
			return reconcile.Result{RequeueAfter: time.Millisecond}, nil
		}
		if itemErrors := errors.Join(err, startErr); itemErrors != nil {
			return reconcile.Result{}, itemErrors
		}
		trackRequeue = minPositiveDuration(trackRequeue, startRequeue)

		// Refresh items so status reflects transitions made during this reconcile pass.
		items, err = listItemsForSync(ctx, r.client, syncCR)
		if err != nil {
			return reconcile.Result{}, err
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
	waitDur := effectiveModifyWaitDuration(syncCR)
	now := r.now()
	for i := range items {
		if items[i].Status.State != policysyncv1alpha1.VolumeSyncStateInProgress {
			continue
		}
		startTime := items[i].Status.LastTransitionTime.Time
		if items[i].Status.ModifyRequestedTime != nil && !items[i].Status.ModifyRequestedTime.IsZero() {
			startTime = items[i].Status.ModifyRequestedTime.Time
		}
		rem := startTime.Add(waitDur).Sub(now)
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
		if other.UID == syncCR.UID || !other.DeletionTimestamp.IsZero() {
			continue
		}
		if other.Status.Phase == policysyncv1alpha1.SyncPhaseScanning ||
			other.Status.Phase == policysyncv1alpha1.SyncPhaseModifying {
			return other.Name, nil
		}
		if other.Status.Phase.IsTerminal() {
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

// failSweepForMissingItems closes the remaining items before the sweep becomes terminal.
// A missing item may have a modification in flight, so we cannot safely reuse its slot.
func (r *Reconciler) failSweepForMissingItems(
	ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	items []policysyncv1alpha1.CnsVolumePolicySyncItem,
	expected int,
) (reconcile.Result, error) {
	for i := range items {
		item := &items[i]
		if item.Status.State.IsFinal(syncCR.Spec.DryRun) {
			continue
		}
		state := policysyncv1alpha1.VolumeSyncStateSkipped
		if item.Status.State.HoldsSlot() {
			state = policysyncv1alpha1.VolumeSyncStateUnresolved
		}
		if err := r.transitionItem(ctx, syncCR, item, nil, state, policysyncv1alpha1.ReasonSweepAborted,
			"sweep stopped because items from the completed scan are missing", nil); err != nil {
			// Retry from a fresh API list. Already finalized items will be skipped.
			return reconcile.Result{}, err
		}
	}

	status := &syncCR.Status
	status.Summary, status.GuestClusters, status.GuestClustersTruncated, _ =
		computeSummaryAndGuestClusters(status.Summary, items, syncCR.Spec.DryRun)
	// Lost items have no reliable outcome or guest identity. Count them only in the overall summary.
	status.Summary.Unresolved += int32(expected - len(items))
	return r.failSweep(ctx, syncCR, policysyncv1alpha1.ReasonItemsMissing,
		fmt.Sprintf("expected %d items from the completed scan, found %d", expected, len(items)))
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
	newPVC := extractPVC(newObj)
	if newPVC == nil {
		return
	}
	oldPVC := extractPVC(oldObj)
	for _, syncName := range syncNamesFromPVC(newPVC) {
		r.enqueueSyncName(syncName)
	}
	if oldPVC != nil {
		for _, syncName := range syncNamesFromPVC(oldPVC) {
			r.enqueueSyncName(syncName)
		}
	}
}

func (r *Reconciler) onPVCDelete(obj interface{}) {
	pvc := extractPVC(obj)
	if pvc == nil {
		return
	}
	for _, syncName := range syncNamesFromPVC(pvc) {
		r.enqueueSyncName(syncName)
	}
}

func extractPVC(obj interface{}) *corev1.PersistentVolumeClaim {
	if pvc, ok := obj.(*corev1.PersistentVolumeClaim); ok {
		return pvc
	}
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		if pvc, ok := tombstone.Obj.(*corev1.PersistentVolumeClaim); ok {
			return pvc
		}
	}
	return nil
}

// syncNamesFromPVC returns the CnsVolumePolicySync name(s) associated with pvc via either
// AnnVolumePolicySync (direct Supervisor PVC patch) or AnnPolicySyncTarget (VKS hint).
func syncNamesFromPVC(pvc *corev1.PersistentVolumeClaim) []string {
	if pvc == nil || len(pvc.Annotations) == 0 {
		return nil
	}
	var names []string
	seen := make(map[string]struct{}, 2)
	add := func(name string) {
		if name == "" {
			return
		}
		if _, dup := seen[name]; dup {
			return
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}
	add(pvc.Annotations[common.AnnVolumePolicySync])
	if rawHint := pvc.Annotations[common.AnnPolicySyncTarget]; rawHint != "" {
		hint, _ := policysyncv1alpha1.ParsePolicySyncHint(rawHint)
		if hint != nil {
			add(hint.Sweep)
		}
	}
	return names
}

// cleanupHintsForSweep removes the hint, pending label, matching guest intent and result on
// Supervisor PVCs written by syncCR (matching sweepUID) when the sweep is deleted.
func (r *Reconciler) cleanupHintsForSweep(ctx context.Context, syncCR *policysyncv1alpha1.CnsVolumePolicySync) error {
	if r.k8sClient == nil {
		return nil
	}
	selector := labels.SelectorFromSet(labels.Set{common.LabelPolicySyncPending: "true"})
	pvcs, err := r.k8sClient.CoreV1().PersistentVolumeClaims(metav1.NamespaceAll).List(ctx,
		metav1.ListOptions{LabelSelector: selector.String()})
	if err != nil {
		return fmt.Errorf("failed to list policy-sync-pending PVCs for cleanup: %w", err)
	}
	sweepUID := string(syncCR.UID)
	for i := range pvcs.Items {
		pvc := &pvcs.Items[i]
		if !hasPolicySyncHint(pvc, sweepUID) {
			continue
		}
		claims := r.k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace)
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			livePVC, err := claims.Get(ctx, pvc.Name, metav1.GetOptions{})
			if err != nil {
				return err
			}
			if livePVC.UID != pvc.UID || !hasPolicySyncHint(livePVC, sweepUID) {
				return nil
			}
			annotations := map[string]interface{}{common.AnnPolicySyncTarget: nil}
			// A matching UID is sufficient for cleanup even if the payload is invalid.
			for _, key := range []string{common.AnnPolicySyncGuestIntent, common.AnnPolicySyncResult} {
				var identity struct {
					SweepUID string `json:"sweepUID"`
				}
				if raw := livePVC.Annotations[key]; raw != "" &&
					json.Unmarshal([]byte(raw), &identity) == nil && identity.SweepUID == sweepUID {
					annotations[key] = nil
				}
			}
			patch, err := json.Marshal(map[string]interface{}{
				"metadata": map[string]interface{}{
					"resourceVersion": livePVC.ResourceVersion,
					"labels":          map[string]interface{}{common.LabelPolicySyncPending: nil},
					"annotations":     annotations,
				},
			})
			if err != nil {
				return err
			}
			// ResourceVersion protects the complete handoff from concurrent writes.
			_, err = claims.Patch(ctx, pvc.Name, apitypes.MergePatchType, patch, metav1.PatchOptions{})
			return err
		})
		if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("failed to remove policy-sync hint from PVC %s/%s: %w",
				pvc.Namespace, pvc.Name, err)
		}
	}
	return nil
}

func hasPolicySyncHint(pvc *corev1.PersistentVolumeClaim, sweepUID string) bool {
	// The UID can still identify the owner of a hint whose payload is invalid.
	hint, _ := policysyncv1alpha1.ParsePolicySyncHint(pvc.Annotations[common.AnnPolicySyncTarget])
	return hint != nil && sweepUID != "" && hint.SweepUID == sweepUID
}
