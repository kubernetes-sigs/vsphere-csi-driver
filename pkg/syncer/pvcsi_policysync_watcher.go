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
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"

	cnsoperator "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	policysync "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/runtimeconfig"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

const (
	guestPolicySyncWorkers  = 5
	guestPolicySyncPVIndex  = "policySyncSupervisorPVC"
	guestPolicySyncResync   = time.Minute
	guestPolicySyncDeadline = 30 * time.Second
)

type guestPolicySyncWatcher struct {
	guest, supervisor clientset.Interface
	sweeps            client.Reader
	namespace         string
	clusterName       string
	clusterUID        string
	distribution      string

	pvIndexer   cache.Indexer
	guestPVs    corelisters.PersistentVolumeLister
	pendingPVCs corelisters.PersistentVolumeClaimNamespaceLister
	queue       workqueue.TypedRateLimitingInterface[string]
	recorder    record.EventRecorder

	pvLists         guestPolicySyncLists[guestPolicySyncPVMatch]
	attachmentLists guestPolicySyncLists[bool]
	vacLists        guestPolicySyncLists[guestPolicySyncVACSelection]
}

type guestPolicySyncRequest struct {
	pvc       *corev1.PersistentVolumeClaim
	hint      *policysync.PolicySyncHint
	hintError error
	item      *policysync.CnsVolumePolicySyncItem
}

func startGuestPolicySync(ctx context.Context, stopCh <-chan struct{}, policySyncEnabled, mutabilityEnabled bool,
	run func(context.Context)) func() {
	if !policySyncEnabled || !mutabilityEnabled {
		return func() {}
	}

	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		runGuestPolicySyncUntil(ctx, stopCh, run)
	}()
	return func() {
		cancel()
		<-done
	}
}

// runGuestPolicySyncUntil cancels and joins a watcher when its owner stops.
func runGuestPolicySyncUntil(ctx context.Context, stopCh <-chan struct{}, run func(context.Context)) {
	select {
	case <-ctx.Done():
		return
	case <-stopCh:
		return
	default:
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		run(ctx)
	}()
	select {
	case <-done:
		return
	case <-stopCh:
	case <-ctx.Done():
	}
	cancel()
	<-done
}

func runGuestPolicySync(ctx context.Context, syncer *metadataSyncInformer,
	discover func(context.Context, clientset.Interface) (bool, error),
	readNamespace func(context.Context) (string, error), retryInterval time.Duration) {
	log := logger.GetLogger(ctx)
	for ctx.Err() == nil {
		var watcher *guestPolicySyncWatcher
		var reload <-chan struct{}
		if err := wait.PollUntilContextCancel(ctx, retryInterval, true,
			func(ctx context.Context) (bool, error) {
				probeCtx, cancel := context.WithTimeout(ctx, guestPolicySyncDeadline)
				defer cancel()
				served, err := discover(probeCtx, syncer.guestClient)
				if err != nil {
					log.Warnf("Guest policy sync could not discover VolumeAttributesClass: %v", err)
					return false, nil
				}
				if !served {
					return false, nil
				}
				namespace, err := readNamespace(ctx)
				if err != nil {
					log.Warnf("Guest policy sync could not read Supervisor namespace: %v", err)
					return false, nil
				}
				watcher, reload = newGuestPolicySyncWatcher(syncer, namespace)
				if watcher.clusterName == "" || watcher.clusterUID == "" || namespace == "" {
					log.Warn("Guest policy sync is waiting for the guest cluster identity and Supervisor namespace")
					return false, nil
				}
				return true, nil
			}); err != nil {
			return
		}

		runGuestPolicySyncUntil(ctx, reload, func(ctx context.Context) {
			if err := watcher.run(ctx, syncer.k8sInformerManager); err != nil {
				logger.GetLogger(ctx).Errorf("Guest policy sync watcher stopped: %v", err)
			}
		})
		select {
		case <-reload:
			continue
		default:
		}
		return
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

// replaceGuestSupervisorClients is called with the reload lock held.
func (syncer *metadataSyncInformer) replaceGuestSupervisorClients(supervisor clientset.Interface, cns client.Client) {
	syncer.supervisorClient = supervisor
	syncer.cnsOperatorClient = cns
	if syncer.guestPolicySyncReload != nil {
		close(syncer.guestPolicySyncReload)
		syncer.guestPolicySyncReload = make(chan struct{})
	}
}

func newGuestPolicySyncWatcher(syncer *metadataSyncInformer, namespace string) (
	*guestPolicySyncWatcher, <-chan struct{}) {
	defer runtimeconfig.LockReload()()
	cfg := syncer.configInfo.GetCfg().GC
	if syncer.guestPolicySyncReload == nil {
		syncer.guestPolicySyncReload = make(chan struct{})
	}
	return &guestPolicySyncWatcher{
		guest: syncer.guestClient, supervisor: syncer.supervisorClient, sweeps: syncer.cnsOperatorClient,
		namespace: namespace, clusterName: cfg.TanzuKubernetesClusterName,
		clusterUID: cfg.TanzuKubernetesClusterUID, distribution: cfg.ClusterDistribution,
	}, syncer.guestPolicySyncReload
}

func (w *guestPolicySyncWatcher) run(ctx context.Context, shared *k8s.InformerManager) error {
	factory := informers.NewSharedInformerFactoryWithOptions(w.supervisor, guestPolicySyncResync,
		informers.WithNamespace(w.namespace), informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			opts.LabelSelector = labels.Set{common.LabelPolicySyncPending: "true"}.String()
		}))
	pending := factory.Core().V1().PersistentVolumeClaims()
	supervisorPVCs := pending.Informer()
	if err := supervisorPVCs.SetTransform(k8s.TransformStripManagedFields); err != nil {
		return err
	}
	w.pendingPVCs = pending.Lister().PersistentVolumeClaims(w.namespace)

	guestPVInformer := shared.GetPVInformer()
	w.pvIndexer = guestPVInformer.GetIndexer()
	if w.pvIndexer.GetIndexers()[guestPolicySyncPVIndex] == nil {
		if err := guestPVInformer.AddIndexers(cache.Indexers{guestPolicySyncPVIndex: indexGuestPolicySyncPV}); err != nil {
			return err
		}
	}
	w.guestPVs = shared.GetPVLister()
	w.queue = workqueue.NewTypedRateLimitingQueueWithConfig(workqueue.DefaultTypedControllerRateLimiter[string](),
		workqueue.TypedRateLimitingQueueConfig[string]{Name: "guest-policy-sync"})
	defer w.queue.ShutDown()

	enqueueSupervisorPVC := func(obj any) {
		pvc := obj.(*corev1.PersistentVolumeClaim)
		if w.ownsSupervisorPVC(pvc) {
			w.queue.Add(pvc.Name)
		}
	}
	if _, err := supervisorPVCs.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    enqueueSupervisorPVC,
		UpdateFunc: func(_, obj any) { enqueueSupervisorPVC(obj) },
	}); err != nil {
		return err
	}
	guestPVCInformer := shared.GetPVCInformer()
	registration, err := guestPVCInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    w.enqueueBackingPVC,
		UpdateFunc: func(_, obj any) { w.enqueueBackingPVC(obj) },
	})
	if err != nil {
		return err
	}
	defer func() {
		if err := guestPVCInformer.RemoveEventHandler(registration); err != nil {
			logger.GetLogger(ctx).Warnf("Could not remove guest policy sync PVC listener: %v", err)
		}
	}()

	factory.Start(ctx.Done())
	defer factory.Shutdown()
	if !cache.WaitForCacheSync(ctx.Done(), supervisorPVCs.HasSynced, shared.PVInformerSynced(),
		shared.PVCInformerSynced()) {
		return nil
	}

	broadcaster := record.NewBroadcaster(record.WithContext(ctx))
	defer broadcaster.Shutdown()
	broadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: w.guest.CoreV1().Events("")})
	w.recorder = broadcaster.NewRecorder(scheme.Scheme, corev1.EventSource{Component: "guest-policy-sync"})
	logger.GetLogger(ctx).Info("Started guest policy sync watcher")
	var workers sync.WaitGroup
	for range guestPolicySyncWorkers {
		workers.Go(func() {
			for w.processNext(ctx) {
			}
		})
	}
	<-ctx.Done()
	w.queue.ShutDown()
	workers.Wait()
	return nil
}

func (w *guestPolicySyncWatcher) enqueueBackingPVC(obj any) {
	pvc := obj.(*corev1.PersistentVolumeClaim)
	if pvc.Spec.VolumeName == "" {
		return
	}
	pv, err := w.guestPVs.Get(pvc.Spec.VolumeName)
	if err == nil && isGuestPolicySyncPV(pv) {
		handle := pv.Spec.CSI.VolumeHandle
		if backing, err := w.pendingPVCs.Get(handle); err == nil && w.ownsSupervisorPVC(backing) {
			w.queue.Add(handle)
		}
	}
}

func (w *guestPolicySyncWatcher) processNext(ctx context.Context) bool {
	name, shutdown := w.queue.Get()
	if shutdown {
		return false
	}
	defer w.queue.Done(name)
	if ctx.Err() != nil {
		return false
	}

	requestCtx, cancel := context.WithTimeout(ctx, guestPolicySyncDeadline)
	defer cancel()
	if err := w.reconcile(requestCtx, name); err != nil && ctx.Err() == nil {
		if !errors.Is(err, errGuestPolicySyncUnconfirmed) {
			logger.GetLogger(ctx).Warnf("Guest policy sync for Supervisor PVC %s/%s: %v", w.namespace, name, err)
		}
		w.queue.AddRateLimited(name)
	} else {
		w.queue.Forget(name)
	}
	return true
}

var errGuestPolicySyncUnconfirmed = errors.New("policy sync hint publication has not been confirmed")

func (w *guestPolicySyncWatcher) ownsSupervisorPVC(pvc *corev1.PersistentVolumeClaim) bool {
	if w.clusterName == "" || w.clusterUID == "" || pvc.Namespace != w.namespace {
		return false
	}
	owned := false
	for key, uid := range pvc.Labels {
		name, marker, ok := strings.Cut(key, "/")
		if !ok || (marker != common.TKGServiceLabelMarker && marker != w.distribution) {
			continue
		}
		if name != w.clusterName || uid != w.clusterUID {
			return false
		}
		owned = true
	}
	if raw := pvc.Annotations[common.AnnKeyGuestClusterPvc]; raw != "" {
		var identity map[string]string
		if json.Unmarshal([]byte(raw), &identity) == nil {
			name, uid := identity[common.GuestClusterAnnotKeyClusterName], identity[common.GuestClusterAnnotKeyClusterID]
			if (name != "" && name != w.clusterName) || (uid != "" && uid != w.clusterUID) {
				return false
			}
			owned = owned || (name == w.clusterName && uid == w.clusterUID)
		}
	}
	return owned
}

// readRequest verifies the stored request against the live Supervisor API. Only a confirmed
// item owned by an active sweep authorizes a write on the guest claim.
func (w *guestPolicySyncWatcher) readRequest(ctx context.Context, name string) (*guestPolicySyncRequest, error) {
	pvc, err := w.supervisor.CoreV1().PersistentVolumeClaims(w.namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if pvc.UID == "" || pvc.DeletionTimestamp != nil || pvc.Labels[common.LabelPolicySyncPending] != "true" ||
		!w.ownsSupervisorPVC(pvc) {
		return nil, nil
	}
	hint, hintErr := policysync.ParsePolicySyncHint(pvc.Annotations[common.AnnPolicySyncTarget])
	if hint == nil || hint.SweepUID == "" {
		return nil, nil
	}

	item := &policysync.CnsVolumePolicySyncItem{}
	itemKey := client.ObjectKey{Namespace: pvc.Namespace, Name: policysync.ItemName(hint.SweepUID, string(pvc.UID))}
	if err := w.sweeps.Get(ctx, itemKey, item); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read Supervisor policy sync item: %w", err)
	}
	spec := &item.Spec
	owner := metav1.GetControllerOf(item)
	if item.DeletionTimestamp != nil || spec.SyncName == "" || spec.SyncUID != hint.SweepUID ||
		spec.PVCName != pvc.Name || spec.PVCUID != string(pvc.UID) ||
		spec.GuestCluster != w.clusterName || spec.GuestClusterID != w.clusterUID ||
		owner == nil || owner.UID != k8stypes.UID(spec.SyncUID) ||
		owner.Kind != "CnsVolumePolicySync" || owner.Name != spec.SyncName ||
		owner.APIVersion != cnsoperator.SchemeGroupVersion.String() ||
		(item.Status.State != policysync.VolumeSyncStateAwaitingGuest &&
			item.Status.State != policysync.VolumeSyncStateInProgress) {
		return nil, nil
	}

	sweep := &policysync.CnsVolumePolicySync{}
	if err := w.sweeps.Get(ctx, client.ObjectKey{Name: spec.SyncName}, sweep); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read Supervisor policy sync sweep: %w", err)
	}
	if string(sweep.UID) != spec.SyncUID || sweep.DeletionTimestamp != nil || sweep.Spec.DryRun ||
		sweep.Status.Phase != policysync.SyncPhaseModifying ||
		!meta.IsStatusConditionTrue(sweep.Status.Conditions, policysync.ConditionScanComplete) {
		return nil, nil
	}
	if item.Status.HintWrittenTime == nil || item.Status.HintWrittenTime.IsZero() {
		return nil, errGuestPolicySyncUnconfirmed
	}
	if hintErr == nil &&
		(hint.Sweep != spec.SyncName || hint.TargetVAC != spec.TargetVAC || hint.PreviousVAC != spec.PreviousVAC) {
		hintErr = errors.New("hint does not match the active policy sync item")
	}
	return &guestPolicySyncRequest{pvc: pvc, hint: hint, hintError: hintErr, item: item}, nil
}

func (r *guestPolicySyncRequest) sameRequest(other *guestPolicySyncRequest) bool {
	if other == nil || r.pvc.UID != other.pvc.UID || r.item.UID != other.item.UID {
		return false
	}
	intent, exists := r.pvc.Annotations[common.AnnPolicySyncGuestIntent]
	liveIntent, liveExists := other.pvc.Annotations[common.AnnPolicySyncGuestIntent]
	return exists == liveExists && intent == liveIntent &&
		r.pvc.Annotations[common.AnnPolicySyncTarget] == other.pvc.Annotations[common.AnnPolicySyncTarget]
}
