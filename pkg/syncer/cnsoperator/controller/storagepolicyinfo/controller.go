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

package storagepolicyinfo

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	cnstypes "github.com/vmware/govmomi/cns/types"
	vimtypes "github.com/vmware/govmomi/vim25/types"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	apitypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	restclient "k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apigate"
	apis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	clusterspiv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/clusterstoragepolicyinfo/v1alpha1"
	infraspiv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/infrastoragepolicyinfo/v1alpha1"
	storagepolicyv1alpha2 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagepolicy/v1alpha2"
	spiv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagepolicyinfo/v1alpha1"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/util"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/vsphereinfra"
)

// zonesProvider reports the zones assigned to a namespace, from its namespace-scoped Zone CRs.
// It is a cacheZonesProvider, which reads Zone CRs from the same informer that
// delivers this controller's Zone watch events.
type zonesProvider interface {
	// GetZonesForNamespace returns the names of the zones assigned to ns, i.e. its Zone CRs
	// that are not being deleted.
	GetZonesForNamespace(ctx context.Context, ns string) (map[string]struct{}, error)
	// GetActiveClustersForNamespaceInRequestedZones returns the cluster morefs the namespace
	// is actually active on within the given zones (from the namespace-scoped Zone CR's
	// spec.namespace.clusterMoIDs), as opposed to GetZonesForNamespace, which only reports
	// zone-name assignment. A zone can span multiple clusters, and a namespace may be active
	// on only a subset of them.
	GetActiveClustersForNamespaceInRequestedZones(ctx context.Context, ns string, zones []string) ([]string, error)
}

const (
	workerThreadsEnvVar     = "WORKER_THREADS_STORAGE_POLICY_INFO"
	defaultMaxWorkerThreads = 4
	// storagePolicyQuotaSuffix is the suffix appended to the K8s-compliant storage
	// policy name to form the corresponding StoragePolicyQuota CR name.
	storagePolicyQuotaSuffix = "-storagepolicyquota"
	// spiNameIndexField is the field index key used to look up StoragePolicyInfo
	// objects by name, enabling efficient cross-namespace lookups in mapInfraSPItoSPI.
	spiNameIndexField = ".metadata.name"
	// spiMarkerIndexField is the field index key used to list only marker-policy
	// StoragePolicyInfo objects in mapFVSNamespaceToMarkerSPIs.
	spiMarkerIndexField = "isMarkerPolicy"
	// cacheWarmupDelay is how long the controller waits after starting before it
	// begins reconciling. This gives enough time for the cache to get populated,
	// which the SPI controller depends on.
	cacheWarmupDelay = 5 * time.Minute
)

// zoneGVK identifies the namespace-scoped Zone custom resource
// (topology.tanzu.vmware.com/v1alpha1) that the controller watches so a
// namespace's StoragePolicyInfo topology recomputes when its zone assignments
// change. It is watched as an unstructured object because no typed Go client is
// registered for this CRD.
var zoneGVK = apigate.ZoneGVK

// Add registers the StoragePolicyInfo controller with the Manager (WCP / Workload only).
func Add(mgr manager.Manager, clusterFlavor cnstypes.CnsClusterFlavor,
	configInfo *config.ConfigurationInfo, _ volumes.Manager) error {
	ctx, log := logger.GetNewContextWithLogger()
	if clusterFlavor != cnstypes.CnsClusterFlavorWorkload {
		log.Debug("Not initializing the StoragePolicyInfo Controller: unsupported cluster flavor")
		return nil
	}
	if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.SupportsExposingStoragePolicyAttributes) {
		log.Infof("Not initializing the StoragePolicyInfo Controller: capability %q is not activated",
			common.SupportsExposingStoragePolicyAttributes)
		return nil
	}

	k8sclient, err := k8s.NewClient(ctx)
	if err != nil {
		log.Errorf("creating Kubernetes client failed. Err: %v", err)
		return err
	}

	cfg, err := restclient.InClusterConfig()
	if err != nil {
		log.Errorf("getting in-cluster config failed. Err: %v", err)
		return err
	}
	dynamicClient, err := dynamic.NewForConfig(cfg)
	if err != nil {
		log.Errorf("creating dynamic client failed. Err: %v", err)
		return err
	}

	if err := commonco.ContainerOrchestratorUtility.StartZonesInformer(
		ctx, nil, metav1.NamespaceAll); err != nil {
		return logger.LogNewErrorf(log, "failed to start zone informer for StoragePolicyInfo controller. Err: %v", err)
	}

	eventBroadcaster := record.NewBroadcaster()
	eventBroadcaster.StartRecordingToSink(
		&typedcorev1.EventSinkImpl{
			Interface: k8sclient.CoreV1().Events(""),
		},
	)
	recorder := eventBroadcaster.NewRecorder(mgr.GetScheme(), v1.EventSource{Component: apis.GroupName})

	// Marker-policy topology support (the marker field index, the FVS-namespace
	// watch, and the syncMarkerPolicyTopology branch) is a distinct feature gated
	// by the VsanFileVolumeService capability. Regular policy topology reconciles
	// regardless of this flag.
	IsVsanFileVolumeService := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.VsanFileVolumeService)
	if !IsVsanFileVolumeService {
		log.Infof("StoragePolicyInfo Controller: capability %q is not activated; "+
			"marker-policy topology support is disabled", common.VsanFileVolumeService)
	}

	return add(mgr, newReconciler(mgr, configInfo, recorder,
		k8sclient, dynamicClient, IsVsanFileVolumeService))
}

func newReconciler(mgr manager.Manager, configInfo *config.ConfigurationInfo,
	recorder record.EventRecorder,
	k8sClient kubernetes.Interface, dynamicClient dynamic.Interface,
	IsVsanFileVolumeService bool) *ReconcileStoragePolicyInfo {

	return &ReconcileStoragePolicyInfo{
		client:                  mgr.GetClient(),
		scheme:                  mgr.GetScheme(),
		configInfo:              configInfo,
		recorder:                recorder,
		zonesProvider:           newCacheZonesProvider(mgr.GetCache()),
		k8sClient:               k8sClient,
		dynamicClient:           dynamicClient,
		IsVsanFileVolumeService: IsVsanFileVolumeService,
		backOffDuration:         make(map[apitypes.NamespacedName]time.Duration),
	}
}

// add registers field indexes immediately (required before the manager's
// Kubernetes-object cache starts) and defers actually building/registering the
// storagepolicyinfo controller — predicates, watches, and the periodic resync
// runnable — until cacheWarmupDelay has elapsed. That delay gives
// enough time for the shared cache to get populated.
func add(mgr manager.Manager, r *ReconcileStoragePolicyInfo) error {
	ctx, log := logger.GetNewContextWithLogger()

	// Index StoragePolicyInfo by name so mapInfraSPItoSPI can list only matching
	// objects rather than doing a full cross-namespace list.
	if err := mgr.GetFieldIndexer().IndexField(ctx, &spiv1alpha1.StoragePolicyInfo{},
		spiNameIndexField, func(obj client.Object) []string {
			return []string{obj.GetName()}
		}); err != nil {
		log.Errorf("failed to add field index for StoragePolicyInfo name: %v", err)
		return err
	}

	// Index StoragePolicyInfo by marker-policy membership so mapFVSNamespaceToMarkerSPIs
	// can list only marker SPIs without a full cross-namespace scan. Only registered
	// when marker-policy support is enabled; the index and the FVS-namespace watch
	// below are wired together since the watch's map func lists by this index.
	if r.IsVsanFileVolumeService {
		if err := mgr.GetFieldIndexer().IndexField(ctx, &spiv1alpha1.StoragePolicyInfo{},
			spiMarkerIndexField, func(obj client.Object) []string {
				if common.IsvSANFileServiceMarkerPolicyName(obj.GetName()) {
					return []string{"true"}
				}
				return nil
			}); err != nil {
			log.Errorf("failed to add field index for marker StoragePolicyInfo: %v", err)
			return err
		}
	}

	// manager.Add can be called after the manager has already started, in which
	// case the Runnable is started immediately instead of waiting for Start(); this
	// lets us run the delay as a one-time runnable rather than blocking add() itself.
	if err := mgr.Add(manager.RunnableFunc(func(runnableCtx context.Context) error {
		timer := time.NewTimer(cacheWarmupDelay)
		defer timer.Stop()
		select {
		case <-runnableCtx.Done():
			return nil
		case <-timer.C:
		}
		log.Infof("StoragePolicyInfo controller: cache warmup delay of %s elapsed; "+
			"registering controller", cacheWarmupDelay)
		return registerController(mgr, r)
	})); err != nil {
		log.Errorf("failed to add delayed storagepolicyinfo controller registration runnable. Err: %v", err)
		return err
	}
	return nil
}

// registerController builds and registers the storagepolicyinfo controller
// (predicates, watches, and the periodic resync runnable) with mgr. Split out
// from add so it can be run immediately or deferred behind cacheWarmupDelay.
func registerController(mgr manager.Manager, r *ReconcileStoragePolicyInfo) error {
	ctx, log := logger.GetNewContextWithLogger()
	maxWorkerThreads := util.GetMaxWorkerThreads(ctx, workerThreadsEnvVar, defaultMaxWorkerThreads)

	// Reconcile only on SPQ CREATE (policy assigned -> create the SPI). DELETE is
	// ignored: the SPI's owner reference to the SPQ makes GC delete it when the quota
	// is deleted. Quota spec/status updates don't affect SPI topology.
	spqPredicates := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return e.Object != nil
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			return false
		},
		DeleteFunc: func(_ event.DeleteEvent) bool {
			return false
		},
	}

	// Only re-reconcile when InfraStoragePolicyInfo status actually changes.
	// Generation-based predicates don't work for status-only updates, so we
	// gate updates on a content comparison. The periodic zoneCapacity /
	// capacityObservedTime refresh is excluded from it: capacity is infra-only
	// and never copied into StoragePolicyInfo, so it must not fan out into a
	// reconcile of every namespace's StoragePolicyInfo each time it is refreshed.
	infraSPIPredicates := predicate.Funcs{
		CreateFunc: func(_ event.CreateEvent) bool {
			return false
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			return infraSPIUpdateRelevant(e.ObjectOld, e.ObjectNew)
		},
		DeleteFunc: func(_ event.DeleteEvent) bool {
			return false
		},
	}

	// Channel for periodic resync; a ticker-driven goroutine lists SPQs and
	// enqueues SPI requests, including assigned policies with no SPI yet.
	// source.Channel drains this into controller-runtime's internal work queue,
	// so a small buffer is sufficient to avoid blocking between sends and reads.
	// If the buffer does fill up (e.g. reconciles are slow), the sender skips the
	// remaining CRs for that tick instead of blocking; see StartPeriodicResync.
	resyncCh := make(chan event.GenericEvent, 256)

	// Trigger re-reconcile of marker-policy SPIs when an FVS instance namespace is
	// created/deleted or its vpc_network_config annotation / fvs_instance_namespace
	// label changes.
	nsFVSPredicate := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			if e.Object == nil {
				return false
			}
			return e.Object.GetLabels()[util.NamespaceLabelFVSInstance] == "true"
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return false
			}
			oldAnnotation := e.ObjectOld.GetAnnotations()[util.AnnotationVPCNetworkConfig]
			newAnnotation := e.ObjectNew.GetAnnotations()[util.AnnotationVPCNetworkConfig]
			oldLabel := e.ObjectOld.GetLabels()[util.NamespaceLabelFVSInstance]
			newLabel := e.ObjectNew.GetLabels()[util.NamespaceLabelFVSInstance]
			return oldAnnotation != newAnnotation || oldLabel != newLabel
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			if e.Object == nil {
				return false
			}
			return e.Object.GetLabels()[util.NamespaceLabelFVSInstance] == "true"
		},
	}

	zoneObj := &unstructured.Unstructured{}
	zoneObj.SetGroupVersionKind(zoneGVK)

	ctrlBuilder := ctrl.NewControllerManagedBy(mgr).Named("storagepolicyinfo-controller").
		For(&spiv1alpha1.StoragePolicyInfo{},
			builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(
			&storagepolicyv1alpha2.StoragePolicyQuota{},
			handler.EnqueueRequestsFromMapFunc(r.mapSPQtoSPI),
			builder.WithPredicates(spqPredicates),
		).
		Watches(
			&infraspiv1alpha1.InfraStoragePolicyInfo{},
			handler.EnqueueRequestsFromMapFunc(r.mapInfraSPItoSPI),
			builder.WithPredicates(infraSPIPredicates),
		).
		Watches(
			&clusterspiv1alpha1.ClusterStoragePolicyInfo{},
			handler.EnqueueRequestsFromMapFunc(r.mapClusterSPItoSPIs),
			builder.WithPredicates(clusterSPIPredicates()),
		).
		Watches(
			zoneObj,
			handler.EnqueueRequestsFromMapFunc(r.mapZoneToSPIs),
			builder.WithPredicates(zonePredicates()),
		).
		WatchesRawSource(source.Channel(resyncCh, &handler.EnqueueRequestForObject{}))

	// The FVS-namespace watch re-triggers marker-policy SPIs on namespace changes.
	// Only wired when marker-policy support is enabled, matching the marker index
	// above (mapFVSNamespaceToMarkerSPIs lists by that index).
	if r.IsVsanFileVolumeService {
		ctrlBuilder = ctrlBuilder.Watches(
			&v1.Namespace{},
			handler.EnqueueRequestsFromMapFunc(r.mapFVSNamespaceToMarkerSPIs),
			builder.WithPredicates(nsFVSPredicate),
		)
	}

	err := ctrlBuilder.
		WithOptions(controller.Options{MaxConcurrentReconciles: maxWorkerThreads}).
		Complete(r)
	if err != nil {
		log.Errorf("failed to build storagepolicyinfo controller. Err: %v", err)
		return err
	}

	interval := getSlowSyncInterval(ctx)
	if err := mgr.Add(manager.RunnableFunc(func(mgrCtx context.Context) error {
		StartPeriodicResync(mgrCtx, r.client, resyncCh, interval, r)
		<-mgrCtx.Done()
		return nil
	})); err != nil {
		log.Errorf("failed to register periodic resync runnable. Err: %v", err)
		return err
	}
	return nil
}

// mapSPQtoSPI maps a StoragePolicyQuota object to the reconcile request for
// the corresponding StoragePolicyInfo in the same namespace.
// The StoragePolicyInfo name is derived by stripping the "-storagepolicyquota"
// suffix from the StoragePolicyQuota name.
func (r *ReconcileStoragePolicyInfo) mapSPQtoSPI(ctx context.Context,
	obj client.Object) []reconcile.Request {
	if obj == nil {
		return nil
	}
	spiName := strings.TrimSuffix(obj.GetName(), storagePolicyQuotaSuffix)
	// If the name was unchanged, this object does not follow the expected
	// "<policy>-storagepolicyquota" naming convention; skip it so we don't
	// accidentally reconcile an unrelated StoragePolicyInfo.
	if spiName == obj.GetName() {
		return nil
	}
	return []reconcile.Request{{NamespacedName: apitypes.NamespacedName{
		Namespace: obj.GetNamespace(),
		Name:      spiName,
	}}}
}

// mapInfraSPItoSPI maps an InfraStoragePolicyInfo event to reconcile requests
// for all namespace-scoped StoragePolicyInfo CRs that share the same name.
// This keeps namespace-scoped topology in sync whenever the cluster-scoped
// InfraStoragePolicyInfo status changes (e.g., zones added or removed).
func (r *ReconcileStoragePolicyInfo) mapInfraSPItoSPI(ctx context.Context,
	obj client.Object) []reconcile.Request {
	return r.mapPolicyObjectToSPIs(ctx, obj, "InfraStoragePolicyInfo")
}

// clusterSPIPredicates admits only the ClusterSPI events that must trigger SPI
// cleanup. A ClusterSPI status transition to StoragePolicyDeleted or its deletion is an
// authoritative signal for each namespace-scoped SPI controller reconcile to
// delete its SPI.
func clusterSPIPredicates() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(_ event.CreateEvent) bool {
			return false
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldClusterSPI, oldOK := e.ObjectOld.(*clusterspiv1alpha1.ClusterStoragePolicyInfo)
			newClusterSPI, newOK := e.ObjectNew.(*clusterspiv1alpha1.ClusterStoragePolicyInfo)
			return oldOK && newOK && !oldClusterSPI.Status.StoragePolicyDeleted &&
				newClusterSPI.Status.StoragePolicyDeleted
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			return e.Object != nil
		},
	}
}

// mapClusterSPItoSPIs maps a deleted-policy ClusterStoragePolicyInfo status update
// to every existing namespace-scoped StoragePolicyInfo with the same name.
func (r *ReconcileStoragePolicyInfo) mapClusterSPItoSPIs(ctx context.Context,
	obj client.Object) []reconcile.Request {
	return r.mapPolicyObjectToSPIs(ctx, obj, "ClusterStoragePolicyInfo")
}

func (r *ReconcileStoragePolicyInfo) mapPolicyObjectToSPIs(ctx context.Context,
	obj client.Object, sourceKind string) []reconcile.Request {
	if obj == nil {
		return nil
	}
	log := logger.GetLogger(ctx)

	// Use the name field index to list only StoragePolicyInfo objects whose name
	// matches the InfraStoragePolicyInfo, avoiding a full cross-namespace scan.
	spiList := &spiv1alpha1.StoragePolicyInfoList{}
	if err := r.client.List(ctx, spiList,
		client.MatchingFields{spiNameIndexField: obj.GetName()}); err != nil {
		log.Errorf("Failed to list StoragePolicyInfo for %s %q: %v",
			sourceKind, obj.GetName(), err)
		return nil
	}

	reqs := make([]reconcile.Request, 0, len(spiList.Items))
	for i := range spiList.Items {
		reqs = append(reqs, reconcile.Request{
			NamespacedName: apitypes.NamespacedName{
				Namespace: spiList.Items[i].Namespace,
				Name:      spiList.Items[i].Name,
			},
		})
	}
	return reqs
}

// mapFVSNamespaceToMarkerSPIs maps an FVS instance namespace event to reconcile
// requests for all marker-policy StoragePolicyInfo CRs across all namespaces.
// Marker policy topology depends on FVS instance namespace membership and VPC path,
// so any relevant namespace change must re-trigger all marker SPI reconciliations.
// If the list call below fails, the event is dropped, but the periodic slow-sync
// reconcile independently re-syncs marker-policy topology.
func (r *ReconcileStoragePolicyInfo) mapFVSNamespaceToMarkerSPIs(ctx context.Context,
	_ client.Object) []reconcile.Request {
	log := logger.GetLogger(ctx)

	spiList := &spiv1alpha1.StoragePolicyInfoList{}
	if err := r.client.List(ctx, spiList,
		client.MatchingFields{spiMarkerIndexField: "true"}); err != nil {
		log.Errorf("mapFVSNamespaceToMarkerSPIs: failed to list marker StoragePolicyInfo: %v", err)
		return nil
	}

	if len(spiList.Items) == 0 {
		return nil
	}
	reqs := make([]reconcile.Request, len(spiList.Items))
	for i := range spiList.Items {
		reqs[i] = reconcile.Request{
			NamespacedName: apitypes.NamespacedName{
				Namespace: spiList.Items[i].Namespace,
				Name:      spiList.Items[i].Name,
			},
		}
	}
	return reqs
}

// zonePredicates admits only the Zone events that can change a namespace's accessible
// zone set:
//   - Create: a zone was assigned to the namespace.
//   - Update that sets or clears deletionTimestamp: the zone is being unassigned.
//   - Update that changes spec.namespace.clusterMoIDs: the namespace's active clusters in the
//     zone changed. WCP can create a Zone CR before filling in spec.namespace.clusterMoIDs (seen
//     when a namespace is created with storage policies in the same request); the reconcile
//     triggered by the create then finds no active cluster in the zone and excludes it, so this
//     update is the only event that brings the zone back before the periodic resync.
//
// Delete is disabled — Zone deletion is finalizer-gated, so the deletionTimestamp update
// already triggers the re-reconcile; the later terminal Delete would just repeat it.
func zonePredicates() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return e.Object != nil
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return false
			}
			if (e.ObjectOld.GetDeletionTimestamp() == nil) != (e.ObjectNew.GetDeletionTimestamp() == nil) {
				return true
			}
			return !slices.Equal(zoneNamespaceClusterMoIDs(e.ObjectOld), zoneNamespaceClusterMoIDs(e.ObjectNew))
		},
		DeleteFunc: func(_ event.DeleteEvent) bool {
			return false
		},
	}
}

// zoneNamespaceClusterMoIDs returns spec.namespace.clusterMoIDs of a Zone CR, or nil if the
// object is not unstructured or the field is unset or malformed.
func zoneNamespaceClusterMoIDs(obj client.Object) []string {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil
	}
	clusters, _, err := unstructured.NestedStringSlice(u.Object, "spec", "namespace", "clusterMoIDs")
	if err != nil {
		return nil
	}
	return clusters
}

// mapZoneToSPIs maps a Zone CR event to reconcile requests for every
// StoragePolicyInfo in the Zone's namespace, so their namespace-filtered
// accessible zones are recomputed when the namespace's zone assignments change.
// The Zone is namespace-scoped, so a plain InNamespace list suffices and no
// field index is required. If the list fails the event is dropped, but the
// periodic slow-sync reconcile independently re-syncs topology.
func (r *ReconcileStoragePolicyInfo) mapZoneToSPIs(ctx context.Context,
	obj client.Object) []reconcile.Request {
	if obj == nil || obj.GetNamespace() == "" {
		return nil
	}
	log := logger.GetLogger(ctx)
	namespace := obj.GetNamespace()

	spiList := &spiv1alpha1.StoragePolicyInfoList{}
	if err := r.client.List(ctx, spiList, client.InNamespace(namespace)); err != nil {
		log.Errorf("mapZoneToSPIs: failed to list StoragePolicyInfo in namespace %q: %v",
			namespace, err)
		return nil
	}

	reqs := make([]reconcile.Request, 0, len(spiList.Items))
	for i := range spiList.Items {
		reqs = append(reqs, reconcile.Request{
			NamespacedName: apitypes.NamespacedName{
				Namespace: spiList.Items[i].Namespace,
				Name:      spiList.Items[i].Name,
			},
		})
	}
	log.Infof("Zone change in namespace %q enqueued %d StoragePolicyInfo reconcile request(s)",
		namespace, len(reqs))
	return reqs
}

var _ reconcile.Reconciler = &ReconcileStoragePolicyInfo{}

// ReconcileStoragePolicyInfo reconciles StoragePolicyInfo objects.
type ReconcileStoragePolicyInfo struct {
	client        client.Client
	scheme        *runtime.Scheme
	configInfo    *config.ConfigurationInfo
	recorder      record.EventRecorder
	zonesProvider zonesProvider
	k8sClient     kubernetes.Interface
	dynamicClient dynamic.Interface
	// IsVsanFileVolumeService mirrors the VsanFileVolumeService capability read at
	// controller start. When false, marker-policy topology support (the marker
	// field index, the FVS-namespace watch, and the syncMarkerPolicyTopology
	// branch) is disabled and only regular policy topology is reconciled.
	IsVsanFileVolumeService bool
	// backOffDuration tracks per-instance requeue delays, incremented
	// exponentially on failure and reset to 1s on success. A value greater than
	// one second means the instance is currently backed off after a failure;
	// slow-sync skips such instances, since they are already scheduled to
	// reconcile via RequeueAfter.
	backOffDuration         map[apitypes.NamespacedName]time.Duration
	backOffDurationMapMutex sync.Mutex
}

// Reconcile creates or updates the StoragePolicyInfo for the given namespace
// and storage policy, deriving topology from the corresponding
// InfraStoragePolicyInfo.
func (r *ReconcileStoragePolicyInfo) Reconcile(ctx context.Context,
	request reconcile.Request) (reconcile.Result, error) {
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx).With("name", request.NamespacedName)

	log.Infof("Reconciling StoragePolicyInfo")

	// Initialize backOffDuration for the instance, if required.
	r.backOffDurationMapMutex.Lock()
	var timeout time.Duration
	if _, exists := r.backOffDuration[request.NamespacedName]; !exists {
		r.backOffDuration[request.NamespacedName] = time.Second
	}
	timeout = r.backOffDuration[request.NamespacedName]
	r.backOffDurationMapMutex.Unlock()

	// The SPQ's presence signals the policy is still assigned; it's also the SPI's
	// owner. If it's gone, the policy was unassigned — don't create the SPI, and let
	// GC delete any existing one via the owner reference.
	spq, spqExists, err := r.getSPQForSPI(ctx, request.Namespace, request.Name)
	if err != nil {
		log.Errorf("Failed to get StoragePolicyQuota for %q: %v", request.NamespacedName, err)
		return r.completeReconciliationWithError(ctx, request.NamespacedName, timeout, err)
	}
	if !spqExists {
		log.Infof("StoragePolicyQuota for %q no longer exists; policy unassigned from namespace, "+
			"leaving any existing StoragePolicyInfo to garbage collection", request.NamespacedName)
		return r.completeReconciliationWithSuccess(ctx, request.NamespacedName)
	}

	// Validate whether the clusterSPI for the given SC name points to the valid K8sCompliantName.
	// If policy is deleted from the VC or if the given SC is from an upgraded alias, then skip creation
	// of SPI in that namespace.
	skip, policyDeleted, err := r.checkClusterSPIPolicyIdentity(ctx, request.Name)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// The ClusterSPI was not found, so delete any existing SPI to ensure it does not
			// outlive its ClusterSPI. The request is then requeued with backoff. Two cases apply:
			//  1. The ClusterSPI has not been created yet: the reconcile succeeds once it appears.
			//  2. The ClusterSPI was deleted but the SPQ still exists: the SC/VAC was deleted from
			//     the cluster and the user must delete the SPQ manually. Until then, it is safe to
			//     keep retrying the SPI reconcile.
			if deleteErr := r.deleteStoragePolicyInfo(ctx, request.NamespacedName); deleteErr != nil {
				return r.completeReconciliationWithError(ctx, request.NamespacedName, timeout, deleteErr)
			}
		}
		return r.completeReconciliationWithError(ctx, request.NamespacedName, timeout, err)
	}
	if policyDeleted {
		if err := r.deleteStoragePolicyInfo(ctx, request.NamespacedName); err != nil {
			return r.completeReconciliationWithError(ctx, request.NamespacedName, timeout, err)
		}
		return r.completeReconciliationWithSuccess(ctx, request.NamespacedName)
	}
	if skip {
		return r.completeReconciliationWithSuccess(ctx, request.NamespacedName)
	}

	// Fetch the cluster-scoped InfraStoragePolicyInfo; it is the source of topology
	// data synced into the namespace-scoped StoragePolicyInfo status.
	infraSPI := &infraspiv1alpha1.InfraStoragePolicyInfo{}
	if err := r.client.Get(ctx,
		apitypes.NamespacedName{Name: request.Name}, infraSPI); err != nil {
		if apierrors.IsNotFound(err) {
			log.Infof("InfraStoragePolicyInfo %q not yet available; will retry",
				request.Name)
		} else {
			log.Errorf("Failed to get InfraStoragePolicyInfo %q: %v", request.Name, err)
		}
		return r.completeReconciliationWithError(ctx, request.NamespacedName, timeout, err)
	}

	// Fetch or create the StoragePolicyInfo instance, stamping the StoragePolicyQuota
	// owner reference at creation time so the SPI is garbage-collected automatically
	// when the quota is deleted (policy unassigned from the namespace).
	instance, wasCreated, err := r.ensureSPIExists(ctx, request.Namespace, request.Name, spq)
	if err != nil {
		return r.completeReconciliationWithError(ctx, request.NamespacedName, timeout, err)
	}
	if wasCreated {
		log.Infof("StoragePolicyInfo %q was just created; creation event will trigger next reconcile",
			request.NamespacedName)
		return r.completeReconciliationWithSuccess(ctx, request.NamespacedName)
	}

	if instance.DeletionTimestamp != nil {
		log.Infof("StoragePolicyInfo %q is being deleted, skipping reconciliation",
			request.NamespacedName)
		return r.completeReconciliationWithSuccess(ctx, request.NamespacedName)
	}

	// Ensure SPI holds an owner reference to its StoragePolicyQuota. This is a
	// no-op for newly created SPIs (owner ref set at creation) but handles SPIs
	// that had the ref removed.
	if err := r.ensureSPQOwnerReference(ctx, instance, spq); err != nil {
		log.Errorf("Failed to set owner reference on StoragePolicyInfo %q: %v",
			request.NamespacedName, err)
		return r.completeReconciliationWithError(ctx, request.NamespacedName, timeout, err)
	}

	// Snapshot the status so setters below can skip the write if unchanged.
	origStatus := instance.Status.DeepCopy()

	// Populate Topology from InfraStoragePolicyInfo.
	// activeClustersByZone contains the active-cluster set namespaceFilteredZones already
	// resolved per zone.
	activeClustersByZone, err := r.syncTopologyFromInfraSPI(ctx, instance, infraSPI)
	if err != nil {
		log.Errorf("Failed to sync topology for StoragePolicyInfo %q: %v",
			request.NamespacedName, err)
		if setErr := r.setSPIError(ctx, instance, origStatus,
			fmt.Sprintf("Failed to sync topology: %v", err)); setErr != nil {
			log.Errorf("Failed to update StoragePolicyInfo %q status: %v",
				request.NamespacedName, setErr)
		}
		return r.completeReconciliationWithError(ctx, request.NamespacedName, timeout, err)
	}

	// Populate VolumeCapabilities from InfraStoragePolicyInfo.
	if err := r.syncVolumeCapabilitiesFromInfraSPI(ctx, instance, infraSPI, activeClustersByZone); err != nil {
		log.Errorf("Failed to sync volume capabilities for StoragePolicyInfo %q: %v",
			request.NamespacedName, err)
		if setErr := r.setSPIError(ctx, instance, origStatus,
			fmt.Sprintf("Failed to sync volume capabilities: %v", err)); setErr != nil {
			log.Errorf("Failed to update StoragePolicyInfo %q status: %v",
				request.NamespacedName, setErr)
		}
		return r.completeReconciliationWithError(ctx, request.NamespacedName, timeout, err)
	}

	if setErr := r.setSPISuccess(ctx, instance, origStatus, "Successfully synced topology"); setErr != nil {
		log.Errorf("Failed to update StoragePolicyInfo %q status: %v",
			request.NamespacedName, setErr)
		return r.completeReconciliationWithError(ctx, request.NamespacedName, timeout, setErr)
	}

	log.Infof("Successfully reconciled StoragePolicyInfo %q", request.NamespacedName)
	return r.completeReconciliationWithSuccess(ctx, request.NamespacedName)
}

// checkClusterSPIPolicyIdentity returns skip=true for deleted policies and upgraded
// aliases.
func (r *ReconcileStoragePolicyInfo) checkClusterSPIPolicyIdentity(
	ctx context.Context, name string) (skip bool, policyDeleted bool, err error) {
	log := logger.GetLogger(ctx)
	clusterSPI := &clusterspiv1alpha1.ClusterStoragePolicyInfo{}
	if err := r.client.Get(ctx, apitypes.NamespacedName{Name: name}, clusterSPI); err != nil {
		if apierrors.IsNotFound(err) {
			log.Infof("ClusterStoragePolicyInfo %q not found", name)
		} else {
			log.Errorf("Failed to get ClusterStoragePolicyInfo %q: %v", name, err)
		}
		return false, false, err
	}
	if clusterSPI.Status.StoragePolicyDeleted {
		log.Infof("Storage policy for ClusterStoragePolicyInfo %q is deleted; skipping StoragePolicyInfo creation", name)
		return true, true, nil
	}
	resolvedName := clusterSPI.Status.VolumeClassName
	if resolvedName == "" {
		err := fmt.Errorf("ClusterStoragePolicyInfo %q policy identity is not resolved yet; "+
			"this is retried automatically", name)
		log.Info(err.Error())
		return false, false, err
	}
	if resolvedName != clusterSPI.Name {
		log.Infof("ClusterStoragePolicyInfo %q resolves to authoritative K8s compliant name %q; "+
			"skipping StoragePolicyInfo creation for upgraded alias", clusterSPI.Name, resolvedName)
		return true, false, nil
	}
	return false, false, nil
}

// deleteStoragePolicyInfo removes the specific namespace-scoped SPI being
// reconciled. It is idempotent because ClusterSPI events and periodic SPQ resync
// may enqueue the same request more than once.
func (r *ReconcileStoragePolicyInfo) deleteStoragePolicyInfo(
	ctx context.Context, key apitypes.NamespacedName) error {
	spi := &spiv1alpha1.StoragePolicyInfo{
		ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace},
	}
	if err := r.client.Delete(ctx, spi); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		logger.GetLogger(ctx).Errorf("Failed to delete StoragePolicyInfo %q for unavailable storage policy: %v",
			key, err)
		return err
	}
	logger.GetLogger(ctx).Infof("Deleted StoragePolicyInfo %q for unavailable storage policy", key)
	return nil
}

// ensureSPIExists returns the existing StoragePolicyInfo for the given
// namespace/name. If absent, it creates the CR with an owner reference to the
// StoragePolicyQuota spq and returns wasCreated=true.
func (r *ReconcileStoragePolicyInfo) ensureSPIExists(ctx context.Context,
	namespace, name string,
	spq *storagepolicyv1alpha2.StoragePolicyQuota) (*spiv1alpha1.StoragePolicyInfo, bool, error) {
	log := logger.GetLogger(ctx)

	instance := &spiv1alpha1.StoragePolicyInfo{}
	err := r.client.Get(ctx,
		apitypes.NamespacedName{Namespace: namespace, Name: name}, instance)
	if err == nil {
		return instance, false, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, false, err
	}

	ownerRef, err := generateOwnerReference(r.scheme, spq)
	if err != nil {
		return nil, false, fmt.Errorf("failed to generate owner reference for StoragePolicyQuota %q: %w",
			spq.Name, err)
	}
	clusterSPIRef, err := buildClusterSPIRef(r.scheme, name)
	if err != nil {
		return nil, false, fmt.Errorf("failed to build ClusterStoragePolicyInfoRef for %q: %w", name, err)
	}

	// Create the StoragePolicyInfo CR with the owner reference and spec ref already set.
	instance = &spiv1alpha1.StoragePolicyInfo{
		TypeMeta: metav1.TypeMeta{
			APIVersion: apis.SchemeGroupVersion.String(),
			Kind:       "StoragePolicyInfo",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       namespace,
			OwnerReferences: []metav1.OwnerReference{ownerRef},
		},
		Spec: spiv1alpha1.StoragePolicyInfoSpec{
			ClusterStoragePolicyInfoRef: clusterSPIRef,
		},
	}
	if err := r.client.Create(ctx, instance); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			log.Errorf("Failed to create StoragePolicyInfo %s/%s: %v", namespace, name, err)
			return nil, false, err
		}
		// Race condition: another reconcile beat us; fetch the existing object.
		if err := r.client.Get(ctx,
			apitypes.NamespacedName{Namespace: namespace, Name: name}, instance); err != nil {
			return nil, false, err
		}
		// The object already existed, so treat it as not newly created.
		return instance, false, nil
	}
	log.Infof("Created StoragePolicyInfo %s/%s with owner reference to StoragePolicyQuota %q",
		namespace, name, spq.Name)
	return instance, true, nil
}

// getSPQForSPI fetches the StoragePolicyQuota for the given StoragePolicyInfo
// namespace/name ("<name>-storagepolicyquota" in the same namespace). Returns
// (spq, true, nil) if present, (nil, false, nil) if absent, (nil, false, err) otherwise.
func (r *ReconcileStoragePolicyInfo) getSPQForSPI(ctx context.Context,
	namespace, name string) (*storagepolicyv1alpha2.StoragePolicyQuota, bool, error) {
	spq := &storagepolicyv1alpha2.StoragePolicyQuota{}
	err := r.client.Get(ctx,
		apitypes.NamespacedName{Namespace: namespace, Name: name + storagePolicyQuotaSuffix}, spq)
	if err == nil {
		return spq, true, nil
	}
	if apierrors.IsNotFound(err) {
		return nil, false, nil
	}
	return nil, false, err
}

// ensureSPQOwnerReference sets an owner reference to the StoragePolicyQuota and
// backfills spec.clusterStoragePolicyInfoRef if missing, so GC deletes the SPI when
// the quota is deleted.
func (r *ReconcileStoragePolicyInfo) ensureSPQOwnerReference(ctx context.Context,
	instance *spiv1alpha1.StoragePolicyInfo,
	spq *storagepolicyv1alpha2.StoragePolicyQuota) error {
	log := logger.GetLogger(ctx)

	ownerRef, err := generateOwnerReference(r.scheme, spq)
	if err != nil {
		return fmt.Errorf("failed to generate owner reference for StoragePolicyQuota %q: %w",
			spq.Name, err)
	}
	clusterSPIRef, err := buildClusterSPIRef(r.scheme, instance.Name)
	if err != nil {
		return fmt.Errorf("failed to build ClusterStoragePolicyInfoRef for %q: %w", instance.Name, err)
	}

	updatedRefs := mergeOwnerReference(instance.OwnerReferences, ownerRef)
	ownerRefsChanged := !equality.Semantic.DeepEqual(instance.OwnerReferences, updatedRefs)
	specRefChanged := instance.Spec.ClusterStoragePolicyInfoRef != clusterSPIRef
	if !ownerRefsChanged && !specRefChanged {
		return nil
	}

	base := instance.DeepCopy()
	instance.OwnerReferences = updatedRefs
	instance.Spec.ClusterStoragePolicyInfoRef = clusterSPIRef
	if err := r.client.Patch(ctx, instance, client.MergeFrom(base)); err != nil {
		log.Errorf("Failed to patch StoragePolicyInfo %s/%s owner references/spec: %v",
			instance.Namespace, instance.Name, err)
		return err
	}
	log.Infof("Set owner reference and spec ref on StoragePolicyInfo %s/%s → StoragePolicyQuota %q",
		instance.Namespace, instance.Name, spq.Name)
	return nil
}

// syncTopologyFromInfraSPI copies topology information from the cluster-scoped
// InfraStoragePolicyInfo into the namespace-scoped StoragePolicyInfo status,
// filtering accessible zones down to only those assigned to the namespace. It returns the
// active-cluster set namespaceFilteredZones resolved per zone along the way, so
// syncVolumeCapabilitiesFromInfraSPI can reuse it instead of re-resolving it; this is nil for
// marker policies (whose zone set is derived from FVS instance namespaces that share the
// consumer namespace's VPC path, bypassing the standard namespace filter) and for policies
// with no topology.
func (r *ReconcileStoragePolicyInfo) syncTopologyFromInfraSPI(ctx context.Context,
	instance *spiv1alpha1.StoragePolicyInfo,
	infraSPI *infraspiv1alpha1.InfraStoragePolicyInfo) (map[string]map[string]bool, error) {
	log := logger.GetLogger(ctx)

	// Marker policies derive namespace-level zones from VPC/FVS instance namespace
	// topology rather than from InfraSPI zones filtered by namespace Zone CRs. This
	// path is only taken when marker-policy support is enabled; otherwise a marker
	// policy falls through to the regular namespace-filtered topology path.
	if r.IsVsanFileVolumeService && common.IsvSANFileServiceMarkerPolicyName(instance.Name) {
		return nil, r.syncMarkerPolicyTopology(ctx, instance, infraSPI)
	}

	if infraSPI.Status.Topology == nil {
		log.Debugf("InfraStoragePolicyInfo %q has no topology; clearing StoragePolicyInfo topology",
			infraSPI.Name)
		instance.Status.Topology = nil
		return nil, nil
	}

	accessibleZones, activeClustersByZone, err := r.namespaceFilteredZones(ctx, instance.Namespace,
		infraSPI.Status.Topology.AccessibleZones)
	if err != nil {
		return nil, err
	}

	instance.Status.Topology = &spiv1alpha1.Topology{
		TopologyType:    infraSPI.Status.Topology.TopologyType,
		AccessibleZones: accessibleZones,
	}
	log.Debugf("Synced topology for StoragePolicyInfo %s/%s: type=%q zones=%v",
		instance.Namespace, instance.Name,
		instance.Status.Topology.TopologyType,
		instance.Status.Topology.AccessibleZones)
	return activeClustersByZone, nil
}

// syncVolumeCapabilitiesFromInfraSPI populates the namespace-scoped
// StoragePolicyInfo volume capabilities from the cluster-scoped
// InfraStoragePolicyInfo, with no additional vCenter calls.
// SupportsVolumeModeFilesystem is always true, independent of InfraSPI.
// SupportsVolumeModeBlock and SupportsHostLocal are copied as-is from InfraSPI, since neither
// varies by namespace. If InfraSPI has not determined its volume capabilities yet, an error is
// returned rather than reporting them as unsupported.
// ZonesSupportingLinkedClone and ZonesSupportingHighPerformanceLinkedClone are recomputed for just
// the zones accessible to this namespace, except for the marker policy, which is file-only and
// forces SupportsVolumeModeBlock and SupportsHostLocal false and reports no linked clone zones.
func (r *ReconcileStoragePolicyInfo) syncVolumeCapabilitiesFromInfraSPI(ctx context.Context,
	instance *spiv1alpha1.StoragePolicyInfo, infraSPI *infraspiv1alpha1.InfraStoragePolicyInfo,
	activeClustersByZone map[string]map[string]bool) error {
	// The marker policy is file-only: Block volume mode, HostLocal, LinkedClone and
	// HighPerformanceLinkedClone never apply to it, regardless of what InfraSPI reports.
	if r.IsVsanFileVolumeService && common.IsvSANFileServiceMarkerPolicyName(instance.Name) {
		instance.Status.VolumeCapabilities = &spiv1alpha1.VolumeCapabilities{
			SupportsVolumeModeFilesystem:              true,
			SupportsVolumeModeBlock:                   false,
			SupportsHostLocal:                         false,
			ZonesSupportingLinkedClone:                []string{},
			ZonesSupportingHighPerformanceLinkedClone: []string{},
		}
		return nil
	}

	infraCaps := infraSPI.Status.VolumeCapabilities
	if infraCaps == nil {
		return fmt.Errorf("InfraStoragePolicyInfo %q has not determined its volume capabilities yet",
			infraSPI.Name)
	}

	lcZones, hplcZones, err := linkedCloneZonesForNamespace(ctx, r.zonesProvider, activeClustersByZone,
		instance, infraSPI)
	if err != nil {
		return err
	}

	instance.Status.VolumeCapabilities = &spiv1alpha1.VolumeCapabilities{
		SupportsVolumeModeFilesystem:              true,
		SupportsVolumeModeBlock:                   infraCaps.SupportsVolumeModeBlock,
		SupportsHostLocal:                         infraCaps.SupportsHostLocal,
		ZonesSupportingLinkedClone:                append([]string{}, lcZones...),
		ZonesSupportingHighPerformanceLinkedClone: append([]string{}, hplcZones...),
	}
	return nil
}

// linkedCloneZonesForNamespace determines ZonesSupportingLinkedClone and
// ZonesSupportingHighPerformanceLinkedClone for this namespace's StoragePolicyInfo, recomputed over
// just the namespace's accessible zones (already namespace-filtered by
// syncTopologyFromInfraSPI) via computeLinkedCloneZonesForNamespace/computeHPLCZonesForNamespace.
//
// instance.Status.Topology is nil only when InfraStoragePolicyInfo itself has no
// Topology, which happens exclusively when the cluster-scoped reconcile failed to resolve the
// policy's StorageClass or StorageTopologyType (see populateTopologyCapabilities) — never as a
// legitimate "non-zonal" state, since a genuinely non-zonal policy still gets a non-nil
// Topology with TopologyType omitted. That's an upstream failure, not an absence of
// applicable zones, so it's surfaced as an error here rather than silently falling back to
// InfraSPI's zonal capabilities (which were computed from that same failed reconcile and can't
// be trusted either).
func linkedCloneZonesForNamespace(ctx context.Context, zp zonesProvider,
	activeClustersByZone map[string]map[string]bool, instance *spiv1alpha1.StoragePolicyInfo,
	infraSPI *infraspiv1alpha1.InfraStoragePolicyInfo) (lcZones []string, hplcZones []string, err error) {
	if instance.Status.Topology == nil {
		return nil, nil, fmt.Errorf(
			"cannot determine LinkedClone capabilities for namespace %q: InfraStoragePolicyInfo %q "+
				"has not resolved its topology yet", instance.Namespace, infraSPI.Name)
	}

	nsZones := instance.Status.Topology.AccessibleZones

	if activeClustersByZone == nil {
		activeClustersByZone = activeClusterSetsForZones(ctx, zp, instance.Namespace, nsZones)
	}

	// Host-local policies keep the any-host rule: a host-local linked clone is pinned to the source
	// volume's host, so only that host's version matters (see checkLinkedClone in the
	// clusterstoragepolicyinfo controller, which applies the same rule to InfraSPI).
	infraCaps := infraSPI.Status.VolumeCapabilities
	requireAllHosts := infraCaps == nil || !infraCaps.SupportsHostLocal
	lcZones, err = computeLinkedCloneZonesForNamespace(ctx, activeClustersByZone, infraSPI.Name, nsZones,
		requireAllHosts)
	if err != nil {
		return nil, nil, err
	}
	hplcZones, err = computeHPLCZonesForNamespace(ctx, activeClustersByZone, infraSPI.Name, lcZones)
	if err != nil {
		return nil, nil, err
	}
	return lcZones, hplcZones, nil
}

// activeClusterSetsForZones resolves, once per zone, the set of cluster morefs the namespace is
// actively on within that zone. A zone with no active cluster for the namespace (error, or
// an empty result) is omitted from the returned map.
func activeClusterSetsForZones(ctx context.Context, zp zonesProvider, namespace string,
	zones []string) map[string]map[string]bool {
	log := logger.GetLogger(ctx)
	activeClustersByZone := make(map[string]map[string]bool, len(zones))
	for _, zone := range zones {
		activeClusters, err := zp.GetActiveClustersForNamespaceInRequestedZones(ctx, namespace, []string{zone})
		if err != nil || len(activeClusters) == 0 {
			log.Debugf("activeClusterSetsForZones: namespace %q has no active cluster in zone %q; skipping: %v",
				namespace, zone, err)
			continue
		}
		activeClusterSet := make(map[string]bool, len(activeClusters))
		for _, cluster := range activeClusters {
			activeClusterSet[cluster] = true
		}
		activeClustersByZone[zone] = activeClusterSet
	}
	return activeClustersByZone
}

// computeLinkedCloneZonesForNamespace returns the sorted subset of nsZones in which the storage
// policy identified by policyName (its K8s-compliant name) supports LinkedClone, using data
// already cached by vsphereinfra.StoragePolicyInfoCache.
// With requireAllHosts, a zone supports LinkedClone for the namespace if every host mounting a
// datastore compatible with policyName within that zone, and belonging to a cluster the namespace is
// actually active on within that zone, is running ESXi 9.1 or above (and there is at least one such
// host). Without it (host-local policies), one such ESXi 9.1+ host is enough.
func computeLinkedCloneZonesForNamespace(ctx context.Context, activeClustersByZone map[string]map[string]bool,
	policyName string, nsZones []string, requireAllHosts bool) ([]string, error) {
	return qualifyingZonesForNamespace(ctx, activeClustersByZone, "LinkedClone", policyName, nsZones,
		requireAllHosts, hostSupportsLinkedClone)
}

// computeHPLCZonesForNamespace returns the sorted subset of lcZones in which HighPerformanceLinkedClone
// is supported. HPLC requires LinkedClone support first, so only zones that already support
// LinkedClone are evaluated; within those, it looks for a qualifying host (ESXi 9.1+) whose
// cluster has vSAN-ESA enabled (hostSupportsHighPerformanceLinkedClone).
func computeHPLCZonesForNamespace(ctx context.Context, activeClustersByZone map[string]map[string]bool,
	policyName string, lcZones []string) ([]string, error) {
	if len(lcZones) == 0 {
		return nil, nil
	}
	return qualifyingZonesForNamespace(ctx, activeClustersByZone, "HighPerformanceLinkedClone", policyName, lcZones,
		false, hostSupportsHighPerformanceLinkedClone)
}

// qualifyingZonesForNamespace walks the hosts mounting a datastore compatible with policyName
// within each of nsZones and returns, sorted, the qualifying zones. When requireAll is false a zone
// qualifies if at least one host qualifies (the walk stops at the first one); when true, every
// in-scope host must qualify and the zone must have at least one such host (the walk stops at the
// first non-qualifying host). A host is only
// considered if its parent cluster is in that zone's precomputed active-cluster set
// (activeClusterSetsForZones) — a zone can span multiple clusters, and the namespace may only
// be active on a subset of them.
// operation ("LinkedClone" or "HighPerformanceLinkedClone") identifies which check is running in
// the logs, since both checks walk the same hosts/datastores/zones and would otherwise be
// indistinguishable.
func qualifyingZonesForNamespace(ctx context.Context, activeClustersByZone map[string]map[string]bool,
	operation string, policyName string, nsZones []string, requireAll bool,
	qualifies func(ctx context.Context, hostID string) (bool, error)) ([]string, error) {
	log := logger.GetLogger(ctx)

	// hostClusterCache memoizes ClusterForHost lookups across the whole call, so a host
	// mounting multiple compatible datastores — whether within one zone or across zones sharing
	// a stretched datastore — is only resolved once. An empty string means "checked, no cluster
	// found" (ClusterForHost's not-found return is also "").
	hostClusterCache := make(map[string]string)

	var zones []string
	for _, zone := range nsZones {
		activeClusterSet, ok := activeClustersByZone[zone]
		if !ok {
			log.Debugf("qualifyingZonesForNamespace[%s]: no active cluster for zone %q; skipping",
				operation, zone)
			continue
		}
		qualified, err := zoneHasQualifyingHost(ctx, activeClusterSet, hostClusterCache, operation, policyName,
			zone, requireAll, qualifies)
		if err != nil {
			return nil, err
		}
		if qualified {
			zones = append(zones, zone)
		}
	}
	slices.Sort(zones)
	log.Infof("qualifyingZonesForNamespace[%s]: policy %q qualifies in zones %v out of %v",
		operation, policyName, zones, nsZones)
	return zones, nil
}

// zoneHasQualifyingHost reports whether the hosts mounting a datastore compatible with policyName
// in zone, and belonging to a cluster in activeClusterSet, qualify: any one of them when requireAll
// is false, or all of them (and at least one host) when requireAll is true. With requireAll, unknown
// data (a compatible datastore with no cached hosts, or a host with no known cluster) fails the zone
// rather than being skipped, since the unknown host might be pre-9.1; only hosts whose cluster is
// known and not active in the zone are skipped. hostClusterCache is shared across zones by the caller.
func zoneHasQualifyingHost(ctx context.Context, activeClusterSet map[string]bool,
	hostClusterCache map[string]string, operation string, policyName string, zone string,
	requireAll bool,
	qualifies func(ctx context.Context, hostID string) (bool, error)) (bool, error) {
	log := logger.GetLogger(ctx)

	zoneDS, ok := vsphereinfra.GetCache().GetDatastoresForPolicyZone(ctx, policyName, zone)
	if !ok {
		return false, nil
	}
	log.Debugf("zoneHasQualifyingHost[%s]: policy %q has %d compatible datastore(s) cached "+
		"in zone %q", operation, policyName, len(zoneDS), zone)

	qualifiedCount := 0
	for dsID := range zoneDS {
		hosts, ok := vsphereinfra.GetCache().GetDsHosts(dsID)
		if !ok {
			if requireAll {
				// Unknown hosts could be pre-9.1, so the zone can't be confirmed.
				log.Infof("zoneHasQualifyingHost[%s]: no hosts cached yet for datastore %s "+
					"(policy %q, zone %q); zone does not qualify", operation, dsID, policyName, zone)
				return false, nil
			}
			log.Debugf("zoneHasQualifyingHost[%s]: no hosts cached yet for datastore %s "+
				"(policy %q, zone %q); skipping", operation, dsID, policyName, zone)
			continue
		}
		log.Infof("zoneHasQualifyingHost[%s]: found hosts %+v for datastore %s", operation, hosts, dsID)
		for hostID := range hosts {
			clusterID, cached := hostClusterCache[hostID]
			if !cached {
				clusterID, _ = vsphereinfra.GetCache().ClusterForHost(hostID)
				hostClusterCache[hostID] = clusterID
			}
			if clusterID == "" && requireAll {
				// Cluster unknown (e.g. cache not yet populated): the host may belong to this zone
				// and be pre-9.1, so the zone can't be confirmed.
				log.Infof("zoneHasQualifyingHost[%s]: cluster for host %s not yet known (datastore %s, "+
					"zone %q); zone does not qualify", operation, hostID, dsID, zone)
				return false, nil
			}
			if clusterID == "" || !activeClusterSet[clusterID] {
				log.Debugf("zoneHasQualifyingHost[%s]: host %s cluster %q is not active in "+
					"zone %q; skipping", operation, hostID, clusterID, zone)
				continue
			}
			qualified, err := qualifies(ctx, hostID)
			if err != nil {
				return false, fmt.Errorf("failed to check host %s (datastore %s, zone %q): %w",
					hostID, dsID, zone, err)
			}
			if qualified {
				log.Infof("zoneHasQualifyingHost[%s]: host %s qualifies for policy %q via "+
					"datastore %s in zone %q", operation, hostID, policyName, dsID, zone)
				if !requireAll {
					return true, nil
				}
				qualifiedCount++
				continue
			}
			if requireAll {
				log.Infof("zoneHasQualifyingHost[%s]: host %s does not qualify for policy %q "+
					"(datastore %s, zone %q); zone does not qualify", operation, hostID, policyName, dsID, zone)
				return false, nil
			}
			log.Debugf("zoneHasQualifyingHost[%s]: host %s does not qualify for policy %q "+
				"(datastore %s, zone %q)", operation, hostID, policyName, dsID, zone)
		}
	}
	return requireAll && qualifiedCount > 0, nil
}

// hostSupportsLinkedClone reports whether a host cached by the inventory watcher is
// running ESXi 9.1 or above. Returns false if the host's version has not been observed
// yet; returns an error if the cached version string can't be parsed.
func hostSupportsLinkedClone(ctx context.Context, hostID string) (bool, error) {
	log := logger.GetLogger(ctx)

	version, found := vsphereinfra.GetCache().GetHostVersion(hostID)
	if !found {
		log.Infof("Version for Host %s not found", hostID)
		return false, nil
	}
	supported, err := cnsvsphere.IsvSphereVersion91orAbove(ctx, vimtypes.AboutInfo{Version: version})
	if err != nil {
		return false, fmt.Errorf("failed to parse ESXi version %q for host %q: %w", version, hostID, err)
	}
	return supported, nil
}

// hostSupportsHighPerformanceLinkedClone reports whether a host cached by the inventory
// watcher both is ESXi 9.1+ and belongs to a cluster with vSAN-ESA enabled
// (ClusterForHost/GetClusterESAEnabled, populated by the clusterstoragepolicyinfo
// controller's isClusterESAEnabled check while reconciling InfraSPI). Returns false if
// the host's cluster, or that cluster's vSAN-ESA state, has not been observed/computed
// yet.
func hostSupportsHighPerformanceLinkedClone(ctx context.Context, hostID string) (bool, error) {
	log := logger.GetLogger(ctx)

	lc, err := hostSupportsLinkedClone(ctx, hostID)
	if err != nil {
		return false, err
	}
	if !lc {
		log.Debugf("hostSupportsHighPerformanceLinkedClone: host %s does not support LinkedClone; HPLC=false",
			hostID)
		return false, nil
	}

	clusterID, ok := vsphereinfra.GetCache().ClusterForHost(hostID)
	if !ok {
		log.Debugf("hostSupportsHighPerformanceLinkedClone: cluster for host %s not yet known; HPLC=false",
			hostID)
		return false, nil
	}

	esa, found := vsphereinfra.GetCache().GetClusterESAEnabled(clusterID)
	if !found {
		log.Debugf("hostSupportsHighPerformanceLinkedClone: vSAN-ESA state for cluster %s (host %s) not "+
			"yet known; HPLC=false", clusterID, hostID)
		return false, nil
	}
	if !esa {
		log.Debugf("hostSupportsHighPerformanceLinkedClone: cluster %s (host %s) does not have vSAN-ESA "+
			"enabled; HPLC=false", clusterID, hostID)
		return false, nil
	}

	log.Debugf("hostSupportsHighPerformanceLinkedClone: host %s in cluster %s qualifies for HPLC",
		hostID, clusterID)
	return true, nil
}

// syncMarkerPolicyTopology populates the namespace-scoped StoragePolicyInfo
// topology for a marker policy by deriving accessible zones from FVS instance
// namespaces that share the consumer namespace's VPC path, bypassing the
// standard InfraSPI-zones-filtered-by-namespace-Zone-CRs path used for
// regular policies.
func (r *ReconcileStoragePolicyInfo) syncMarkerPolicyTopology(ctx context.Context,
	instance *spiv1alpha1.StoragePolicyInfo,
	infraSPI *infraspiv1alpha1.InfraStoragePolicyInfo) error {
	log := logger.GetLogger(ctx)

	log.Infof("syncTopologyFromInfraSPI: %q is a marker policy; deriving zones from FVS instance namespaces",
		instance.Name)
	if infraSPI.Status.Topology == nil || infraSPI.Status.Topology.TopologyType == "" {
		log.Debugf("syncTopologyFromInfraSPI: marker policy %q has no topology type; clearing topology",
			instance.Name)
		instance.Status.Topology = nil
		return nil
	}

	var zonesErr error
	zonesFn := func(ns string) map[string]struct{} {
		nsZones, err := r.zonesProvider.GetZonesForNamespace(ctx, ns)
		if err != nil && zonesErr == nil {
			zonesErr = err
		}
		return nsZones
	}
	zones, err := util.GetZonesForvSANFileServiceMarkerPolicyByNamespace(ctx, r.dynamicClient, r.k8sClient,
		instance.Namespace, zonesFn)
	if err != nil {
		return fmt.Errorf("failed to compute marker-policy zones for namespace %q: %w",
			instance.Namespace, err)
	}
	if zonesErr != nil {
		return fmt.Errorf("failed to read FVS instance zones for marker policy in namespace %q: %w",
			instance.Namespace, zonesErr)
	}
	instance.Status.Topology = &spiv1alpha1.Topology{
		TopologyType:    infraSPI.Status.Topology.TopologyType,
		AccessibleZones: zones,
	}
	log.Infof("syncTopologyFromInfraSPI: marker policy %q namespace %q zones: %v",
		instance.Name, instance.Namespace, zones)
	return nil
}

// namespaceFilteredZones returns the subset of clusterZones that are also assigned to the given
// namespace, by consulting the namespace-scoped Zone CRs, along with the active-cluster set it
// resolved per filtered zone (activeClusterSetsForZones) — returned so callers (see
// syncTopologyFromInfraSPI) can pass it on to the LinkedClone/HPLC computation instead of
// re-resolving the same per-zone data via another GetActiveClustersForNamespaceInRequestedZones
// scan.
func (r *ReconcileStoragePolicyInfo) namespaceFilteredZones(ctx context.Context,
	namespace string, clusterZones []string) ([]string, map[string]map[string]bool, error) {
	log := logger.GetLogger(ctx)

	nsZones, err := r.zonesProvider.GetZonesForNamespace(ctx, namespace)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get zones for namespace %q: %w", namespace, err)
	}
	if len(nsZones) == 0 {
		// No Zone CRs assigned to this namespace means no zone has been assigned to
		// it yet. Return empty rather than falling back to all cluster zones —
		// exposing all zones for an unassigned namespace is incorrect in a
		// WDI/zonal deployment.
		log.Debugf("Namespace %q has no zone assignments; accessibleZones will be empty",
			namespace)
		return []string{}, map[string]map[string]bool{}, nil
	}

	// Intersect cluster-accessible zones with namespace-assigned zones.
	assignedZones := make([]string, 0, len(clusterZones))
	for _, zone := range clusterZones {
		if _, assigned := nsZones[zone]; assigned {
			assignedZones = append(assignedZones, zone)
		}
	}

	// A zone can span multiple clusters, and this namespace may only be active on a subset
	// of them (or, in an edge case, on none). Confirm each zone-assigned zone actually has an
	// active cluster for this namespace before exposing it — otherwise a policy's datastores
	// attributed to that zone (via PolicyZoneDatastores, computed over every cluster in the
	// zone) could be reported as accessible even though this namespace's volumes could never
	// actually land there.
	activeClustersByZone := activeClusterSetsForZones(ctx, r.zonesProvider, namespace, assignedZones)
	filtered := make([]string, 0, len(assignedZones))
	for _, zone := range assignedZones {
		if _, active := activeClustersByZone[zone]; active {
			filtered = append(filtered, zone)
		} else {
			log.Debugf("Namespace %q is assigned zone %q but has no active cluster within it; excluding",
				namespace, zone)
		}
	}
	log.Infof("Namespace %q has zone assignments %v; filtered %d cluster zones → %d namespace-accessible zones",
		namespace, nsZones, len(clusterZones), len(filtered))
	return filtered, activeClustersByZone, nil
}

// setSPIError sets the error status and records a Warning event on the instance.
// origStatus is the pre-reconcile status snapshot; written only if it changed.
func (r *ReconcileStoragePolicyInfo) setSPIError(ctx context.Context,
	instance *spiv1alpha1.StoragePolicyInfo, origStatus *spiv1alpha1.StoragePolicyInfoStatus, errMsg string) error {
	instance.Status.Error = errMsg
	if !equality.Semantic.DeepEqual(*origStatus, instance.Status) {
		if err := k8s.UpdateStatus(ctx, r.client, instance); err != nil {
			return err
		}
	} else {
		logger.GetLogger(ctx).Debugf("StoragePolicyInfo %q status unchanged, skipping status update", instance.Name)
	}
	r.recorder.Event(instance, v1.EventTypeWarning, "StoragePolicyInfoFailed", errMsg)
	return nil
}

// setSPISuccess clears the error status and records a Normal event on the instance.
// origStatus is the pre-reconcile status snapshot; written only if it changed.
func (r *ReconcileStoragePolicyInfo) setSPISuccess(ctx context.Context,
	instance *spiv1alpha1.StoragePolicyInfo, origStatus *spiv1alpha1.StoragePolicyInfoStatus, msg string) error {
	instance.Status.Error = ""
	if !equality.Semantic.DeepEqual(*origStatus, instance.Status) {
		if err := k8s.UpdateStatus(ctx, r.client, instance); err != nil {
			return err
		}
	} else {
		logger.GetLogger(ctx).Debugf("StoragePolicyInfo %q status unchanged, skipping status update", instance.Name)
	}
	r.recorder.Event(instance, v1.EventTypeNormal, "StoragePolicyInfoSynced", msg)
	return nil
}

// completeReconciliationWithSuccess resets the backoff duration for the instance
// and records a successful reconciliation.
func (r *ReconcileStoragePolicyInfo) completeReconciliationWithSuccess(ctx context.Context,
	namespacedName apitypes.NamespacedName) (reconcile.Result, error) {

	r.backOffDurationMapMutex.Lock()
	delete(r.backOffDuration, namespacedName)
	r.backOffDurationMapMutex.Unlock()

	return reconcile.Result{}, nil
}

// completeReconciliationWithError updates the backoff duration for the instance
// and schedules a retry after the backoff timeout.
func (r *ReconcileStoragePolicyInfo) completeReconciliationWithError(ctx context.Context,
	namespacedName apitypes.NamespacedName, timeout time.Duration, err error) (reconcile.Result, error) {
	log := logger.GetLogger(ctx).With("name", namespacedName)

	r.backOffDurationMapMutex.Lock()
	r.backOffDuration[namespacedName] = min(r.backOffDuration[namespacedName]*2,
		types.MaxBackOffDurationForReconciler)
	r.backOffDurationMapMutex.Unlock()

	log.Errorf("Failed to reconcile StoragePolicyInfo %q. Err: %v", namespacedName, err)
	return reconcile.Result{RequeueAfter: timeout}, nil
}

// infraSPIUpdateRelevant reports whether an InfraStoragePolicyInfo update changes anything
// besides resourceVersion/managedFields and the infra-only capacity fields (status.zoneCapacity,
// status.capacityObservedTime), which are never copied into StoragePolicyInfo. Anything else is relevant.
func infraSPIUpdateRelevant(oldObj, newObj client.Object) bool {
	oldSPI, oldOK := oldObj.(*infraspiv1alpha1.InfraStoragePolicyInfo)
	newSPI, newOK := newObj.(*infraspiv1alpha1.InfraStoragePolicyInfo)
	if !oldOK || !newOK {
		return true
	}
	strip := func(in *infraspiv1alpha1.InfraStoragePolicyInfo) *infraspiv1alpha1.InfraStoragePolicyInfo {
		out := in.DeepCopy()
		out.ResourceVersion = ""
		out.ManagedFields = nil
		out.Status.ZoneCapacity = nil
		out.Status.CapacityObservedTime = nil
		return out
	}
	return !equality.Semantic.DeepEqual(strip(oldSPI), strip(newSPI))
}
