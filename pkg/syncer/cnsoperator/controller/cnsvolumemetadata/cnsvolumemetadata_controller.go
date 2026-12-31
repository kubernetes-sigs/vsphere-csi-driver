/*
Copyright 2019 The Kubernetes Authors.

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

package cnsvolumemetadata

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
	commonconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	cnsoperatorutil "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/util"

	"github.com/davecgh/go-spew/spew"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	cnstypes "github.com/vmware/govmomi/cns/types"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"

	cnsoperatorapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	cnsv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumemetadata/v1alpha1"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

const (
	workerThreadsEnvVar     = "WORKER_THREADS_VOLUME_METADATA"
	defaultMaxWorkerThreads = 3

	// ForceResyncAnnotation can be set, with any value, on a CnsVolumeMetadata
	// instance to make the controller push its metadata to CNS even if the
	// instance status records that the same metadata is already applied.
	// The controller removes the annotation once the update succeeds.
	ForceResyncAnnotation = "cns.vmware.com/force-metadata-resync"
	// appliedMetadataHashVersion prefixes the fingerprint stored in the instance
	// status. Bump it to invalidate the stored fingerprints of all the instances.
	appliedMetadataHashVersion = "v1:"
	// Metadata reapplies are staggered between these bounds so a volume
	// re-registration's lost guest metadata is eventually restored without
	// recreating the restart task burst.
	minAppliedMetadataResyncInterval = 24 * time.Hour
	appliedMetadataResyncJitter      = 24 * time.Hour
)

// backOffDuration is a map of cnsvolumemetadata name's to the time after which
// a request for this instance will be requeued. Initialized to 1 second for new
// instances and for instances whose latest reconcile operation succeeded.
// If the reconcile fails, backoff is incremented exponentially.
var (
	backOffDuration         map[types.NamespacedName]time.Duration
	backOffDurationMapMutex = sync.Mutex{}
)

// Add creates a new CnsVolumeMetadata Controller and adds it to the Manager,
// ConfigurationInfo, volumeManager and k8sclient. The Manager will set fields
// on the Controller and Start it when the Manager is Started.
func Add(mgr manager.Manager, clusterFlavor cnstypes.CnsClusterFlavor,
	configInfo *commonconfig.ConfigurationInfo, volumeManager volumes.Manager) error {
	// Initializes kubernetes client.
	ctx, log := logger.GetNewContextWithLogger()
	if clusterFlavor != cnstypes.CnsClusterFlavorWorkload {
		log.Debug("Not initializing the CnsVolumeMetadata Controller as its a non-WCP CSI deployment")
		return nil
	}

	k8sclient, err := k8s.NewClient(ctx)
	if err != nil {
		log.Errorf("Creating Kubernetes client failed. Err: %v", err)
		return err
	}

	// eventBroadcaster broadcasts events on cnsvolumemetadata instances to the
	// event sink.
	eventBroadcaster := record.NewBroadcaster()
	eventBroadcaster.StartRecordingToSink(
		&typedcorev1.EventSinkImpl{
			Interface: k8sclient.CoreV1().Events(""),
		},
	)
	recorder := eventBroadcaster.NewRecorder(mgr.GetScheme(), v1.EventSource{Component: cnsoperatorapis.GroupName})
	return add(mgr, newReconciler(mgr, configInfo, volumeManager, k8sclient, recorder))
}

// newReconciler returns a new reconcile.Reconciler.
func newReconciler(mgr manager.Manager, configInfo *commonconfig.ConfigurationInfo, volumeManager volumes.Manager,
	k8sclient kubernetes.Interface, recorder record.EventRecorder) reconcile.Reconciler {
	return &ReconcileCnsVolumeMetadata{client: mgr.GetClient(), scheme: mgr.GetScheme(), configInfo: configInfo,
		volumeManager: volumeManager, k8sclient: k8sclient, recorder: recorder}
}

// add adds a new Controller to mgr with r as the reconcile.Reconciler.
func add(mgr manager.Manager, r reconcile.Reconciler) error {
	ctx, log := logger.GetNewContextWithLogger()
	maxWorkerThreads := cnsoperatorutil.GetMaxWorkerThreads(ctx,
		workerThreadsEnvVar, defaultMaxWorkerThreads)
	// Create a new controller.
	c, err := controller.New("cnsvolumemetadata-controller", mgr,
		controller.Options{Reconciler: r, MaxConcurrentReconciles: maxWorkerThreads})
	if err != nil {
		log.Errorf("failed to create new CnsVolumeMetadata controller with error: %+v", err)
		return err
	}
	backOffDuration = make(map[types.NamespacedName]time.Duration)
	// Predicates are used to determine under which conditions
	// the reconcile callback will be made for an instance.

	pred := predicate.TypedFuncs[*cnsv1alpha1.CnsVolumeMetadata]{
		CreateFunc: func(e event.TypedCreateEvent[*cnsv1alpha1.CnsVolumeMetadata]) bool {
			return true
		},
		UpdateFunc: func(e event.TypedUpdateEvent[*cnsv1alpha1.CnsVolumeMetadata]) bool {
			oldObj := e.ObjectOld
			if oldObj == nil {
				return false
			}
			newObj := e.ObjectNew
			if newObj == nil {
				return false
			}
			// Return true if finalizer or spec has changed.
			// Return true if deletion timestamp was newly set and the finalizer is still set.
			// Return true if a force resync was newly requested through the annotation.
			// Return false for updates to any other fields.
			// Finalizer is added and removed by CNS Operator.
			return !(reflect.DeepEqual(oldObj.Finalizers, newObj.Finalizers) && reflect.DeepEqual(oldObj.Spec, newObj.Spec)) ||
				(oldObj.DeletionTimestamp == nil && newObj.DeletionTimestamp != nil && newObj.Finalizers != nil) ||
				isForceResyncNewlyRequested(oldObj, newObj)
		},
		DeleteFunc: func(e event.TypedDeleteEvent[*cnsv1alpha1.CnsVolumeMetadata]) bool {
			// Instances are deleted only after CNS Operator has removed its
			// finalizer from that instance. No reconcile operations need to
			// take place after the finalizer is removed.
			return false
		},
	}
	src := source.Kind(mgr.GetCache(),
		&cnsv1alpha1.CnsVolumeMetadata{},
		&handler.TypedEnqueueRequestForObject[*cnsv1alpha1.CnsVolumeMetadata]{}, pred)
	// Watch for changes to primary resource CnsVolumeMetadata.
	err = c.Watch(src)
	if err != nil {
		log.Errorf("failed to watch for changes to CnsVolumeMetadata resource with error: %+v", err)
		return err
	}

	return nil
}

// blank assignment to verify that ReconcileCnsVolumeMetadata implements
// reconcile.Reconciler.
var _ reconcile.Reconciler = &ReconcileCnsVolumeMetadata{}

// ReconcileCnsVolumeMetadata reconciles a CnsVolumeMetadata object.
type ReconcileCnsVolumeMetadata struct {
	client        client.Client
	scheme        *runtime.Scheme
	configInfo    *commonconfig.ConfigurationInfo
	volumeManager volumes.Manager
	k8sclient     kubernetes.Interface
	recorder      record.EventRecorder
}

// Reconcile reads that state of the cluster for a CnsVolumeMetadata object and
// makes changes on CNS based on the state read in the CnsVolumeMetadata.Spec.
// The Controller will requeue the Request to be processed again if the returned
// error is non-nil or Result.Requeue is true, otherwise upon completion it will
// remove the work from the queue.
func (r *ReconcileCnsVolumeMetadata) Reconcile(ctx context.Context,
	request reconcile.Request) (reconcile.Result, error) {
	log := logger.GetLogger(ctx)
	isTKGSHAEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.TKGsHA)
	instance := &cnsv1alpha1.CnsVolumeMetadata{}
	err := r.client.Get(ctx, request.NamespacedName, instance)
	if err != nil {
		if errors.IsNotFound(err) {
			log.Infof("ReconcileCnsVolumeMetadata: Failed to get CnsVolumeMetadata instance %q. Ignoring request.",
				request.Name)
			return reconcile.Result{}, nil
		}
		// Error reading the object - requeue the request.
		log.Errorf("ReconcileCnsVolumeMetadata: Error reading CnsVolumeMetadata instance "+
			"with name: %q on namespace: %q. Err: %+v", request.Name, request.Namespace, err)
		return reconcile.Result{}, err
	}

	log.Infof("ReconcileCnsVolumeMetadata: Received request for instance %q and type %q",
		instance.Name, instance.Spec.EntityType)

	// Initialize backOffDuration for the instance, if required.
	backOffDurationMapMutex.Lock()
	var timeout time.Duration
	if _, exists := backOffDuration[request.NamespacedName]; !exists {
		backOffDuration[request.NamespacedName] = time.Second
	}
	timeout = backOffDuration[request.NamespacedName]
	backOffDurationMapMutex.Unlock()
	// Validate input instance fields.
	if err = validateReconileRequest(instance); err != nil {
		msg := fmt.Sprintf("ReconcileCnsVolumeMetadata: Failed to validate reconcile request with error: %v", err)
		recordEvent(ctx, r, instance, v1.EventTypeWarning, msg)
		return reconcile.Result{RequeueAfter: timeout}, nil
	}

	// If deletion timestamp is set, instance is marked for deletion by k8s.
	// Remove corresponding metadata from CNS.
	// If the operation succeeds, remove the finalizer.
	// If the operation fails, requeue the request.
	if instance.DeletionTimestamp != nil {
		// Snapshot the instance before updateCnsMetadata modifies its status, so
		// that the status patch below carries the modification.
		original := instance.DeepCopy()
		if !r.updateCnsMetadata(ctx, instance, true, isTKGSHAEnabled) {
			// Failed to update CNS.
			msg := fmt.Sprintf("ReconcileCnsVolumeMetadata: Failed to delete entry in CNS for instance "+
				"with name %q and entity type %q in the guest cluster %q. Requeuing request.",
				instance.Spec.EntityName, instance.Spec.EntityType, instance.Spec.GuestClusterID)
			recordEvent(ctx, r, instance, v1.EventTypeWarning, msg)
			// Update instance.status fields with the errors per volume.
			if err = k8s.PatchObject(ctx, r.client, original, instance); err != nil {
				msg := fmt.Sprintf("ReconcileCnsVolumeMetadata: Failed to patch status for %q. "+
					"Err: %v.", instance.Name, err)
				recordEvent(ctx, r, instance, v1.EventTypeWarning, msg)
			}
			// updateCnsMetadata failed, so the request will be requeued.
			return reconcile.Result{RequeueAfter: timeout}, err
		}

		// Remove finalizer as update on CNS was successful.
		for index, finalizer := range instance.Finalizers {
			if finalizer == cnsoperatortypes.CNSFinalizer {
				log.Debugf("ReconcileCnsVolumeMetadata: Removing finalizer %q for instance %q", finalizer, instance.Name)
				original := instance.DeepCopy()
				instance.Finalizers = append(instance.Finalizers[:index], instance.Finalizers[index+1:]...)
				if err = k8s.PatchObject(ctx, r.client, original, instance); err != nil {
					msg := fmt.Sprintf("ReconcileCnsVolumeMetadata: Failed to remove finalizer %q for %q. "+
						"Err: %v. Requeueing request.", finalizer, instance.Name, err)
					recordEvent(ctx, r, instance, v1.EventTypeWarning, msg)
					return reconcile.Result{RequeueAfter: timeout}, err
				}
				log.Debugf("ReconcileCnsVolumeMetadata: Successfully removed finalizer %q for instance %q",
					finalizer, instance.Name)
			}
		}
		// Cleanup instance entry from backOffDuration map.
		backOffDurationMapMutex.Lock()
		delete(backOffDuration, request.NamespacedName)
		backOffDurationMapMutex.Unlock()
		return reconcile.Result{}, nil
	}

	// Deletion timestamp was not set.
	// Instance was either created or updated on the supervisor API server.
	isFinalizerSet := false
	for _, finalizer := range instance.Finalizers {
		if finalizer == cnsoperatortypes.CNSFinalizer {
			isFinalizerSet = true
			break
		}
	}

	// Set finalizer if it was not set already on this instance.
	if !isFinalizerSet {
		original := instance.DeepCopy()
		instance.Finalizers = append(instance.Finalizers, cnsoperatortypes.CNSFinalizer)
		if err = k8s.PatchObject(ctx, r.client, original, instance); err != nil {
			msg := fmt.Sprintf("ReconcileCnsVolumeMetadata: Failed to add finalizer %q for %q. "+
				"Err: %v. Requeueing request.", cnsoperatortypes.CNSFinalizer, instance.Name, err)
			recordEvent(ctx, r, instance, v1.EventTypeWarning, msg)
			return reconcile.Result{RequeueAfter: timeout}, err
		}
	} else {
		// Update CNS volume entry with instance's metadata.
		// Snapshot the instance before updateCnsMetadata modifies its status, so
		// that the status patches below carry the modification, including the
		// fingerprint of the metadata applied on CNS.
		original := instance.DeepCopy()
		forceResync := isForceResyncRequested(instance)
		if !r.updateCnsMetadata(ctx, instance, false, isTKGSHAEnabled) {
			// Failed to update CNS.
			msg := fmt.Sprintf("ReconcileCnsVolumeMetadata: Failed to update entry in CNS for instance "+
				"with name %q and entity type %q in the guest cluster %q. Requeueing request.",
				instance.Spec.EntityName, instance.Spec.EntityType, instance.Spec.GuestClusterID)
			recordEvent(ctx, r, instance, v1.EventTypeWarning, msg)
			// Update instance.status fields on supervisor API server and requeue
			// the request.
			_ = k8s.PatchObject(ctx, r.client, original, instance)
			return reconcile.Result{RequeueAfter: timeout}, nil
		}
		if !forceResync && reflect.DeepEqual(original.Status, instance.Status) {
			// Every volume of this instance already has this exact metadata
			// applied on CNS, so no CNS call was made and there is nothing to
			// persist. This is the case for the replay of all the instances
			// when the syncer restarts.
			log.Debugf("ReconcileCnsVolumeMetadata: Metadata of instance %q is already applied on CNS. "+
				"Skipping update.", instance.Name)
			// Nothing is pending for this instance, so the next failure must
			// start from the initial backoff.
			backOffDurationMapMutex.Lock()
			backOffDuration[request.NamespacedName] = time.Second
			backOffDurationMapMutex.Unlock()
			return reconcile.Result{RequeueAfter: nextAppliedMetadataResync(instance)}, nil
		}
		if forceResync {
			// The force resync request is served. Remove the annotation along
			// with the status update.
			delete(instance.Annotations, ForceResyncAnnotation)
		}
		// Successfully updated CNS.
		msg := fmt.Sprintf("ReconcileCnsVolumeMetadata: Successfully updated entry in CNS for instance "+
			"with name %q and entity type %q in the guest cluster %q.",
			instance.Spec.EntityName, instance.Spec.EntityType, instance.Spec.GuestClusterID)
		recordEvent(ctx, r, instance, v1.EventTypeNormal, msg)
		// Update instance.status fields on supervisor API server.
		if err = k8s.PatchObject(ctx, r.client, original, instance); err != nil {
			msg := fmt.Sprintf("ReconcileCnsVolumeMetadata: Failed to patch status for %q. "+
				"Err: %v. Requeueing request.", instance.Name, err)
			recordEvent(ctx, r, instance, v1.EventTypeWarning, msg)
			return reconcile.Result{RequeueAfter: timeout}, err
		}
	}
	return reconcile.Result{RequeueAfter: nextAppliedMetadataResync(instance)}, nil
}

// updateCnsMetadata updates the volume entry on CNS.
// If deleteFlag is true, metadata is deleted for the given instance.
// If deleteFlag is false, the update is skipped for the volumes whose status
// already records the fingerprint of the metadata to be applied, unless a force
// resync is requested on the instance.
// Returns true if all updates on CNS succeeded, otherwise return false.
func (r *ReconcileCnsVolumeMetadata) updateCnsMetadata(ctx context.Context,
	instance *cnsv1alpha1.CnsVolumeMetadata, deleteFlag bool, useSupervisorID bool) bool {
	log := logger.GetLogger(ctx)
	log.Debugf("ReconcileCnsVolumeMetadata: Calling updateCnsMetadata for instance %q with delete flag %v",
		instance.Name, deleteFlag)
	vcconfig, err := cnsvsphere.GetVirtualCenterConfig(ctx, r.configInfo.GetCfg())
	var vCenter *cnsvsphere.VirtualCenter
	if err == nil {
		vCenter, err = cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	}
	if err != nil {
		log.Errorf("ReconcileCnsVolumeMetadata: Failed to get virtual center instance. Err: %v", err)
		return false
	}
	if vCenter.Config == nil {
		log.Errorf("ReconcileCnsVolumeMetadata: vcenter config is empty")
		return false
	}
	username, err := vCenter.ConfiguredOrActiveUser(ctx)
	if err != nil {
		log.Errorf("ReconcileCnsVolumeMetadata: Failed to resolve vCenter username for instance %q. Err: %v",
			instance.Name, err)
		return false
	}

	var entityReferences []cnstypes.CnsKubernetesEntityReference
	for _, reference := range instance.Spec.EntityReferences {
		clusterID := reference.ClusterID
		if instance.Spec.EntityType == cnsv1alpha1.CnsOperatorEntityTypePV {
			if useSupervisorID {
				clusterID = r.configInfo.GetCfg().Global.SupervisorID
			} else {
				clusterID = r.configInfo.GetCfg().Global.ClusterID
			}
		}
		entityReferences = append(entityReferences, cnsvsphere.CreateCnsKuberenetesEntityReference(
			reference.EntityType, reference.EntityName, reference.Namespace, clusterID))
	}

	appliedHashes := getAppliedMetadataHashes(instance)
	forceResync := isForceResyncRequested(instance)

	var volumeStatus []*cnsv1alpha1.CnsVolumeMetadataVolumeStatus
	success := true
	for index, volume := range instance.Spec.VolumeNames {
		status := cnsv1alpha1.GetCnsOperatorVolumeStatus(volume, "")
		status.Updated = true
		volumeStatus = append(volumeStatus, &status)

		// Get pvc object in the supervisor cluster that this instance refers to.
		pvc, err := r.k8sclient.CoreV1().PersistentVolumeClaims(instance.Namespace).Get(ctx, volume, metav1.GetOptions{})
		if err != nil {
			log.Errorf("ReconcileCnsVolumeMetadata: Failed to get PVC %q in namespace %q. Err: %v",
				volume, instance.Namespace, err)
			if errors.IsNotFound(err) && deleteFlag {
				log.Info("Assuming volume entry is deleted from CNS.")
				continue
			} else {
				status.ErrorMessage = fmt.Sprintf("Failed to get PVC %q in namespace %q: %v",
					volume, instance.Namespace, err)
				status.Updated = false
				success = false
				continue
			}
		}

		// Get the corresponding pv object bound to the pvc.
		pv, err := r.k8sclient.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
		if err != nil {
			log.Errorf("ReconcileCnsVolumeMetadata: Failed to get PV %q. Err: %v", pvc.Spec.VolumeName, err)
			status.ErrorMessage = fmt.Sprintf("Failed to get PV %q bound to PVC %q: %v",
				pvc.Spec.VolumeName, volume, err)
			status.Updated = false
			success = false
			continue
		}
		if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != csitypes.Name {
			continue
		}
		if deleteFlag {
			liveCRExists, err := r.liveCRForSameEntityExists(ctx, instance, volume)
			if err != nil {
				status.ErrorMessage = fmt.Sprintf("Failed to check for a live CR for entity %q "+
					"and volume %q: %v", instance.Spec.EntityName, volume, err)
				status.Updated = false
				success = false
				continue
			}
			if liveCRExists {
				log.Infof("ReconcileCnsVolumeMetadata: Skipping CNS delete for instance %q because a live CR "+
					"for the same entity and volume exists.", instance.Name)
				status.Updated = true
				continue
			}
		}

		var metadataList []cnstypes.BaseCnsEntityMetadata
		metadata := cnsvsphere.GetCnsKubernetesEntityMetaData(instance.Spec.EntityName, instance.Spec.Labels,
			deleteFlag, string(instance.Spec.EntityType), instance.Spec.Namespace, instance.Spec.GuestClusterID,
			[]cnstypes.CnsKubernetesEntityReference{entityReferences[index]})
		// Labels are built from a map. Sort them so that the fingerprint of
		// the update spec does not depend on the map iteration order.
		sort.Slice(metadata.Labels, func(i, j int) bool {
			return metadata.Labels[i].Key < metadata.Labels[j].Key
		})
		metadataList = append(metadataList, cnstypes.BaseCnsEntityMetadata(metadata))

		cluster := cnsvsphere.GetContainerCluster(instance.Spec.GuestClusterID,
			username, cnstypes.CnsClusterFlavorGuest,
			instance.Spec.ClusterDistribution)
		updateSpec := &cnstypes.CnsVolumeMetadataUpdateSpec{
			VolumeId: cnstypes.CnsVolumeId{
				Id: pv.Spec.CSI.VolumeHandle,
			},
			Metadata: cnstypes.CnsVolumeMetadata{
				ContainerCluster:      cluster,
				ContainerClusterArray: []cnstypes.CnsContainerCluster{cluster},
				EntityMetadata:        metadataList,
			},
		}
		var metadataHash string
		if !deleteFlag {
			metadataHash, err = computeAppliedMetadataHash(updateSpec)
			if err != nil {
				// Not being able to compute the fingerprint only costs the
				// optimization. Continue with the update.
				log.Warnf("ReconcileCnsVolumeMetadata: Failed to compute metadata fingerprint for volume %q "+
					"of instance %q. Err: %v", volume, instance.Name, err)
			} else if !forceResync && appliedHashes[volume] == metadataHash {
				_, updatedTime := getAppliedMetadataHashStatus(instance, volume)
				resyncInterval := appliedMetadataResyncInterval(instance.Name, volume)
				if !updatedTime.Time.IsZero() && time.Since(updatedTime.Time) < resyncInterval {
					log.Debugf("ReconcileCnsVolumeMetadata: Metadata of instance %q is already applied on CNS "+
						"for volume %q. Skipping UpdateVolumeMetadata.", instance.Name, volume)
					status.AppliedMetadataHash = metadataHash
					status.AppliedMetadataHashUpdatedTime = updatedTime
					continue
				}
				log.Infof("ReconcileCnsVolumeMetadata: Applied metadata hash for instance %q and volume %q "+
					"expired. Reapplying metadata.", instance.Name, volume)
			}
		}
		log.Debugf("ReconcileCnsVolumeMetadata: Calling UpdateVolumeMetadata for "+
			"volume %q of instance %q with updateSpec: %+v", volume, instance.Name, spew.Sdump(updateSpec))
		if err := r.volumeManager.UpdateVolumeMetadata(ctx, updateSpec); err != nil {
			if cnsvsphere.IsNotFoundError(err) && deleteFlag {
				log.Infof("ReconcileCnsVolumeMetadata: volume ID %q not found in CNS meaning it was "+
					"already deleted, thus returning success", updateSpec.VolumeId.Id)
				continue
			}
			log.Errorf("ReconcileCnsVolumeMetadata: UpdateVolumeMetadata failed with err %v", err)
			status.ErrorMessage = fmt.Sprintf("Failed to update CNS metadata for volume %q: %v",
				updateSpec.VolumeId.Id, err)
			status.Updated = false
			success = false
			continue
		}
		// Record what was applied on CNS, so that the same metadata is not
		// pushed again.
		status.AppliedMetadataHash = metadataHash
		if metadataHash != "" {
			status.AppliedMetadataHashUpdatedTime = metav1.NewTime(time.Now())
		}
	}

	// Modify status field of instance.
	// Update on API server will be made by the calling function.
	instance.Status.VolumeStatus = nil
	for _, status := range volumeStatus {
		instance.Status.VolumeStatus = append(instance.Status.VolumeStatus, *status)
	}
	return success
}

// isForceResyncRequested returns true if the instance carries the force resync
// annotation.
func isForceResyncRequested(instance *cnsv1alpha1.CnsVolumeMetadata) bool {
	_, ok := instance.Annotations[ForceResyncAnnotation]
	return ok
}

// isForceResyncNewlyRequested returns true if the force resync annotation was
// added to the instance, or if its value was changed. It returns false when the
// annotation is only carried over, so that the status patch of a failed resync
// does not trigger another reconcile on top of the requeue.
func isForceResyncNewlyRequested(oldObj, newObj *cnsv1alpha1.CnsVolumeMetadata) bool {
	newVal, ok := newObj.Annotations[ForceResyncAnnotation]
	if !ok {
		return false
	}
	oldVal, ok := oldObj.Annotations[ForceResyncAnnotation]
	return !ok || oldVal != newVal
}

// getAppliedMetadataHashes returns the fingerprint of the metadata applied on
// CNS for each volume of the instance, as recorded in the instance status.
// Volumes whose last update failed or has no fingerprint recorded are left out.
func getAppliedMetadataHashes(instance *cnsv1alpha1.CnsVolumeMetadata) map[string]string {
	appliedHashes := make(map[string]string)
	for _, status := range instance.Status.VolumeStatus {
		if status.Updated && status.AppliedMetadataHash != "" {
			appliedHashes[status.VolumeName] = status.AppliedMetadataHash
		}
	}
	return appliedHashes
}

func getAppliedMetadataHashStatus(instance *cnsv1alpha1.CnsVolumeMetadata,
	volumeName string) (string, metav1.Time) {
	for _, status := range instance.Status.VolumeStatus {
		if status.VolumeName == volumeName {
			return status.AppliedMetadataHash, status.AppliedMetadataHashUpdatedTime
		}
	}
	return "", metav1.Time{}
}

// appliedMetadataResyncInterval gives each instance/volume pair a stable
// staggered reapply interval between 24 and 48 hours.
func appliedMetadataResyncInterval(instanceName, volumeName string) time.Duration {
	sum := sha256.Sum256([]byte(instanceName + "/" + volumeName))
	jitterUnits := uint64(sum[0])<<56 | uint64(sum[1])<<48 |
		uint64(sum[2])<<40 | uint64(sum[3])<<32 |
		uint64(sum[4])<<24 | uint64(sum[5])<<16 |
		uint64(sum[6])<<8 | uint64(sum[7])
	jitter := time.Duration(jitterUnits % uint64(appliedMetadataResyncJitter))
	return minAppliedMetadataResyncInterval + jitter
}

// nextAppliedMetadataResync returns the shortest time until a recorded
// fingerprint expires. Reconciliation requeues only for recorded successful
// skips, spreading staggered reapplications across the interval.
func nextAppliedMetadataResync(instance *cnsv1alpha1.CnsVolumeMetadata) time.Duration {
	now := time.Now()
	var shortest time.Duration
	for _, status := range instance.Status.VolumeStatus {
		if status.Updated && status.AppliedMetadataHash != "" &&
			!status.AppliedMetadataHashUpdatedTime.Time.IsZero() {
			due := status.AppliedMetadataHashUpdatedTime.Time.Add(
				appliedMetadataResyncInterval(instance.Name, status.VolumeName)).Sub(now)
			if shortest == 0 || due < shortest {
				shortest = due
			}
		}
	}
	if shortest <= 0 {
		if len(instance.Status.VolumeStatus) == 0 {
			return 0
		}
		for _, status := range instance.Status.VolumeStatus {
			if status.AppliedMetadataHash != "" &&
				!status.AppliedMetadataHashUpdatedTime.Time.IsZero() {
				return time.Second
			}
		}
		return 0
	}
	return shortest
}

// liveCRForSameEntityExists prevents an old deleting CR from removing metadata
// that belongs to a newly recreated entity with the same name and identity.
func (r *ReconcileCnsVolumeMetadata) liveCRForSameEntityExists(ctx context.Context,
	instance *cnsv1alpha1.CnsVolumeMetadata, volumeName string) (bool, error) {
	list := &cnsv1alpha1.CnsVolumeMetadataList{}
	if err := r.client.List(ctx, list, client.InNamespace(instance.Namespace)); err != nil {
		return false, err
	}
	for i := range list.Items {
		other := &list.Items[i]
		if other.Name == instance.Name || other.DeletionTimestamp != nil {
			continue
		}
		referencesVolume := false
		for _, name := range other.Spec.VolumeNames {
			if name == volumeName {
				referencesVolume = true
				break
			}
		}
		if !referencesVolume {
			continue
		}
		if other.Spec.EntityName == instance.Spec.EntityName &&
			other.Spec.EntityType == instance.Spec.EntityType &&
			other.Spec.GuestClusterID == instance.Spec.GuestClusterID &&
			other.Spec.Namespace == instance.Spec.Namespace {
			return true, nil
		}
	}
	return false, nil
}

// computeAppliedMetadataHash returns the fingerprint of the given update spec.
// It covers everything that is sent to CNS for the volume: the volume ID, the
// container cluster and the entity metadata. Labels in the entity metadata are
// expected to be sorted by the caller.
func computeAppliedMetadataHash(updateSpec *cnstypes.CnsVolumeMetadataUpdateSpec) (string, error) {
	data, err := json.Marshal(updateSpec)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return appliedMetadataHashVersion + hex.EncodeToString(sum[:]), nil
}

// validateReconileRequest validates the fields of the request against the
// cnsvolumemetadata API. Returns an error if any validation fails.
func validateReconileRequest(req *cnsv1alpha1.CnsVolumeMetadata) error {
	var err error

	if req.Spec.EntityName == "" || req.Spec.EntityType == "" || req.Spec.GuestClusterID == "" {
		return errors.NewBadRequest("EntityName, EntityType and GuestClusterID are required parameters.")
	}
	switch req.Spec.EntityType {
	case cnsv1alpha1.CnsOperatorEntityTypePV:
		if req.Spec.Namespace != "" {
			err = errors.NewBadRequest("Namespace cannot be set for PERSISTENT_VOLUME instances")
		}
		if len(req.Spec.VolumeNames) != 1 || len(req.Spec.EntityReferences) != 1 {
			err = errors.NewBadRequest(
				"VolumeNames and EntityReferences should have length 1 for PERSISTENT_VOLUME instances")
		}
		for _, reference := range req.Spec.EntityReferences {
			if reference.EntityType != string(cnsv1alpha1.CnsOperatorEntityTypePVC) {
				err = errors.NewBadRequest(
					"PERSISTENT_VOLUME instances can only refer to PERSISTENT_VOLUME_CLAIM instances")
			}
			if reference.ClusterID != "" {
				err = errors.NewBadRequest("EntityReferences.ClusterID should be empty for PERSISTENT_VOLUME instances")
			}
		}
	case cnsv1alpha1.CnsOperatorEntityTypePVC:
		if req.Spec.Namespace == "" {
			err = errors.NewBadRequest("Namespace should be set for PERSISTENT_VOLUME_CLAIM instances")
		}
		if len(req.Spec.VolumeNames) != 1 || len(req.Spec.EntityReferences) != 1 {
			err = errors.NewBadRequest(
				"VolumeNames and EntityReferences should have length 1 for PERSISTENT_VOLUME_CLAIM instances")
		}
		for _, reference := range req.Spec.EntityReferences {
			if reference.EntityType != string(cnsv1alpha1.CnsOperatorEntityTypePV) {
				err = errors.NewBadRequest(
					"PERSISTENT_VOLUME_CLAIM instances can only refer to PERSISTENT_VOLUME instances")
			}
			if reference.ClusterID == "" {
				err = errors.NewBadRequest(
					"EntityReferences.ClusterID should not be empty for PERSISTENT_VOLUME_CLAIM instances")
			}
		}
	case cnsv1alpha1.CnsOperatorEntityTypePOD:
		if req.Spec.Namespace == "" {
			err = errors.NewBadRequest("Namespace should be set for POD instances")
		}
		if req.Spec.Labels != nil {
			err = errors.NewBadRequest("Labels cannot be set for POD instances")
		}
		if len(req.Spec.VolumeNames) == 0 || len(req.Spec.EntityReferences) == 0 {
			err = errors.NewBadRequest(
				"VolumeNames and EntityReferences should have length greater than 0 for POD instances")
		}
		for _, reference := range req.Spec.EntityReferences {
			if reference.EntityType != string(cnsv1alpha1.CnsOperatorEntityTypePVC) {
				err = errors.NewBadRequest("POD instances can only refer to PERSISTENT_VOLUME_CLAIM instances")
			}
			if reference.ClusterID == "" {
				err = errors.NewBadRequest("EntityReferences.ClusterID should not be empty for POD instances")
			}
		}
	default:
		err = errors.NewBadRequest(fmt.Sprintf("Invalid entity type %q", req.Spec.EntityType))
	}
	return err

}

// recordEvent records the event, sets the backOffDuration for the instance
// appropriately and logs the message. backOffDuration is reset to 1 second
// on success and doubled on failure.
func recordEvent(ctx context.Context, r *ReconcileCnsVolumeMetadata,
	instance *cnsv1alpha1.CnsVolumeMetadata, eventtype string, msg string) {
	log := logger.GetLogger(ctx)
	namespacedName := types.NamespacedName{
		Name:      instance.Name,
		Namespace: instance.Namespace,
	}
	switch eventtype {
	case v1.EventTypeWarning:
		// Double backOff duration.
		backOffDurationMapMutex.Lock()
		backOffDuration[namespacedName] = min(backOffDuration[namespacedName]*2,
			cnsoperatortypes.MaxBackOffDurationForReconciler)
		backOffDurationMapMutex.Unlock()
		r.recorder.Event(instance, v1.EventTypeWarning, "UpdateFailed", msg)
		log.Error(msg)
	case v1.EventTypeNormal:
		// Reset backOff duration to one second.
		backOffDurationMapMutex.Lock()
		backOffDuration[namespacedName] = time.Second
		backOffDurationMapMutex.Unlock()
		r.recorder.Event(instance, v1.EventTypeNormal, "UpdateSucceeded", msg)
		log.Info(msg)
	}
}
