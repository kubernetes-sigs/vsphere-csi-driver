/*
Copyright 2025 The Kubernetes Authors.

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

package cnsnodevmbatchattachment

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/util"

	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/conditions"

	snapclientset "github.com/kubernetes-csi/external-snapshotter/client/v8/clientset/versioned"
	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha5"
	cnstypes "github.com/vmware/govmomi/cns/types"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"

	cbtconfigv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cbtconfig/v1alpha1"
	cnsoperatorapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

// backOffDuration is a map of cnsnodevmbatchattachment name's to the time after
// which a request for this instance will be requeued.
// Initialized to 1 second for new instances and for instances whose latest
// reconcile operation succeeded.
// If the reconcile fails, backoff is incremented exponentially.
var (
	backOffDuration         map[types.NamespacedName]time.Duration
	backOffDurationMapMutex = sync.Mutex{}
	isCSIBackupAPIEnabled   bool
	// isAttachedDiskSnapshotProtectionEnabled tells whether the supports_attached_disk_snapshot_protection
	// capability and the attached-volume-snapshot-protection FSS are both on, read once at startup. When
	// it is true, the PVC is reserved with the disk mode of the attach and a dependent attach waits for
	// snapshots in flight. The container restarts when the capability turns on, and the FSS takes effect
	// on restart, so the value never changes while the process runs.
	isAttachedDiskSnapshotProtectionEnabled bool
)

const (
	workerThreadsEnvVar     = "WORKER_THREADS_NODEVM_BATCH_ATTACH"
	defaultMaxWorkerThreads = 20
	// terminalFaultEventReason is the reason of the event recorded when a reconcile
	// fails only with terminal faults and is therefore requeued only after
	// MaxBackOffDurationForReconciler.
	terminalFaultEventReason = "NodeVmBatchAttachTerminalFault"
)

var newClientFunc = func(ctx context.Context) (kubernetes.Interface, error) {
	log := logger.GetLogger(ctx)

	// Initializes kubernetes client.
	k8sclient, err := k8s.NewClient(ctx)
	if err != nil {
		log.Errorf("Creating Kubernetes client failed. Err: %v", err)
		return nil, err
	}

	return k8sclient, nil
}

func Add(mgr manager.Manager, clusterFlavor cnstypes.CnsClusterFlavor,
	configInfo *config.ConfigurationInfo, volumeManager volumes.Manager) error {
	ctx, log := logger.GetNewContextWithLogger()
	if clusterFlavor != cnstypes.CnsClusterFlavorWorkload {
		log.Debug("Not initializing the CnsNodeVMBatchAttachment Controller as its a non-WCP CSI deployment")
		return nil
	}

	if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.SharedDiskFss) {
		log.Debug("Not initializing the CnsNodeVMBatchAttachment Controller as SharedDisk FSS is not enabled")
		return nil
	}

	// Initializes kubernetes client.
	k8sclient, err := k8s.NewClient(ctx)
	if err != nil {
		log.Errorf("Creating Kubernetes client failed. Err: %v", err)
		return err
	}

	// eventBroadcaster broadcasts events on cnsnodevmbatchattachment instances to
	// the event sink.
	eventBroadcaster := record.NewBroadcaster()
	eventBroadcaster.StartRecordingToSink(
		&typedcorev1.EventSinkImpl{
			Interface: k8sclient.CoreV1().Events(""),
		},
	)

	restClientConfig, err := k8s.GetKubeConfig(ctx)
	if err != nil {
		msg := fmt.Sprintf("Failed to initialize rest clientconfig. Error: %+v", err)
		log.Error(msg)
		return err
	}

	vmOperatorClient, err := k8s.NewClientForGroup(ctx, restClientConfig, vmoperatortypes.GroupName)
	if err != nil {
		msg := fmt.Sprintf("Failed to initialize vmOperatorClient. Error: %+v", err)
		log.Error(msg)
		return err
	}

	cnsOperatorClient, err := k8s.NewClientForGroup(ctx, restClientConfig, "cns.vmware.com")
	if err != nil {
		msg := fmt.Sprintf("Failed to initialize cnsOperatorClient. Error: %+v", err)
		log.Error(msg)
		return err
	}

	// If the capability gets enabled at a later point, then container
	// will be restarted and this value will be reinitialized.
	isCSIBackupAPIEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.CSI_Backup_API)

	var cbtClient client.Client
	if isCSIBackupAPIEnabled {
		cbtScheme := runtime.NewScheme()
		if schemeErr := cbtconfigv1alpha1.AddToScheme(cbtScheme); schemeErr != nil {
			log.Errorf("Adding CBTConfig scheme failed. Err: %v", schemeErr)
			return schemeErr
		}
		cbtClient, err = client.New(restClientConfig, client.Options{Scheme: cbtScheme})
		if err != nil {
			log.Errorf("Creating CBTConfig client for CBT lookup failed. Err: %v", err)
			return err
		}
	}

	// cryptoClient reads from the apiserver directly, so that it does not depend on the
	// manager's cache having informers for the objects it looks up.
	cryptoClient, err := crypto.NewClientWithConfig(ctx, restClientConfig)
	if err != nil {
		log.Errorf("Creating crypto client failed. Err: %v", err)
		return err
	}

	// The snapshot client is needed only to tell whether a snapshot marker on a PVC is still live, which
	// matters only when the capability and the FSS are on. If the capability gets enabled at a later point,
	// the container is restarted and the client is created then.
	isAttachedDiskSnapshotProtectionEnabled =
		commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.SupportsAttachedDiskSnapshotProtection) &&
			commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.AttachedVolumeSnapshotProtection)
	var snapshotClient snapclientset.Interface
	if isAttachedDiskSnapshotProtectionEnabled {
		snapshotClient, err = k8s.NewSnapshotterClient(ctx)
		if err != nil {
			log.Errorf("Creating snapshot client failed. Err: %v", err)
			return err
		}
		log.Info("Created the VolumeSnapshotContent client for snapshot marker checks")
	} else {
		log.Infof("Not creating the VolumeSnapshotContent client as the %s capability or the %s FSS is not enabled",
			common.SupportsAttachedDiskSnapshotProtection, common.AttachedVolumeSnapshotProtection)
	}

	recorder := eventBroadcaster.NewRecorder(mgr.GetScheme(), v1.EventSource{Component: cnsoperatorapis.GroupName})
	return add(mgr, newReconciler(mgr, configInfo, volumeManager, vmOperatorClient, cnsOperatorClient,
		recorder, cbtClient, cryptoClient, snapshotClient))
}

func newReconciler(mgr manager.Manager, configInfo *config.ConfigurationInfo,
	volumeManager volumes.Manager, vmOperatorClient client.Client,
	cnsOperatorClient client.Client,
	recorder record.EventRecorder, cbtClient client.Client,
	cryptoClient crypto.Client, snapshotClient snapclientset.Interface) reconcile.Reconciler {
	return &Reconciler{client: mgr.GetClient(),
		scheme:     mgr.GetScheme(),
		configInfo: configInfo, volumeManager: volumeManager,
		vmOperatorClient:  vmOperatorClient,
		cnsOperatorClient: cnsOperatorClient,
		recorder:          recorder,
		cbtClient:         cbtClient,
		cryptoClient:      cryptoClient,
		snapshotClient:    snapshotClient,
		instanceLock:      sync.Map{}}
}

// add adds this package's controller to the provided manager.
func add(mgr manager.Manager, r reconcile.Reconciler) error {
	ctx, log := logger.GetNewContextWithLogger()

	maxWorkerThreads := util.GetMaxWorkerThreads(ctx,
		workerThreadsEnvVar, defaultMaxWorkerThreads)
	// Create a new controller.
	err := ctrl.NewControllerManagedBy(mgr).
		Named("cnsnodevmbatchattachment-controller").
		For(&v1alpha1.CnsNodeVMBatchAttachment{}).
		WithEventFilter(predicate.GenerationChangedPredicate{}).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: maxWorkerThreads,
		}).
		Complete(r)
	if err != nil {
		log.Errorf("Failed to build application controller. Err: %v", err)
		return err
	}

	backOffDuration = make(map[types.NamespacedName]time.Duration)
	return nil
}

// Reconciler reconciles a CnsNodeVMBatchAttachment object.
type Reconciler struct {
	// This client, initialized using mgr.Client() above, is a split client
	// that reads objects from the cache and writes to the apiserver
	client            client.Client
	scheme            *runtime.Scheme
	configInfo        *config.ConfigurationInfo
	volumeManager     volumes.Manager
	vmOperatorClient  client.Client
	cnsOperatorClient client.Client
	recorder          record.EventRecorder
	// cbtClient is set when isCSIBackupAPIEnabled (CSI_Backup_API FSS on); used for
	// namespace-scoped CBTConfig lookups before batch attach.
	cbtClient client.Client
	// cryptoClient is used to tell whether the storage policy backing a PVC's volume encrypts.
	cryptoClient crypto.Client
	// snapshotClient reads VolumeSnapshotContents to tell whether a snapshot marker on a PVC is still
	// live. It is nil when the supports_attached_disk_snapshot_protection capability or the
	// attached-volume-snapshot-protection FSS is off. The syncer restarts when the capability turns on and
	// the FSS takes effect on restart, so the value never changes while the process runs.
	snapshotClient snapclientset.Interface
	// instanceLock to ensure that for an instance we have only
	// one reconciliation at a time.
	instanceLock sync.Map
	// unresolvedOnlyReconciles: types.NamespacedName -> unresolvedOnlyReconcile, for the instances whose
	// last full reconcile failed only because of PVCs without a volumeID (see canSkipFullReconcile).
	// It is kept in memory only, so after a syncer restart every instance gets a full reconcile first.
	unresolvedOnlyReconciles sync.Map
}

// fullReconcileInterval is how long reconciles of an instance may be skipped after its last full
// reconcile (see canSkipFullReconcile). Once it has passed, the next reconcile is a full one again, so
// that a disk that is on the VM but not in the status, or the other way round, is still repaired while
// a PVC stays unbound.
var fullReconcileInterval = 10 * time.Minute

// unresolvedOnlyReconcile is a full reconcile of an instance that failed only because some spec PVCs
// had no volumeID.
type unresolvedOnlyReconcile struct {
	uid        types.UID
	generation int64
	at         time.Time
}

// rememberUnresolvedOnlyReconcile records that the full reconcile of instance that just ended failed
// only because of PVCs without a volumeID.
func (r *Reconciler) rememberUnresolvedOnlyReconcile(key types.NamespacedName,
	instance *v1alpha1.CnsNodeVMBatchAttachment) {
	r.unresolvedOnlyReconciles.Store(key, unresolvedOnlyReconcile{
		uid: instance.UID, generation: instance.Generation, at: time.Now()})
}

// forgetUnresolvedOnlyReconcile makes the next reconcile of the instance a full one.
func (r *Reconciler) forgetUnresolvedOnlyReconcile(key types.NamespacedName) {
	r.unresolvedOnlyReconciles.Delete(key)
}

// canSkipFullReconcile returns true, and the error to record, when the reconcile of instance can skip
// the full reconcile, which lists the disks of the VM on vCenter and holds a worker for seconds. That is
// the case only when all of these hold:
//   - The instance is not being deleted and has the CNS finalizer, so a deletion still detaches its disks.
//   - A full reconcile of the same object and generation ended less than fullReconcileInterval ago and
//     failed only because of PVCs without a volumeID. That reconcile compared the spec with the disks on
//     the VM (backing included), cleaned up PVC reservations, lowered attach intents and recorded the
//     errors in status. A spec change gives a new generation, so it always gets a full reconcile.
//   - The spec and status still show nothing to do other than waiting for those PVCs
//     (onlyUnresolvedPVCsPending). That also catches a PVC that was recreated or became resolvable
//     since, which does not change the generation.
func (r *Reconciler) canSkipFullReconcile(ctx context.Context, key types.NamespacedName,
	instance *v1alpha1.CnsNodeVMBatchAttachment) (bool, error) {
	if instance.DeletionTimestamp != nil ||
		!controllerutil.ContainsFinalizer(instance, cnsoperatortypes.CNSFinalizer) {
		return false, nil
	}
	value, ok := r.unresolvedOnlyReconciles.Load(key)
	if !ok {
		return false, nil
	}
	last, ok := value.(unresolvedOnlyReconcile)
	if !ok || last.uid != instance.UID || last.generation != instance.Generation ||
		time.Since(last.at) >= fullReconcileInterval {
		return false, nil
	}
	return onlyUnresolvedPVCsPending(ctx, instance)
}

// Reconcile over CnsNodeVMBatchAttachment CR.
// Reconcile stops when all volumes have been attached or detached successfully.
func (r *Reconciler) Reconcile(ctx context.Context,
	request reconcile.Request) (reconcile.Result, error) {
	ctx = logger.NewContextWithLogger(ctx)
	reconcileLog := logger.GetLogger(ctx)
	reconcileLog.Infof("Received Reconcile for CnsNodeVMBatchAttachment request: %q", request.NamespacedName)

	// Creating new context as kubernetes supplied context can get canceled.
	// This is required to ensure CNS operations won't get prematurely canceled by the controller runtime’s
	// internal reconcile logic.
	batchAttachCtx, cancel := context.WithTimeout(context.Background(),
		volumes.VolumeOperationTimeoutInSeconds*time.Second)
	defer cancel()

	batchAttachCtx = logger.NewContextWithLogger(batchAttachCtx)
	log := logger.GetLogger(batchAttachCtx)

	// Initialize backOffDuration for the instance, if required. Also repair an
	// invalid value left behind by an earlier reconciliation so that a failure
	// always schedules a retry.
	backOffDurationMapMutex.Lock()
	var timeout time.Duration
	if duration, exists := backOffDuration[request.NamespacedName]; !exists || duration < time.Second {
		backOffDuration[request.NamespacedName] = time.Second
	}
	timeout = backOffDuration[request.NamespacedName]
	backOffDurationMapMutex.Unlock()

	// Acquire lock for the instance.
	actual, _ := r.instanceLock.LoadOrStore(request.NamespacedName, &sync.Mutex{})
	lock, ok := actual.(*sync.Mutex)
	if !ok {
		log.Errorf("failed to cast lock for instance %s", request.NamespacedName.String())
		return reconcile.Result{RequeueAfter: timeout}, nil
	}
	lock.Lock()
	log.Infof("Acquired lock for instance %s", request.NamespacedName.String())
	defer func() {
		lock.Unlock()
		log.Infof("Released lock for instance %s", request.NamespacedName.String())
	}()

	instance := &v1alpha1.CnsNodeVMBatchAttachment{}
	err := r.client.Get(batchAttachCtx, request.NamespacedName, instance)
	if err != nil {
		if apierrors.IsNotFound(err) {
			log.Info("CnsNodeVMBatchAttachment resource not found. Ignoring since object must be deleted.")
			// Remove any backOffDuration left behind by this or an earlier
			// generation of the object, so that a recreated object with the
			// same name starts again from 1 second.
			backOffDurationMapMutex.Lock()
			delete(backOffDuration, request.NamespacedName)
			backOffDurationMapMutex.Unlock()
			r.forgetUnresolvedOnlyReconcile(request.NamespacedName)
			return reconcile.Result{}, nil
		}
		log.Errorf("Error reading the CnsNodeVMBatchAttachment with name: %q on namespace: %q. Err: %+v",
			request.Name, request.Namespace, err)
		// Error reading the object - return with err.
		return reconcile.Result{RequeueAfter: timeout}, nil
	}

	log.Debugf("Reconciling CnsNodeVMBatchAttachment with Request.Name: %q instance %q timeout %q seconds",
		request.Name, instance.Name, timeout)

	// Initialise volumeStatus if it is set to nil
	if instance.Status.VolumeStatus == nil {
		instance.Status.VolumeStatus = make([]v1alpha1.VolumeStatus, 0)
	}

	// While the only thing left is to wait for PVCs that are not bound yet (typically the boot disk that VM
	// Operator adds after power-on), do not run the full reconcile on every retry: it lists the VM's disks on
	// vCenter and holds one of the workers for seconds, which delays the first attach of other VMs. See
	// canSkipFullReconcile for when that is safe. The "failed to find volumeID for PVC" errors are still
	// recorded, in the Ready condition and in the status entries of the PVCs, so VM Operator sees them, and
	// the instance is retried with the usual backoff.
	if skip, pendingErr := r.canSkipFullReconcile(batchAttachCtx, request.NamespacedName, instance); skip {
		log.Infof("Instance %s only waits for PVCs without a volumeID. Skipping the full reconcile. Err: %v",
			request.NamespacedName.String(), pendingErr)
		unresolved, _ := unresolvedPVCErrors(pendingErr)
		for _, e := range unresolved {
			// The full reconcile recorded these already; record them again in case that status
			// update was lost. An attached PVC keeps Attached=True, as in the full reconcile.
			if !isPvcAttachedInStatus(instance, e.pvc) {
				markAttachFailed(batchAttachCtx, instance, e.pvc, "", e)
			}
		}
		return r.completeReconciliationWithError(batchAttachCtx, instance, request.NamespacedName, timeout,
			pendingErr)
	}
	// This is a full reconcile. Only its own outcome may let later reconciles skip again.
	r.forgetUnresolvedOnlyReconcile(request.NamespacedName)

	// Get the VM object for the given UUID.
	vm, err := getVmObject(batchAttachCtx, r.vmOperatorClient, r.configInfo, instance)
	if err != nil {
		return r.completeReconciliationWithError(batchAttachCtx, instance, request.NamespacedName, timeout, err)
	}

	// Initializes kubernetes client.
	k8sClient, err := newClientFunc(ctx)
	if err != nil {
		log.Errorf("Creating Kubernetes client failed. Err: %v", err)
		return r.completeReconciliationWithError(batchAttachCtx, instance, request.NamespacedName, timeout, err)
	}

	volumesToDetach := make(map[string]volumeToDetach)
	volumesToAttach := make(map[string]string)
	// attachedFCDs: the disks on the VM, as listed by getVolumesToAttachAndDetach.
	var attachedFCDs map[string]FCDBackingDetails
	// volumeErr collects per-volume problems found before attach and detach start, for example a PVC
	// that could not be looked up. They do not stop the reconcile, but they make it fail and retry.
	var volumeErr error
	// disksOnVM: the volumeIDs of all disks on the VM, including the ones the cache does not know.
	// It stays empty if the VM no longer exists.
	disksOnVM := make(map[string]bool)
	if vm == nil {
		// If VM is nil, it means it is deleted from the vCenter.
		if instance.DeletionTimestamp == nil {
			// If VM is deleted from the VC but CnsNodeVMBatchAttachment is not being deleted, it is an error.
			err := fmt.Errorf("VM with instance UUID %s was not found in vCenter, "+
				"but CnsNodeVMBatchAttachment %s is not being deleted", instance.Spec.InstanceUUID, instance.Name)
			return r.completeReconciliationWithError(batchAttachCtx, instance, request.NamespacedName, timeout, err)
		}
		// If CnsNodeVMBatchAttachment is also being deleted, then all volumes on the instance can be considered detached.
		log.Infof("VM is deleted from vCenter and instance %s deletion timestamp. Considering all volumes as detached.",
			request.NamespacedName)
	} else {
		// If VM was found on vCenter, find the volumes to be attached and detached.
		volumesToAttach, volumesToDetach, attachedFCDs, disksOnVM, volumeErr, err =
			getVolumesToAttachAndDetachWithDisksOnVM(batchAttachCtx, instance, vm, k8sClient,
				r.cnsOperatorClient)
		if err != nil {
			log.Errorf("failed to find volumes to detach for instance %s. Err: %s",
				request.NamespacedName.String(), err)
			return r.completeReconciliationWithError(batchAttachCtx, instance, request.NamespacedName, timeout, err)
		}
	}

	// Clean up PVCs reserved for an attach to this VM that was never recorded.
	var sweepErr error
	if sweepErr = sweepOrphanedPvcReservations(batchAttachCtx, k8sClient, r.cnsOperatorClient,
		instance, disksOnVM, instance.DeletionTimestamp != nil); sweepErr != nil {
		if instance.DeletionTimestamp != nil {
			// Once the instance is gone, nothing else removes this VM's annotation from these PVCs, so
			// keep the instance's finalizer and retry.
			log.Errorf("failed to clean up PVCs reserved for VM %s. Err: %s", instance.Spec.InstanceUUID, sweepErr)
			return r.completeReconciliationWithError(batchAttachCtx, instance, request.NamespacedName, timeout,
				sweepErr)
		}
		// The volumes in spec are not affected, so do not fail the reconcile. The reconcile is
		// requeued with a backoff below, as nothing else may trigger the sweep again.
		log.Warnf("failed to clean up PVCs reserved for VM %s. Will retry with a backoff. Err: %s",
			instance.Spec.InstanceUUID, sweepErr)
	}

	// If instance is being deleted and VM object is also nil,
	// It means VM is deleted from the VC, VM CR is either already deleted or is being deleted.
	// This means all volumes can be considered detached. So remove finalizer from CR instance.
	if instance.DeletionTimestamp != nil && vm == nil {
		log.Infof("Instance %s is being deleted and VM object is also deleted from VC", request.NamespacedName.String())

		patchErr := removeFinalizerFromCRDInstance(batchAttachCtx, instance, r.client, k8sClient, r.cnsOperatorClient)
		if patchErr != nil {
			log.Errorf("failed to update CnsNodeVMBatchAttachment %s. Err: %s", instance.Name, patchErr)
			return r.completeReconciliationWithError(batchAttachCtx, instance, request.NamespacedName, timeout, patchErr)
		}
		log.Infof("Successfully removed finalizer %s from instance %s",
			cnsoperatortypes.CNSFinalizer, request.NamespacedName.String())

		backOffDurationMapMutex.Lock()
		delete(backOffDuration, request.NamespacedName)
		backOffDurationMapMutex.Unlock()
		return r.completeReconciliationWithSuccess(batchAttachCtx, instance, request.NamespacedName, timeout)
	}

	// The CR is not being deleted, so call attach and detach for volumes.
	if instance.DeletionTimestamp == nil {
		// Add finalizer to CR if it does not already exist.
		if !controllerutil.ContainsFinalizer(instance, cnsoperatortypes.CNSFinalizer) {
			log.Debugf("Finalizer %s not found on instance %s. Adding it now.",
				cnsoperatortypes.CNSFinalizer, request.NamespacedName.String())
			err := k8s.PatchFinalizers(batchAttachCtx, r.client, instance,
				append(instance.Finalizers, cnsoperatortypes.CNSFinalizer))
			if err != nil {
				log.Errorf("failed to add finalizer on CRD instance %s, Err: %s", request.NamespacedName.String(), err)
				return r.completeReconciliationWithError(batchAttachCtx, instance, request.NamespacedName, timeout, err)
			}
			log.Infof("Successfully added finalizer %s on instance %s",
				cnsoperatortypes.CNSFinalizer, request.NamespacedName.String())
		}

		// Call reconcile when deletion timestamp is not set on the instance.
		err := r.reconcileInstanceWithoutDeletionTimestamp(batchAttachCtx, k8sClient, instance, volumesToDetach,
			volumesToAttach, attachedFCDs, vm)
		// Let the next reconciles skip the full reconcile only if this one failed for no other reason
		// than PVCs without a volumeID: no failed attach, detach or attach-intent update, no failed
		// PVC lookup for a detach, and no failed sweep.
		if _, onlyUnresolved := unresolvedPVCErrors(volumeErr); err == nil && sweepErr == nil &&
			volumeErr != nil && onlyUnresolved {
			r.rememberUnresolvedOnlyReconcile(request.NamespacedName, instance)
		}
		// Put volumeErr first. The condition message is trimmed when it is too long, and VM Operator
		// looks for the "failed to find volumeID" errors in it, so they must not be cut off.
		if err = errors.Join(volumeErr, err); err != nil {
			log.Errorf("failed to reconcile instance %s. Err: %s", request.NamespacedName.String(), err)
			return r.completeReconciliationWithError(batchAttachCtx, instance, request.NamespacedName, timeout, err)
		}
		result, err := r.completeReconciliationWithSuccess(batchAttachCtx, instance, request.NamespacedName, timeout)
		if sweepErr != nil && err == nil && result.RequeueAfter == 0 {
			// The volumes in spec are fine, but the sweep failed. The instance is only reconciled again
			// when its spec changes, as status updates do not trigger a reconcile, so requeue it.
			result.RequeueAfter = requeueSweepWithBackoff(request.NamespacedName, timeout)
		}
		return result, err
	}

	// If the CR itself is being deleted, then first detach all volumes in it.
	if instance.DeletionTimestamp != nil {
		log.Infof("Deletion timestamp observed on instance %s. Detaching all volumes.", request.NamespacedName.String())

		if volumeErr != nil {
			// Some disks on the VM could not be checked (see isUnmappedVolumeOfInstance). Detach the
			// others now, but keep the finalizer, so that the reconcile retries the rest.
			_, detachErr := r.processDetach(batchAttachCtx, k8sClient, vm, instance, volumesToDetach)
			err := errors.Join(volumeErr, detachErr)
			log.Errorf("failed to reconcile instance %s. Err: %s", request.NamespacedName.String(), err)
			return r.completeReconciliationWithError(batchAttachCtx, instance, request.NamespacedName, timeout, err)
		}
		// Call reconcile when deletion timestamp is set on the instance.
		err := r.reconcileInstanceWithDeletionTimestamp(batchAttachCtx, k8sClient, instance, volumesToDetach,
			disksOnVM, vm)
		if err != nil {
			log.Errorf("failed to reconcile instance %s. Err: %s", request.NamespacedName.String(), err)
			return r.completeReconciliationWithError(batchAttachCtx, instance, request.NamespacedName, timeout, err)
		}
		return r.completeReconciliationWithSuccess(batchAttachCtx, instance, request.NamespacedName, timeout)
	}

	reconcileLog.Infof("Reconcile for CnsNodeVMBatchAttachment request: %q completed.", request.NamespacedName)
	return reconcile.Result{}, nil
}

// reconcileInstanceWithDeletionTimestamp calls detach volume for all volumes present in volumesToDetach.
// As the instance is being deleted, we do not need to attach anything.
//
// The sweep that ran then skipped the PVCs whose disk was attached.
// A detach does not always clean up the PVC of its disk, for example when two disks map to one PVC
// name, and once the instance is gone nothing else would. So once all volumes are detached, the
// sweep runs again, without the disks that were detached, before the finalizer of the instance is
// removed.
func (r *Reconciler) reconcileInstanceWithDeletionTimestamp(ctx context.Context,
	k8sClient kubernetes.Interface,
	instance *v1alpha1.CnsNodeVMBatchAttachment,
	volumesToDetach map[string]volumeToDetach,
	disksOnVM map[string]bool,
	vm *cnsvsphere.VirtualMachine) error {
	log := logger.GetLogger(ctx)

	_, err := r.processDetach(ctx, k8sClient, vm, instance, volumesToDetach)
	if err != nil {
		log.Errorf("failed to detach all volumes. Err: %s", err)
		return err
	}

	if len(volumesToDetach) != 0 {
		// All volumes in volumesToDetach were detached, so they are no longer on the VM.
		remainingDisks := maps.Clone(disksOnVM)
		for volumeID := range volumesToDetach {
			delete(remainingDisks, common.CanonicalVolumeID(volumeID))
		}
		if err := sweepOrphanedPvcReservations(ctx, k8sClient, r.cnsOperatorClient, instance,
			remainingDisks, true); err != nil {
			// Once the instance is gone, nothing else removes this VM's annotation from these PVCs,
			// so keep the finalizer of the instance and retry.
			log.Errorf("failed to clean up PVCs reserved for VM %s after the detach. Err: %s",
				instance.Spec.InstanceUUID, err)
			return err
		}
	}

	// CR is being deleted and all volumes were detached successfully.
	return removeFinalizerFromCRDInstance(ctx, instance, r.client, k8sClient, r.cnsOperatorClient)
}

// reconcileInstanceWithoutDeletionTimestamp calls CNS batch attach for all volumes in instance spec
// and CNS detach for the volumes volumesToDetach.
func (r *Reconciler) reconcileInstanceWithoutDeletionTimestamp(ctx context.Context,
	k8sClient kubernetes.Interface,
	instance *v1alpha1.CnsNodeVMBatchAttachment,
	volumesToDetach map[string]volumeToDetach,
	volumesToAttach map[string]string,
	attachedFCDs map[string]FCDBackingDetails,
	vm *cnsvsphere.VirtualMachine) error {
	log := logger.GetLogger(ctx)

	var detachErr error
	// Call detach if there are some volumes which need to be detached.
	if len(volumesToDetach) != 0 {
		var failedDetaches map[string]error
		failedDetaches, detachErr = r.processDetach(ctx, k8sClient, vm, instance, volumesToDetach)
		if detachErr != nil {
			log.Errorf("failed to detach all volumes. Err: %s", detachErr)
		} else {
			log.Infof("Successfully detached all volumes %+v", volumesToDetach)
		}
		// Skip the attach of a PVC when a failed detach blocks it (see
		// skipAttachesBlockedByFailedDetaches). That is the case if:
		//   - The failed disk is the disk being attached. A PVC is in both lists when its device
		//     backing changed, so it has to be detached before it can be attached with the new
		//     backing. This also holds for multi-writer disks, as a disk cannot be attached twice
		//     to the same VM. A detach also counts as failed when the CNS detach succeeded but
		//     removing the PVC finalizer failed: the next reconcile retries that removal, and if
		//     the disk were attached again by then, it would remove the finalizer of an attached PVC.
		//   - The failed disk is still in the slot (controller and unit) where the PVC is to be
		//     attached, as vCenter rejects an attach into a slot that is in use.
		// A failed detach of any other disk, including one with the same PVC name (the disk of a
		// deleted PVC), does not block the attach. A skipped attach is retried when the instance
		// is requeued. The requeue happens only after MaxBackOffDurationForReconciler if every
		// error of the reconcile is terminal (e.g. all failed detaches hit a VM snapshot, and
		// nothing else failed). Otherwise the normal backoff is used.
		r.skipAttachesBlockedByFailedDetaches(ctx, instance, attachedFCDs, volumesToAttach, failedDetaches)
	}

	// Call batch attach for volumes.
	attachErr := r.processBatchAttach(ctx, k8sClient, vm, instance, volumesToAttach)
	if attachErr != nil {
		log.Errorf("failed to attach all volumes. Err: %+v", attachErr)
	}

	var lowerErr error
	if isAttachedDiskSnapshotProtectionEnabled {
		lowerErr = r.lowerAttachIntentsOfAttachedDisks(ctx, k8sClient, instance, attachedFCDs)
	}

	return errors.Join(attachErr, detachErr, lowerErr)
}

// lowerAttachIntentsOfAttachedDisks lowers the used-by value of each PVC in spec whose disk is attached to
// the VM with the disk mode of the spec, when the PVC still holds a value that blocks snapshots and the
// spec mode does not. Such a value is kept before an attach (see keepsStricterAttachIntent) and is
// normally lowered right after the attach. This pass lowers it when that failed, or when CSI stopped in
// between. attachedFCDs are the disks on the VM when the reconcile started.
//
// The PVCs are read from the informer cache, so a PVC that needs no change costs no API call. The VM is
// read only if a disk attached as dependent persistent may now belong to a VKS node.
func (r *Reconciler) lowerAttachIntentsOfAttachedDisks(ctx context.Context, k8sClient kubernetes.Interface,
	instance *v1alpha1.CnsNodeVMBatchAttachment, attachedFCDs map[string]FCDBackingDetails) error {
	log := logger.GetLogger(ctx)

	key, err := attachintent.UsedByVMKey(instance.Spec.InstanceUUID)
	if err != nil {
		return fmt.Errorf("failed to build the used-by annotation key for VM %s: %w",
			instance.Spec.InstanceUUID, err)
	}
	type candidate struct {
		pvcName  string
		diskMode string
	}
	var candidates []candidate
	needLabels := false
	for _, volume := range instance.Spec.Volumes {
		pvcName := volume.PersistentVolumeClaim.ClaimName
		diskMode := string(volume.PersistentVolumeClaim.DiskMode)
		volumeID, ok := commonco.ContainerOrchestratorUtility.GetVolumeIDFromPVCName(instance.Namespace, pvcName)
		if !ok {
			continue
		}
		backing, attached := attachedFCDs[common.CanonicalVolumeID(volumeID)]
		if !attached || backing.DiskMode != diskMode {
			continue
		}
		mode, err := attachintent.ModeFromDiskMode(diskMode)
		if err != nil || mode == attachintent.DependentNonPersistent {
			// A dependent nonpersistent disk always blocks snapshots, so its value is never lowered.
			continue
		}
		pvc, err := commonco.ContainerOrchestratorUtility.GetPvcObjectByName(ctx, pvcName, instance.Namespace)
		if err != nil || !attachintent.IsBlocking(pvc.Annotations[key]) {
			continue
		}
		needLabels = needLabels || mode == attachintent.DependentPersistent
		candidates = append(candidates, candidate{pvcName: pvcName, diskMode: diskMode})
	}
	if len(candidates) == 0 {
		return nil
	}

	var vmLabels map[string]string
	if needLabels {
		vmCR, err := getVmInSameNamespace(ctx, r.vmOperatorClient, instance.Name, instance.Spec.InstanceUUID,
			instance.Namespace)
		if err != nil {
			return fmt.Errorf("failed to read VM %s to check the used-by values of its PVCs: %w", instance.Name, err)
		}
		if vmCR != nil {
			vmLabels = vmCR.Labels
		}
	}

	var lowerErr error
	for _, c := range candidates {
		value, err := attachintent.BuildValueForDiskMode(c.diskMode, vmLabels)
		if err != nil || attachintent.IsBlocking(value) {
			continue
		}
		log.Infof("PVC %s/%s holds a used-by value that blocks snapshots, but its disk is attached to VM %s "+
			"with disk mode %q. Lowering the value to %q.", instance.Namespace, c.pvcName,
			instance.Spec.InstanceUUID, c.diskMode, value)
		lowerErr = errors.Join(lowerErr, lowerAttachIntentFn(ctx, k8sClient, c.pvcName, instance.Namespace,
			instance.Spec.InstanceUUID, value))
	}
	return lowerErr
}

// skipAttachesBlockedByFailedDetaches removes from volumesToAttach the PVCs that cannot be attached
// because a detach failed: the PVC's own disk is the one that failed, or the failed disk still
// occupies the slot where the PVC is to be attached. The skipped attach is recorded on the PVC's
// spec entry, with the detach error as the reason.
//
// attachedFCDs are the disks on the VM as listed at the start of the reconcile. That list is good
// enough here: a disk whose detach failed is still attached in the same slot. (A disk whose CNS
// detach worked but whose finalizer removal failed also counts as failed, so its slot is still
// seen as in use for one more reconcile, which is safe.)
func (r *Reconciler) skipAttachesBlockedByFailedDetaches(ctx context.Context,
	instance *v1alpha1.CnsNodeVMBatchAttachment, attachedFCDs map[string]FCDBackingDetails,
	volumesToAttach map[string]string, failedDetaches map[string]error) {
	log := logger.GetLogger(ctx)
	if len(failedDetaches) == 0 || len(volumesToAttach) == 0 {
		return
	}

	// failedDetaches is keyed by the VM's IDs; volumesToAttach has the IDs as the PV handles spell
	// them. Both are compared in canonical form.
	failedIDs := make(map[string]bool, len(failedDetaches))
	for volumeID := range failedDetaches {
		failedIDs[common.CanonicalVolumeID(volumeID)] = true
	}
	for _, pvc := range slices.Sorted(maps.Keys(volumesToAttach)) {
		volumeID := volumesToAttach[pvc]
		blocking := ""
		if canonicalID := common.CanonicalVolumeID(volumeID); failedIDs[canonicalID] {
			blocking = canonicalID
		} else if target, ok := specBackingOfPVC(instance, pvc); ok {
			blocking = failedDiskInSlot(target, failedIDs, attachedFCDs)
		}
		if blocking == "" {
			continue
		}
		log.Infof("Skipping attach of volume %s of PVC %s, as the detach of volume %s failed", volumeID, pvc,
			blocking)
		delete(volumesToAttach, pvc)
		// The detach error is already on the entry of the failed disk. VM Operator reads the entry
		// under the spec volume name, so record the skipped attach there too, with the reason.
		markAttachFailed(ctx, instance, pvc, volumeID,
			skippedAttachError(pvc, volumeID, blocking, failedDetaches[blocking]))
	}
}

// isPvcAttachedInStatus returns true if the PVC's status entry (the one under its spec volume
// name) is for this PVC and is Attached=True.
func isPvcAttachedInStatus(instance *v1alpha1.CnsNodeVMBatchAttachment, pvc string) bool {
	for _, volume := range instance.Spec.Volumes {
		if volume.PersistentVolumeClaim.ClaimName != pvc {
			continue
		}
		for i := range instance.Status.VolumeStatus {
			volumeStatus := &instance.Status.VolumeStatus[i]
			if volumeStatus.Name == volume.Name && volumeStatus.PersistentVolumeClaim.ClaimName == pvc {
				return conditions.IsTrue(&volumeStatus.PersistentVolumeClaim, v1alpha1.ConditionAttached)
			}
		}
		return false
	}
	return false
}

// skippedAttachError is the error recorded on the spec entry of PVC pvc when the attach of its volume
// volumeID is skipped because a detach did not complete. blockingVolumeID is the disk whose detach
// did not complete:
//   - volumeID itself: the disk is still attached with its old backing, so it cannot be attached
//     with the new one yet;
//   - another disk: it is still in the slot (controller and unit) where volumeID is to be attached;
//   - "": the disk is not known.
func skippedAttachError(pvc, volumeID, blockingVolumeID string, detachErr error) error {
	switch blockingVolumeID {
	case volumeID:
		return fmt.Errorf("volume %s of PVC %s is not attached yet with its new backing, as its detach "+
			"did not complete: %w", volumeID, pvc, detachErr)
	case "":
		return fmt.Errorf("volume %s of PVC %s is not attached yet, as a detach for the PVC did not "+
			"complete: %w", volumeID, pvc, detachErr)
	default:
		return fmt.Errorf("volume %s of PVC %s is not attached yet, as volume %s, which is still in its "+
			"slot, could not be detached: %w", volumeID, pvc, blockingVolumeID, detachErr)
	}
}

// markAttachFailed sets Attached=False with err on the PVC's status entry under its spec volume
// name, which is where VM Operator looks.
func markAttachFailed(ctx context.Context, instance *v1alpha1.CnsNodeVMBatchAttachment,
	pvc, volumeID string, err error) {
	markAttachNotDone(ctx, instance, pvc, volumeID, err, v1alpha1.ReasonAttachFailed)
}

// markAttachNotDone sets the Attached condition of the PVC's status entry to False with the given
// reason and the error as the message.
func markAttachNotDone(ctx context.Context, instance *v1alpha1.CnsNodeVMBatchAttachment,
	pvc, volumeID string, err error, reason string) {
	log := logger.GetLogger(ctx)

	for _, volume := range instance.Spec.Volumes {
		if volume.PersistentVolumeClaim.ClaimName != pvc {
			continue
		}
		updateInstanceVolumeStatus(ctx, instance, volume.Name, pvc, volumeID, "", err,
			v1alpha1.ConditionAttached, reason)
		return
	}
	log.Infof("PVC %s not found in spec of instance %s. Not recording its failed attach.",
		pvc, instance.Name)
}

// processDetach detaches each of the volumes in volumesToDetach by calling CNS DetachVolume API.
// It returns the volumes whose detach failed (volumeID -> error). If it fails before detaching
// anything, every volume is returned as failed, so the caller does not think they were detached.
// If a failed detach was terminal, the returned error is a volumes.TerminalError.
func (r *Reconciler) processDetach(ctx context.Context,
	k8sClient kubernetes.Interface,
	vm *cnsvsphere.VirtualMachine,
	instance *v1alpha1.CnsNodeVMBatchAttachment,
	volumesToDetach map[string]volumeToDetach) (map[string]error, error) {
	log := logger.GetLogger(ctx)

	if len(volumesToDetach) == 0 {
		log.Infof("No volumes to detach from VM %q", instance.Spec.InstanceUUID)
		return nil, nil
	}

	// Validate if the VM is present in the same namespace as the batchattach instance/volumes.
	// This is to prevent any cross namespace attacks.
	isPresentInSameNamespace, err := isVmInSameNamespace(ctx, r.vmOperatorClient, instance.Name,
		instance.Spec.InstanceUUID, instance.Namespace)
	if err != nil {
		return volumeErrors(volumesToDetach, err), err
	}

	if !isPresentInSameNamespace {
		err = fmt.Errorf("failed to find VM with instance UUID %s in namespace %s",
			instance.Spec.InstanceUUID, instance.Namespace)
		return volumeErrors(volumesToDetach, err), err
	}

	log.Debugf("Calling detach volume for volumes %+v", volumesToDetach)

	volumesThatFailedToDetach, terminalCauses := r.detachVolumes(ctx, k8sClient, vm, volumesToDetach, instance)

	var overallErr error
	if len(volumesThatFailedToDetach) != 0 {
		labels := make([]string, 0, len(volumesThatFailedToDetach))
		for volumeID := range volumesThatFailedToDetach {
			labels = append(labels, volumesToDetach[volumeID].label(volumeID))
		}
		sort.Strings(labels)
		overallErr = errors.New("failed to detach volumes: " + strings.Join(labels, ", "))
		if len(terminalCauses) == len(volumesThatFailedToDetach) {
			// None of the failed detaches can succeed on a retry.
			overallErr = &volumes.TerminalError{Cause: joinDistinctCauses(terminalCauses), Err: overallErr}
		}
		log.Error(overallErr)
	}

	return volumesThatFailedToDetach, overallErr
}

// volumeErrors returns err for every volume in volumesToDetach.
func volumeErrors(volumesToDetach map[string]volumeToDetach, err error) map[string]error {
	errs := make(map[string]error, len(volumesToDetach))
	for volumeID := range volumesToDetach {
		errs[volumeID] = err
	}
	return errs
}

// joinDistinctCauses returns the distinct causes in causesByVolumeID, sorted and comma separated.
func joinDistinctCauses(causesByVolumeID map[string]string) string {
	seen := make(map[string]bool, len(causesByVolumeID))
	causes := make([]string, 0, len(causesByVolumeID))
	for _, cause := range causesByVolumeID {
		if !seen[cause] {
			seen[cause] = true
			causes = append(causes, cause)
		}
	}
	sort.Strings(causes)
	return strings.Join(causes, ", ")
}

// terminalErrorCause returns the cause of err and true if err is a terminal error.
func terminalErrorCause(err error) (string, bool) {
	if !volumes.IsTerminalError(err) {
		return "", false
	}
	var terminalErr *volumes.TerminalError
	if errors.As(err, &terminalErr) {
		return terminalErr.Cause, true
	}
	return "", true
}

// detachVolumes calls CNS DetachVolume for each volume in volumesToDetach (keyed by volumeID).
//
// After a successful detach:
//   - cleanUpPVC set: remove this VM's used-by annotation and the protection finalizer from the PVC,
//     then remove the volume's status entries (see removeFinalizerAndStatusEntry).
//   - cleanUpPVC not set: do not touch the PVC (it is unknown, or it is now a different PVC), and
//     only remove the volume's status entries.
//
// While the instance is being deleted, entries of volumes without cleanUpPVC are kept, so that
// removeFinalizerFromCRDInstance can clean up their PVCs once all detaches are done. It only finds
// PVCs that are in the spec or status of the instance. A disk whose PVC is in neither (e.g. a disk
// the cache does not know, detached by volumeID) is detached without touching any PVC. If such a
// PVC still exists, it keeps this VM's used-by annotation and its finalizer.
// cleanupOrphanedBatchAttachPVCs only removes that finalizer once the PVC is being deleted, and
// never removes the annotation.
//
// It returns the failed volumes (volumeID -> error) and, for terminal failures, their causes.
func (r *Reconciler) detachVolumes(ctx context.Context,
	k8sClient kubernetes.Interface,
	vm *cnsvsphere.VirtualMachine, volumesToDetach map[string]volumeToDetach,
	instance *v1alpha1.CnsNodeVMBatchAttachment) (map[string]error, map[string]string) {
	log := logger.GetLogger(ctx)

	// volumesThatFailedToDetach: volumeID -> detach error.
	volumesThatFailedToDetach := make(map[string]error)
	// terminalCauses: volumeID -> cause, for detaches that failed with a terminal fault.
	terminalCauses := make(map[string]string)

	for _, volumeID := range slices.Sorted(maps.Keys(volumesToDetach)) {
		volume := volumesToDetach[volumeID]
		log.Infof("Detach call started for volume %s of PVC %q in namespace %s for instance %s",
			volumeID, volume.pvc, instance.Namespace, instance.Name)

		// Call CNS DetachVolume
		faulttype, detachErr := r.volumeManager.DetachVolume(ctx, vm, volumeID)
		// If the VM no longer exists, the disk is no longer attached to it, so treat it as detached.
		if detachErr != nil && cnsvsphere.IsManagedObjectNotFound(detachErr, vm.VirtualMachine.Reference()) {
			log.Infof("Found a managed object not found fault for vm: %+v", vm)
			detachErr = nil
		}
		if detachErr != nil {
			log.Errorf("failed to detach volume %s of PVC %q from VM %s. Fault: %s Err: %s",
				volumeID, volume.pvc, instance.Spec.InstanceUUID, faulttype, detachErr)
			reason := v1alpha1.ReasonDetachFailed
			if cause, terminal := terminalErrorCause(detachErr); terminal {
				reason = v1alpha1.ReasonDetachFailedTerminal
				terminalCauses[volumeID] = cause
			}
			markDetachFailed(ctx, instance, volumeID, volume, detachErr, reason)
			volumesThatFailedToDetach[volumeID] = detachErr
			continue
		}

		if !volume.cleanUpPVC {
			log.Infof("Detached volume %s of PVC %q from VM %s. The PVC is not updated.",
				volumeID, volume.pvc, instance.Spec.InstanceUUID)
			if instance.DeletionTimestamp == nil {
				deleteVolumeEntriesByVolumeIDFromStatus(volumeID, instance)
			}
			continue
		}
		// The detach succeeded, so clean up the PVC.
		removeFinalizerAndStatusEntry(ctx, k8sClient, r.cnsOperatorClient,
			instance, volumeID, volume, volumesThatFailedToDetach)
		log.Infof("Detach call ended for volume %s of PVC %s in namespace %s for instance %s",
			volumeID, volume.pvc, instance.Namespace, instance.Name)
	}

	// Send back list of volumes which failed to detach, and the causes of the terminal failures.
	return volumesThatFailedToDetach, terminalCauses
}

// markDetachFailed sets Detached=False with err on the status entries of volumeID.
//
// If no entry has this volumeID, it falls back to an entry of the PVC that has no CnsVolumeID yet
// (preferring a ":detaching" one). Entries of the PVC that have a different CnsVolumeID are never
// used: they belong to another disk with the same PVC name, for example the disk of a recreated
// PVC, and must not show this disk's error. If there is no such entry, the error is only reported
// in the instance's Ready condition.
func markDetachFailed(ctx context.Context, instance *v1alpha1.CnsNodeVMBatchAttachment, volumeID string,
	volume volumeToDetach, err error, reason string) {
	log := logger.GetLogger(ctx)

	found := false
	for _, entry := range instance.Status.VolumeStatus {
		if !common.SameVolumeID(entry.PersistentVolumeClaim.CnsVolumeID, volumeID) {
			continue
		}
		found = true
		updateInstanceVolumeStatus(ctx, instance, entry.Name, entry.PersistentVolumeClaim.ClaimName,
			"", "", err, v1alpha1.ConditionDetached, reason)
	}
	if found || volume.pvc == "" {
		return
	}

	fallback := ""
	for _, entry := range instance.Status.VolumeStatus {
		if entry.PersistentVolumeClaim.ClaimName != volume.pvc || entry.PersistentVolumeClaim.CnsVolumeID != "" ||
			isSpecEntryOfPVC(instance, entry.Name, volume.pvc) {
			continue
		}
		if fallback == "" || strings.HasSuffix(entry.Name, detachSuffix) {
			fallback = entry.Name
		}
	}
	if fallback == "" {
		log.Infof("No status entry for volume %s of PVC %s to record its detach error in", volumeID, volume.pvc)
		return
	}
	updateInstanceVolumeStatus(ctx, instance, fallback, volume.pvc, "", "", err,
		v1alpha1.ConditionDetached, reason)
}

// removeFinalizerAndStatusEntry runs after volumeID was detached. It removes this VM's used-by
// annotation and the protection finalizer from the PVC, then removes the status entries of the
// volume (see deleteVolumeFromStatus).
//
// If the PVC with that name is now bound to a different volume, the original PVC was deleted and a
// new one was created with the same name. The new PVC is left alone, and only the entries of
// volumeID are removed.
//
// If the finalizer cannot be removed, the volume is added to volumesThatFailedToDetach so that the
// next reconcile tries again.
func removeFinalizerAndStatusEntry(ctx context.Context, k8sClient kubernetes.Interface,
	cnsOperatorClient client.Client,
	instance *v1alpha1.CnsNodeVMBatchAttachment, volumeID string, volume volumeToDetach,
	volumesThatFailedToDetach map[string]error) {
	log := logger.GetLogger(ctx)
	pvc := volume.pvc

	// Check again right before changing the PVC, as the cache used earlier can be stale.
	if pvcBoundToOtherVolume(ctx, k8sClient, pvc, instance.Namespace, volumeID) {
		log.Infof("Detached volume %s from VM %s. PVC %s is now bound to another volume, so its finalizer "+
			"is not removed.", volumeID, instance.Spec.InstanceUUID, pvc)
		deleteVolumeEntriesByVolumeIDFromStatus(volumeID, instance)
		return
	}

	err := removePvcFinalizer(ctx, k8sClient, cnsOperatorClient,
		pvc, instance.Namespace, instance.Spec.InstanceUUID)
	if err != nil {
		log.Errorf("failed to remove finalizer from PVC %s. Err: %s", pvc, err)
		markDetachFailed(ctx, instance, volumeID, volume, err, v1alpha1.ReasonDetachFailed)
		volumesThatFailedToDetach[volumeID] = err
		return
	}
	// Remove the status entries of this disk. Entries of other disks with the same PVC name stay.
	deleteVolumeFromStatus(pvc, volumeID, instance)
	log.Infof("Successfully detached volume %s of PVC %s from VM %s", volumeID, pvc, instance.Spec.InstanceUUID)
}

// processBatchAttach first constructs the batch attach volume request for all volumes in instance spec
// and then calls CNS batch attach for them.
func (r *Reconciler) processBatchAttach(ctx context.Context, k8sClient kubernetes.Interface,
	vm *cnsvsphere.VirtualMachine,
	instance *v1alpha1.CnsNodeVMBatchAttachment,
	volumesToAttach map[string]string) error {
	log := logger.GetLogger(ctx)

	if len(instance.Spec.Volumes) == 0 || len(volumesToAttach) == 0 {
		log.Infof("No volumes to attach to VM %q", instance.Spec.InstanceUUID)
		return nil
	}

	// Validate if the VM is present in the same namespace as the batchattach instance/volumes.
	// This is to prevent any cross namespace attacks. The VM's labels are also what tells whether it is
	// a VKS node, and they are trusted only because its instance UUID matched.
	vmCR, err := getVmInSameNamespace(ctx, r.vmOperatorClient, instance.Name,
		instance.Spec.InstanceUUID, instance.Namespace)
	if err != nil {
		return err
	}

	if vmCR == nil {
		return fmt.Errorf("failed to find VM with instance UUID %s in namespace %s", instance.Spec.InstanceUUID,
			instance.Namespace)
	}

	// Build the batch attach request. A PVC that cannot be found is left out, with its error recorded
	// in its status, so the other volumes are still attached.
	batch := constructBatchAttachRequest(ctx, r.cryptoClient, volumesToAttach, instance)
	pvcsInAttachList, volumeIdsInAttachList, batchAttachRequest, unresolvedPVCs := batch.pvcsInSpec,
		batch.volumeIdsInSpec, batch.batchAttachRequest, batch.unresolvedPVCs
	var unresolvedErr error
	for _, pvc := range slices.Sorted(maps.Keys(unresolvedPVCs)) {
		markAttachFailed(ctx, instance, pvc, volumesToAttach[pvc], unresolvedPVCs[pvc])
		unresolvedErr = errors.Join(unresolvedErr, unresolvedPVCs[pvc])
	}
	if len(batchAttachRequest) == 0 {
		log.Infof("No volumes left to attach to VM %q", instance.Spec.InstanceUUID)
		return unresolvedErr
	}

	// Reserve each PVC (this VM's used-by annotation and the CNS PVC protection finalizer) before its
	// disk is attached, so that the PVC cannot be deleted while the attach may be in flight. A PVC
	// that cannot be reserved, for example because it is being deleted, is left out of the attach
	// and marked AttachFailed. The finalizer is not removed if the attach fails: a PVC in spec stays
	// protected, and the detach, stale-entry, CR-deletion and orphan-sweep paths remove it once the
	// volume leaves spec. Removing it on an ambiguous failure could strip it from an attached disk.
	// With attached-disk snapshot protection enabled, a volume whose disk mode conflicts
	// with a snapshot that is still being taken is left out too, and marked WaitingForSnapshot.
	reservationErrs, lowerAfterAttach := r.reservePvcsForAttach(ctx, k8sClient, instance, batchAttachRequest,
		volumeIdsInAttachList, batch.pvcIdentities, vmCR.Labels)
	var reservationErr error
	reserved := make([]volumes.BatchAttachRequest, 0, len(batchAttachRequest))
	for _, req := range batchAttachRequest {
		pvcName := volumeIdsInAttachList[common.CanonicalVolumeID(req.VolumeID)]
		if err, failed := reservationErrs[pvcName]; failed {
			var waitErr *waitingForSnapshotError
			if errors.As(err, &waitErr) {
				log.Infof("Not attaching volume %s of PVC %s to VM %s yet, as a snapshot of its disk is still "+
					"being taken. Will retry. Err: %v", req.VolumeID, pvcName, instance.Spec.InstanceUUID, err)
				markAttachNotDone(ctx, instance, pvcName, req.VolumeID, err, v1alpha1.ReasonWaitingForSnapshot)
			} else {
				log.Errorf("failed to reserve PVC %s for attach to VM %s. Err: %v", pvcName,
					instance.Spec.InstanceUUID, err)
				markAttachFailed(ctx, instance, pvcName, req.VolumeID, err)
			}
			reservationErr = errors.Join(reservationErr, err)
			continue
		}
		reserved = append(reserved, req)
	}
	batchAttachRequest = reserved
	if len(batchAttachRequest) == 0 {
		log.Infof("No volumes left to attach to VM %q", instance.Spec.InstanceUUID)
		return errors.Join(reservationErr, unresolvedErr)
	}

	// Manage CBT for each volume before batch attach.
	batchVolumeIDs := make([]string, 0, len(batchAttachRequest))
	for _, req := range batchAttachRequest {
		if req.SharingMode != string(v1alpha1.SharingMultiWriter) {
			batchVolumeIDs = append(batchVolumeIDs, req.VolumeID)
		} else {
			log.Infof("Skipping CBT state sync for shared disk volume %s", req.VolumeID)
		}
	}

	if len(batchVolumeIDs) > 0 && isCSIBackupAPIEnabled && r.cbtClient != nil {
		common.SyncVolumeCBTState(ctx, r.cbtClient, instance.Namespace,
			r.volumeManager, batchVolumeIDs...)
	}

	// Call CNS AttachVolume
	batchAttachResult, faultType, attachErr := r.volumeManager.BatchAttachVolumes(ctx, vm, batchAttachRequest)
	if attachErr != nil {
		log.Errorf("failed to attach all volumes. Fault: %s", faultType)
	} else {
		log.Infof("Successfully attached all volumes")
	}

	// Update instance based on the result of BatchAttach. gotResult is keyed canonically.
	gotResult := make(map[string]bool, len(batchAttachResult))
	for _, result := range batchAttachResult {
		// volumeIdsInAttachList is keyed canonically; CNS may return the ID in the spelling it was sent.
		pvcName, ok := volumeIdsInAttachList[common.CanonicalVolumeID(result.VolumeID)]
		if !ok {
			log.Errorf("failed to get pvcName for volumeID %s", result.VolumeID)
			return fmt.Errorf("CNS returned a result for volume %s that does not map to a PVC in spec.volumes",
				result.VolumeID)
		}
		volumeName, ok := pvcsInAttachList[pvcName]
		if !ok {
			log.Errorf("failed to get volumeName for pvc %s", pvcName)
			return fmt.Errorf("failed to get volumeName for pvc %s", pvcName)
		}
		gotResult[common.CanonicalVolumeID(result.VolumeID)] = true

		reason := v1alpha1.ReasonAttachFailed
		if result.Error == nil {
			reason = ""
		}
		updateInstanceVolumeStatus(ctx, instance, volumeName, pvcName, result.VolumeID, result.DiskUUID,
			result.Error, v1alpha1.ConditionAttached, reason)
	}

	// A requested volume without a result of its own (e.g. the whole batch call failed) gets an
	// AttachFailed entry. Without it, the reserved PVC has no status entry, and if the volume is then
	// removed from spec, its annotation and finalizer are left behind.
	//
	// Whether the disk got attached is not known. BatchAttachVolumes returns no results when it fails
	// after the CNS task was submitted (e.g. waiting for the task times out, or its results cannot be
	// read), and the task may still have attached the disk. So the reservation is kept, and the next
	// reconcile sorts it out:
	//   - Volume still in spec: getVolumesToAttach adds a spec PVC whose status entry is failed, even
	//     if its disk is attached, so CnsAttach is called again and the entry becomes Attached.
	//   - Volume removed from spec: If its disk is attached, the detach
	//     path detaches it. If not, the stale-entry path removes the entry. Either way, this VM's
	//     annotation and the finalizer are removed from the PVC.
	var noResultErrs error
	for _, req := range batchAttachRequest {
		if gotResult[common.CanonicalVolumeID(req.VolumeID)] {
			continue
		}
		pvcName := volumeIdsInAttachList[common.CanonicalVolumeID(req.VolumeID)]
		noResultErr := fmt.Errorf("no attach result for volume %s of PVC %s from CNS batch attach",
			req.VolumeID, pvcName)
		if attachErr != nil {
			noResultErr = fmt.Errorf("%w: %w", noResultErr, attachErr)
		}
		log.Error(noResultErr)
		updateInstanceVolumeStatus(ctx, instance, pvcsInAttachList[pvcName], pvcName, req.VolumeID, "",
			noResultErr, v1alpha1.ConditionAttached, v1alpha1.ReasonAttachFailed)
		noResultErrs = errors.Join(noResultErrs, noResultErr)
	}
	if attachErr != nil {
		// The error of each volume without a result contains attachErr.
		noResultErrs = nil
	}

	// A PVC that kept a value blocking snapshots gets the value of this attach now that CNS reports its
	// disk attached with the new disk mode. If that fails, the volume stays Attached, the reconcile is
	// retried, and lowerAttachIntentsOfAttachedDisks lowers it then.
	var lowerErr error
	if isAttachedDiskSnapshotProtectionEnabled && len(lowerAfterAttach) > 0 {
		lowerErr = lowerAttachIntentsAfterAttach(ctx, k8sClient, instance, batchAttachResult,
			volumeIdsInAttachList, lowerAfterAttach)
	}
	return errors.Join(attachErr, noResultErrs, reservationErr, unresolvedErr, lowerErr)
}

// lowerAttachIntentsAfterAttach lowers the used-by value of each PVC in lowerTo (PVC -> value) whose disk
// CNS reported attached. Volumes that failed or got no result keep the stricter value.
func lowerAttachIntentsAfterAttach(ctx context.Context, k8sClient kubernetes.Interface,
	instance *v1alpha1.CnsNodeVMBatchAttachment, results []volumes.BatchAttachResult,
	volumeIDToPVC map[string]string, lowerTo map[string]string) error {
	var lowerErr error
	for _, result := range results {
		if result.Error != nil {
			continue
		}
		pvcName := volumeIDToPVC[common.CanonicalVolumeID(result.VolumeID)]
		value, ok := lowerTo[pvcName]
		if !ok {
			continue
		}
		lowerErr = errors.Join(lowerErr, lowerAttachIntentFn(ctx, k8sClient, pvcName, instance.Namespace,
			instance.Spec.InstanceUUID, value))
	}
	return lowerErr
}

// reservePvcsForAttach reserves the PVCs of batchAttachRequest for this VM (see reservePvcForAttach,
// and reservePvcWithAttachIntent when attached-disk snapshot protection is enabled).
// vmLabels are the labels of the VM, used to tell whether it is a VKS node. It returns the PVCs that
// could not be reserved (PVC -> error), and the PVCs that kept a used-by value blocking snapshots
// (PVC -> value of this attach), which is written once CNS reports the disk attached.
//
// PVCs are processed concurrently (up to maxConcurrentPVCFinalizers at a time), as each PVC holds
// its own PVC lock and the API calls are independent.
func (r *Reconciler) reservePvcsForAttach(ctx context.Context, k8sClient kubernetes.Interface,
	instance *v1alpha1.CnsNodeVMBatchAttachment, batchAttachRequest []volumes.BatchAttachRequest,
	volumeIDToPVC map[string]string, identities map[string]pvcIdentity,
	vmLabels map[string]string) (map[string]error, map[string]string) {
	type reservation struct {
		pvcName string
		// lowerTo is the value of this attach, set when the PVC kept a value blocking snapshots.
		lowerTo string
		err     error
	}
	results := make(chan reservation, len(batchAttachRequest))
	sem := make(chan struct{}, maxConcurrentPVCFinalizers)
	var wg sync.WaitGroup
	for _, req := range batchAttachRequest {
		pvcName := volumeIDToPVC[common.CanonicalVolumeID(req.VolumeID)]
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			if !isAttachedDiskSnapshotProtectionEnabled {
				results <- reservation{pvcName: pvcName, err: reservePvcForAttachFn(ctx, k8sClient, pvcName,
					instance.Namespace, instance.Spec.InstanceUUID, identities[pvcName])}
				return
			}
			lowerTo, err := r.reservePvcWithAttachIntentForRequest(ctx, k8sClient, instance, req, pvcName,
				identities[pvcName], vmLabels)
			results <- reservation{pvcName: pvcName, lowerTo: lowerTo, err: err}
		}()
	}
	go func() { wg.Wait(); close(results) }()

	failed := make(map[string]error)
	lowerAfterAttach := make(map[string]string)
	for res := range results {
		if res.err != nil {
			failed[res.pvcName] = res.err
			continue
		}
		if res.lowerTo != "" {
			lowerAfterAttach[res.pvcName] = res.lowerTo
		}
	}
	return failed, lowerAfterAttach
}

// reservePvcWithAttachIntentForRequest works out the used-by value for the attach request (its disk
// mode, and whether the VM is a VKS node) and reserves the PVC with it. It is used only when the
// attached-disk snapshot protection is enabled. lowerTo is the value of this attach if the PVC
// kept a value blocking snapshots, and "" otherwise.
func (r *Reconciler) reservePvcWithAttachIntentForRequest(ctx context.Context, k8sClient kubernetes.Interface,
	instance *v1alpha1.CnsNodeVMBatchAttachment, req volumes.BatchAttachRequest, pvcName string,
	want pvcIdentity, vmLabels map[string]string) (lowerTo string, err error) {
	log := logger.GetLogger(ctx)

	value, err := attachintent.BuildValueForDiskMode(req.DiskMode, vmLabels)
	if err != nil {
		return "", fmt.Errorf("failed to work out the used-by annotation value of PVC %s/%s for VM %s: %w",
			instance.Namespace, pvcName, instance.Spec.InstanceUUID, err)
	}
	if r.snapshotClient == nil {
		// The client is created at startup whenever the protection is enabled, so this is not expected.
		// Without it, a running snapshot cannot be ruled out, so the disk is not attached.
		return "", fmt.Errorf("cannot check snapshots of PVC %s/%s before attaching its disk to VM %s: "+
			"the VolumeSnapshotContent client is not initialized", instance.Namespace, pvcName,
			instance.Spec.InstanceUUID)
	}
	log.Infof("Used-by value for PVC %s/%s on VM %s is %q (disk mode %q, VKS node %t)", instance.Namespace,
		pvcName, instance.Spec.InstanceUUID, value, req.DiskMode, attachintent.IsVKSNode(vmLabels))
	keptStricter, err := reservePvcWithAttachIntentFn(ctx, k8sClient, r.snapshotClient.SnapshotV1(), pvcName,
		instance.Namespace, instance.Spec.InstanceUUID, want, value)
	if err != nil || !keptStricter {
		return "", err
	}
	return value, nil
}

// recordEvent records the event, sets the backOffDuration for the instance
// appropriately and logs the message.
func recordEvent(ctx context.Context, r *Reconciler,
	instance *v1alpha1.CnsNodeVMBatchAttachment, eventtype string, msg string) {
	log := logger.GetLogger(ctx)
	namespacedName := types.NamespacedName{
		Name:      instance.Name,
		Namespace: instance.Namespace,
	}

	log.Infof("Event type %s", eventtype)
	switch eventtype {
	case v1.EventTypeWarning:
		// Double backOff duration.
		backOffDurationMapMutex.Lock()
		currentBackOffDuration := backOffDuration[namespacedName]
		if currentBackOffDuration < time.Second {
			currentBackOffDuration = time.Second
		}
		backOffDuration[namespacedName] = min(currentBackOffDuration*2,
			cnsoperatortypes.MaxBackOffDurationForReconciler)
		backOffDurationMapMutex.Unlock()
		r.recorder.Event(instance, v1.EventTypeWarning, "NodeVmBatchAttachFailed", msg)
	case v1.EventTypeNormal:
		// backOffDuration for the instance is removed by completeReconciliationWithSuccess;
		r.recorder.Event(instance, v1.EventTypeNormal, "NodeVmBatchAttachSucceeded", msg)
	}
}

// requeueSweepWithBackoff returns how long to wait before the next reconcile of an instance whose
// reconcile succeeded but whose sweep failed, and doubles the backoff for the one after that, up to
// MaxBackOffDurationForReconciler, like a failed reconcile does.
func requeueSweepWithBackoff(namespacedName types.NamespacedName, timeout time.Duration) time.Duration {
	timeout = max(timeout, time.Second)
	backOffDurationMapMutex.Lock()
	defer backOffDurationMapMutex.Unlock()
	backOffDuration[namespacedName] = min(timeout*2, cnsoperatortypes.MaxBackOffDurationForReconciler)
	return timeout
}

// completeReconciliationWithSuccess updates the instance with success and records successful event as well.
func (r *Reconciler) completeReconciliationWithSuccess(ctx context.Context, instance *v1alpha1.CnsNodeVMBatchAttachment,
	namespaceName types.NamespacedName, timeout time.Duration) (reconcile.Result, error) {
	log := logger.GetLogger(ctx)

	conditions.MarkTrue(instance, v1alpha1.ConditionReady)

	updateErr := updateInstanceStatus(ctx, r.client, instance)
	if updateErr != nil {
		recordEvent(ctx, r, instance, v1.EventTypeWarning, updateErr.Error())
		log.Errorf("failed to update CnsNodeVMBatchAttachment %s. Err: %s", namespaceName, updateErr)
		return reconcile.Result{RequeueAfter: timeout}, nil
	}

	backOffDurationMapMutex.Lock()
	delete(backOffDuration, namespaceName)
	backOffDurationMapMutex.Unlock()

	msg := fmt.Sprintf("ReconcileCnsNodeVMBatchAttachment: Successfully processed CnsNodeVMBatchAttachment %s "+
		"in namespace %q.", instance.Name, instance.Namespace)
	recordEvent(ctx, r, instance, v1.EventTypeNormal, msg)
	return reconcile.Result{}, nil
}

// completeReconciliationWithError updates the instance with failure and records failure event as well.
func (r *Reconciler) completeReconciliationWithError(ctx context.Context, instance *v1alpha1.CnsNodeVMBatchAttachment,
	namespaceName types.NamespacedName, timeout time.Duration, err error) (reconcile.Result, error) {
	log := logger.GetLogger(ctx)

	trimmedError := trimMessage(err)
	conditions.MarkError(instance, v1alpha1.ConditionReady, v1alpha1.ReasonFailed, trimmedError)

	updateErr := updateInstanceStatus(ctx, r.client, instance)
	if updateErr != nil {
		recordEvent(ctx, r, instance, v1.EventTypeWarning, updateErr.Error())
		log.Errorf("failed to update CnsNodeVMBatchAttachment %s. Err: %s", namespaceName, updateErr)
		if volumes.IsTerminalError(err) {
			// Requeueing sooner would issue the same failing operations again only to retry
			// the status update. The status is written by the next reconcile.
			return reconcile.Result{RequeueAfter: cnsoperatortypes.MaxBackOffDurationForReconciler}, nil
		}
		return reconcile.Result{RequeueAfter: timeout}, nil
	}
	if volumes.IsTerminalError(err) {
		// Retrying soon would only issue the same failing operations again, so the instance
		// is requeued after the longest backoff instead.
		log.Warnf("Reconcile for instance %s failed with terminal faults. Requeueing after %s. Err: %s",
			namespaceName, cnsoperatortypes.MaxBackOffDurationForReconciler, err)
		backOffDurationMapMutex.Lock()
		delete(backOffDuration, namespaceName)
		backOffDurationMapMutex.Unlock()
		r.recorder.Event(instance, v1.EventTypeWarning, terminalFaultEventReason, trimmedError.Error())
		return reconcile.Result{RequeueAfter: cnsoperatortypes.MaxBackOffDurationForReconciler}, nil
	}
	recordEvent(ctx, r, instance, v1.EventTypeWarning, err.Error())
	return reconcile.Result{RequeueAfter: timeout}, nil

}
