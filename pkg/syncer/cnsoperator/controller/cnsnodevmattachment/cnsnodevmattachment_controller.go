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

package cnsnodevmattachment

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/object"
	vimtypes "github.com/vmware/govmomi/vim25/types"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	cbtconfigv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cbtconfig/v1alpha1"
	cnsoperatorapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	v1a1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	cnsnode "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/node"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	csifault "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fault"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/prometheus"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/pvclock"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/utils"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	cnsoptypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/util"
)

const (
	workerThreadsEnvVar     = "WORKER_THREADS_NODEVM_ATTACH"
	defaultMaxWorkerThreads = 20
)

// backOffDuration is a map of cnsnodevmattachment name's to the time after
// which a request for this instance will be requeued.
// Initialized to 1 second for new instances and for instances whose latest
// reconcile operation succeeded.
// If the reconcile fails, backoff is incremented exponentially.
var (
	backOffDuration         map[k8stypes.NamespacedName]time.Duration
	backOffDurationMapMutex = sync.Mutex{}
	isSharedDiskEnabled     bool
	isCSIBackupAPIEnabled   bool
)

// Mockable function variables for testing
var (
	getVirtualCenterInstance = cnsvsphere.GetVirtualCenterInstanceForVCenterConfig
	connectToVCenter         = func(ctx context.Context, vc *cnsvsphere.VirtualCenter) error {
		return vc.Connect(ctx)
	}
	createDatacenterFromVC = func(ctx context.Context, vc *cnsvsphere.VirtualCenter,
		dcMoref, host string) (*cnsvsphere.Datacenter, error) {
		return &cnsvsphere.Datacenter{
			Datacenter: object.NewDatacenter(vc.Client.Client,
				vimtypes.ManagedObjectReference{
					Type:  "Datacenter",
					Value: dcMoref,
				}),
			VirtualCenterHost: commontypes.NewFQDN(host),
		}, nil
	}
	getVMByUUIDFromVCenter = func(ctx context.Context, dc *cnsvsphere.Datacenter,
		nodeUUID string) (*cnsvsphere.VirtualMachine, error) {
		return dc.GetVirtualMachineByUUID(ctx, nodeUUID, false)
	}
)

// Add creates a new CnsNodeVmAttachment Controller and adds it to the Manager,
// vSphereSecretConfigInfo and VirtualCenterTypes. The Manager will set fields
// on the Controller and Start it when the Manager is Started.
func Add(mgr manager.Manager, clusterFlavor cnstypes.CnsClusterFlavor,
	configInfo *config.ConfigurationInfo, volumeManager volumes.Manager) error {
	ctx, log := logger.GetNewContextWithLogger()
	if clusterFlavor != cnstypes.CnsClusterFlavorWorkload {
		log.Debug("Not initializing the CnsNodeVmAttachment Controller as its a non-WCP CSI deployment")
		return nil
	}

	// Initializes kubernetes client.
	k8sclient, err := k8s.NewClient(ctx)
	if err != nil {
		log.Errorf("Creating Kubernetes client failed. Err: %v", err)
		return err
	}

	// eventBroadcaster broadcasts events on cnsnodevmattachment instances to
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

	// If the capability gets enabled at a later point, then container
	// will be restarted and this value will be reinitialized.
	isSharedDiskEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.SharedDiskFss)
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

	recorder := eventBroadcaster.NewRecorder(mgr.GetScheme(), v1.EventSource{Component: cnsoperatorapis.GroupName})
	return add(mgr, newReconciler(mgr, configInfo, volumeManager, vmOperatorClient, recorder, cbtClient,
		k8sclient))
}

// newReconciler returns a new reconcile.Reconciler
func newReconciler(mgr manager.Manager, configInfo *config.ConfigurationInfo,
	volumeManager volumes.Manager, vmOperatorClient client.Client,
	recorder record.EventRecorder, cbtClient client.Client, k8sClient kubernetes.Interface) reconcile.Reconciler {
	ctx, _ := logger.GetNewContextWithLogger()
	return &ReconcileCnsNodeVMAttachment{
		client:           mgr.GetClient(),
		scheme:           mgr.GetScheme(),
		configInfo:       configInfo,
		volumeManager:    volumeManager,
		vmOperatorClient: vmOperatorClient,
		nodeManager:      cnsnode.GetManager(ctx),
		recorder:         recorder,
		cbtClient:        cbtClient,
		apiReader:        mgr.GetAPIReader(),
		k8sClient:        k8sClient,
	}
}

// add adds a new Controller to mgr with r as the reconcile.Reconciler.
func add(mgr manager.Manager, r reconcile.Reconciler) error {
	ctx, log := logger.GetNewContextWithLogger()

	maxWorkerThreads := util.GetMaxWorkerThreads(ctx,
		workerThreadsEnvVar, defaultMaxWorkerThreads)
	// Create a new controller.
	err := ctrl.NewControllerManagedBy(mgr).Named("cnsnodevmattachment-controller").
		For(&v1a1.CnsNodeVmAttachment{}).
		WithEventFilter(predicate.GenerationChangedPredicate{}).
		WithOptions(controller.Options{MaxConcurrentReconciles: maxWorkerThreads}).
		Complete(r)
	if err != nil {
		log.Errorf("Failed to build application controller. Err: %v", err)
		return err
	}

	backOffDuration = make(map[k8stypes.NamespacedName]time.Duration)
	return nil
}

// blank assignment to verify that ReconcileCnsNodeVMAttachment implements
// reconcile.Reconciler.
var _ reconcile.Reconciler = &ReconcileCnsNodeVMAttachment{}

// ReconcileCnsNodeVMAttachment reconciles a CnsNodeVmAttachment object.
type ReconcileCnsNodeVMAttachment struct {
	// This client, initialized using mgr.Client() above, is a split client
	// that reads objects from the cache and writes to the apiserver
	client client.Client
	// apiReader reads straight from the API server, bypassing the cache. It is used
	// where a stale cached PVC could lead to a wrong finalizer decision.
	apiReader        client.Reader
	scheme           *runtime.Scheme
	configInfo       *config.ConfigurationInfo
	volumeManager    volumes.Manager
	vmOperatorClient client.Client
	nodeManager      cnsnode.Manager
	recorder         record.EventRecorder
	// cbtClient is set when isCSIBackupAPIEnabled (CSI_Backup_API FSS on); used for
	// namespace-scoped CBTConfig lookups before attach.
	cbtClient client.Client
	// k8sClient patches PVC annotations. It is used to remove the usedby-legacy annotation of
	// an attachment before the PVC finalizer is removed.
	k8sClient kubernetes.Interface
}

// Reconcile reads that state of the cluster for a CnsNodeVMAttachment object
// and makes changes based on the state read and what is in the
// CnsNodeVMAttachment.Spec.
// Note:
// The Controller will requeue the Request to be processed again if the returned
// error is non-nil or Result.Requeue is true. Otherwise, upon completion it
// will remove the work from the queue.
func (r *ReconcileCnsNodeVMAttachment) Reconcile(ctx context.Context,
	request reconcile.Request) (reconcile.Result, error) {
	start := time.Now()
	ctx = logger.NewContextWithLogger(ctx)
	reconcileLog := logger.GetLogger(ctx)
	reconcileLog.Infof("Received Reconcile for request: %q", request.NamespacedName)
	// Start a goroutine to listen for context cancellation
	go func() {
		<-ctx.Done()
		reconcileLog.Infof("context canceled for reconcile for CnsNodeVMAttachment request: %q, error: %v",
			request.NamespacedName, ctx.Err())
	}()
	volumeType := prometheus.PrometheusBlockVolumeType
	var volumeOpType string
	reconcileCnsNodeVMAttachmentInternal := func(internalCtx context.Context) (
		reconcile.Result, string, error) {
		internalCtx = logger.NewContextWithLogger(internalCtx)
		log := logger.GetLogger(internalCtx)
		log.Infof("Started Reconcile for CnsNodeVMAttachment request: %q", request.NamespacedName)
		// Fetch the CnsNodeVmAttachment instance
		instance := &v1a1.CnsNodeVmAttachment{}
		volumeOpType = prometheus.PrometheusAttachVolumeOpType
		err := r.client.Get(internalCtx, request.NamespacedName, instance)
		if err != nil {
			if apierrors.IsNotFound(err) {
				log.Info("CnsNodeVmAttachment resource not found. Ignoring since object must be deleted.")
				return reconcile.Result{}, "", nil
			}
			log.Errorf("Error reading the CnsNodeVmAttachment with name: %q on namespace: %q. Err: %+v",
				request.Name, request.Namespace, err)
			// Error reading the object - return with err.
			return reconcile.Result{}, csifault.CSIInternalFault, err
		}

		// Initialize backOffDuration for the instance, if required.
		backOffDurationMapMutex.Lock()
		var timeout time.Duration
		if _, exists := backOffDuration[request.NamespacedName]; !exists {
			backOffDuration[request.NamespacedName] = time.Second
		}
		timeout = backOffDuration[request.NamespacedName]
		backOffDurationMapMutex.Unlock()
		log.Infof("Reconciling CnsNodeVmAttachment with Request.Name: %q Namespace %q timeout %q seconds",
			request.Name, request.Namespace, timeout)

		if isSharedDiskEnabled {
			err := r.applyAttachedPvcLabelToInstance(internalCtx, instance)
			if err != nil {
				msg := fmt.Sprintf("failed to add PVC UID label on instance %s. Err: %s",
					instance.Name, err)
				recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
				return reconcile.Result{RequeueAfter: timeout}, csifault.CSIInternalFault, nil
			}
		}

		// If the CnsNodeVMAttachment instance is already attached and
		// not deleted by the user, remove the instance from the queue.
		if instance.Status.Attached && instance.DeletionTimestamp == nil {
			// This is an upgrade scenarion : In summary, we fetch the SV PVC and check if the
			// CNS PVC protection finalizer exist. If the finalizer does not exist, it incurs that
			// the attachment object was created with an older CSI. Hence we add the
			// CNS PVC protection finalizer on the SV PVC in the current reconciliation loop.
			pvc, err := commonco.ContainerOrchestratorUtility.GetPvcObjectByName(internalCtx,
				instance.Spec.VolumeName, instance.Namespace)
			if err != nil {
				msg := fmt.Sprintf("failed to get PVC with volumename: %q on namespace: %q. Err: %+v",
					instance.Spec.VolumeName, instance.Namespace, err)
				recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
				return reconcile.Result{RequeueAfter: timeout}, csifault.CSIApiServerOperationFault, nil
			}
			cnsPvcFinalizerExists := false
			// Check if cnsPvcFinalizerExists already exists.
			for _, finalizer := range pvc.Finalizers {
				if finalizer == cnsoptypes.CNSPvcFinalizer {
					cnsPvcFinalizerExists = true
					log.Infof("Finalizer: %q already exists in the PVC with name: %q on namespace: %q.",
						cnsoptypes.CNSPvcFinalizer, instance.Spec.VolumeName, instance.Namespace)
					break
				}
			}
			if !cnsPvcFinalizerExists {
				// DeepCopy: pvc is a cache-owned object, not safe to mutate directly.
				faulttype, err := addFinalizerToPVC(internalCtx, r.client, r.apiReader, pvc.DeepCopy())
				if err != nil {
					msg := fmt.Sprintf("failed to add %q finalizer on the PVC with volumename: %q on namespace: %q. Err: %+v",
						cnsoptypes.CNSPvcFinalizer, instance.Spec.VolumeName, instance.Namespace, err)
					instance.Status.Error = fmt.Sprintf("Failed to add finalizer %q to PVC %q in namespace %q: %v. "+
						"The operation is retried.",
						cnsoptypes.CNSPvcFinalizer, instance.Spec.VolumeName, instance.Namespace, err)
					err = k8s.UpdateStatus(internalCtx, r.client, instance)
					if err != nil {
						log.Errorf("updateCnsNodeVMAttachment failed. err: %v", err)
					}
					recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
					return reconcile.Result{RequeueAfter: timeout}, faulttype, nil
				}
			}
			log.Infof("CnsNodeVmAttachment instance %q status is already attached. Removing from the queue.", instance.Name)
			// Cleanup instance entry from backOffDuration map.
			backOffDurationMapMutex.Lock()
			delete(backOffDuration, request.NamespacedName)
			backOffDurationMapMutex.Unlock()
			return reconcile.Result{}, "", nil
		}

		vcdcMap, err := getVCDatacentersFromConfig(r.configInfo.GetCfg())
		if err != nil {
			msg := fmt.Sprintf("failed to find datacenter moref from config for CnsNodeVmAttachment "+
				"request with name: %q on namespace: %q. Err: %+v", request.Name, request.Namespace, err)
			instance.Status.Error = fmt.Sprintf("Failed to find the datacenter moref in the vSphere config "+
				"to attach volume %q to VM with UUID %q: %v", instance.Spec.VolumeName, instance.Spec.NodeUUID, err)
			err = k8s.UpdateStatus(internalCtx, r.client, instance)
			if err != nil {
				log.Errorf("updateCnsNodeVMAttachment failed. err: %v", err)
			}
			recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
			return reconcile.Result{RequeueAfter: timeout}, csifault.CSIDatacenterNotFoundFault, nil
		}
		var host, dcMoref string
		for key, value := range vcdcMap {
			host = key
			dcMoref = value[0]
		}
		// Get node VM by nodeUUID.
		var dc *cnsvsphere.Datacenter
		var vcenter *cnsvsphere.VirtualCenter
		vcconfig, err := cnsvsphere.GetVirtualCenterConfig(internalCtx, r.configInfo.GetCfg())
		if err == nil {
			vcenter, err = getVirtualCenterInstance(internalCtx, vcconfig, false)
		}
		if err != nil {
			msg := fmt.Sprintf("failed to get virtual center instance with error: %v", err)
			instance.Status.Error = fmt.Sprintf("Failed to obtain a vCenter session while processing "+
				"CnsNodeVmAttachment %s/%s: %v", request.Namespace, request.Name, err)
			err = k8s.UpdateStatus(internalCtx, r.client, instance)
			if err != nil {
				log.Errorf("updateCnsNodeVMAttachment failed. err: %v", err)
			}
			recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
			return reconcile.Result{RequeueAfter: timeout}, csifault.CSIVCenterNotFoundFault, nil
		}
		err = connectToVCenter(internalCtx, vcenter)
		if err != nil {
			msg := fmt.Sprintf("failed to connect to VC with error: %v", err)
			instance.Status.Error = fmt.Sprintf("Failed to connect to vCenter while processing "+
				"CnsNodeVmAttachment %s/%s: %v", request.Namespace, request.Name, err)
			err = k8s.UpdateStatus(internalCtx, r.client, instance)
			if err != nil {
				log.Errorf("updateCnsNodeVMAttachment failed. err: %v", err)
			}
			recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
			return reconcile.Result{RequeueAfter: timeout}, csifault.CSIInternalFault, nil
		}
		dc, err = createDatacenterFromVC(internalCtx, vcenter, dcMoref, host)
		if err != nil {
			msg := fmt.Sprintf("failed to create datacenter with error: %v", err)
			instance.Status.Error = fmt.Sprintf("Failed to create datacenter object %q on vCenter %q "+
				"while processing CnsNodeVmAttachment %s/%s: %v", dcMoref, host, request.Namespace, request.Name, err)
			err = k8s.UpdateStatus(internalCtx, r.client, instance)
			if err != nil {
				log.Errorf("updateCnsNodeVMAttachment failed. err: %v", err)
			}
			recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
			return reconcile.Result{RequeueAfter: timeout}, csifault.CSIInternalFault, nil
		}
		nodeUUID := instance.Spec.NodeUUID
		if !instance.Status.Attached && instance.DeletionTimestamp == nil {

			if isSharedDiskEnabled {
				// If isSharedDiskEnabled is enabled, then all new attach operations should happen via the
				// new CnsNodeVMBatchAttachment CRD.
				err := r.updateErrorOnInstanceToDisallowAttach(ctx, instance)
				if err != nil {
					return reconcile.Result{RequeueAfter: timeout}, csifault.CSIInternalFault, nil
				}
				return reconcile.Result{}, "", nil
			}

			nodeVM, err := getVMByUUIDFromVCenter(internalCtx, dc, nodeUUID)
			if err != nil {
				msg := fmt.Sprintf("failed to find the VM with UUID: %q for CnsNodeVmAttachment "+
					"request with name: %q on namespace: %q. Err: %+v",
					nodeUUID, request.Name, request.Namespace, err)
				instance.Status.Error = fmt.Sprintf("Failed to find the VM with UUID: %q", nodeUUID)
				err = k8s.UpdateStatus(internalCtx, r.client, instance)
				if err != nil {
					log.Errorf("updateCnsNodeVMAttachment failed. err: %v", err)
				}
				recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
				return reconcile.Result{RequeueAfter: timeout}, csifault.CSIVmNotFoundFault, nil
			}
			// The vCenter lookup above is datacenter-wide and has no notion of
			// Kubernetes namespaces. Verify that a VirtualMachine CR with this
			// BIOS UUID exists in the CnsNodeVmAttachment's namespace before
			// attaching, so the PVC can't be attached to a VM in another namespace.
			vmInstance, err := isVmCrPresent(internalCtx, r.vmOperatorClient, nodeUUID,
				request.Namespace)
			if err != nil {
				msg := fmt.Sprintf("failed to verify if VM CR is present with UUID: %q "+
					"in namespace: %q. Err: %+v", nodeUUID, request.Namespace, err)
				instance.Status.Error = fmt.Sprintf("Failed to verify VM with UUID: %q "+
					"in namespace: %q", nodeUUID, request.Namespace)
				err = k8s.UpdateStatus(internalCtx, r.client, instance)
				if err != nil {
					log.Errorf("updateCnsNodeVMAttachment failed. err: %v", err)
				}
				recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
				return reconcile.Result{RequeueAfter: timeout}, csifault.CSIApiServerOperationFault, nil
			}
			if vmInstance == nil {
				msg := fmt.Sprintf("VM CR with UUID: %q not found in namespace: %q for "+
					"CnsNodeVmAttachment request with name: %q. Skipping attach.",
					nodeUUID, request.Namespace, request.Name)
				instance.Status.Error = fmt.Sprintf("VM with UUID: %q not found in namespace: %q",
					nodeUUID, request.Namespace)
				err = k8s.UpdateStatus(internalCtx, r.client, instance)
				if err != nil {
					log.Errorf("updateCnsNodeVMAttachment failed. err: %v", err)
				}
				recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
				return reconcile.Result{RequeueAfter: timeout}, csifault.CSIVmNotFoundFault, nil
			}
			volumeID, faulttype, err := getVolumeID(internalCtx, instance.Spec.VolumeName, instance.Namespace)
			if err != nil {
				msg := fmt.Sprintf("Failed to get volumeID. Error: %s", err)
				instance.Status.Error = fmt.Sprintf("Failed to get the CNS volume ID for PVC %q in namespace %q: %v",
					instance.Spec.VolumeName, instance.Namespace, err)
				err = k8s.UpdateStatus(internalCtx, r.client, instance)
				if err != nil {
					log.Errorf("updateCnsNodeVMAttachment failed. err: %v", err)
				}
				recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
				return reconcile.Result{RequeueAfter: timeout}, faulttype, nil
			}

			err = addCNSFinalizer(internalCtx, r.client, instance)
			if err != nil {
				msg := fmt.Sprintf("failed to patch finalizers on CnsNodeVmAttachment instance: %q on namespace: %q. Error: %s",
					request.Name, request.Namespace, err)
				log.Errorf(msg)
				recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
				return reconcile.Result{RequeueAfter: timeout}, csifault.CSIInternalFault, nil
			}

			log.Debugf("instance after the patch: %s", instance)

			if isCSIBackupAPIEnabled && r.cbtClient != nil {
				common.SyncVolumeCBTState(internalCtx, r.cbtClient, instance.Namespace,
					r.volumeManager, volumeID)
			}

			log.Infof("vSphere CSI driver is attaching volume: %q to nodevm: %+v for "+
				"CnsNodeVmAttachment request with name: %q on namespace: %q",
				volumeID, nodeVM, request.Name, request.Namespace)
			diskUUID, faulttype, err := r.volumeManager.AttachVolume(internalCtx, nodeVM, volumeID, false)
			if err != nil {
				log.Errorf("failed to attach disk: %q to nodevm: %+v for CnsNodeVmAttachment "+
					"request with name: %q on namespace: %q. Err: %+v",
					volumeID, nodeVM, request.Name, request.Namespace, err)
				instance.Status.Error = fmt.Sprintf("Failed to attach volume %q to VM with UUID %q: %v",
					volumeID, instance.Spec.NodeUUID, err)
				_ = k8s.UpdateStatus(internalCtx, r.client, instance)
				recordEvent(internalCtx, r, instance, v1.EventTypeWarning,
					fmt.Sprintf("Failed to attach volume %q to VM with UUID %q for CnsNodeVmAttachment %s/%s: %v",
						volumeID, instance.Spec.NodeUUID, request.Namespace, request.Name, err))
				return reconcile.Result{RequeueAfter: timeout}, faulttype, nil
			}

			pvc, err := commonco.ContainerOrchestratorUtility.GetPvcObjectByName(internalCtx,
				instance.Spec.VolumeName, instance.Namespace)
			if err != nil {
				msg := fmt.Sprintf("failed to get PVC with volumename: %q on namespace: %q. Err: %+v",
					instance.Spec.VolumeName, instance.Namespace, err)
				recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
				return reconcile.Result{RequeueAfter: timeout}, csifault.CSIApiServerOperationFault, nil
			}
			cnsPvcFinalizerExists := false
			// Check if cnsPvcFinalizerExists already exists.
			for _, finalizer := range pvc.Finalizers {
				if finalizer == cnsoptypes.CNSPvcFinalizer {
					cnsPvcFinalizerExists = true
					break
				}
			}
			if !cnsPvcFinalizerExists {
				// DeepCopy: pvc is a cache-owned object, not safe to mutate directly.
				_, err = addFinalizerToPVC(internalCtx, r.client, r.apiReader, pvc.DeepCopy())
				if err != nil {
					msg := fmt.Sprintf("failed to add %q finalizer on the PVC with volumename: %q on namespace: %q. Err: %+v",
						cnsoptypes.CNSPvcFinalizer, instance.Spec.VolumeName, instance.Namespace, err)
					instance.Status.Error = fmt.Sprintf("Failed to add finalizer %q to PVC %q in namespace %q: %v",
						cnsoptypes.CNSPvcFinalizer, instance.Spec.VolumeName, instance.Namespace, err)
					err = k8s.UpdateStatus(internalCtx, r.client, instance)
					if err != nil {
						log.Errorf("updateCnsNodeVMAttachment failed. err: %v", err)
					}
					recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
					return reconcile.Result{RequeueAfter: timeout}, csifault.CSIInternalFault, nil
				}
			}

			// Add the CNS volume ID in the attachment metadata. This is used later
			// to detach the CNS volume on deletion of CnsNodeVMAttachment instance.
			// Note that the supervisor PVC can be deleted due to following:
			// 1. Bug in external provisioner(https://github.com/kubernetes/kubernetes/issues/84226)
			//    where DeleteVolume could be invoked in pvcsi before ControllerUnpublishVolume.
			//    This causes supervisor PVC to be deleted.
			// 2. Supervisor namespace user deletes PVC used by a guest cluster.
			// 3. Supervisor namespace is deleted
			// Basically, we cannot rely on the existence of PVC in supervisor
			// cluster for detaching the volume from guest cluster VM. So, the
			// logic stores the CNS volume ID in attachmentMetadata itself which
			// is used during detach.
			// Update CnsNodeVMAttachment instance with attached status set to true
			// and attachment metadata.
			instance.Status.AttachmentMetadata = make(map[string]string)
			instance.Status.AttachmentMetadata[v1a1.AttributeCnsVolumeID] = volumeID
			instance.Status.AttachmentMetadata[v1a1.AttributeFirstClassDiskUUID] = diskUUID
			instance.Status.Attached = true
			// Clear the error message.
			instance.Status.Error = ""

			err = k8s.UpdateStatus(internalCtx, r.client, instance)
			if err != nil {
				msg := fmt.Sprintf("failed to update attach status on CnsNodeVmAttachment "+
					"instance: %q on namespace: %q. Error: %+v",
					request.Name, request.Namespace, err)
				recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
				return reconcile.Result{RequeueAfter: timeout}, csifault.CSIApiServerOperationFault, nil
			}

			msg := fmt.Sprintf("ReconcileCnsNodeVMAttachment: Successfully updated entry in CNS for instance "+
				"with name %q and namespace %q.", request.Name, request.Namespace)
			recordEvent(internalCtx, r, instance, v1.EventTypeNormal, msg)
			// Cleanup instance entry from backOffDuration map.
			backOffDurationMapMutex.Lock()
			delete(backOffDuration, request.NamespacedName)
			backOffDurationMapMutex.Unlock()
			return reconcile.Result{}, "", nil
		}

		if instance.DeletionTimestamp != nil {
			pvc := &v1.PersistentVolumeClaim{}
			var pvcDeleted bool
			fetchedPVC, err := commonco.ContainerOrchestratorUtility.GetPvcObjectByName(internalCtx,
				instance.Spec.VolumeName, instance.Namespace)
			if err != nil {
				if apierrors.IsNotFound(err) {
					pvcDeleted = true
				} else {
					msg := fmt.Sprintf("failed to get PVC with volumename: %q on namespace: %q. Err: %+v",
						instance.Spec.VolumeName, instance.Namespace, err)
					recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
					return reconcile.Result{RequeueAfter: timeout}, csifault.CSIApiServerOperationFault, nil
				}
			} else {
				// DeepCopy: pvc is a cache-owned object, mutated below by removeFinalizerFromPVC.
				pvc = fetchedPVC.DeepCopy()
			}
			volumeOpType = prometheus.PrometheusDetachVolumeOpType
			nodeVM, err := getVMByUUIDFromVCenter(internalCtx, dc, nodeUUID)
			if err != nil {
				msg := fmt.Sprintf("failed to find the VM on VC with UUID: %s for "+
					"CnsNodeVmAttachment request with name: %q on namespace: %s. Err: %+v",
					nodeUUID, request.Name, request.Namespace, err)
				log.Infof(msg)
				if err != cnsvsphere.ErrVMNotFound {
					msg := fmt.Sprintf("VM on VC with UUID: %s not found when processing "+
						"CnsNodeVmAttachment request with name: %q on namespace: %q",
						nodeUUID, request.Name, request.Namespace)
					recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
					return reconcile.Result{RequeueAfter: timeout}, csifault.CSIFindVmByUUIDFault, nil
				}
				// Now that VM on VC is not found, check VirtualMachine CRD instance exists.
				// This check is needed in scenarios where VC inventory is stale due
				// to upgrade or back-up and restore.
				vmInstance, err := isVmCrPresent(internalCtx, r.vmOperatorClient, nodeUUID,
					request.Namespace)
				if err != nil {
					msg = fmt.Sprintf("failed to verify is VM CR is present with UUID: %s "+
						"in namespace: %s", nodeUUID, request.Namespace)
					recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
					return reconcile.Result{RequeueAfter: timeout}, csifault.CSIApiServerOperationFault, nil
				}
				if vmInstance == nil {
					// This is a case where VirtualMachine is not present on the VC and VM CR
					// is also not found in the API server. The detach will be marked as
					// successful in CnsNodeVmAttachment
					msg = fmt.Sprintf("VM CR is not present with UUID: %s in namespace: %s. "+
						"Removing finalizer on CnsNodeVMAttachment: %s instance.",
						nodeUUID, request.Namespace, request.Name)
				} else {
					// This is a case where VirtualMachine is not present on the VC and VM CR
					// has the deletionTimestamp set. The CnsNodeVmAttachment
					// can be marked as a success since the VM CR has deletionTimestamp set
					if vmInstance.DeletionTimestamp != nil {
						msg = fmt.Sprintf("VM on VC not found but VM CR with UUID: %s "+
							"is still present in namespace: %s and is being deleted. "+
							"Hence returning success.", nodeUUID, request.Namespace)
					} else {
						// This is a case where VirtualMachine is not present on the VC and VM CR
						// does not have the deletionTimestamp set. We will record this as a
						// non-storage problem and detach operation will be retried.
						msg = fmt.Sprintf("VM on VC not found but VM CR with UUID: %s "+
							"is still present in namespace: %s. Retrying the operation since "+
							"VM CR is not being deleted.", nodeUUID, request.Namespace)
						recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
						return reconcile.Result{RequeueAfter: timeout}, csifault.CSIVmNotFoundFault, nil
					}
				}
				var faulttype string
				if !pvcDeleted {
					faulttype, err = removeFinalizerFromPVC(internalCtx, r.client, r.apiReader, r.k8sClient,
						pvc, nodeUUID)
					if err != nil {
						msg := fmt.Sprintf("failed to remove %q finalizer on the PVC with volumename: %q on namespace: %q. Err: %+v",
							cnsoptypes.CNSPvcFinalizer, instance.Spec.VolumeName, instance.Namespace, err)
						recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
						return reconcile.Result{RequeueAfter: timeout}, faulttype, nil
					}
				}
				removeFinalizerFromCRDInstance(internalCtx, instance, request)
				err = updateCnsNodeVMAttachment(internalCtx, r.client, instance)
				if err != nil {
					log.Errorf("updateCnsNodeVMAttachment failed. err: %v", err)
				}
				recordEvent(internalCtx, r, instance, v1.EventTypeNormal, msg)
				return reconcile.Result{}, faulttype, nil
			}
			var cnsVolumeID string
			var faulttype string
			var ok bool
			if cnsVolumeID, ok = instance.Status.AttachmentMetadata[v1a1.AttributeCnsVolumeID]; !ok {
				log.Infof("CnsNodeVmAttachment does not have CNS volume ID. "+
					"AttachmentMetadata: %+v. Attempting to get volumeID from PVC.",
					instance.Status.AttachmentMetadata)
				// Try to get volumeID using getVolumeID function
				var err error
				cnsVolumeID, faulttype, err = getVolumeID(internalCtx,
					instance.Spec.VolumeName, instance.Namespace)
				if err != nil {
					msg := fmt.Sprintf("Failed to get CNS volume ID for PVC: %q in "+
						"namespace: %q. Err: %+v", instance.Spec.VolumeName,
						instance.Namespace, err)
					log.Error(msg)
					recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
					return reconcile.Result{RequeueAfter: timeout}, faulttype, nil
				}
				log.Infof("Successfully retrieved CNS volume ID: %q from PVC: %q",
					cnsVolumeID, instance.Spec.VolumeName)
			}
			log.Infof("vSphere CSI driver is detaching volume: %q to nodevm: %+v for "+
				"CnsNodeVmAttachment request with name: %q on namespace: %q",
				cnsVolumeID, nodeVM, request.Name, request.Namespace)
			faulttype, detachErr := r.volumeManager.DetachVolume(internalCtx, nodeVM, cnsVolumeID)
			if detachErr != nil {
				if cnsvsphere.IsManagedObjectNotFound(detachErr, nodeVM.VirtualMachine.Reference()) {
					msg := fmt.Sprintf("Found a managed object not found fault for vm: %+v", nodeVM)
					if !pvcDeleted {
						faulttype, err = removeFinalizerFromPVC(internalCtx, r.client, r.apiReader, r.k8sClient,
							pvc, nodeUUID)
						if err != nil {
							msg := fmt.Sprintf("failed to remove %q finalizer on the PVC with volumename: %q on namespace: %q. Err: %+v",
								cnsoptypes.CNSPvcFinalizer, instance.Spec.VolumeName, instance.Namespace, err)
							recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
							return reconcile.Result{RequeueAfter: timeout}, faulttype, nil
						}
					}
					removeFinalizerFromCRDInstance(internalCtx, instance, request)
					err = updateCnsNodeVMAttachment(internalCtx, r.client, instance)
					if err != nil {
						log.Errorf("updateCnsNodeVMAttachment failed. err: %v", err)
					}
					recordEvent(internalCtx, r, instance, v1.EventTypeNormal, msg)
					// Cleanup instance entry from backOffDuration map.
					backOffDurationMapMutex.Lock()
					delete(backOffDuration, request.NamespacedName)
					backOffDurationMapMutex.Unlock()
					return reconcile.Result{}, "", nil
				}
				// Update CnsNodeVMAttachment instance with detach error message.
				log.Errorf("failed to detach disk: %q to nodevm: %+v for CnsNodeVmAttachment "+
					"request with name: %q on namespace: %q. Err: %+v",
					cnsVolumeID, nodeVM, request.Name, request.Namespace, detachErr)
				instance.Status.Error = fmt.Sprintf("Failed to detach volume %q from VM with UUID %q: %v",
					cnsVolumeID, instance.Spec.NodeUUID, detachErr)
			} else {
				if !pvcDeleted {
					faulttype, err = removeFinalizerFromPVC(internalCtx, r.client, r.apiReader, r.k8sClient,
						pvc, nodeUUID)
					if err != nil {
						msg := fmt.Sprintf("failed to remove %q finalizer on the PVC with volumename: %q on namespace: %q. Err: %+v",
							cnsoptypes.CNSPvcFinalizer, instance.Spec.VolumeName, instance.Namespace, err)
						recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
						return reconcile.Result{RequeueAfter: timeout}, faulttype, nil
					}
				}
				removeFinalizerFromCRDInstance(internalCtx, instance, request)
			}
			err = updateCnsNodeVMAttachment(internalCtx, r.client, instance)
			if err != nil {
				msg := fmt.Sprintf("failed to update detach status on CnsNodeVmAttachment "+
					"instance: %q on namespace: %q. Error: %+v",
					request.Name, request.Namespace, err)
				recordEvent(internalCtx, r, instance, v1.EventTypeWarning, msg)
				return reconcile.Result{RequeueAfter: timeout}, csifault.CSIApiServerOperationFault, nil
			}
			if detachErr != nil {
				recordEvent(internalCtx, r, instance, v1.EventTypeWarning,
					fmt.Sprintf("Failed to detach volume %q from VM with UUID %q for CnsNodeVmAttachment %s/%s: %v",
						cnsVolumeID, instance.Spec.NodeUUID,
						request.Namespace, request.Name, detachErr))
				return reconcile.Result{RequeueAfter: timeout}, faulttype, nil
			}
			msg := fmt.Sprintf("ReconcileCnsNodeVMAttachment: Successfully updated entry in CNS for instance "+
				"with name %q and namespace %q.", request.Name, request.Namespace)
			recordEvent(internalCtx, r, instance, v1.EventTypeNormal, msg)
		}
		// Cleanup instance entry from backOffDuration map.
		backOffDurationMapMutex.Lock()
		delete(backOffDuration, request.NamespacedName)
		backOffDurationMapMutex.Unlock()
		log.Infof("Finished Reconcile for CnsNodeVMAttachment request: %q", request.NamespacedName)
		return reconcile.Result{}, "", nil
	}

	// creating new context for reconcileCnsNodeVMAttachmentInternal, as kubernetes supplied context can get canceled
	// This is required to ensure CNS operations won't get prematurely canceled by the controller runtime’s
	// internal reconcile logic.
	newctx, cancel := context.WithTimeout(context.Background(), volumes.VolumeOperationTimeoutInSeconds*time.Second)
	defer cancel()
	resp, faulttype, err := reconcileCnsNodeVMAttachmentInternal(newctx)

	if err != nil || faulttype != "" {
		// When faultype is set, it indicates the attach/detach failure
		// Case 1:
		// both err and faultype are set
		// Case 2:
		// err is nil but faultype type is set
		// This can happen when reconciler returns reconcile.Result{RequeueAfter: timeout}, the err will be set to nil,
		// and corresponding faulttype will be set
		// for this case, we need count it as an attach/detach failure
		if csifault.IsNonStorageFault(faulttype) {
			faulttype = csifault.AddCsiNonStoragePrefix(ctx, faulttype)
		}
		reconcileLog.Errorf("Operation failed, reporting failure status to Prometheus."+
			" Operation Type: %q, Volume Type: %q, Fault Type: %q",
			volumeOpType, volumeType, faulttype)
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, volumeOpType,
			prometheus.PrometheusFailStatus, faulttype).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, volumeOpType,
			prometheus.PrometheusPassStatus, "").Observe(time.Since(start).Seconds())
	}
	reconcileLog.Infof("Reconcile for request: %q End.", request.NamespacedName)
	return resp, err
}

// applyAttachedPvcLabelToInstance adds PVC UID to the given instance
// if the PVC is attached to it successfully.
func (r *ReconcileCnsNodeVMAttachment) applyAttachedPvcLabelToInstance(ctx context.Context,
	instance *v1a1.CnsNodeVmAttachment) error {
	log := logger.GetLogger(ctx)

	if !instance.Status.Attached {
		log.Infof("Instance %s does not have PVC attached. Not applying %s label", instance.Name,
			common.PvcUIDLabelKey)
		return nil
	}

	// If label already exists: no-op
	if instance.Labels != nil {
		if labelVal, exists := instance.Labels[common.PvcUIDLabelKey]; exists {
			log.Infof("Instance %s already has %s label with value %s",
				instance.Name, common.PvcUIDLabelKey, labelVal)
			return nil
		}
	}

	pvc, err := commonco.ContainerOrchestratorUtility.GetPvcObjectByName(ctx, instance.Spec.VolumeName,
		instance.Namespace)
	if err != nil {
		if apierrors.IsNotFound(err) {
			log.Infof("PVC %s is already deleted. Skip adding label to instance %s", instance.Spec.VolumeName,
				instance.Name)
			return nil
		}
		return err
	}

	err = addPvcLabel(ctx, r.client, instance, string(pvc.UID))
	if err != nil {
		return err
	}

	return nil
}

// addPvcLabel adds the PVC UID as a label to the CnsNodeVMAttachment instance
// if it is not already present.
func addPvcLabel(ctx context.Context, c client.Client,
	instance *v1a1.CnsNodeVmAttachment,
	pvcUID string) error {
	log := logger.GetLogger(ctx)

	original := instance.DeepCopy()

	if instance.Labels == nil {
		instance.Labels = make(map[string]string)
	}
	instance.Labels[common.PvcUIDLabelKey] = pvcUID

	// Apply merge patch
	if err := c.Patch(ctx, instance, client.MergeFrom(original)); err != nil {
		log.Errorf("Failed to patch label %s on instance %s: %v",
			common.PvcUIDLabelKey, instance.Name, err)
		return err
	}

	log.Infof("Successfully patched label %s on instance %s",
		common.PvcUIDLabelKey, instance.Name)

	return nil
}

// removeFinalizerFromCRDInstance will remove the CNS Finalizer, cns.vmware.com,
// from a given nodevmattachment instance.
func removeFinalizerFromCRDInstance(ctx context.Context,
	instance *v1a1.CnsNodeVmAttachment, request reconcile.Request) {
	log := logger.GetLogger(ctx)
	for i, finalizer := range instance.Finalizers {
		if finalizer == cnsoptypes.CNSFinalizer {
			log.Infof("Removing %q finalizer from CnsNodeVmAttachment instance with name: %q on namespace: %q",
				cnsoptypes.CNSFinalizer, request.Name, request.Namespace)
			instance.Finalizers = append(instance.Finalizers[:i], instance.Finalizers[i+1:]...)
		}
	}
}

// addFinalizerToPVC will add the CNS Finalizer, cns.vmware.com/pvc-protection,
// from a given PersistentVolumeClaim.
func addFinalizerToPVC(ctx context.Context, client client.Client, apiReader client.Reader,
	pvc *v1.PersistentVolumeClaim) (string, error) {
	log := logger.GetLogger(ctx)
	// original must be captured before mutating pvc.Finalizers below, otherwise
	// the merge patch computed in updateSVPVC would diff two identical objects
	// and produce a no-op patch, silently failing to persist the finalizer.
	original := pvc.DeepCopy()
	pvc.Finalizers = append(pvc.Finalizers, cnsoptypes.CNSPvcFinalizer)
	log.Infof("Adding %q finalizer on PersistentVolumeClaim: %q on namespace: %q",
		cnsoptypes.CNSPvcFinalizer, pvc.Name, pvc.Namespace)
	faulttype, err := updateSVPVC(ctx, client, apiReader, original, pvc, false)
	if err != nil {
		log.Errorf("failed to update PersistentVolumeClaim: %q on namespace: %q. Error: %+v",
			pvc.Name, pvc.Namespace, err)
	}
	return faulttype, err
}

// pvcHasUsedByAnnotaion goes through all annotations on the PVC to find out if the PVC is used by any VM or not.
func pvcHasUsedByAnnotaion(ctx context.Context, pvc *v1.PersistentVolumeClaim) bool {
	log := logger.GetLogger(ctx)

	if pvc.Annotations == nil {
		log.Infof("No annotation found on PVC %s", pvc.Name)
		return false
	}

	for key := range pvc.Annotations {
		if strings.HasPrefix(key, cnsoptypes.UsedByVMAnnotationPrefix) {
			log.Infof("Annotation with prefix %s found on PVC %s", cnsoptypes.UsedByVMAnnotationPrefix, pvc.Name)
			return true
		}
	}

	log.Infof("PVC %s does not contain any annotations with prefix %s", pvc.Name, cnsoptypes.UsedByVMAnnotationPrefix)
	return false
}

// removeLegacyUsedByAnnotation removes the usedby-legacy annotation of the attachment to the VM with the given
// BIOS UUID from the PVC, and from the local copy of it. The PVC must be a fresh copy from the API server, read
// while holding the PVC lock. Nothing is patched when the annotation is not on the PVC, which is the usual case:
// the annotation exists only for attachments that the backfill converted. A PVC that is already gone is success.
func removeLegacyUsedByAnnotation(ctx context.Context, k8sClient kubernetes.Interface,
	pvc *v1.PersistentVolumeClaim, nodeUUID string) error {
	log := logger.GetLogger(ctx)

	key, err := attachintent.UsedByLegacyKey(nodeUUID)
	if err != nil {
		// The backfill could not have written a key for this node UUID, so there is nothing to remove.
		log.Warnf("Cannot build the usedby-legacy annotation key for node UUID %q on PVC %s/%s, skipping its removal. "+
			"Err: %v", nodeUUID, pvc.Namespace, pvc.Name, err)
		return nil
	}
	if _, found := pvc.Annotations[key]; !found {
		log.Infof("PVC %s/%s has no annotation %q, nothing to remove", pvc.Namespace, pvc.Name, key)
		return nil
	}

	log.Infof("Removing annotation %q from PVC %s/%s before its finalizer is removed", key, pvc.Namespace, pvc.Name)
	err = k8s.PatchPVCAnnotations(ctx, k8sClient, pvc.Namespace, pvc.Name,
		k8s.PVCAnnotationPatch{Remove: []string{key}})
	if err != nil && !apierrors.IsNotFound(err) {
		log.Errorf("Failed to remove annotation %q from PVC %s/%s, the finalizer is kept and the detach is retried. "+
			"Err: %v", key, pvc.Namespace, pvc.Name, err)
		return err
	}
	delete(pvc.Annotations, key)
	return nil
}

// removeFinalizerFromPVC will remove the CNS Finalizer, cns.vmware.com/pvc-protection,
// from a given PersistentVolumeClaim. It holds the PVC lock and decides from a copy read
// from the API server, because the PVC passed in comes from the informer cache and can
// miss a usedby annotation that the batch attach controller has just written.
// The finalizer is removed on pvc, so callers see the change.
//
// Before that it removes the usedby-legacy annotation that belongs to nodeUUID, even when another
// annotation keeps the finalizer in place. The annotation is removed under the same PVC lock that the
// attach-state backfill holds when it writes the key, so a write that races with this detach is ordered
// before the removal and cannot be left behind.
func removeFinalizerFromPVC(ctx context.Context, client client.Client, apiReader client.Reader,
	k8sClient kubernetes.Interface, pvc *v1.PersistentVolumeClaim, nodeUUID string) (string, error) {
	log := logger.GetLogger(ctx)

	defer pvclock.LockPVC(ctx, pvc.Namespace, pvc.Name)()

	latest := &v1.PersistentVolumeClaim{}
	err := apiReader.Get(ctx, k8stypes.NamespacedName{Name: pvc.Name, Namespace: pvc.Namespace}, latest)
	if err != nil {
		if apierrors.IsNotFound(err) {
			log.Infof("PersistentVolumeClaim: %q on namespace: %q not found. Returning nil", pvc.Name, pvc.Namespace)
			return "", nil
		}
		log.Errorf("failed to get PersistentVolumeClaim: %q on namespace: %q from the API server. Error: %+v",
			pvc.Name, pvc.Namespace, err)
		return csifault.CSIApiServerOperationFault, err
	}
	latest.DeepCopyInto(pvc)

	if err := removeLegacyUsedByAnnotation(ctx, k8sClient, pvc, nodeUUID); err != nil {
		return csifault.CSIApiServerOperationFault, err
	}

	// Before proceeding with finalizer removal, check if PVC has any used-by annotations
	if pvcHasUsedByAnnotaion(ctx, pvc) {
		log.Infof("PVC %s still has used-by annotations, skipping finalizer removal", pvc.Name)
		return "", nil
	}

	finalizerFound := false
	// original must be captured before mutating pvc.Finalizers below, otherwise
	// the merge patch computed in updateSVPVC would diff two identical objects
	// and produce a no-op patch, silently failing to remove the finalizer.
	original := pvc.DeepCopy()
	for i, finalizer := range pvc.Finalizers {
		if finalizer == cnsoptypes.CNSPvcFinalizer {
			log.Infof("Removing %q finalizer from PersistentVolumeClaim: %q on namespace: %q",
				cnsoptypes.CNSPvcFinalizer, pvc.Name, pvc.Namespace)
			pvc.Finalizers = append(pvc.Finalizers[:i], pvc.Finalizers[i+1:]...)
			finalizerFound = true
			break
		}
	}
	if !finalizerFound {
		log.Infof("Finalizer: %q not found on PersistentVolumeClaim: %q on namespace: %q not found. Returning nil",
			cnsoptypes.CNSPvcFinalizer, pvc.Name, pvc.Namespace)
		return "", nil
	}
	faulttype, err := updateSVPVC(ctx, client, apiReader, original, pvc, true)
	if err != nil {
		if apierrors.IsNotFound(err) {
			log.Infof("PersistentVolumeClaim: %q on namespace: %q not found. Returning nil", pvc.Name, pvc.Namespace)
			return "", nil
		}
		log.Errorf("failed to update PersistentVolumeClaim: %q on namespace: %q. Error: %+v",
			pvc.Name, pvc.Namespace, err)
	}
	return faulttype, err

}

// updateSVPVC patches the finalizer change made to pvc onto the API server.
// original must be a copy of pvc taken before the caller mutated its
// Finalizers, so that the merge patch computed against pvc actually reflects
// the finalizer add/remove.
func updateSVPVC(ctx context.Context, client client.Client, apiReader client.Reader,
	original, pvc *v1.PersistentVolumeClaim, removeCnsPvcFinalizer bool) (string, error) {
	log := logger.GetLogger(ctx)
	err := k8s.PatchObject(ctx, client, original, pvc)
	if err != nil {
		if apierrors.IsConflict(err) {
			log.Infof("Observed conflict while updating the SV PVC %q in namespace %q."+
				"Reapplying changes to the latest SV PVC object.", pvc.Name, pvc.Namespace)

			// Fetch the latest pvc object from the API server and apply changes on top of it.
			// The cached client could return the same stale copy that caused the conflict.
			latestPVCObject := &v1.PersistentVolumeClaim{}
			err = apiReader.Get(ctx, k8stypes.NamespacedName{Name: pvc.Name, Namespace: pvc.Namespace}, latestPVCObject)
			if err != nil {
				log.Errorf("Error fetching the SV PVC with name: %q on namespace: %q. Err: %+v",
					pvc.Name, pvc.Namespace, err)
				return csifault.CSIApiServerOperationFault, err
			}

			// The callers of updateSVPVC are only updating the instance finalizers
			// Hence we add/remove the finalizers on the latest PVC object from API server.
			// originalLatest is captured before mutating latestPVCObject.Finalizers
			// below, otherwise the merge patch would diff two identical objects and
			// produce a no-op patch, silently failing to persist the finalizer change.
			originalLatest := latestPVCObject.DeepCopy()
			if removeCnsPvcFinalizer {
				for i, finalizer := range latestPVCObject.Finalizers {
					if finalizer == cnsoptypes.CNSPvcFinalizer {
						log.Infof("Removing %q finalizer from PersistentVolumeClaim: %q on namespace: %q",
							cnsoptypes.CNSPvcFinalizer, pvc.Name, pvc.Namespace)
						latestPVCObject.Finalizers = append(latestPVCObject.Finalizers[:i], latestPVCObject.Finalizers[i+1:]...)
						break
					}
				}
			} else {
				latestPVCObject.Finalizers = append(latestPVCObject.Finalizers, cnsoptypes.CNSPvcFinalizer)
			}
			err := k8s.PatchObject(ctx, client, originalLatest, latestPVCObject)
			if err != nil {
				if apierrors.IsConflict(err) {
					log.Infof("Observed conflict again, while updating the SV PVC %q in namespace %q."+
						"Returning error and setting the faulttype as nonStorage fault as the next reconciliation "+
						"will be invoked.", pvc.Name, pvc.Namespace)
					return csifault.CSIResourceUpdateConflictFault, err
				} else {
					log.Errorf("failed to update SV PVC : %q on namespace: %q. Error: %+v",
						pvc.Name, pvc.Namespace, err)
					return csifault.CSIApiServerOperationFault, err
				}
			}
		} else {
			log.Errorf("failed to update SV PVC : %q on namespace: %q. Error: %+v",
				pvc.Name, pvc.Namespace, err)
			return csifault.CSIApiServerOperationFault, err
		}
	}
	return "", nil
}

// isVmCrPresent checks whether VM CR is present in SV namespace
// with given vmuuid and returns the VirtualMachine CR object if it is found.
// UUIDs are compared case-insensitively and ignoring surrounding whitespace,
// matching the normalization done by the vCenter lookup (GetVirtualMachineByUUID).
func isVmCrPresent(ctx context.Context, vmOperatorClient client.Client,
	vmuuid string, namespace string) (*vmoperatortypes.VirtualMachine, error) {
	log := logger.GetLogger(ctx)
	vmList, err := utils.ListVirtualMachines(ctx, vmOperatorClient, namespace)
	if err != nil {
		msg := fmt.Sprintf("failed to list virtualmachines with error: %+v", err)
		log.Error(msg)
		return nil, err
	}
	normalizedUUID := strings.ToLower(strings.TrimSpace(vmuuid))
	for _, vmInstance := range vmList.Items {
		biosUUID := strings.ToLower(strings.TrimSpace(vmInstance.Status.BiosUUID))
		// Skip VM CRs whose BiosUUID is not populated yet so an empty
		// UUID never matches.
		if biosUUID != "" && biosUUID == normalizedUUID {
			msg := fmt.Sprintf("VM CR with BiosUUID: %s found in namespace: %s",
				vmuuid, namespace)
			log.Infof(msg)
			return &vmInstance, nil
		}
	}
	msg := fmt.Sprintf("VM CR with BiosUUID: %s not found in namespace: %s",
		vmuuid, namespace)
	log.Info(msg)
	return nil, nil
}

// updateErrorOnInstanceToDisallowAttach sets error on the CnsNodeVMAttachment CR
// so that devops user can detach this volume
// from the VM and re-attach it so that the new Batch Attach flow is triggered.
func (r *ReconcileCnsNodeVMAttachment) updateErrorOnInstanceToDisallowAttach(ctx context.Context,
	instance *v1a1.CnsNodeVmAttachment) error {
	log := logger.GetLogger(ctx)

	log.Infof("Attach should happen via the new CnsNodeVMBatchAttachment CRD. Skipping attach.")
	msg := "CnsNodeVmAttachment is deprecated. Detach this PVC from the VM and reattach it " +
		"so that a CnsNodeVMBatchAttachment is used instead."
	instance.Status.Error = msg
	err := k8s.UpdateStatus(ctx, r.client, instance)
	if err != nil {
		log.Errorf("updateCnsNodeVMAttachment failed. err: %v", err)
		return err
	}
	recordEvent(ctx, r, instance, v1.EventTypeWarning, msg)
	return nil
}

// getVCDatacenterFromConfig returns datacenter registered for each vCenter
func getVCDatacentersFromConfig(cfg *config.Config) (map[string][]string, error) {
	var err error
	vcdcMap := make(map[string][]string)
	for host, value := range cfg.VirtualCenter {
		key := host.String()
		dcList := strings.Split(value.Datacenters, ",")
		for _, dc := range dcList {
			dcMoID := strings.TrimSpace(dc)
			if dcMoID != "" {
				vcdcMap[key] = append(vcdcMap[key], dcMoID)
			}
		}
	}
	if len(vcdcMap) == 0 {
		err = errors.New("unable to get vCenter datacenters from the vSphere configuration")
	}
	return vcdcMap, err
}

// getVolumeID gets the volume ID from the PV that is bound to PVC by pvcName.
func getVolumeID(ctx context.Context, pvcName string,
	namespace string) (string, string, error) {
	log := logger.GetLogger(ctx)
	// Get PVC by pvcName from namespace.
	pvc, err := commonco.ContainerOrchestratorUtility.GetPvcObjectByName(ctx, pvcName, namespace)
	if err != nil {
		log.Errorf("failed to get PVC with volumename: %q on namespace: %q. Err: %s",
			pvcName, namespace, err)
		return "", csifault.CSIApiServerOperationFault, err
	}

	// Check if PVC is bound to a PV.
	if pvc.Spec.VolumeName == "" || pvc.Status.Phase != v1.ClaimBound {
		err := fmt.Errorf("PVC with name: %q in namespace: %q is not bound to a PV. "+
			"PV: %q, Status: %q", pvcName, namespace, pvc.Spec.VolumeName, pvc.Status.Phase)
		log.Warn(err.Error())
		return "", csifault.CSIPvNotFoundInPvcSpecFault, err
	}

	// Get PV by name.
	pv, err := commonco.ContainerOrchestratorUtility.GetPvObjectByName(ctx, pvc.Spec.VolumeName)
	if err != nil {
		log.Errorf("failed to get PV with name: %q for PVC: %q. Err: %s",
			pvc.Spec.VolumeName, pvcName, err)
		return "", csifault.CSIPvNotFoundInPvcSpecFault, err
	}

	return pv.Spec.CSI.VolumeHandle, "", nil
}

func updateCnsNodeVMAttachment(ctx context.Context, client client.Client,
	instance *v1a1.CnsNodeVmAttachment) error {
	log := logger.GetLogger(ctx)
	err := client.Update(ctx, instance)
	if err != nil {
		if apierrors.IsConflict(err) {
			log.Infof("Observed conflict while updating CnsNodeVmAttachment instance %q in namespace %q."+
				"Reapplying changes to the latest instance.", instance.Name, instance.Namespace)

			// Fetch the latest instance version from the API server and apply changes on top of it.
			latestInstance := &v1a1.CnsNodeVmAttachment{}
			err = client.Get(ctx, k8stypes.NamespacedName{Name: instance.Name, Namespace: instance.Namespace}, latestInstance)
			if err != nil {
				log.Errorf("Error reading the CnsNodeVmAttachment with name: %q on namespace: %q. Err: %+v",
					instance.Name, instance.Namespace, err)
				// Error reading the object - return error
				return err
			}

			// The callers of updateCnsNodeVMAttachment are either updating the instance finalizers or
			// one of the fields in instance status.
			// Hence we copy only finalizers and Status from the instance passed for update
			// on the latest instance from API server.
			latestInstance.Finalizers = instance.Finalizers
			latestInstance.Status = *instance.Status.DeepCopy()

			err := client.Update(ctx, latestInstance)
			if err != nil {
				log.Errorf("failed to update CnsNodeVmAttachment instance: %q on namespace: %q. Error: %+v",
					instance.Name, instance.Namespace, err)
				return err
			}
			return nil
		} else {
			log.Errorf("failed to update CnsNodeVmAttachment instance: %q on namespace: %q. Error: %+v",
				instance.Name, instance.Namespace, err)
		}
	}
	return err
}

// recordEvent records the event, sets the backOffDuration for the instance
// appropriately and logs the message.
// backOffDuration is reset to 1 second on success and doubled on failure.
func recordEvent(ctx context.Context, r *ReconcileCnsNodeVMAttachment,
	instance *v1a1.CnsNodeVmAttachment, eventtype string, msg string) {
	log := logger.GetLogger(ctx)
	namespacedName := k8stypes.NamespacedName{
		Name:      instance.Name,
		Namespace: instance.Namespace,
	}
	switch eventtype {
	case v1.EventTypeWarning:
		// Double backOff duration.
		backOffDurationMapMutex.Lock()
		backOffDuration[namespacedName] = min(backOffDuration[namespacedName]*2,
			cnsoptypes.MaxBackOffDurationForReconciler)
		backOffDurationMapMutex.Unlock()
		r.recorder.Event(instance, v1.EventTypeWarning, "NodeVMAttachFailed", msg)
		log.Error(msg)
	case v1.EventTypeNormal:
		// Reset backOff duration to one second.
		backOffDurationMapMutex.Lock()
		backOffDuration[namespacedName] = time.Second
		backOffDurationMapMutex.Unlock()
		r.recorder.Event(instance, v1.EventTypeNormal, "NodeVMAttachSucceeded", msg)
		log.Info(msg)
	}
}

func addCNSFinalizer(ctx context.Context, c client.Client,
	instance *v1a1.CnsNodeVmAttachment) error {
	// TODO: we can use the AddFinalizer function from the k8s library
	for _, finalizer := range instance.Finalizers {
		if finalizer == cnsoptypes.CNSFinalizer {
			// already exists. No patch needed.
			return nil
		}
	}

	return k8s.PatchFinalizers(ctx, c, instance, append(instance.Finalizers, cnsoptypes.CNSFinalizer))
}
