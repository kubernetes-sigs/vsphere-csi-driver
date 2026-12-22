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

package volume

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/davecgh/go-spew/spew"
	"github.com/vmware/govmomi/cns"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/fault"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/task"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/soap"
	vim25types "github.com/vmware/govmomi/vim25/types"
	"github.com/vmware/govmomi/vslm"
	vslmmethods "github.com/vmware/govmomi/vslm/methods"
	vslmtypes "github.com/vmware/govmomi/vslm/types"
	"google.golang.org/grpc/codes"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	csifault "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fault"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/prometheus"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeoperationrequest"
)

const (
	// defaultTaskCleanupIntervalInMinutes is default interval for cleaning up
	// expired create volume tasks.
	// TODO: This timeout will be configurable in future releases.
	defaultTaskCleanupIntervalInMinutes = 1
	// defaultListViewCleanupInvalidTasksInMinutes is the interval for removing tasks from the listview
	// and internal map that couldn't be removed due to any vc issues
	defaultListViewCleanupInvalidTasksInMinutes = 15

	// VolumeOperationTimeoutInSeconds specifies the default CSI operation timeout in seconds
	VolumeOperationTimeoutInSeconds = 300

	listviewAdditionError = "failed to add task to list view"

	// defaultOpsExpirationTimeInHours is expiration time for create volume operations.
	// TODO: This timeout will be configurable in future releases
	defaultOpsExpirationTimeInHours = 1

	// maxLengthOfVolumeNameInCNS is the maximum length of CNS volume name.
	maxLengthOfVolumeNameInCNS = 80
	// Alias for TaskInvocationStatus constants.
	taskInvocationStatusInProgress = cnsvolumeoperationrequest.TaskInvocationStatusInProgress
	taskInvocationStatusSuccess    = cnsvolumeoperationrequest.TaskInvocationStatusSuccess
	taskInvocationStatusError      = cnsvolumeoperationrequest.TaskInvocationStatusError
	// Task status PartiallyFailed should be used when object creation completes successfully, but post-processing
	// fails. e.g. When snapshot creation is successful, but update db failed, then task status will be marked as
	// PartiallyFailed.
	taskInvocationStatusPartiallyFailed = cnsvolumeoperationrequest.TaskInvocationStatusPartiallyFailed

	// MbInBytes is the number of bytes in one mebibyte.
	MbInBytes = int64(1024 * 1024)
)

// Manager provides functionality to manage volumes.
type Manager interface {
	// CreateVolume creates a new volume given its spec.
	// When CreateVolume failed, the second return value (faultType) and third return value(error) need to be set, and
	// should not be nil.
	// extraParams can be used to send in any values not present in the CnsVolumeCreateSpec param.
	CreateVolume(ctx context.Context, spec *cnstypes.CnsVolumeCreateSpec, extraParams interface{}) (
		*CnsVolumeInfo, string, error)
	// AttachVolume attaches a volume to a virtual machine given the spec.
	// When AttachVolume failed, the second return value (faultType) and third return value(error) need to be set, and
	// should not be nil.
	AttachVolume(ctx context.Context, vm *cnsvsphere.VirtualMachine,
		volumeID string, checkNVMeController bool) (string, string, error)
	// DetachVolume detaches a volume from the virtual machine given the spec.
	// When DetachVolume failed, the first return value (faultType) and second return value(error) need to be set, and
	// should not be nil.
	DetachVolume(ctx context.Context, vm *cnsvsphere.VirtualMachine, volumeID string) (string, error)
	// DeleteVolume deletes a volume given its spec.
	// When DeleteVolume failed, the first return value (faultType) and second return value(error) need to be set, and
	// should not be nil.
	DeleteVolume(ctx context.Context, volumeID string, deleteDisk bool) (string, error)
	// UpdateVolumeMetadata updates a volume metadata given its spec.
	UpdateVolumeMetadata(ctx context.Context, spec *cnstypes.CnsVolumeMetadataUpdateSpec) error
	// UpdateVolumeCrypto encrypts a volume given its spec.
	UpdateVolumeCrypto(ctx context.Context, spec *cnstypes.CnsVolumeCryptoUpdateSpec) error
	// QueryVolumeInfo calls the CNS QueryVolumeInfo API and return a task, from
	// which CnsQueryVolumeInfoResult is extracted.
	QueryVolumeInfo(ctx context.Context, volumeIDList []cnstypes.CnsVolumeId) (*cnstypes.CnsQueryVolumeInfoResult, error)
	// QueryAllVolume returns all volumes matching the given filter and selection.
	QueryAllVolume(ctx context.Context, queryFilter cnstypes.CnsQueryFilter,
		querySelection cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error)
	// QueryVolumeAsync returns CnsQueryResult matching the given filter by using
	// CnsQueryAsync API. QueryVolumeAsync takes querySelection spec, which helps
	// to specify which fields have to be returned for the query entities. All
	// volume fields would be returned as part of the CnsQueryResult, if the
	// querySelection parameters are not specified.
	QueryVolumeAsync(ctx context.Context, queryFilter cnstypes.CnsQueryFilter,
		querySelection *cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error)
	// QueryVolume returns volumes matching the given filter.
	QueryVolume(ctx context.Context, queryFilter cnstypes.CnsQueryFilter) (*cnstypes.CnsQueryResult, error)
	// RelocateVolume migrates volumes to their target datastore as specified in relocateSpecList.
	RelocateVolume(ctx context.Context, relocateSpecList ...cnstypes.BaseCnsVolumeRelocateSpec) (*object.Task, error)
	// ExpandVolume expands a volume to a new size.
	// When ExpandVolume failed, the first return value (faultType) and second return value(error) need to be set, and
	// should not be nil.
	ExpandVolume(ctx context.Context, volumeID string, size int64, extraParams interface{}) (string, error)
	// ResetManager helps set new manager instance and VC configuration.
	ResetManager(ctx context.Context, vcenter *cnsvsphere.VirtualCenter) error
	// ConfigureVolumeACLs configures net permissions for a given CnsVolumeACLConfigureSpec.
	ConfigureVolumeACLs(ctx context.Context, spec cnstypes.CnsVolumeACLConfigureSpec) error
	// RegisterDisk registers virtual disks as FCDs using Vslm endpoint.
	RegisterDisk(ctx context.Context, path string, name string) (string, error)
	// RetrieveVStorageObject helps in retreiving virtual disk information for a given volume id.
	RetrieveVStorageObject(ctx context.Context, volumeID string) (*vim25types.VStorageObject, error)
	// ProtectVolumeFromVMDeletion sets keepAfterDeleteVm control flag on migrated volume
	ProtectVolumeFromVMDeletion(ctx context.Context, volumeID string) error
	// UnprotectVolumeFromVMDeletion clears the keepAfterDeleteVm control flag for
	// the given volumeID using the VSLM endpoint. Unlike ClearVolumeControlFlags
	// (CNS API, vSphere 9.2+), this works on older vSphere too.
	UnprotectVolumeFromVMDeletion(ctx context.Context, volumeID string) error
	// SetVolumeControlFlags sets control flags for a given volume.
	SetVolumeControlFlags(ctx context.Context, volumeID string, controlFlags []string) error
	// ClearVolumeControlFlags clears control flags for a given volume.
	ClearVolumeControlFlags(ctx context.Context, volumeID string, controlFlags []string) error
	// CreateSnapshot helps create a snapshot for a block volume
	CreateSnapshot(ctx context.Context, volumeID string, desc string, extraParams interface{}) (*CnsSnapshotInfo, error)
	// DeleteSnapshot helps delete a snapshot for a block volume
	DeleteSnapshot(ctx context.Context, volumeID string, snapshotID string,
		extraParams interface{}) (*CnsSnapshotInfo, error)
	// QuerySnapshots retrieves the list of snapshots based on the query filter.
	QuerySnapshots(ctx context.Context, snapshotQueryFilter cnstypes.CnsSnapshotQueryFilter) (
		*cnstypes.CnsSnapshotQueryResult, error)
	// MonitorCreateVolumeTask monitors the CNS task which is created for volume creation
	// as part of volume idempotency feature
	MonitorCreateVolumeTask(ctx context.Context,
		volumeOperationDetails **cnsvolumeoperationrequest.VolumeOperationRequestDetails, task *object.Task,
		volNameFromInputSpec, clusterID string) (*CnsVolumeInfo,
		string, error)
	// GetOperationStore returns the VolumeOperationRequest interface
	GetOperationStore() cnsvolumeoperationrequest.VolumeOperationRequest
	// IsListViewReady returns the status of the listview + property collector mechanism
	IsListViewReady() bool
	// SetListViewNotReady explicitly states the listview state as not ready
	// use case: unit tests
	SetListViewNotReady(ctx context.Context)
	// BatchAttachVolumes attaches multiple volumes to a virtual machine.
	BatchAttachVolumes(ctx context.Context,
		vm *cnsvsphere.VirtualMachine, batchAttachRequest []BatchAttachRequest) ([]BatchAttachResult, string, error)
	// UnregisterVolume unregisters a volume from CNS.
	// If unregisterDisk is true, it will also unregister the disk from FCD.
	UnregisterVolume(ctx context.Context, volumeID string, unregisterDisk bool) (string, error)
	// SyncVolume returns the aggregated capacity for volumes
	SyncVolume(ctx context.Context, syncVolumeSpecs []cnstypes.CnsSyncVolumeSpec) (string, error)
	// ReRegisterVolume re-registers a volume to CNS when CnsNotRegisteredFault is encountered
	ReRegisterVolume(ctx context.Context, volumeID string) error
	// QueryFCDAllocatedBlocks returns allocated block ranges for an FCD snapshot.
	QueryFCDAllocatedBlocks(ctx context.Context, volumeID, snapshotID string,
		startingOffset uint64) ([]DiskArea, uint64, error)
	// QueryFCDChangedBlocks returns changed block ranges using FCD VSLM QueryChangedDiskAreas with baseChangeID.
	QueryFCDChangedBlocks(ctx context.Context, volumeID, targetSnapshotID, baseChangeID string,
		startingOffset uint64) ([]DiskArea, uint64, error)
}

// CnsVolumeInfo hold information related to volume created by CNS.
type CnsVolumeInfo struct {
	DatastoreURL string
	VolumeID     cnstypes.CnsVolumeId
	Clusters     []vim25types.ManagedObjectReference
	// Host is the ESX HostSystem MoRef that CNS selected for a host-local volume, as reported in
	// the CNS placement result. Nil for non-host-local volumes.
	Host *vim25types.ManagedObjectReference
}

type CnsSnapshotInfo struct {
	SnapshotLatestOperationCompleteTime time.Time
	SnapshotID                          string
	SourceVolumeID                      string
	SnapshotDescription                 string
	ChangedBlockTrackingId              string
	// AggregatedSnapshotCapacityInMb is measured during the call that returns it, by a CNS task that
	// call invoked or a CNS query it issued. It is never replayed from an earlier attempt, so callers
	// may treat it as newer than anything they read before the call.
	AggregatedSnapshotCapacityInMb int64
}

// CreateVolumeExtraParams consist of values required by the CreateVolume interface and
// are not present in the CNS CreateVolume spec.
type CreateVolumeExtraParams struct {
	StorageClassName                        string
	VolumeAttributesClassName               string
	Namespace                               string
	VolSizeBytes                            int64
	IsPodVMOnStretchSupervisorFSSEnabled    bool
	IsMultipleClustersPerVsphereZoneEnabled bool
}

// CreateSnapshotExtraParams consist of values required by the CreateSnapshot interface and
// are not present in the CNS CreateSnapshot spec.
type CreateSnapshotExtraParams struct {
	Capacity                       *resource.Quantity
	StorageClassName               string
	VolumeAttributesClassName      string
	StoragePolicyID                string
	Namespace                      string
	IsStorageQuotaM2FSSEnabled     bool
	IsCSITransactionSupportEnabled bool
}

// DeleteSnapshotExtraParams consist of values required by the DeleteSnapshot interface and
// are not present in the CNS DeleteSnapshot spec.
type DeletesnapshotExtraParams struct {
	Capacity                   *resource.Quantity
	StorageClassName           string
	VolumeAttributesClassName  string
	StoragePolicyID            string
	Namespace                  string
	IsStorageQuotaM2FSSEnabled bool
}

// ExpandVolumeExtraParams consist of values required by the ExpandVolume interface and
// are not present in the CNS ExpandVolume spec
type ExpandVolumeExtraParams struct {
	// Capacity stores the original volume size which is from CNSVolumeInfo
	Capacity                             *resource.Quantity
	StorageClassName                     string
	VolumeAttributesClassName            string
	StoragePolicyID                      string
	Namespace                            string
	IsPodVMOnStretchSupervisorFSSEnabled bool
	// AlreadyAtRequestedSize is set when the caller found that CNS already holds the volume at, or above,
	// the requested size, so no CNS ExtendVolume must be issued. ExpandVolume then only reconciles an
	// ExtendVolume task left pending in the operation store (for example after a controller restart), so
	// the stored operation reaches a final state.
	AlreadyAtRequestedSize bool
}

// isAlreadyAtRequestedSize returns whether the ExpandVolume extra params ask only to reconcile a volume
// that is already at the requested size.
func isAlreadyAtRequestedSize(extraParams interface{}) bool {
	params, ok := extraParams.(*ExpandVolumeExtraParams)
	return ok && params != nil && params.AlreadyAtRequestedSize
}

var (
	// managerInstance is a Manager singleton.
	managerInstance *defaultManager
	// managerInstanceMap hold volume manager for vCenter servers
	managerInstanceMap = make(map[commontypes.FQDN]*defaultManager)
	// managerInstanceLock is used for mitigating race condition during
	// read/write on manager instance.
	managerInstanceLock sync.Mutex
	volumeTaskMap       = make(map[string]*createVolumeTaskDetails)
	// volumeTaskMapLock guards all reads and writes of volumeTaskMap.
	volumeTaskMapLock sync.Mutex
	snapshotTaskMap   = make(map[string]*createSnapshotTaskDetails)
	// snapshotTaskMapLock guards all reads and writes of snapshotTaskMap.
	// Alternatively, we may use Sync.Map for snapshotTaskMap without using a lock explicitly
	snapshotTaskMapLock sync.Mutex
	// Alias for CreateVolumeOperationRequestDetails function declaration.
	createRequestDetails = cnsvolumeoperationrequest.CreateVolumeOperationRequestDetails
)

// createSnapshotTaskDetails has the same structure as createVolumeTaskDetails
type createSnapshotTaskDetails struct {
	createVolumeTaskDetails
}

// createVolumeTaskDetails contains taskInfo object and expiration time.
type createVolumeTaskDetails struct {
	task           *object.Task
	expirationTime time.Time
}

// GetManager returns the Manager instance.
func GetManager(ctx context.Context, vc *cnsvsphere.VirtualCenter,
	operationStore cnsvolumeoperationrequest.VolumeOperationRequest,
	idempotencyHandlingEnabled, multivCenterEnabled,
	multivCenterTopologyDeployment bool,
	clusterFlavor cnstypes.CnsClusterFlavor,
	clusterId, clusterDistribution string) (Manager, error) {
	log := logger.GetLogger(ctx)
	managerInstanceLock.Lock()
	defer managerInstanceLock.Unlock()
	if !multivCenterEnabled {
		if managerInstance != nil {
			log.Infof("Retrieving existing defaultManager...")
			return managerInstance, nil
		}
		log.Infof("Initializing new defaultManager...")
		managerInstance = &defaultManager{
			operationStore:             operationStore,
			idempotencyHandlingEnabled: idempotencyHandlingEnabled,
			clusterFlavor:              clusterFlavor,
			clusterId:                  clusterId,
			clusterDistribution:        clusterDistribution,
		}
		managerInstance.virtualCenter.Store(vc)
	} else {
		managerInstance = managerInstanceMap[vc.Config.Host]
		if managerInstance != nil {
			log.Infof("Retrieving existing defaultManager for vCenter: %q", vc.Config.Host)
			return managerInstance, nil
		}
		log.Infof("Initializing new defaultManager for vCenter: %q", vc.Config.Host)
		managerInstance = &defaultManager{
			operationStore:                 operationStore,
			idempotencyHandlingEnabled:     idempotencyHandlingEnabled,
			multivCenterTopologyDeployment: multivCenterTopologyDeployment,
			clusterFlavor:                  clusterFlavor,
			clusterId:                      clusterId,
			clusterDistribution:            clusterDistribution,
		}
		managerInstance.virtualCenter.Store(vc)
		managerInstanceMap[vc.Config.Host] = managerInstance
	}
	err := managerInstance.initListView(ctx)
	if err != nil {
		return nil, err
	}
	return managerInstance, nil
}

// DefaultManager provides functionality to manage volumes.
type defaultManager struct {
	operationStore cnsvolumeoperationrequest.VolumeOperationRequest
	listViewIf     ListViewIf
	// virtualCenter is the vCenter this manager talks to. ResetManager replaces it on a
	// configuration reload while operations are running, so it is read only through vc().
	virtualCenter                  atomic.Pointer[cnsvsphere.VirtualCenter]
	clusterFlavor                  cnstypes.CnsClusterFlavor
	clusterId                      string
	clusterDistribution            string
	idempotencyHandlingEnabled     bool
	multivCenterTopologyDeployment bool
}

// vc returns the vCenter this manager currently uses. An operation calls it once, at its start, and
// uses that VirtualCenter for the rest of the call, so a reload in the middle of the operation
// cannot mix two VirtualCenters into one request. Helpers that run inside an operation
// (createVolume, deleteVolume, queryAllVolume, reRegisterVolume, ...) take the caller's
// VirtualCenter as a parameter and must not call vc() again: a reload between the two loads would
// hand the helper a VirtualCenter the caller never ran ConnectCns on.
//
// The load takes no lock and never waits. Do not replace it with a read under managerInstanceLock:
// ResetManager holds that lock while the listview rebuilds against vCenter, and every operation
// would then wait behind the rebuild (see #4508).
func (m *defaultManager) vc() *cnsvsphere.VirtualCenter {
	return m.virtualCenter.Load()
}

// ClearTaskInfoObjects is a go routine which runs in the background to clean
// up expired taskInfo objects from volumeTaskMap.
func ClearTaskInfoObjects() {
	// At a frequency of every 1 minute, check if there are expired taskInfo
	// objects and delete them from the volumeTaskMap.
	ticker := time.NewTicker(time.Duration(defaultTaskCleanupIntervalInMinutes) * time.Minute)
	for range ticker.C {
		clearExpiredTaskInfoObjects()
	}
}

// clearExpiredTaskInfoObjects deletes expired entries from volumeTaskMap and
// snapshotTaskMap. Each map's lock is held for the whole iteration so that a
// concurrent write cannot trigger "concurrent map iteration and map write".
func clearExpiredTaskInfoObjects() {
	log := logger.GetLoggerWithNoContext()
	func() {
		volumeTaskMapLock.Lock()
		defer volumeTaskMapLock.Unlock()
		for pvc, taskDetails := range volumeTaskMap {
			if time.Until(taskDetails.expirationTime) < 0 {
				log.Debugf("Found an expired taskInfo: %+v for volume %q. Deleting it from task map",
					taskDetails.task, pvc)
				// Deleting from a map during its own range is safe in Go.
				delete(volumeTaskMap, pvc)
			}
		}
	}()
	// clear task info objects for CreateSnapshot task
	func() {
		snapshotTaskMapLock.Lock()
		defer snapshotTaskMapLock.Unlock()
		for snapshotTaskKey, taskDetails := range snapshotTaskMap {
			if time.Until(taskDetails.expirationTime) < 0 {
				log.Debugf("Found an expired taskInfo: %+v for snapshot %q. Deleting it from task map",
					taskDetails.task, snapshotTaskKey)
				delete(snapshotTaskMap, snapshotTaskKey)
			}
		}
	}()
}

func ClearInvalidTasksFromListView(multivCenterCSITopologyEnabled bool) {
	ticker := time.NewTicker(time.Duration(defaultListViewCleanupInvalidTasksInMinutes) * time.Minute)
	for range ticker.C {
		if multivCenterCSITopologyEnabled {
			for _, mgr := range managerInstanceMap {
				if mgr.listViewIf != nil {
					RemoveTasksMarkedForDeletion(mgr.listViewIf.(*ListViewImpl))
				}
			}
		} else {
			if managerInstance.listViewIf != nil {
				RemoveTasksMarkedForDeletion(managerInstance.listViewIf.(*ListViewImpl))
			}
		}
	}
}

// ResetManager points this manager, and its listview, at vcenter after a configuration reload.
//
// It updates m, the manager it is called on. With multiple vCenters, managerInstance is whichever
// manager GetManager returned last, so writing through it would give one vCenter's manager another
// vCenter's VirtualCenter. Operations already running keep the VirtualCenter they loaded at their
// start; new operations load vcenter.
func (m *defaultManager) ResetManager(ctx context.Context, vcenter *cnsvsphere.VirtualCenter) error {
	log := logger.GetLogger(ctx)
	managerInstanceLock.Lock()
	defer managerInstanceLock.Unlock()
	log.Infof("Re-initializing defaultManager.virtualCenter")
	m.virtualCenter.Store(vcenter)
	m.listViewIf.ResetVirtualCenter(ctx, vcenter)
	log.Infof("Done resetting volume.defaultManager")
	return nil
}

// GetOperationStore returns the VolumeOperationRequest interface
func (m *defaultManager) GetOperationStore() cnsvolumeoperationrequest.VolumeOperationRequest {
	return m.operationStore
}

// MonitorCreateVolumeTask monitors the CNS task which is created for volume creation
// as part of volume idempotency feature
func (m *defaultManager) MonitorCreateVolumeTask(ctx context.Context,
	volumeOperationDetails **cnsvolumeoperationrequest.VolumeOperationRequestDetails, task *object.Task,
	volNameFromInputSpec, clusterID string) (*CnsVolumeInfo, string, error) {
	return m.monitorCreateVolumeTask(ctx, m.vc(), volumeOperationDetails, task, volNameFromInputSpec, clusterID)
}

// monitorCreateVolumeTask is MonitorCreateVolumeTask on the VirtualCenter the calling operation loaded.
func (m *defaultManager) monitorCreateVolumeTask(ctx context.Context, vc *cnsvsphere.VirtualCenter,
	volumeOperationDetails **cnsvolumeoperationrequest.VolumeOperationRequestDetails, task *object.Task,
	volNameFromInputSpec, clusterID string) (*CnsVolumeInfo, string, error) {
	var (
		err                               error
		faultType                         string
		taskInfo                          *vim25types.TaskInfo
		vCenterServerForVolumeOperationCR string
	)
	log := logger.GetLogger(ctx)
	log.Debugf("Invoked MonitorCreateVolumeTask for task: %v", task.Reference())
	if m.multivCenterTopologyDeployment {
		vCenterServerForVolumeOperationCR = vc.Config.Host.String()
	}

	taskInfo, err = m.waitOnTask(ctx, task.Reference())

	if err != nil {
		if errors.Is(err, ErrTaskMonitoring) {
			return nil, ExtractFaultTypeFromErr(ctx, err), err
		}
		if cnsvsphere.IsManagedObjectNotFound(err, task.Reference()) {
			log.Debugf("CreateVolume task %s not found in vCenter %s. Querying CNS "+
				"to determine if the volume %s was successfully created.",
				vc.Config.Host, task.Reference().Value, volNameFromInputSpec)
			queryFilter := cnstypes.CnsQueryFilter{
				Names:               []string{volNameFromInputSpec},
				ContainerClusterIds: []string{clusterID},
			}
			queryResult, queryAllVolumeErr := m.queryAllVolume(ctx, vc, queryFilter, cnstypes.CnsQuerySelection{})
			if queryAllVolumeErr != nil {
				log.Errorf("failed to query CNS for volume %s with error: %v. Cannot "+
					"determine if CreateVolume task %s was successful.", volNameFromInputSpec,
					queryAllVolumeErr, task.Reference().Value)
				return nil, ExtractFaultTypeFromErr(ctx, err), err
			}
			if len(queryResult.Volumes) > 0 {
				if len(queryResult.Volumes) != 1 {
					log.Infof("CNS Query returned multiple entries for volume %s: %v. Returning volume ID "+
						"of first entry: %s", volNameFromInputSpec, spew.Sdump(queryResult.Volumes),
						queryResult.Volumes[0].VolumeId.Id)
				}
				volumeID := queryResult.Volumes[0].VolumeId.Id
				*volumeOperationDetails = createRequestDetails(volNameFromInputSpec, volumeID, "", 0,
					(*volumeOperationDetails).QuotaDetails,
					(*volumeOperationDetails).OperationDetails.TaskInvocationTimestamp, task.Reference().Value,
					vCenterServerForVolumeOperationCR, (*volumeOperationDetails).OperationDetails.TaskID,
					taskInvocationStatusSuccess, "", "")
				log.Debugf("Found volume %s with id %s", volNameFromInputSpec, volumeID)
				return &CnsVolumeInfo{
					DatastoreURL: "",
					VolumeID: cnstypes.CnsVolumeId{
						Id: volumeID,
					},
				}, "", nil
			}
			log.Errorf("volume with name %s not present in CNS. Marking task %s as failed.",
				volNameFromInputSpec, task.Reference().Value)
			*volumeOperationDetails = createRequestDetails(volNameFromInputSpec, "", "", 0,
				(*volumeOperationDetails).QuotaDetails, (*volumeOperationDetails).OperationDetails.TaskInvocationTimestamp,
				task.Reference().Value, vCenterServerForVolumeOperationCR,
				(*volumeOperationDetails).OperationDetails.TaskID, taskInvocationStatusError, err.Error(), "")

			return nil, ExtractFaultTypeFromErr(ctx, err), err
		}

		// WaitForResult can fail for many reasons, including:
		// - CNS restarted and marked "InProgress" tasks as "Failed".
		// - Any failures from CNS.
		// - Any failures at lower layers like FCD and SPS.
		// In all cases, mark task as failed and retry.
		log.Errorf("failed to get CreateVolume taskInfo from CNS with error: %v", err)
		*volumeOperationDetails = createRequestDetails(volNameFromInputSpec, "", "", 0,
			(*volumeOperationDetails).QuotaDetails, (*volumeOperationDetails).OperationDetails.TaskInvocationTimestamp,
			task.Reference().Value, vCenterServerForVolumeOperationCR,
			(*volumeOperationDetails).OperationDetails.TaskID, taskInvocationStatusError, err.Error(), "")

		return nil, ExtractFaultTypeFromErr(ctx, err), err
	}

	log.Infof("CreateVolume: VolumeName: %q, opId: %q", volNameFromInputSpec, taskInfo.ActivationId)
	taskResult, err := getTaskResultFromTaskInfo(ctx, taskInfo)
	if err != nil {
		log.Errorf("failed to get task result for task %s and volume name %s with error: %v",
			task.Reference().Value, volNameFromInputSpec, err)
		faultType = ExtractFaultTypeFromErr(ctx, err)
		return nil, faultType, err
	}
	if taskResult == nil {
		return nil, csifault.CSITaskResultEmptyFault,
			logger.LogNewErrorf(log, "CNS returned no result for the CreateVolume task: %q, opID: %q",
				taskInfo.Task.Value, taskInfo.ActivationId)
	}
	volumeOperationRes := taskResult.GetCnsVolumeOperationResult()
	if volumeOperationRes.Fault != nil {
		// Do not pass a CnsLinkedCloneNotSupportedFault to IsNotSupportedFault: it expects a CnsFault and logs an error
		// for any other fault, while this one is an expected outcome. The last branch below handles it.
		_, isLinkedCloneNotSupported := volumeOperationRes.Fault.Fault.(*cnstypes.CnsLinkedCloneNotSupportedFault)
		if !isLinkedCloneNotSupported && IsNotSupportedFault(ctx, volumeOperationRes.Fault) {
			faultType = "vim25:NotSupported"
			err = fmt.Errorf("failed to create volume %q: CNS reported fault %q (%s)",
				volNameFromInputSpec, faultType, describeFault(volumeOperationRes.Fault))
		} else if _, ok := volumeOperationRes.Fault.Fault.(*cnstypes.CnsVolumeAlreadyExistsFault); ok {
			faultType = "vim.fault.CnsVolumeAlreadyExistsFault"
			err = fmt.Errorf("failed to create volume %q: CNS reported fault %q (%s) because a volume with "+
				"this name already exists", volNameFromInputSpec, faultType,
				describeFault(volumeOperationRes.Fault))
		} else {
			// Validate if the volume is already registered.
			faultType = ExtractFaultTypeFromVolumeResponseResult(ctx, volumeOperationRes)
			var resp *CnsVolumeInfo
			resp, err = validateCreateVolumeResponseFault(ctx, volNameFromInputSpec, volumeOperationRes)
			if err == nil {
				*volumeOperationDetails = createRequestDetails(volNameFromInputSpec, resp.VolumeID.Id, "", 0,
					(*volumeOperationDetails).QuotaDetails,
					(*volumeOperationDetails).OperationDetails.TaskInvocationTimestamp, task.Reference().Value,
					vCenterServerForVolumeOperationCR, taskInfo.ActivationId, taskInvocationStatusSuccess, "", "")
				return resp, faultType, err
			}
		}
		if err != nil {
			if IsCnsLinkedCloneNotSupportedFault(ctx, faultType) {
				// Not an error: the caller creates a full clone instead, or fails the request when it is not allowed to.
				log.Infof("err:%v observed for task: %v, volume name: %q, OpID: %q",
					err.Error(), task.Reference().Value, volNameFromInputSpec, taskInfo.ActivationId)
			} else {
				log.Errorf("err:%v observed for task: %v, volume name: %q, OpID: %q",
					err.Error(), task.Reference().Value, volNameFromInputSpec, taskInfo.ActivationId)
			}
			*volumeOperationDetails = createRequestDetails(volNameFromInputSpec, "", "", 0,
				(*volumeOperationDetails).QuotaDetails, (*volumeOperationDetails).OperationDetails.TaskInvocationTimestamp,
				task.Reference().Value, vCenterServerForVolumeOperationCR, taskInfo.ActivationId,
				taskInvocationStatusError, err.Error(), "")
			return nil, faultType, err
		}
	}
	// Extract the CnsVolumeInfo from the taskResult.
	resp, faultType, err := getCnsVolumeInfoFromTaskResult(ctx, vc, volNameFromInputSpec,
		volumeOperationRes.VolumeId, taskResult)
	if err != nil {
		if isResumableLookupFailure(ctx, err) {
			// The task succeeded; only the placement lookup this call makes
			// afterwards ran out of context. Recording Error here would clear
			// the task ID and leave the volume CNS just created orphaned,
			// because the retry would see no pending task and create another
			// one. Leave the record InProgress instead: the retry re-registers
			// the same task, gets its terminal update straight away, and
			// re-derives the datastore and placement the lookup failed to
			// read. If vCenter has reaped the task by then, the
			// ManagedObjectNotFound branch above recovers the volume by name.
			monitorErr := fmt.Errorf("%w: volume %q was created but its placement could not be read: %w",
				ErrTaskMonitoring, volNameFromInputSpec, err)
			log.Errorf("%v. leaving CreateVolume task %s recorded as in progress so the retry resumes it",
				monitorErr, task.Reference().Value)
			return nil, ExtractFaultTypeFromErr(ctx, monitorErr), monitorErr
		}
		// A real lookup failure. Record the volume ID even though the task is
		// marked failed: the volume exists, and this is the only place its ID
		// is written down.
		*volumeOperationDetails = createRequestDetails(volNameFromInputSpec, volumeOperationRes.VolumeId.Id, "", 0,
			(*volumeOperationDetails).QuotaDetails, (*volumeOperationDetails).OperationDetails.TaskInvocationTimestamp,
			task.Reference().Value, vCenterServerForVolumeOperationCR, taskInfo.ActivationId,
			taskInvocationStatusError, err.Error(), "")
	} else {
		*volumeOperationDetails = createRequestDetails(volNameFromInputSpec, resp.VolumeID.Id, "", 0,
			(*volumeOperationDetails).QuotaDetails, (*volumeOperationDetails).OperationDetails.TaskInvocationTimestamp,
			task.Reference().Value, vCenterServerForVolumeOperationCR, taskInfo.ActivationId,
			taskInvocationStatusSuccess, "", "")
	}
	return resp, faultType, err
}

// createVolumeWithImprovedIdempotency leverages the VolumeOperationRequest
// interface to persist CNS task information. It uses this persisted information
// to handle idempotency of CreateVolume callbacks to CNS for the same volume.
func (m *defaultManager) createVolumeWithImprovedIdempotency(ctx context.Context, vc *cnsvsphere.VirtualCenter,
	cnsClient *cns.Client,
	spec *cnstypes.CnsVolumeCreateSpec, extraParams interface{}) (resp *CnsVolumeInfo, faultType string,
	finalErr error) {
	log := logger.GetLogger(ctx)
	var (
		// Store the volume name passed in by input spec, this
		// name may exceed 80 characters.
		volNameFromInputSpec = spec.Name
		// Reference to the CreateVolume task on CNS.
		task *object.Task
		// Local instance of CreateVolume details that needs to
		// be persisted.
		volumeOperationDetails *cnsvolumeoperationrequest.VolumeOperationRequestDetails
		// quotaInfo consists of values required to populate QuotaDetails in CnsVolumeOperationRequest CR.
		quotaInfo                            *cnsvolumeoperationrequest.QuotaDetails
		isPodVMOnStretchSupervisorFSSEnabled bool
	)

	if extraParams != nil {
		createVolParams, ok := extraParams.(*CreateVolumeExtraParams)
		if !ok {
			return nil, csifault.CSIInternalFault,
				logger.LogNewErrorf(log, "unrecognised type for CreateVolume params: %+v", extraParams)
		}
		log.Debugf("Received CreateVolume extraParams: %+v", *createVolParams)

		isPodVMOnStretchSupervisorFSSEnabled = createVolParams.IsPodVMOnStretchSupervisorFSSEnabled
		if isPodVMOnStretchSupervisorFSSEnabled && m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
			var storagePolicyID string
			if len(spec.Profile) >= 1 {
				storagePolicyID = spec.Profile[0].(*vim25types.VirtualMachineDefinedProfileSpec).ProfileId
			}
			reservedQty := resource.NewQuantity(createVolParams.VolSizeBytes, resource.BinarySI)
			quotaInfo = &cnsvolumeoperationrequest.QuotaDetails{
				Reserved:                  reservedQty,
				StoragePolicyId:           storagePolicyID,
				StorageClassName:          createVolParams.StorageClassName,
				VolumeAttributesClassName: createVolParams.VolumeAttributesClassName,
				Namespace:                 createVolParams.Namespace,
			}
			log.Infof("QuotaInfo during CreateVolume call: %+v", *quotaInfo)
		}
	}

	if m.operationStore == nil {
		return nil, csifault.CSIInternalFault, logger.LogNewError(log, "operation store cannot be nil")
	}
	var vCenterServerForVolumeOperationCR string
	if m.multivCenterTopologyDeployment {
		vCenterServerForVolumeOperationCR = vc.Config.Host.String()
	}

	// Determine if CNS CreateVolume needs to be invoked.
	volumeOperationDetails, finalErr = m.operationStore.GetRequestDetails(ctx, volNameFromInputSpec)
	switch {
	case finalErr == nil:
		if volumeOperationDetails.OperationDetails != nil {
			// Validate if previous attempt was successful.
			if volumeOperationDetails.OperationDetails.TaskStatus == taskInvocationStatusSuccess &&
				volumeOperationDetails.VolumeID != "" {
				log.Infof("Volume with name %q and id %q is already created on CNS with opId: %q.",
					volNameFromInputSpec, volumeOperationDetails.VolumeID,
					volumeOperationDetails.OperationDetails.OpID)
				return &CnsVolumeInfo{
					DatastoreURL: "",
					VolumeID: cnstypes.CnsVolumeId{
						Id: volumeOperationDetails.VolumeID,
					},
				}, "", nil
			}

			// Validate if previous operation is pending.
			if IsTaskPending(volumeOperationDetails) {
				// A task ID only means anything on the vCenter that issued it.
				// The record is keyed by volume name alone, so in a multi-vCenter
				// deployment the manager reading it here may belong to a different
				// vCenter than the one still running the task -- the vanilla create
				// loops move on to the next vCenter when a create fails. Monitoring
				// A's task ID with B's client either finds nothing (and would record
				// Error, losing a create that is still running on A) or finds an
				// unrelated task of B's with the same ID. Neither is recoverable, so
				// refuse rather than guess, and leave the record untouched for a
				// retry that reaches the recorded vCenter.
				if recordedVC := volumeOperationDetails.OperationDetails.VCenterServer; recordedVC != "" &&
					!vc.Config.Host.Equal(recordedVC) {
					// fmt.Errorf, not logger.LogNewErrorf: the latter flattens the
					// error to a string, and callers match on ErrTaskMonitoring.
					finalErr = fmt.Errorf("%w: CreateVolume task %s for volume %s is pending on vCenter %q, "+
						"not on %q; retry must reach the vCenter that owns the task",
						ErrTaskMonitoring, volumeOperationDetails.OperationDetails.TaskID,
						volNameFromInputSpec, recordedVC, vc.Config.Host.String())
					log.Error(finalErr)
					return nil, csifault.CSIInternalFault, finalErr
				}
				log.Infof("Volume with name %s has CreateVolume task %s pending on CNS.",
					volNameFromInputSpec,
					volumeOperationDetails.OperationDetails.TaskID)
				taskMoRef := vim25types.ManagedObjectReference{
					Type:  "Task",
					Value: volumeOperationDetails.OperationDetails.TaskID,
				}
				resumed, taskErr := newTaskOnCurrentClient(vc, taskMoRef)
				if taskErr != nil {
					log.Error(taskErr)
					return nil, csifault.CSIInternalFault, taskErr
				}
				task = resumed
			}
		}
	case !apierrors.IsNotFound(finalErr):
		return nil, csifault.CSIInternalFault, finalErr
	}
	defer func() {
		// Persist the operation details before returning. Only success or error
		// needs to be stored as InProgress details are stored when the task is
		// created on CNS.
		if volumeOperationDetails != nil && volumeOperationDetails.OperationDetails != nil &&
			volumeOperationDetails.OperationDetails.TaskStatus != taskInvocationStatusInProgress {

			if m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload && isPodVMOnStretchSupervisorFSSEnabled {
				// Decrease the reserved field in QuotaDetails when the CreateVolume task is
				// successful or has errored out.
				taskStatus := volumeOperationDetails.OperationDetails.TaskStatus
				if (taskStatus == taskInvocationStatusSuccess || taskStatus == taskInvocationStatusError) &&
					volumeOperationDetails.QuotaDetails != nil {
					volumeOperationDetails.QuotaDetails.Reserved = resource.NewQuantity(0,
						resource.BinarySI)
					log.Infof("Setting the reserved field for VolumeOperationDetails instance %s to 0",
						volumeOperationDetails.Name)
				}
				tempErr := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails)
				if finalErr == nil && tempErr != nil {
					log.Errorf("failed to store CreateVolume details with error: %v", tempErr)
					finalErr = tempErr
				}
			} else {
				err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails)
				if err != nil {
					log.Warnf("failed to store CreateVolume details with error: %v", err)
				}
			}
		}
	}()
	if task == nil {
		// The task object is nil in two cases:
		// - No previous CreateVolume task for this volume was retrieved from the
		//   persistent store.
		// - The previous CreateVolume task failed.
		// In both cases, invoke CNS CreateVolume again.
		volumeOperationDetails = createRequestDetails(volNameFromInputSpec, "", "", 0,
			quotaInfo, metav1.Now(), "", vCenterServerForVolumeOperationCR, "",
			taskInvocationStatusInProgress, "", "")
		err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails)
		if err != nil {
			// Don't return if CreateVolume details can't be stored.
			log.Warnf("failed to store CreateVolume details with error: %v", err)
		}
		task, finalErr = invokeCNSCreateVolume(ctx, vc, cnsClient, spec)
		if finalErr != nil {
			log.Errorf("failed to create volume with error: %v", finalErr)
			volumeOperationDetails = createRequestDetails(volNameFromInputSpec, "", "", 0,
				quotaInfo, volumeOperationDetails.OperationDetails.TaskInvocationTimestamp, "",
				vCenterServerForVolumeOperationCR, "", taskInvocationStatusError, finalErr.Error(), "")
			faultType = ExtractFaultTypeFromErr(ctx, finalErr)
			return nil, faultType, finalErr
		}
		if !isStaticallyProvisioned(spec) {
			// Persist task details only for dynamically provisioned volumes.
			volumeOperationDetails = createRequestDetails(volNameFromInputSpec, "", "", 0,
				quotaInfo, metav1.Now(), task.Reference().Value, vCenterServerForVolumeOperationCR, "",
				taskInvocationStatusInProgress, "", "")
			err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails)
			if err != nil {
				// Don't return if CreateVolume details can't be stored.
				log.Warnf("failed to store CreateVolume details with error: %v", err)
			}
		}
	}

	return m.monitorCreateVolumeTask(ctx, vc, &volumeOperationDetails, task, volNameFromInputSpec,
		spec.Metadata.ContainerClusterArray[0].ClusterId)
}

// createVolumeWithTransaction creates a volume using the PVC UID as a
// deterministic VolumeId (supplied via CnsVolumeCreateSpec.VolumeId), making
// CreateVolume idempotent across retries — see IsCnsVolumeAlreadyExistsFault
// for how a retry with different placement candidates is detected and
// recovered from.
func (m *defaultManager) createVolumeWithTransaction(ctx context.Context, vc *cnsvsphere.VirtualCenter,
	cnsClient *cns.Client,
	spec *cnstypes.CnsVolumeCreateSpec, extraParams interface{}) (resp *CnsVolumeInfo, faultType string,
	finalErr error) {
	log := logger.GetLogger(ctx)
	var (
		// Store the volume name passed in by input spec, this
		// name may exceed 80 characters.
		volNameFromInputSpec = spec.Name
		// Reference to the CreateVolume task on CNS.
		task *object.Task
		// Local instance of CreateVolume details that needs to
		// be persisted.
		volumeOperationDetails *cnsvolumeoperationrequest.VolumeOperationRequestDetails
		// quotaInfo consists of values required to populate QuotaDetails in CnsVolumeOperationRequest CR.
		quotaInfo                            *cnsvolumeoperationrequest.QuotaDetails
		isPodVMOnStretchSupervisorFSSEnabled bool
	)

	if extraParams != nil {
		createVolParams, ok := extraParams.(*CreateVolumeExtraParams)
		if !ok {
			return nil, csifault.CSIInternalFault,
				logger.LogNewErrorf(log, "unrecognised type for CreateVolume params: %+v", extraParams)
		}
		log.Debugf("Received CreateVolume extraParams: %+v", *createVolParams)

		isPodVMOnStretchSupervisorFSSEnabled = createVolParams.IsPodVMOnStretchSupervisorFSSEnabled
		if isPodVMOnStretchSupervisorFSSEnabled && m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
			var storagePolicyID string
			if len(spec.Profile) >= 1 {
				storagePolicyID = spec.Profile[0].(*vim25types.VirtualMachineDefinedProfileSpec).ProfileId
			}
			reservedQty := resource.NewQuantity(createVolParams.VolSizeBytes, resource.BinarySI)
			quotaInfo = &cnsvolumeoperationrequest.QuotaDetails{
				Reserved:                  reservedQty,
				StoragePolicyId:           storagePolicyID,
				StorageClassName:          createVolParams.StorageClassName,
				VolumeAttributesClassName: createVolParams.VolumeAttributesClassName,
				Namespace:                 createVolParams.Namespace,
			}
			log.Infof("QuotaInfo during CreateVolume call: %+v", *quotaInfo)
		}
	}

	if m.operationStore == nil {
		return nil, csifault.CSIInternalFault, logger.LogNewError(log, "operation store cannot be nil")
	}
	var vCenterServerForVolumeOperationCR string
	if m.multivCenterTopologyDeployment {
		vCenterServerForVolumeOperationCR = vc.Config.Host.String()
	}

	volumeOperationDetails, finalErr = m.operationStore.GetRequestDetails(ctx, volNameFromInputSpec)
	if finalErr != nil && !apierrors.IsNotFound(finalErr) {
		return nil, csifault.CSIInternalFault, finalErr
	}

	// Idempotent-quota guard for retry paths (e.g. retry after CnsVolumeAlreadyExistsFault):
	// If a prior invocation already completed successfully for this CR, the storage usage
	// has been accounted for in StoragePolicyUsage. Suppress QuotaDetails.Reserved
	// repopulation so the syncer does not see a second "Reserved 1Gi -> 0 + Success"
	// transition and double-count used.
	if isPodVMOnStretchSupervisorFSSEnabled && m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload &&
		quotaInfo != nil && m.operationStore.HasPriorSuccessfulCreate(ctx, volNameFromInputSpec) {
		log.Infof("createVolumeWithTransaction: suppressing QuotaDetails.Reserved for "+
			"instance %s because a prior task already completed successfully. "+
			"Storage usage already accounted in StoragePolicyUsage.", volNameFromInputSpec)
		quotaInfo = nil
	}

	defer func() {
		// Persist the operation details before returning. Only success or error
		// needs to be stored as InProgress details are stored when the task is
		// created on CNS.
		if volumeOperationDetails != nil && volumeOperationDetails.OperationDetails != nil &&
			volumeOperationDetails.OperationDetails.TaskStatus != taskInvocationStatusInProgress {

			if m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload && isPodVMOnStretchSupervisorFSSEnabled {
				// Decrease the reserved field in QuotaDetails when the CreateVolume task is
				// successful or has errored out.
				taskStatus := volumeOperationDetails.OperationDetails.TaskStatus
				if (taskStatus == taskInvocationStatusSuccess || taskStatus == taskInvocationStatusError) &&
					volumeOperationDetails.QuotaDetails != nil {
					volumeOperationDetails.QuotaDetails.Reserved = resource.NewQuantity(0,
						resource.BinarySI)
					log.Infof("Setting the reserved field for VolumeOperationDetails instance %s to 0",
						volumeOperationDetails.Name)
				}
				tempErr := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails)
				if finalErr == nil && tempErr != nil {
					log.Errorf("failed to store CreateVolume details with error: %v", tempErr)
					finalErr = tempErr
				}
			} else {
				err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails)
				if err != nil {
					log.Warnf("failed to store CreateVolume details with error: %v", err)
				}
			}
		}
	}()
	volumeOperationDetails = createRequestDetails(volNameFromInputSpec, "", "", 0,
		quotaInfo, metav1.Now(), "", vCenterServerForVolumeOperationCR, "",
		taskInvocationStatusInProgress, "", "")
	err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails)
	if err != nil {
		// Don't return if CreateVolume details can't be stored.
		log.Warnf("failed to store CreateVolume details with error: %v", err)
	}
	task, finalErr = invokeCNSCreateVolume(ctx, vc, cnsClient, spec)
	if finalErr != nil {
		log.Errorf("failed to create volume with error: %v", finalErr)
		volumeOperationDetails = createRequestDetails(volNameFromInputSpec, "", "", 0,
			quotaInfo, volumeOperationDetails.OperationDetails.TaskInvocationTimestamp, "",
			vCenterServerForVolumeOperationCR, "", taskInvocationStatusError, finalErr.Error(), "")
		faultType = ExtractFaultTypeFromErr(ctx, finalErr)
		return nil, faultType, finalErr
	}
	if !isStaticallyProvisioned(spec) {
		// Persist task details only for dynamically provisioned volumes.
		volumeOperationDetails = createRequestDetails(volNameFromInputSpec, "", "", 0,
			quotaInfo, metav1.Now(), task.Reference().Value, vCenterServerForVolumeOperationCR, "",
			taskInvocationStatusInProgress, "", "")
		err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails)
		if err != nil {
			// Don't return if CreateVolume details can't be stored.
			log.Warnf("failed to store CreateVolume details with error: %v", err)
		}
	}

	return m.monitorCreateVolumeTask(ctx, vc, &volumeOperationDetails, task, volNameFromInputSpec,
		spec.Metadata.ContainerClusterArray[0].ClusterId)
}

// isContextFailure reports whether err came from the request's context running
// out rather than from the operation itself. Such a failure says nothing about
// what happened on CNS, so it must never be recorded as a task error.
func isContextFailure(ctx context.Context, err error) bool {
	return ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// isResumableLookupFailure reports whether a failed read of a created volume's
// placement says nothing about the volume itself, so the create must stay
// resumable: the request ran out of context, or the VirtualCenter the operation
// started with was retired by a configuration reload while it waited (no client,
// or its session ended). Recording Error for these would clear the task ID and
// the retry would create a second volume.
func isResumableLookupFailure(ctx context.Context, err error) bool {
	return isContextFailure(ctx, err) || errors.Is(err, errVirtualCenterRetired) || isNotAuthenticatedErr(err)
}

// operationNameID returns the form of a volume or snapshot ID used in the name of a
// CnsVolumeOperationRequest. The ID is a UUID, and a static PV or pre-provisioned snapshot may
// spell it in capital letters, which a Kubernetes object name does not allow. CNS IDs are
// lowercase, so a name built from a CNS ID is unchanged. The ID sent to CNS keeps the caller's
// spelling. Same rule as common.CanonicalVolumeID, which this package cannot import.
func operationNameID(id string) string {
	return strings.ToLower(id)
}

// IsTaskPending returns true in two cases -
// 1. if the task status was in progress
// 2. if the status was an error but the error was for adding the task to the listview
// (as we don't know the status of the task on CNS)
func IsTaskPending(volumeOperationDetails *cnsvolumeoperationrequest.VolumeOperationRequestDetails) bool {
	if volumeOperationDetails.OperationDetails.TaskStatus == taskInvocationStatusInProgress &&
		volumeOperationDetails.OperationDetails.TaskID != "" {
		return true
	} else if volumeOperationDetails.OperationDetails.TaskStatus == taskInvocationStatusError &&
		strings.Contains(volumeOperationDetails.OperationDetails.Error, listviewAdditionError) {
		return true
	}
	return false
}

// taskWaitLocks serialize registration and cleanup for the same task in one
// process. The ListView stores one receiver per task reference.
var taskWaitLocks = struct {
	sync.Mutex
	entries map[taskWaitKey]*taskWaitLock
}{entries: make(map[taskWaitKey]*taskWaitLock)}

type taskWaitKey struct {
	manager *defaultManager
	task    vim25types.ManagedObjectReference
}

type taskWaitLock struct {
	available chan struct{}
	users     int
}

func acquireTaskWait(ctx context.Context, key taskWaitKey) (func(), error) {
	taskWaitLocks.Lock()
	entry := taskWaitLocks.entries[key]
	if entry == nil {
		entry = &taskWaitLock{available: make(chan struct{}, 1)}
		entry.available <- struct{}{}
		taskWaitLocks.entries[key] = entry
	}
	entry.users++
	taskWaitLocks.Unlock()
	releaseUser := func() {
		taskWaitLocks.Lock()
		entry.users--
		if entry.users == 0 {
			delete(taskWaitLocks.entries, key)
		}
		taskWaitLocks.Unlock()
	}
	select {
	case <-ctx.Done():
		releaseUser()
		return nil, fmt.Errorf("%w: %w", ErrTaskMonitoring, ctx.Err())
	case <-entry.available:
		return func() { entry.available <- struct{}{}; releaseUser() }, nil
	}
}

func (m *defaultManager) waitOnTask(csiOpContext context.Context,
	taskMoRef vim25types.ManagedObjectReference) (*vim25types.TaskInfo, error) {
	log := logger.GetLogger(csiOpContext)
	release, err := acquireTaskWait(csiOpContext, taskWaitKey{manager: m, task: taskMoRef})
	if err != nil {
		return nil, err
	}
	// Ownership of the task wait lock moves to the cleanup goroutine below
	// once there is something to clean up; until then this call still owns it.
	cleanupOwnsLock := false
	defer func() {
		if !cleanupOwnsLock {
			release()
		}
	}()
	if m.listViewIf == nil {
		err := m.initListView(context.Background())
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrTaskMonitoring, err)
		}
	}
	ch := make(chan TaskResult, 1)
	err = m.listViewIf.AddTask(csiOpContext, taskMoRef, ch)
	if errors.Is(err, ErrListViewTaskAddition) {
		return nil, fmt.Errorf("%w: %s: %w", ErrTaskMonitoring, listviewAdditionError, err)
	} else if err != nil {
		// in case the task is not found in VC, we are returning a ManagedObjectNotFound error wrapped as a soap fault
		// we need to return it as is to ensure that further CNS Volume Operations CR gets updated correctly
		if cnsvsphere.IsManagedObjectNotFound(err, taskMoRef) || errors.Is(err, ErrTaskFailed) ||
			errors.Is(err, ErrTaskMonitoring) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %w", ErrTaskMonitoring, err)
	}

	taskInfo, err := waitForResultOrTimeout(csiOpContext, taskMoRef, ch)

	// Removal runs detached, not in a defer, because it must not spend what is
	// left of this request's deadline. RemoveTask drops the caller's
	// cancellation and bounds itself at listViewCallTimeout, so after a result
	// has already arrived the caller would wait on it -- behind viewMu, behind
	// another task's stalled Add -- and reach the placement lookup in
	// MonitorCreateVolumeTask with an expired context, failing a create that
	// actually succeeded. The goroutine takes ownership of the task wait lock,
	// so a retry for the same task still queues behind this cleanup; it just
	// queues on its own fresh deadline.
	cleanupOwnsLock = true
	go func() {
		defer release()
		err := m.listViewIf.RemoveTask(csiOpContext, taskMoRef)
		if err != nil {
			log.Errorf("failed to remove task from list view. err: %v", err)
			err = m.listViewIf.MarkTaskForDeletion(csiOpContext, taskMoRef)
			if err != nil {
				log.Errorf("failed to mark task for deletion. err: %v", err)
			}
		}
	}()

	if err != nil && !errors.Is(err, ErrTaskFailed) && !errors.Is(err, ErrTaskMonitoring) &&
		!cnsvsphere.IsManagedObjectNotFound(err, taskMoRef) {
		return nil, fmt.Errorf("%w: %w", ErrTaskMonitoring, err)
	}
	return taskInfo, err
}

// waitForResultOrTimeout uses the context provided by the sidecars when CSI driver operations are called.
// This context has a timeout associated with it (see manifests for more details).
// Once this caller timeout is over, we want to return an error back to the caller
func waitForResultOrTimeout(csiOpContext context.Context, taskMoRef vim25types.ManagedObjectReference,
	ch chan TaskResult) (*vim25types.TaskInfo, error) {
	var taskInfo *vim25types.TaskInfo
	var err error
	select {
	case <-csiOpContext.Done():
		if errors.Is(csiOpContext.Err(), context.Canceled) {
			err = fmt.Errorf("%w: canceled while waiting for task %v before response from CNS: %w",
				ErrTaskMonitoring, taskMoRef, csiOpContext.Err())
		} else {
			err = fmt.Errorf("%w: time out for task %v before response from CNS: %w",
				ErrTaskMonitoring, taskMoRef, csiOpContext.Err())
		}
		taskInfo = nil
	case result := <-ch:
		err = result.Err
		taskInfo = result.TaskInfo
	}
	return taskInfo, err
}

func (m *defaultManager) initListView(ctx context.Context) error {
	vc := m.vc()
	log := logger.GetLogger(ctx)
	var err error
	m.listViewIf, err = NewListViewImpl(ctx, vc)
	if err != nil {
		return logger.LogNewErrorf(log, "failed to initialize listView object. err: %v", err)
	}
	return nil
}

// createVolume invokes CNS CreateVolume. It stores task information in an
// in-memory map to handle idempotency of CreateVolume calls for the same
// volume.
func (m *defaultManager) createVolume(ctx context.Context, vc *cnsvsphere.VirtualCenter,
	cnsClient *cns.Client,
	spec *cnstypes.CnsVolumeCreateSpec) (*CnsVolumeInfo, string, error) {
	log := logger.GetLogger(ctx)
	var (
		// Reference to the CreateVolume task on CNS.
		task *object.Task
		err  error
		// Store the volume name passed in by input spec, this
		// name may exceed 80 characters.
		volNameFromInputSpec = spec.Name
	)
	var faultType string
	task = getPendingCreateVolumeTaskFromMap(ctx, volNameFromInputSpec)
	if task == nil {
		task, err = invokeCNSCreateVolume(ctx, vc, cnsClient, spec)
		if err != nil {
			faultType = ExtractFaultTypeFromErr(ctx, err)
			return nil, faultType, err
		}
		if !isStaticallyProvisioned(spec) {
			var taskDetails createVolumeTaskDetails
			// Store task details and expiration time in volumeTaskMap.
			taskDetails.task = task
			taskDetails.expirationTime = time.Now().Add(time.Hour * time.Duration(
				defaultOpsExpirationTimeInHours))
			func() {
				volumeTaskMapLock.Lock()
				defer volumeTaskMapLock.Unlock()
				volumeTaskMap[volNameFromInputSpec] = &taskDetails
			}()
		}
	} else {
		// Create new task object with latest vCenter Client to avoid
		// NotAuthenticated fault for cached tasks objects.
		resumed, taskErr := newTaskOnCurrentClient(vc, task.Reference())
		if taskErr != nil {
			log.Error(taskErr)
			return nil, csifault.CSIInternalFault, taskErr
		}
		task = resumed
	}

	var taskInfo *vim25types.TaskInfo
	taskInfo, err = m.waitOnTask(ctx, task.Reference())

	if err != nil || taskInfo == nil {
		log.Errorf("failed to get taskInfo for CreateVolume task with err: %v", err)
		if err != nil {
			faultType = ExtractFaultTypeFromErr(ctx, err)
		} else {
			faultType = csifault.CSITaskInfoEmptyFault
		}
		return nil, faultType, err
	}

	log.Infof("CreateVolume: VolumeName: %q, opId: %q", volNameFromInputSpec, taskInfo.ActivationId)
	taskResult, err := getTaskResultFromTaskInfo(ctx, taskInfo)
	if err != nil {
		log.Errorf("failed to get task result for task %s and volume name %s with error: %v",
			task.Reference().Value, volNameFromInputSpec, err)
		faultType = ExtractFaultTypeFromErr(ctx, err)
		return nil, faultType, err
	}
	if taskResult == nil {
		return nil, csifault.CSITaskResultEmptyFault,
			logger.LogNewErrorf(log, "CNS returned no result for the CreateVolume task: %q, opID: %q",
				taskInfo.Task.Value, taskInfo.ActivationId)
	}
	volumeOperationRes := taskResult.GetCnsVolumeOperationResult()
	if volumeOperationRes.Fault != nil {
		faultType = ExtractFaultTypeFromVolumeResponseResult(ctx, volumeOperationRes)
		// Validate if the volume is already registered.
		resp, err := validateCreateVolumeResponseFault(ctx, volNameFromInputSpec, volumeOperationRes)
		if err != nil {
			// Remove the taskInfo object associated with the volume name when the
			// current task fails. This is needed to ensure the sub-sequent create
			// volume call from the external provisioner invokes Create Volume.
			func() {
				volumeTaskMapLock.Lock()
				defer volumeTaskMapLock.Unlock()
				if _, ok := volumeTaskMap[volNameFromInputSpec]; ok {
					log.Debugf("Deleted task for %s from volumeTaskMap because the task has failed",
						volNameFromInputSpec)
					delete(volumeTaskMap, volNameFromInputSpec)
				}
			}()
			if IsCnsLinkedCloneNotSupportedFault(ctx, faultType) {
				// Not an error: the caller creates a full clone instead, or fails the request when it is not allowed to.
				log.Infof("failed to create cns volume %s: %v", volNameFromInputSpec, err)
			} else {
				log.Errorf("failed to create cns volume %s. createSpec: %q, fault: %q",
					volNameFromInputSpec, spew.Sdump(spec), spew.Sdump(volumeOperationRes.Fault))
			}
		}
		return resp, faultType, err
	}

	// Return CnsVolumeInfo from the taskResult.
	info, faultType, err := getCnsVolumeInfoFromTaskResult(ctx, vc, volNameFromInputSpec,
		volumeOperationRes.VolumeId, taskResult)
	if err != nil && isResumableLookupFailure(ctx, err) {
		// The volume was created; only the placement lookup ran out of
		// context. There is no persisted record on this path, but the caller
		// still needs to be able to tell this apart from a failed create.
		return nil, faultType, fmt.Errorf("%w: volume %q was created but its placement could not be read: %w",
			ErrTaskMonitoring, volNameFromInputSpec, err)
	}
	return info, faultType, err
}

// CreateVolume creates a new volume given its spec.
func (m *defaultManager) CreateVolume(ctx context.Context, spec *cnstypes.CnsVolumeCreateSpec,
	extraParams interface{}) (*CnsVolumeInfo, string, error) {
	vc := m.vc()
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	internalCreateVolume := func() (*CnsVolumeInfo, string, error) {
		log := logger.GetLogger(ctx)
		var faultType string
		err := validateManager(ctx, vc)
		if err != nil {
			log.Errorf("failed to validate manager with error: %v", err)
			faultType = ExtractFaultTypeFromErr(ctx, err)
			return nil, faultType, err
		}
		var cnsClient *cns.Client
		cnsClient, err = setupConnection(ctx, vc, spec)
		if err != nil {
			log.Errorf("failed to setup connection to CNS with error: %v", err)
			faultType = ExtractFaultTypeFromErr(ctx, err)
			return nil, faultType, err
		}
		// Call CreateVolume implementation based on FSS value.
		if m.idempotencyHandlingEnabled {
			if spec.VolumeId != nil && spec.VolumeId.Id != "" {
				var cnsVolumeInfo *CnsVolumeInfo
				cnsVolumeInfo, faultType, err = m.createVolumeWithTransaction(ctx, vc, cnsClient, spec, extraParams)
				if err != nil {
					if IsCnsLinkedCloneNotSupportedFault(ctx, faultType) {
						// Not an error: the caller creates a full clone instead, or fails the request when it is not
						// allowed to.
						log.Infof("failed to create volume with VolumeID: %q, faultType: %q, err: %v",
							spec.VolumeId.Id, faultType, err)
					} else {
						log.Errorf("failed to create volume with VolumeID: %q, faultType: %q, err: %v",
							spec.VolumeId.Id, faultType, err)
					}
					if IsCnsVolumeAlreadyExistsFault(ctx, faultType) {
						// CSI Transaction Support derives VolumeId deterministically from the
						// PVC UID (see ExtractVolumeIDFromPVName) so a CreateVolume retry after
						// a lost response, timeout, or CSI restart is idempotent instead of
						// producing a duplicate FCD. But a retry can carry different placement
						// candidates than the original attempt (e.g. the scheduler picked a
						// different host, or the set of compatible datastores/clusters changed
						// between attempts), so the volume CNS already created under this
						// VolumeId may no longer satisfy the current request's placement scope.
						// CNS reports that mismatch as CnsVolumeAlreadyExistsFault rather than
						// silently reusing the volume. Delete it and recreate: VolumeId is
						// unique to this PVC, so deleting it cannot affect any other volume,
						// and the recreate lands the volume within the scope this request
						// actually asked for.
						log.Infof("Observed volume with Id: %q is already Exists. Deleting Volume.", spec.VolumeId.Id)
						deleteFaultType, deleteError := m.deleteVolume(ctx, vc, cnsClient, spec.VolumeId.Id, true)
						if deleteError != nil {
							log.Errorf("failed to delete volume: %q to handle CnsVolumeAlreadyExistsFault , err :%v", spec.VolumeId.Id, err)
							return nil, deleteFaultType, deleteError
						}
						log.Infof("Attempt to re-create volume with Id: %q", spec.VolumeId.Id)
						cnsVolumeInfo, faultType, err = m.createVolumeWithTransaction(ctx, vc, cnsClient, spec, extraParams)
						return cnsVolumeInfo, faultType, err
					}
					return nil, faultType, err
				}
				return cnsVolumeInfo, faultType, err
			} else {
				return m.createVolumeWithImprovedIdempotency(ctx, vc, cnsClient, spec, extraParams)
			}
		}
		return m.createVolume(ctx, vc, cnsClient, spec)
	}
	start := time.Now()
	resp, faultType, err := internalCreateVolume()
	log := logger.GetLogger(ctx)
	log.Debugf("internalCreateVolume: returns fault %q", faultType)
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsCreateVolumeOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsCreateVolumeOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}

	return resp, faultType, err
}

// ensureOperationContextHasATimeout checks if the passed context has a timeout associated with it.
// If there is no timeout set, we set it to 300 seconds. This is the same as set by sidecars.
// If a timeout is already set, we don't change it.
func ensureOperationContextHasATimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	_, ok := ctx.Deadline()
	if !ok {
		// no timeout is set, so we need to set it
		return context.WithTimeout(ctx, VolumeOperationTimeoutInSeconds*time.Second)
	}
	return context.WithCancel(ctx)
}

// AttachVolume attaches a volume to a virtual machine given the spec.
func (m *defaultManager) AttachVolume(ctx context.Context,
	vm *cnsvsphere.VirtualMachine, volumeID string, checkNVMeController bool) (string, string, error) {
	vc := m.vc()
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	var internalAttachVolume func(bool) (string, string, error)
	internalAttachVolume = func(hasRetriedAfterReregister bool) (string, string, error) {
		log := logger.GetLogger(ctx)
		var faultType string
		err := validateManager(ctx, vc)
		if err != nil {
			faultType = ExtractFaultTypeFromErr(ctx, err)
			return "", faultType, err
		}
		// Set up the VC connection.
		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			log.Errorf("ConnectCns failed with err: %+v", err)
			faultType = ExtractFaultTypeFromErr(ctx, err)
			return "", faultType, err
		}
		// Construct the CNS AttachSpec list.
		var cnsAttachSpecList []cnstypes.CnsVolumeAttachDetachSpec
		cnsAttachSpec := cnstypes.CnsVolumeAttachDetachSpec{
			VolumeId: cnstypes.CnsVolumeId{
				Id: volumeID,
			},
			Vm: vm.Reference(),
		}
		cnsAttachSpecList = append(cnsAttachSpecList, cnsAttachSpec)
		// Call the CNS AttachVolume.
		task, err := cnsClient.AttachVolume(ctx, cnsAttachSpecList)
		if err != nil {
			log.Errorf("CNS AttachVolume failed from vCenter %q with err: %v", vc.Config.Host, err)
			faultType = ExtractFaultTypeFromErr(ctx, err)
			return "", faultType, err
		}
		// Get the taskInfo.

		var taskInfo *vim25types.TaskInfo
		taskInfo, err = m.waitOnTask(ctx, task.Reference())

		if err != nil || taskInfo == nil {
			log.Errorf("failed to get taskInfo for AttachVolume task from vCenter %q with err: %v",
				vc.Config.Host, err)
			if err != nil {
				faultType = ExtractFaultTypeFromErr(ctx, err)
			} else {
				faultType = csifault.CSITaskInfoEmptyFault
			}
			return "", faultType, err
		}
		log.Infof("AttachVolume: volumeID: %q, vm: %q, opId: %q", volumeID, vm.String(), taskInfo.ActivationId)
		// Get the taskResult
		taskResult, err := cns.GetTaskResult(ctx, taskInfo)
		if err != nil {
			faultType = ExtractFaultTypeFromErr(ctx, err)
			log.Errorf("unable to find AttachVolume result from vCenter %q with taskID %s and attachResults %v",
				vc.Config.Host, taskInfo.Task.Value, taskResult)
			return "", faultType, err
		}

		if taskResult == nil {
			return "", csifault.CSITaskResultEmptyFault,
				logger.LogNewErrorf(log, "CNS returned no result for the AttachVolume task: %q, opId: %q",
					taskInfo.Task.Value, taskInfo.ActivationId)
		}

		volumeOperationRes := taskResult.GetCnsVolumeOperationResult()
		if volumeOperationRes.Fault != nil {
			faultType = ExtractFaultTypeFromVolumeResponseResult(ctx, volumeOperationRes)

			// Check for CnsNotRegisteredFault and attempt to re-register the volume
			// Only handle this for WORKLOAD cluster flavor
			if m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload && IsCnsNotRegisteredFault(ctx, volumeOperationRes.Fault) {
				// If we've already retried once after re-registration, return error to prevent infinite loop
				if hasRetriedAfterReregister {
					return "", faultType, logger.LogNewErrorf(log,
						"failed to attach cns volume after re-registration. volumeID: %q, vm: %q, "+
							"fault: CnsNotRegisteredFault, opId: %q", volumeID, vm.String(), taskInfo.ActivationId)
				}
				log.Infof("observed CnsNotRegisteredFault while attaching volume: %q with vm: %q. "+
					"Attempting to re-register volume", volumeID, vm.String())
				if err := m.reRegisterVolume(ctx, vc, volumeID); err != nil {
					log.Errorf("failed to re-register volume %q: %v", volumeID, err)
					return "", faultType, logger.LogNewErrorf(log, "failed to re-register volume %q: %v", volumeID, err)
				}
				log.Infof("Successfully re-registered volume %q. Retrying AttachVolume", volumeID)
				// Retry the operation after successful re-registration
				return internalAttachVolume(true)
			}

			if volumeOperationRes.Fault.Fault != nil {
				_, isResourceInUseFault := volumeOperationRes.Fault.Fault.(*vim25types.ResourceInUse)
				if isResourceInUseFault {
					log.Infof("observed ResourceInUse fault while attaching volume: %q with vm: %q", volumeID, vm.String())
					// Check if volume is already attached to the requested node.
					diskUUID, err := IsDiskAttached(ctx, vm, volumeID, checkNVMeController)
					if err != nil {
						return "", faultType, err
					}
					if diskUUID != "" {
						return diskUUID, "", nil
					}
				}

				// Check if this is a CnsFault with NotSupported fault cause
				if cnsFault, isCnsFault := volumeOperationRes.Fault.Fault.(*cnstypes.CnsFault); isCnsFault {
					if cnsFault.FaultCause != nil {
						notSupportedFault, isNotSupportedFault := cnsFault.FaultCause.Fault.(*vim25types.NotSupported)
						if isNotSupportedFault {
							log.Infof("observed CnsFault with NotSupported fault cause while attaching volume: %q with vm: %q",
								volumeID, vm.String())

							// Extract the specific error message from NotSupported fault's FaultMessage array
							var errorMessages []string
							for _, faultMsg := range notSupportedFault.FaultMessage {
								if faultMsg.Message != "" {
									errorMessages = append(errorMessages, faultMsg.Message)
								}
							}

							if len(errorMessages) > 0 {
								extractedMessage := strings.Join(errorMessages, " - ")
								log.Infof("NotSupported fault extracted message: %s", extractedMessage)
								log.Errorf("AttachVolume fault details: %s", spew.Sdump(volumeOperationRes.Fault))
								return "", faultType, logger.LogNewErrorf(log,
									"failed to attach cns volume %q to node vm %q: %s. fault: %s. opId: %q",
									volumeID, vm.String(), extractedMessage,
									describeFault(volumeOperationRes.Fault), taskInfo.ActivationId)
							}

							// Fallback to detailed dump for debugging
							log.Debugf("NotSupported fault details: %+v", spew.Sdump(cnsFault.FaultCause))
						}
					}
				}
			}

			log.Errorf("AttachVolume fault details: %s", spew.Sdump(volumeOperationRes.Fault))
			return "", faultType, logger.LogNewErrorf(log,
				"failed to attach cns volume: %q to node vm: %q. fault: %s. opId: %q",
				volumeID, vm.String(), describeFault(volumeOperationRes.Fault), taskInfo.ActivationId)
		}
		diskUUID := interface{}(taskResult).(*cnstypes.CnsVolumeAttachResult).DiskUUID
		log.Infof("AttachVolume: Volume attached successfully. volumeID: %q, opId: %q, vm: %q, diskUUID: %q",
			volumeID, taskInfo.ActivationId, vm.String(), diskUUID)
		return diskUUID, "", nil
	}
	start := time.Now()
	resp, faultType, err := internalAttachVolume(false)
	log := logger.GetLogger(ctx)
	log.Debugf("internalAttachVolume: returns fault %q for volume %q", faultType, volumeID)
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsAttachVolumeOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsAttachVolumeOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}
	return resp, faultType, err
}

// DetachVolume detaches a volume from the virtual machine given the spec.
func (m *defaultManager) DetachVolume(ctx context.Context, vm *cnsvsphere.VirtualMachine, volumeID string) (string,
	error) {
	vc := m.vc()
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	var internalDetachVolume func(bool) (string, error)
	internalDetachVolume = func(hasRetriedAfterReregister bool) (string, error) {
		log := logger.GetLogger(ctx)
		var faultType string
		err := validateManager(ctx, vc)
		if err != nil {
			faultType = ExtractFaultTypeFromErr(ctx, err)
			return faultType, err
		}
		// Set up the VC connection.
		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			log.Errorf("ConnectCns failed with err: %+v", err)
			faultType = ExtractFaultTypeFromErr(ctx, err)
			return faultType, err
		}
		// Construct the CNS DetachSpec list.
		var cnsDetachSpecList []cnstypes.CnsVolumeAttachDetachSpec
		cnsDetachSpec := cnstypes.CnsVolumeAttachDetachSpec{
			VolumeId: cnstypes.CnsVolumeId{
				Id: volumeID,
			},
			Vm: vm.Reference(),
		}
		cnsDetachSpecList = append(cnsDetachSpecList, cnsDetachSpec)
		// Call the CNS DetachVolume.
		task, err := cnsClient.DetachVolume(ctx, cnsDetachSpecList)
		if err != nil {
			faultType = ExtractFaultTypeFromErr(ctx, err)
			if cnsvsphere.IsManagedObjectNotFound(err, cnsDetachSpec.Vm) {
				// Detach failed with managed object not found, marking detach as
				// successful, as Node VM is deleted and not present in the vCenter
				// inventory.
				log.Infof("Node VM: %v not found on vCenter. Marking Detach for volume:%q successful. err: %v",
					vm, volumeID, err)
				return "", nil
			}
			if cnsvsphere.IsNotFoundError(err) {
				// Detach failed with NotFound error, check if the volume is already detached.
				log.Infof("VolumeID: %q, not found. Checking whether the volume is already detached", volumeID)
				diskUUID, err := IsDiskAttached(ctx, vm, volumeID, false)
				if err != nil {
					log.Errorf("DetachVolume err: %+v. Unable to check if volume: %q is already detached from vm: %+v",
						err, volumeID, vm)
					return faultType, err
				}
				if diskUUID == "" {
					log.Infof("volumeID: %q not found on vm: %+v. Assuming it is already detached", volumeID, vm)
					return "", nil
				}
			}
			return faultType, logger.LogNewErrorf(log, "failed to detach cns volume:%q from node vm: %+v. err: %v",
				volumeID, vm, err)
		}
		// Get the taskInfo.
		var taskInfo *vim25types.TaskInfo
		taskInfo, err = m.waitOnTask(ctx, task.Reference())

		if err != nil || taskInfo == nil {
			log.Errorf("failed to get taskInfo for DetachVolume task from vCenter %q with err: %v",
				vc.Config.Host, err)
			if err != nil {
				faultType = ExtractFaultTypeFromErr(ctx, err)
			} else {
				faultType = csifault.CSITaskInfoEmptyFault
			}
			return faultType, err
		}
		log.Infof("DetachVolume: volumeID: %q, vm: %q, opId: %q", volumeID, vm.String(), taskInfo.ActivationId)
		// Get the task results for the given task.
		taskResult, err := cns.GetTaskResult(ctx, taskInfo)
		if err != nil {
			log.Errorf("unable to find DetachVolume task result from vCenter %q with taskID %s and detachResults %v",
				vc.Config.Host, taskInfo.Task.Value, taskResult)
			faultType = ExtractFaultTypeFromErr(ctx, err)
			return faultType, err
		}
		if taskResult == nil {
			return csifault.CSITaskResultEmptyFault,
				logger.LogNewErrorf(log, "CNS returned no result for the DetachVolume task: %q, opId: %q",
					taskInfo.Task.Value, taskInfo.ActivationId)
		}
		volumeOperationRes := taskResult.GetCnsVolumeOperationResult()
		if volumeOperationRes.Fault != nil {
			faultType = ExtractFaultTypeFromVolumeResponseResult(ctx, volumeOperationRes)

			// Check for CnsNotRegisteredFault and attempt to re-register the volume
			// Only handle this for WORKLOAD cluster flavor
			if m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload && IsCnsNotRegisteredFault(ctx, volumeOperationRes.Fault) {
				// If we've already retried once after re-registration, return error to prevent infinite loop
				if hasRetriedAfterReregister {
					return faultType, logger.LogNewErrorf(log,
						"failed to detach cns volume after re-registration. volumeID: %q, vm: %+v, "+
							"fault: CnsNotRegisteredFault, opId: %q", volumeID, vm, taskInfo.ActivationId)
				}
				log.Infof("observed CnsNotRegisteredFault while detaching volume: %q from vm: %q. "+
					"Attempting to re-register volume", volumeID, vm.String())
				if err := m.reRegisterVolume(ctx, vc, volumeID); err != nil {
					log.Errorf("failed to re-register volume %q: %v", volumeID, err)
					return faultType, logger.LogNewErrorf(log, "failed to re-register volume %q: %v", volumeID, err)
				}
				log.Infof("Successfully re-registered volume %q. Retrying DetachVolume", volumeID)
				// Retry the operation after successful re-registration
				return internalDetachVolume(true)
			}

			if volumeOperationRes.Fault.Fault != nil {
				fault, isManagedObjectNotFoundFault := volumeOperationRes.Fault.Fault.(*vim25types.ManagedObjectNotFound)
				if isManagedObjectNotFoundFault && fault.Obj.Type == cnsDetachSpec.Vm.Type &&
					fault.Obj.Value == cnsDetachSpec.Vm.Value {
					// Detach failed with managed object not found, marking detach as
					// successful, as Node VM is deleted and not present in the vCenter
					// inventory.
					log.Infof("DetachVolume: Node VM: %v not found on vCenter. Marking Detach for volume:%q successful.",
						vm, volumeID)
					return "", nil
				}
				_, isNotFoundFault := volumeOperationRes.Fault.Fault.(*vim25types.NotFound)
				if isNotFoundFault {
					// Check if volume is already detached from the VM
					log.Infof("DetachVolume: VolumeID: %q not found. Checking whether the volume is already detached",
						volumeID)
					diskUUID, err := IsDiskAttached(ctx, vm, volumeID, false)
					if err != nil {
						log.Errorf("DetachVolume fault: %+v. Unable to check if volume: %q is already detached from vm: %+v",
							spew.Sdump(volumeOperationRes.Fault), volumeID, vm)
						return faultType, err
					}
					if diskUUID == "" {
						log.Infof("DetachVolume: volumeID: %q not found on vm: %+v. Assuming it is already detached",
							volumeID, vm)
						return "", nil
					}
				}
			}
			log.Errorf("failed to detach cns volume: %q from node vm: %+v. fault: %+v, opId: %q",
				volumeID, vm, spew.Sdump(volumeOperationRes.Fault), taskInfo.ActivationId)
			return faultType, wrapIfTerminalFault(volumeOperationRes.Fault,
				fmt.Errorf("failed to detach volume %q from node VM %q: %s (fault %q, opID %q)",
					volumeID, vm.String(), describeFault(volumeOperationRes.Fault), faultType,
					taskInfo.ActivationId))
		}
		log.Infof("DetachVolume: Volume detached successfully. volumeID: %q, vm: %q, opId: %q",
			volumeID, vm.String(), taskInfo.ActivationId)
		return "", nil
	}
	start := time.Now()
	faultType, err := internalDetachVolume(false)
	log := logger.GetLogger(ctx)
	log.Debugf("internalDetachVolume: returns fault %q for volume %q", faultType, volumeID)
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsDetachVolumeOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsDetachVolumeOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}
	return faultType, err
}

// DeleteVolume deletes a volume given its spec.
func (m *defaultManager) DeleteVolume(ctx context.Context, volumeID string, deleteDisk bool) (string, error) {
	vc := m.vc()
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	internalDeleteVolume := func() (string, error) {
		log := logger.GetLogger(ctx)
		var faultType string
		err := validateManager(ctx, vc)
		if err != nil {
			faultType = ExtractFaultTypeFromErr(ctx, err)
			log.Errorf("failed to validate manager with error: %v", err)
			return faultType, err
		}
		// Set up the VC connection.
		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			faultType = ExtractFaultTypeFromErr(ctx, err)
			log.Errorf("ConnectCns failed with err: %+v", err)
			return faultType, err
		}
		if m.idempotencyHandlingEnabled {
			return m.deleteVolumeWithImprovedIdempotency(ctx, vc, cnsClient, volumeID, deleteDisk, false)
		}
		return m.deleteVolume(ctx, vc, cnsClient, volumeID, deleteDisk)
	}
	start := time.Now()
	faultType, err := internalDeleteVolume()
	log := logger.GetLogger(ctx)
	log.Debugf("internalDeleteVolume: returns fault %q for volume %q", faultType, volumeID)
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsDeleteVolumeOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsDeleteVolumeOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}
	return faultType, err
}

// deleteVolume attempts to delete the volume on CNS. CNS task information
// is not persisted.
func (m *defaultManager) deleteVolume(ctx context.Context, vc *cnsvsphere.VirtualCenter,
	cnsClient *cns.Client,
	volumeID string, deleteDisk bool) (string, error) {
	log := logger.GetLogger(ctx)
	// Construct the CNS VolumeId list.
	var cnsVolumeIDList []cnstypes.CnsVolumeId
	cnsVolumeID := cnstypes.CnsVolumeId{
		Id: volumeID,
	}
	// Call the CNS DeleteVolume.
	cnsVolumeIDList = append(cnsVolumeIDList, cnsVolumeID)
	task, err := cnsClient.DeleteVolume(ctx, cnsVolumeIDList, deleteDisk)
	var faultType string
	if err != nil {
		faultType = ExtractFaultTypeFromErr(ctx, err)
		if cnsvsphere.IsNotFoundError(err) {
			log.Infof("VolumeID: %q, not found, thus returning success", volumeID)
			return "", nil
		}
		log.Errorf("CNS DeleteVolume failed from the vCenter %q with err: %v", vc.Config.Host, err)
		return faultType, err
	}
	// Get the taskInfo.
	var taskInfo *vim25types.TaskInfo
	taskInfo, err = m.waitOnTask(ctx, task.Reference())

	if err != nil || taskInfo == nil {
		log.Errorf("failed to get DeleteVolume taskInfo from vCenter %q with err: %v",
			vc.Config.Host, err)
		if err != nil {
			faultType = ExtractFaultTypeFromErr(ctx, err)
		} else {
			faultType = csifault.CSITaskInfoEmptyFault
		}
		return faultType, err
	}
	log.Infof("DeleteVolume: volumeID: %q, opId: %q", volumeID, taskInfo.ActivationId)
	// Get the task results for the given task.
	taskResult, err := getTaskResultFromTaskInfo(ctx, taskInfo)
	if err != nil {
		log.Errorf("failed to get DeleteVolume task result with error: %v", err)
		faultType = ExtractFaultTypeFromErr(ctx, err)
		return faultType, err
	}
	if taskResult == nil {
		return csifault.CSITaskResultEmptyFault,
			logger.LogNewErrorf(log, "CNS returned no result for the DeleteVolume task: %q, opID: %q",
				taskInfo.Task.Value, taskInfo.ActivationId)
	}
	volumeOperationRes := taskResult.GetCnsVolumeOperationResult()
	if volumeOperationRes.Fault != nil {
		faultType = ExtractFaultTypeFromVolumeResponseResult(ctx, volumeOperationRes)
		// If volume is not found on host, but is present in CNS DB, we will get vim.fault.NotFound fault.
		// Send back success as the volume is already deleted.
		if IsNotFoundFault(ctx, faultType) {
			log.Infof("DeleteVolume: VolumeID %q, not found, thus returning success", volumeID)
			return "", nil
		}
		log.Errorf("DeleteVolume fault details for volume %q: %s", volumeID, spew.Sdump(volumeOperationRes.Fault))
		return faultType, logger.LogNewErrorf(log, "failed to delete volume %q: %s (fault %q, opID %q)",
			volumeID, describeFault(volumeOperationRes.Fault), faultType, taskInfo.ActivationId)
	}
	log.Infof("DeleteVolume: Volume deleted successfully. volumeID: %q, opId: %q",
		volumeID, taskInfo.ActivationId)
	return "", nil
}

// deleteVolumeWithImprovedIdempotency attempts to delete the volume on CNS.
// CNS task information is persisted by leveraging the VolumeOperationRequest
// interface.
func (m *defaultManager) deleteVolumeWithImprovedIdempotency(ctx context.Context, vc *cnsvsphere.VirtualCenter,
	cnsClient *cns.Client,
	volumeID string, deleteDisk bool, hasRetriedAfterReregister bool) (string, error) {
	log := logger.GetLogger(ctx)
	var (
		// Reference to the DeleteVolume task on CNS.
		task *object.Task
		// Name of the CnsVolumeOperationRequest instance.
		// File volume IDs contain a ":" which is invalid in a Kubernetes object name.
		instanceName = "delete-" + cnsvolumeoperationrequest.ObjectNameForVolumeID(operationNameID(volumeID))
		// Local instance of DeleteVolume details that needs to
		// be persisted.
		volumeOperationDetails *cnsvolumeoperationrequest.VolumeOperationRequestDetails
	)
	var faultType string
	if m.operationStore == nil {
		return csifault.CSIInternalFault, logger.LogNewError(log, "operation store cannot be nil")
	}

	// Determine if CNS needs to be invoked.
	volumeOperationDetails, err := m.operationStore.GetRequestDetails(ctx, instanceName)
	switch {
	case err == nil:
		if volumeOperationDetails.OperationDetails != nil {
			// Validate if previous attempt was successful.
			if volumeOperationDetails.OperationDetails.TaskStatus == taskInvocationStatusSuccess {
				return "", nil
			}
			// Validate if previous operation is pending.
			// If we're retrying after re-registration, don't reuse the old pending task
			// as it may contain CnsNotRegisteredFault. Create a new task instead.
			if IsTaskPending(volumeOperationDetails) && !hasRetriedAfterReregister {
				taskMoRef := vim25types.ManagedObjectReference{
					Type:  "Task",
					Value: volumeOperationDetails.OperationDetails.TaskID,
				}
				resumed, taskErr := newTaskOnCurrentClient(vc, taskMoRef)
				if taskErr != nil {
					log.Error(taskErr)
					return csifault.CSIInternalFault, taskErr
				}
				task = resumed
			} else if IsTaskPending(volumeOperationDetails) && hasRetriedAfterReregister {
				log.Infof("Retrying after re-registration: ignoring old pending task %s and will create a new task",
					volumeOperationDetails.OperationDetails.TaskID)
			}
		}
	case apierrors.IsNotFound(err):
		volumeOperationDetails = createRequestDetails(instanceName, "", "", 0, nil,
			metav1.Now(), "", "", "", taskInvocationStatusInProgress, "", "")
	default:
		return csifault.CSIInternalFault, err
	}

	defer func() {
		// Persist the operation details before returning. Only success or error
		// needs to be stored as InProgress details are stored when the task is
		// created on CNS.
		if volumeOperationDetails != nil && volumeOperationDetails.OperationDetails != nil &&
			volumeOperationDetails.OperationDetails.TaskStatus != taskInvocationStatusInProgress {
			err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails)
			if err != nil {
				log.Warnf("failed to store DeleteVolume operation details with error: %v", err)
			}
		}
	}()

	if task == nil {
		// The task object is nil in two cases:
		// - No previous DeleteVolume task for this volume was retrieved from the
		//   persistent store.
		// - The previous DeleteVolume task failed.
		// In both cases, invoke CNS DeleteVolume again.
		var cnsVolumeIDList []cnstypes.CnsVolumeId
		cnsVolumeID := cnstypes.CnsVolumeId{
			Id: volumeID,
		}
		// Call the CNS DeleteVolume.
		cnsVolumeIDList = append(cnsVolumeIDList, cnsVolumeID)
		task, err = cnsClient.DeleteVolume(ctx, cnsVolumeIDList, deleteDisk)
		if err != nil {
			faultType = ExtractFaultTypeFromErr(ctx, err)
			if cnsvsphere.IsNotFoundError(err) {
				log.Infof("VolumeID: %q, not found, thus returning success", volumeID)
				volumeOperationDetails = createRequestDetails(instanceName, "", "", 0,
					nil, metav1.Now(), "", "", "", taskInvocationStatusSuccess, "", "")
				err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails)
				if err != nil {
					log.Warnf("failed to store DeleteVolume details with error: %v", err)
				}
				return "", nil
			}
			log.Errorf("CNS DeleteVolume failed from the vCenter %q with err: %v", vc.Config.Host, err)
			volumeOperationDetails = createRequestDetails(instanceName, "", "", 0,
				nil, metav1.Now(), "", "", "", taskInvocationStatusError, err.Error(), "")
			err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails)
			if err != nil {
				log.Warnf("failed to store DeleteVolume details with error: %v", err)
			}
			return faultType, err
		}
		volumeOperationDetails = createRequestDetails(instanceName, "", "", 0,
			nil, metav1.Now(), task.Reference().Value, "",
			"", taskInvocationStatusInProgress, "", "")
		err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails)
		if err != nil {
			log.Warnf("failed to store DeleteVolume details with error: %v", err)
		}
	}

	// Get the taskInfo.
	var taskInfo *vim25types.TaskInfo
	taskInfo, err = m.waitOnTask(ctx, task.Reference())

	if err != nil || taskInfo == nil {
		log.Errorf("failed to get taskInfo for DeleteVolume task from vCenter %q with err: %v",
			vc.Config.Host, err)
		if err != nil {
			faultType = ExtractFaultTypeFromErr(ctx, err)
			if cnsvsphere.IsManagedObjectNotFound(err, task.Reference()) {
				// Mark the volumeOperationRequest as an error if the corresponding VC task is missing/NotFound.
				msg := fmt.Sprintf("DeleteVolume task %s not found in vCenter.", task.Reference().Value)
				volumeOperationDetails = createRequestDetails(instanceName, "", "", 0,
					nil, metav1.Now(), task.Reference().Value, "", "", taskInvocationStatusError, msg, "")
				return faultType, logger.LogNewError(log, msg)
			}
		} else {
			faultType = csifault.CSITaskInfoEmptyFault
			err = logger.LogNewErrorf(log, "taskInfo is empty for DeleteVolume task: %q",
				task.Reference().Value)
		}
		// waitOnTask can fail for many reasons, including:
		// - CNS restarted and marked "InProgress" tasks as "Failed".
		// - Any failures from CNS.
		// - Any failures at lower layers like FCD and SPS.
		// In all cases, mark the task as failed so that the next DeleteVolume invokes CNS again. If
		// the details were left "InProgress", IsTaskPending would make every retry re-read the same
		// task, replaying the error already persisted on it until vCenter drops it from its history.
		// A listview addition failure is the deliberate exception: IsTaskPending still reports it as
		// pending, because the state of the operation on CNS is unknown in that case.
		volumeOperationDetails = createRequestDetails(instanceName, "", "", 0, nil,
			volumeOperationDetails.OperationDetails.TaskInvocationTimestamp, task.Reference().Value, "",
			volumeOperationDetails.OperationDetails.OpID, taskInvocationStatusError, err.Error(), "")
		return faultType, err
	}

	log.Infof("DeleteVolume: volumeID: %q, opId: %q", volumeID, taskInfo.ActivationId)
	// Get the task results for the given task.
	taskResult, err := getTaskResultFromTaskInfo(ctx, taskInfo)
	if err != nil {
		log.Errorf("unable to find DeleteVolume task result from vCenter %q with taskID %s and deleteResults %v",
			vc.Config.Host, taskInfo.Task.Value, taskResult)
		faultType = ExtractFaultTypeFromErr(ctx, err)
		return faultType, err
	}
	if taskResult == nil {
		return csifault.CSITaskResultEmptyFault,
			logger.LogNewErrorf(log, "CNS returned no result for the DeleteVolume task: %q, opID: %q",
				taskInfo.Task.Value, taskInfo.ActivationId)
	}

	volumeOperationRes := taskResult.GetCnsVolumeOperationResult()
	if volumeOperationRes.Fault != nil {
		faultType = ExtractFaultTypeFromVolumeResponseResult(ctx, volumeOperationRes)

		// Check for CnsNotRegisteredFault and attempt to re-register the volume
		// Only handle this for WORKLOAD cluster flavor
		if m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload &&
			IsCnsNotRegisteredFault(ctx, volumeOperationRes.Fault) {
			// If we've already retried once after re-registration, return error to prevent infinite loop
			if hasRetriedAfterReregister {
				msg := fmt.Sprintf("failed to delete volume after re-registration. volumeID: %q, "+
					"fault: CnsNotRegisteredFault, opID: %q", volumeID, taskInfo.ActivationId)
				volumeOperationDetails = createRequestDetails(instanceName, "", "", 0,
					nil, volumeOperationDetails.OperationDetails.TaskInvocationTimestamp,
					task.Reference().Value, "", taskInfo.ActivationId, taskInvocationStatusError, msg, "")
				return faultType, logger.LogNewError(log, msg)
			}
			log.Infof("observed CnsNotRegisteredFault while deleting volume: %q. Attempting to re-register volume", volumeID)
			if err := m.reRegisterVolume(ctx, vc, volumeID); err != nil {
				log.Errorf("failed to re-register volume %q: %v", volumeID, err)
				msg := fmt.Sprintf("failed to re-register volume %q: %v", volumeID, err)
				volumeOperationDetails = createRequestDetails(instanceName, "", "", 0,
					nil, volumeOperationDetails.OperationDetails.TaskInvocationTimestamp,
					task.Reference().Value, "", taskInfo.ActivationId, taskInvocationStatusError, msg, "")
				return faultType, logger.LogNewErrorf(log, "failed to re-register volume %q: %v", volumeID, err)
			}
			log.Infof("Successfully re-registered volume %q. Retrying deleteVolumeWithImprovedIdempotency", volumeID)
			// Fetch the CNS client again: reRegisterVolume connects on its own, and a reload in
			// between leaves cnsClient on a session that has been logged out.
			cnsClient, err = vc.ConnectCnsClient(ctx)
			if err != nil {
				return ExtractFaultTypeFromErr(ctx, err), err
			}
			// Retry the operation after successful re-registration
			return m.deleteVolumeWithImprovedIdempotency(ctx, vc, cnsClient, volumeID, deleteDisk, true)
		}

		// If volume is not found on host, but is present in CNS DB, we will get vim.fault.NotFound fault.
		// In such a case, send back success as the volume is already deleted.
		if IsNotFoundFault(ctx, faultType) {
			log.Infof("DeleteVolume: VolumeID %q, not found, thus returning success", volumeID)
			return "", nil
		}

		log.Errorf("DeleteVolume fault details for volume %q: %s", volumeID, spew.Sdump(volumeOperationRes.Fault))
		msg := fmt.Sprintf("failed to delete volume %q: %s (fault %q, opID %q)",
			volumeID, describeFault(volumeOperationRes.Fault), faultType, taskInfo.ActivationId)
		volumeOperationDetails = createRequestDetails(instanceName, "", "", 0,
			nil, volumeOperationDetails.OperationDetails.TaskInvocationTimestamp,
			task.Reference().Value, "", taskInfo.ActivationId, taskInvocationStatusError, msg, "")
		return faultType, logger.LogNewError(log, msg)
	}
	log.Infof("DeleteVolume: Volume deleted successfully. volumeID: %q, opId: %q",
		volumeID, taskInfo.ActivationId)
	volumeOperationDetails = createRequestDetails(instanceName, "", "", 0,
		nil, volumeOperationDetails.OperationDetails.TaskInvocationTimestamp,
		task.Reference().Value, "", taskInfo.ActivationId, taskInvocationStatusSuccess, "", "")
	return "", nil
}

// UpdateVolumeMetadata updates a volume given its spec.
func (m *defaultManager) UpdateVolumeMetadata(ctx context.Context, spec *cnstypes.CnsVolumeMetadataUpdateSpec) error {
	vc := m.vc()
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	var internalUpdateVolumeMetadata func(bool) error
	internalUpdateVolumeMetadata = func(hasRetriedAfterReregister bool) error {
		log := logger.GetLogger(ctx)
		err := validateManager(ctx, vc)
		if err != nil {
			return err
		}
		// Set up the VC connection. Both clients come from one ClientMutex hold: Disconnect can
		// set vc.Client and vc.CnsClient to nil at any time, so neither field is read again.
		vimClient, cnsClient, err := vc.ConnectCnsClients(ctx)
		if err != nil {
			log.Errorf("ConnectCns failed with err: %+v", err)
			return err
		}
		// If the VSphereUser in the VolumeMetadataUpdateSpec is different from
		// session user, update the VolumeMetadataUpdateSpec.
		s, err := vimClient.SessionManager.UserSession(ctx)
		if err != nil {
			log.Errorf("failed to get usersession with err: %v", err)
			return err
		}
		// Refer to this issue - https://github.com/vmware/govmomi/issues/2922
		// Session Manager -> UserSession can return nil user session with nil error
		// so handling the case for nil session.
		if s == nil {
			return errors.New("nil session obtained from session manager")
		}
		if s.UserName != spec.Metadata.ContainerCluster.VSphereUser {
			log.Debugf("Update VSphereUser from %s to %s", spec.Metadata.ContainerCluster.VSphereUser, s.UserName)
			spec.Metadata.ContainerCluster.VSphereUser = s.UserName
		}
		var cnsUpdateSpecList []cnstypes.CnsVolumeMetadataUpdateSpec
		cnsUpdateSpec := cnstypes.CnsVolumeMetadataUpdateSpec{
			VolumeId: cnstypes.CnsVolumeId{
				Id: spec.VolumeId.Id,
			},
			Metadata: spec.Metadata,
		}
		cnsUpdateSpecList = append(cnsUpdateSpecList, cnsUpdateSpec)
		task, err := cnsClient.UpdateVolumeMetadata(ctx, cnsUpdateSpecList)
		if err != nil {
			log.Errorf("CNS UpdateVolume failed from vCenter %q with err: %v", vc.Config.Host, err)
			return err
		}
		// Get the taskInfo.
		var taskInfo *vim25types.TaskInfo
		taskInfo, err = m.waitOnTask(ctx, task.Reference())

		if err != nil || taskInfo == nil {
			log.Errorf("failed to get UpdateVolume taskInfo from vCenter %q with err: %v",
				vc.Config.Host, err)
			return err
		}
		log.Infof("UpdateVolumeMetadata: volumeID: %q, opId: %q", spec.VolumeId.Id, taskInfo.ActivationId)
		// Get the task results for the given task.
		taskResult, err := cns.GetTaskResult(ctx, taskInfo)
		if err != nil {
			log.Errorf("unable to find UpdateVolume result from vCenter %q: taskID %q, opId %q and updateResults %+v",
				vc.Config.Host, taskInfo.Task.Value, taskInfo.ActivationId, taskResult)
			return err
		}
		if taskResult == nil {
			return logger.LogNewErrorf(log, "CNS returned no result for the UpdateVolume task: %q, opId: %q",
				taskInfo.Task.Value, taskInfo.ActivationId)
		}
		volumeOperationRes := taskResult.GetCnsVolumeOperationResult()
		if volumeOperationRes.Fault != nil {
			// Check for CnsNotRegisteredFault and attempt to re-register the volume
			// Only handle this for WORKLOAD cluster flavor
			if m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload &&
				IsCnsNotRegisteredFault(ctx, volumeOperationRes.Fault) {
				// If we've already retried once after re-registration, return error to prevent infinite loop
				if hasRetriedAfterReregister {
					log.Errorf("UpdateVolumeMetadata updateSpec after re-registration: %s", spew.Sdump(spec))
					return logger.LogNewErrorf(log, "failed to update volume metadata for volume %q after "+
						"re-registration: CnsNotRegisteredFault (opID %q)",
						spec.VolumeId.Id, taskInfo.ActivationId)
				}
				log.Infof("observed CnsNotRegisteredFault while updating volume metadata for volume: %q. "+
					"Attempting to re-register volume", spec.VolumeId.Id)
				if err := m.reRegisterVolume(ctx, vc, spec.VolumeId.Id); err != nil {
					log.Errorf("failed to re-register volume %q: %v", spec.VolumeId.Id, err)
					return logger.LogNewErrorf(log, "failed to re-register volume %q: %v", spec.VolumeId.Id, err)
				}
				log.Infof("Successfully re-registered volume %q. Retrying UpdateVolumeMetadata", spec.VolumeId.Id)
				// Retry the operation after successful re-registration
				return internalUpdateVolumeMetadata(true)
			}
			log.Errorf("UpdateVolumeMetadata fault details for volume %q: %s. updateSpec: %s",
				spec.VolumeId.Id, spew.Sdump(volumeOperationRes.Fault), spew.Sdump(spec))
			return logger.LogNewErrorf(log, "failed to update volume metadata for volume %q: %s (opID %q)",
				spec.VolumeId.Id, describeFault(volumeOperationRes.Fault), taskInfo.ActivationId)
		}
		log.Infof("UpdateVolumeMetadata: Volume metadata updated successfully. volumeID: %q, opId: %q",
			spec.VolumeId.Id, taskInfo.ActivationId)
		return nil
	}
	start := time.Now()
	err := internalUpdateVolumeMetadata(false)
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsUpdateVolumeMetadataOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsUpdateVolumeMetadataOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}
	return err
}

// UpdateVolumeCrypto updates a volume given its spec.
func (m *defaultManager) UpdateVolumeCrypto(ctx context.Context, spec *cnstypes.CnsVolumeCryptoUpdateSpec) error {
	vc := m.vc()
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	var internalUpdateVolumeCrypto func(bool) error
	internalUpdateVolumeCrypto = func(hasRetriedAfterReregister bool) error {
		log := logger.GetLogger(ctx)
		err := validateManager(ctx, vc)
		if err != nil {
			return err
		}
		// Set up the VC connection.
		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			log.Errorf("ConnectCns failed with err: %+v", err)
			return err
		}

		cnsUpdateSpecList := []cnstypes.CnsVolumeCryptoUpdateSpec{*spec}
		task, err := cnsClient.UpdateVolumeCrypto(ctx, cnsUpdateSpecList)
		if err != nil {
			log.Errorf("CNS UpdateVolumeCrypto failed from vCenter %q with err: %v", vc.Config.Host, err)
			return err
		}
		// Get the taskInfo.
		var taskInfo *vim25types.TaskInfo
		taskInfo, err = m.waitOnTask(ctx, task.Reference())

		if err != nil || taskInfo == nil {
			log.Errorf("failed to get UpdateVolumeCrypto taskInfo from vCenter %q with err: %v",
				vc.Config.Host, err)
			return err
		}
		log.Infof("UpdateVolumeCrypto: volumeID: %q, opId: %q", spec.VolumeId.Id, taskInfo.ActivationId)
		// Get the task results for the given task.
		taskResult, err := cns.GetTaskResult(ctx, taskInfo)
		if err != nil {
			log.Errorf("unable to find UpdateVolumeCrypto result from vCenter %q: taskID %q, opId %q and updateResults %+v",
				vc.Config.Host, taskInfo.Task.Value, taskInfo.ActivationId, taskResult)
			return err
		}
		if taskResult == nil {
			return logger.LogNewErrorf(log, "CNS returned no result for the UpdateVolumeCrypto task: %q, opId: %q",
				taskInfo.Task.Value, taskInfo.ActivationId)
		}
		volumeOperationRes := taskResult.GetCnsVolumeOperationResult()
		if volumeOperationRes.Fault != nil {
			// Check for CnsNotRegisteredFault and attempt to re-register the volume
			// Only handle this for WORKLOAD cluster flavor
			if m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload &&
				IsCnsNotRegisteredFault(ctx, volumeOperationRes.Fault) {
				// If we've already retried once after re-registration, return error to prevent infinite loop
				if hasRetriedAfterReregister {
					log.Errorf("UpdateVolumeCrypto updateSpec after re-registration: %s", spew.Sdump(spec))
					return logger.LogNewErrorf(log, "failed to update volume crypto for volume %q after "+
						"re-registration: CnsNotRegisteredFault (opID %q)",
						spec.VolumeId.Id, taskInfo.ActivationId)
				}
				log.Infof("observed CnsNotRegisteredFault while updating volume crypto for volume: %q. "+
					"Attempting to re-register volume", spec.VolumeId.Id)
				if err := m.reRegisterVolume(ctx, vc, spec.VolumeId.Id); err != nil {
					log.Errorf("failed to re-register volume %q: %v", spec.VolumeId.Id, err)
					return logger.LogNewErrorf(log, "failed to re-register volume %q: %v", spec.VolumeId.Id, err)
				}
				log.Infof("Successfully re-registered volume %q. Retrying UpdateVolumeCrypto", spec.VolumeId.Id)
				// Retry the operation after successful re-registration
				return internalUpdateVolumeCrypto(true)
			}
			log.Errorf("UpdateVolumeCrypto fault details for volume %q: %s. updateSpec: %s",
				spec.VolumeId.Id, spew.Sdump(volumeOperationRes.Fault), spew.Sdump(spec))
			return logger.LogNewErrorf(log, "failed to update volume crypto for volume %q: %s (opID %q)",
				spec.VolumeId.Id, describeFault(volumeOperationRes.Fault), taskInfo.ActivationId)
		}
		log.Infof("UpdateVolumeCrypto: Volume crypto updated successfully. volumeID: %q, opId: %q",
			spec.VolumeId.Id, taskInfo.ActivationId)
		return nil
	}
	start := time.Now()
	err := internalUpdateVolumeCrypto(false)
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsUpdateVolumeCryptoOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsUpdateVolumeCryptoOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}
	return err
}

// ExpandVolume expands a volume given its spec.
func (m *defaultManager) ExpandVolume(ctx context.Context, volumeID string, size int64,
	extraParams interface{}) (string, error) {
	vc := m.vc()
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	internalExpandVolume := func() (string, error) {
		log := logger.GetLogger(ctx)
		var faultType string
		err := validateManager(ctx, vc)
		if err != nil {
			log.Errorf("validateManager failed with err: %+v", err)
			faultType = ExtractFaultTypeFromErr(ctx, err)
			return faultType, err
		}
		// Set up the VC connection.
		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			log.Errorf("ConnectCns failed with err: %+v", err)
			faultType = ExtractFaultTypeFromErr(ctx, err)
			return faultType, err
		}
		if m.idempotencyHandlingEnabled {
			return m.expandVolumeWithImprovedIdempotency(ctx, vc, cnsClient, volumeID, size, extraParams, false)
		}
		if isAlreadyAtRequestedSize(extraParams) {
			// Nothing is persisted without the operation store, so there is nothing to reconcile, and
			// CNS would reject an extend to a size the volume already has.
			log.Infof("Volume %q is already at least %d Mb. Skipping ExtendVolume.", volumeID, size)
			return "", nil
		}
		return m.expandVolume(ctx, vc, cnsClient, volumeID, size)

	}
	start := time.Now()
	faultType, err := internalExpandVolume()
	log := logger.GetLogger(ctx)
	log.Debugf("internalExpandVolume: returns fault %q for volume %q", faultType, volumeID)
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsExpandVolumeOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsExpandVolumeOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}
	return faultType, err
}

// expandVolume invokes CNS ExpandVolume.
func (m *defaultManager) expandVolume(ctx context.Context, vc *cnsvsphere.VirtualCenter,
	cnsClient *cns.Client,
	volumeID string, size int64) (string, error) {
	log := logger.GetLogger(ctx)
	// Construct the CNS ExtendSpec list.
	var cnsExtendSpecList []cnstypes.CnsVolumeExtendSpec
	cnsExtendSpec := cnstypes.CnsVolumeExtendSpec{
		VolumeId: cnstypes.CnsVolumeId{
			Id: volumeID,
		},
		CapacityInMb: size,
	}
	cnsExtendSpecList = append(cnsExtendSpecList, cnsExtendSpec)
	// Call the CNS ExtendVolume.
	log.Infof("Calling CnsClient.ExtendVolume: VolumeID [%q] Size [%d] cnsExtendSpecList [%#v]",
		volumeID, size, cnsExtendSpecList)
	var faultType string
	task, err := cnsClient.ExtendVolume(ctx, cnsExtendSpecList)
	if err != nil {
		faultType = ExtractFaultTypeFromErr(ctx, err)
		if cnsvsphere.IsNotFoundError(err) {
			return faultType, logger.LogNewErrorf(log, "volume %q not found. Cannot expand volume.", volumeID)
		}
		log.Errorf("CNS ExtendVolume failed from the vCenter %q with err: %v", vc.Config.Host, err)
		return faultType, err
	}
	// Get the taskInfo.
	var taskInfo *vim25types.TaskInfo
	taskInfo, err = m.waitOnTask(ctx, task.Reference())

	if err != nil || taskInfo == nil {
		log.Errorf("failed to get taskInfo for ExtendVolume task from vCenter %q with err: %v",
			vc.Config.Host, err)
		if err != nil {
			faultType = ExtractFaultTypeFromErr(ctx, err)
		} else {
			faultType = csifault.CSITaskInfoEmptyFault
		}
		return faultType, err
	}
	log.Infof("ExpandVolume: volumeID: %q, opId: %q", volumeID, taskInfo.ActivationId)
	// Get the task results for the given task.
	taskResult, err := getTaskResultFromTaskInfo(ctx, taskInfo)
	if err != nil {
		log.Errorf("failed to get task result for ExtendVolume task %s with error: %v",
			task.Reference().Value, err)
		faultType = ExtractFaultTypeFromErr(ctx, err)
		return faultType, err
	}
	if taskResult == nil {
		return csifault.CSITaskResultEmptyFault,
			logger.LogNewErrorf(log, "CNS returned no result for the ExpandVolume task: %q, opID: %q",
				taskInfo.Task.Value, taskInfo.ActivationId)
	}

	volumeOperationRes := taskResult.GetCnsVolumeOperationResult()
	if volumeOperationRes.Fault != nil {
		faultType = ExtractFaultTypeFromVolumeResponseResult(ctx, volumeOperationRes)
		log.Errorf("ExpandVolume fault details for volume %q: %s", volumeID, spew.Sdump(volumeOperationRes.Fault))
		return faultType, logger.LogNewErrorf(log, "failed to expand volume %q: %s (fault %q, opID %q)",
			volumeID, describeFault(volumeOperationRes.Fault), faultType, taskInfo.ActivationId)
	}
	log.Infof("ExpandVolume: Volume expanded successfully. volumeID: %q, opId: %q", volumeID, taskInfo.ActivationId)
	return "", nil
}

// expandVolumeWithImprovedIdempotency leverages the VolumeOperationRequest
// interface to persist CNS task information. It uses this persisted information
// to handle idempotency of ExpandVolume callbacks to CNS for the same volume.
func (m *defaultManager) expandVolumeWithImprovedIdempotency(ctx context.Context, vc *cnsvsphere.VirtualCenter,
	cnsClient *cns.Client,
	volumeID string, size int64, extraParams interface{}, hasRetriedAfterReregister bool) (faultType string,
	finalErr error) {
	log := logger.GetLogger(ctx)
	var (
		// Reference to the ExtendVolume task.
		task *object.Task
		// Details to be persisted.
		volumeOperationDetails *cnsvolumeoperationrequest.VolumeOperationRequestDetails
		// CnsVolumeOperationRequest instance name.
		// File volume IDs contain a ":" which is invalid in a Kubernetes object name.
		instanceName = "expand-" + cnsvolumeoperationrequest.ObjectNameForVolumeID(operationNameID(volumeID))
		// quotaInfo consists of values required to populate QuotaDetails in CnsVolumeOperationRequest CR.
		quotaInfo                            *cnsvolumeoperationrequest.QuotaDetails
		isPodVMOnStretchSupervisorFSSEnabled bool
		// alreadyAtRequestedSize means CNS already holds the volume at the requested size, so only a
		// pending task from an earlier attempt is reconciled and no ExtendVolume is issued.
		alreadyAtRequestedSize = isAlreadyAtRequestedSize(extraParams)
	)

	if extraParams != nil {
		expandVolParams, ok := extraParams.(*ExpandVolumeExtraParams)
		if !ok {
			return csifault.CSIInternalFault,
				logger.LogNewErrorf(log, "unrecognised type for ExpandVolume params: %+v", extraParams)
		}
		log.Debugf("Received ExpandVolume extraParams: %+v", expandVolParams)

		isPodVMOnStretchSupervisorFSSEnabled = expandVolParams.IsPodVMOnStretchSupervisorFSSEnabled
		if isPodVMOnStretchSupervisorFSSEnabled && m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
			// For expand volume, reserved field in quotaInfo needs to be set to the difference
			// between the new volume size and the original volume size
			// param "size" is the new volume size passed in. This param is passed in as sizeInMb,
			// and we need to convert it to sizeInBytes
			// expandVolParams.Capacity is the original volume size which is from CNSVolumeInfo.
			sizeInBytes := size * MbInBytes
			reservedQty := resource.NewQuantity(sizeInBytes, resource.BinarySI)
			reservedQty.Sub(*expandVolParams.Capacity)
			quotaInfo = &cnsvolumeoperationrequest.QuotaDetails{
				Reserved:                  reservedQty,
				StoragePolicyId:           expandVolParams.StoragePolicyID,
				StorageClassName:          expandVolParams.StorageClassName,
				VolumeAttributesClassName: expandVolParams.VolumeAttributesClassName,
				Namespace:                 expandVolParams.Namespace,
			}
			log.Infof("QuotaInfo during ExpandVolume call: %+v", *quotaInfo)
		}
	}
	if m.operationStore == nil {
		return csifault.CSIInternalFault, logger.LogNewError(log, "operation store cannot be nil")
	}

	volumeOperationDetails, finalErr = m.operationStore.GetRequestDetails(ctx, instanceName)
	switch {
	case finalErr == nil:
		if volumeOperationDetails.OperationDetails != nil {
			if volumeOperationDetails.OperationDetails.TaskStatus == taskInvocationStatusSuccess &&
				volumeOperationDetails.Capacity >= size {
				log.Infof("Volume with ID %s already expanded to size %v", volumeID, size)
				return "", nil
			}
			// If we're retrying after re-registration, don't reuse the old pending task
			// as it may contain CnsNotRegisteredFault. Create a new task instead.
			if IsTaskPending(volumeOperationDetails) && !hasRetriedAfterReregister {
				log.Infof("Volume with ID %s has ExtendVolume task %s pending on CNS.",
					volumeID,
					volumeOperationDetails.OperationDetails.TaskID)
				taskMoRef := vim25types.ManagedObjectReference{
					Type:  "Task",
					Value: volumeOperationDetails.OperationDetails.TaskID,
				}
				resumed, taskErr := newTaskOnCurrentClient(vc, taskMoRef)
				if taskErr != nil {
					log.Error(taskErr)
					return csifault.CSIInternalFault, taskErr
				}
				task = resumed
			} else if IsTaskPending(volumeOperationDetails) && hasRetriedAfterReregister {
				log.Infof("Retrying after re-registration: ignoring old pending task %s and will create a new task",
					volumeOperationDetails.OperationDetails.TaskID)
			}
		}
	case !apierrors.IsNotFound(finalErr):
		return csifault.CSIInternalFault, finalErr
	}
	defer func() {
		// Persist the operation details before returning.
		if volumeOperationDetails != nil && volumeOperationDetails.OperationDetails != nil &&
			volumeOperationDetails.OperationDetails.TaskStatus != taskInvocationStatusInProgress {

			if m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload && isPodVMOnStretchSupervisorFSSEnabled {
				taskStatus := volumeOperationDetails.OperationDetails.TaskStatus
				// Decrease the reserved field in QuotaDetails when the ExpandVolume task is
				// successful or has errored out.
				if (taskStatus == taskInvocationStatusSuccess || taskStatus == taskInvocationStatusError) &&
					volumeOperationDetails.QuotaDetails != nil {
					volumeOperationDetails.QuotaDetails.Reserved = resource.NewQuantity(0,
						resource.BinarySI)
					log.Infof("Setting the reserved field for VolumeOperationDetails instance %s to 0",
						volumeOperationDetails.Name)
				}
				tempErr := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails)
				if finalErr == nil && tempErr != nil {
					log.Errorf("failed to store ExpandVolume details with error: %v", tempErr)
					finalErr = tempErr
				}
			} else {
				err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails)
				if err != nil {
					log.Warnf("failed to store ExpandVolume details with error: %v", err)
				}
			}
		}
	}()

	if task == nil && alreadyAtRequestedSize {
		// CNS already holds the volume at the requested size, and there is no pending task to wait on.
		// CNS rejects an extend to a size the volume already has, so no ExtendVolume is issued. A record
		// left InProgress without a task (the controller stopped before the task was created) is
		// completed so it is not left behind. Any other record is left as it is.
		if volumeOperationDetails != nil && volumeOperationDetails.OperationDetails != nil &&
			volumeOperationDetails.OperationDetails.TaskStatus == taskInvocationStatusInProgress {
			log.Infof("Volume with ID %s is already at least %d Mb. Marking the stale ExpandVolume "+
				"operation %s as successful.", volumeID, size, instanceName)
			volumeOperationDetails.OperationDetails.TaskStatus = taskInvocationStatusSuccess
		} else {
			// Nothing to update. Skip the persist in the deferred function.
			volumeOperationDetails = nil
		}
		finalErr = nil
		return "", nil
	}

	if task == nil {
		// The task object is nil in two cases:
		// - No previous ExtendVolume task for this volume was retrieved from the
		//   persistent store.
		// - The previous ExtendVolume task failed.
		// In both cases, invoke CNS ExtendVolume.
		volumeOperationDetails = createRequestDetails(instanceName, "", "", size,
			quotaInfo, metav1.Now(), "", "", "", taskInvocationStatusInProgress, "", "")
		err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails)
		if err != nil {
			log.Warnf("failed to store ExpandVolume details with error: %v", err)
		}

		var cnsExtendSpecList []cnstypes.CnsVolumeExtendSpec
		cnsExtendSpec := cnstypes.CnsVolumeExtendSpec{
			VolumeId: cnstypes.CnsVolumeId{
				Id: volumeID,
			},
			CapacityInMb: size,
		}
		cnsExtendSpecList = append(cnsExtendSpecList, cnsExtendSpec)
		// Call the CNS ExtendVolume.
		log.Infof("Calling CnsClient.ExtendVolume: VolumeID [%q] Size [%d] cnsExtendSpecList [%#v]",
			volumeID, size, cnsExtendSpecList)
		task, finalErr = cnsClient.ExtendVolume(ctx, cnsExtendSpecList)
		if finalErr != nil {
			faultType = ExtractFaultTypeFromErr(ctx, finalErr)
			if cnsvsphere.IsNotFoundError(finalErr) {
				return faultType, logger.LogNewErrorf(log, "volume %q not found. Cannot expand volume.", volumeID)
			}
			log.Errorf("CNS ExtendVolume failed from the vCenter %q with finalErr: %v",
				vc.Config.Host, finalErr)
			volumeOperationDetails = createRequestDetails(instanceName, "", "", size, quotaInfo,
				metav1.Now(), "", "", "", taskInvocationStatusError, finalErr.Error(), "")
			return faultType, finalErr
		}
		volumeOperationDetails = createRequestDetails(instanceName, "", "", size, quotaInfo,
			metav1.Now(), task.Reference().Value, "", "", taskInvocationStatusInProgress, "", "")
		err = m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails)
		if err != nil {
			log.Warnf("failed to store ExpandVolume details with error: %v", err)
		}
	}

	var taskInfo *vim25types.TaskInfo
	taskInfo, finalErr = m.waitOnTask(ctx, task.Reference())

	if finalErr != nil {
		if cnsvsphere.IsManagedObjectNotFound(finalErr, task.Reference()) {
			log.Debugf("ExtendVolume task %s not found in vCenter. Querying CNS "+
				"to determine if volume with ID %s was successfully expanded.",
				task.Reference().Value, volumeID)
			if validateVolumeCapacity(ctx, m, vc, volumeID, size) {
				log.Infof("ExpandVolume: Volume expanded successfully to size %d. volumeID: %q, task: %q",
					volumeOperationDetails.Capacity, volumeID, task.Reference().Value)
				volumeOperationDetails = createRequestDetails(instanceName, "", "",
					volumeOperationDetails.Capacity, quotaInfo,
					volumeOperationDetails.OperationDetails.TaskInvocationTimestamp, task.Reference().Value, "",
					volumeOperationDetails.OperationDetails.TaskID, taskInvocationStatusSuccess, "", "")
				return "", nil
			}
		}
		// WaitForResult can fail for many reasons, including:
		// - CNS restarted and marked "InProgress" tasks as "Failed".
		// - Any other CNS failures.
		// - Any other failures at lower layers like FCD and SPS.
		// In all cases, mark task as failed and retry.
		log.Errorf("failed to expand volume with ID %s with error %+v", volumeID, finalErr)
		volumeOperationDetails = createRequestDetails(instanceName, "", "",
			volumeOperationDetails.Capacity, quotaInfo, volumeOperationDetails.OperationDetails.TaskInvocationTimestamp,
			task.Reference().Value, "", volumeOperationDetails.OperationDetails.TaskID,
			taskInvocationStatusError, finalErr.Error(), "")
		return ExtractFaultTypeFromErr(ctx, finalErr), finalErr
	}

	log.Infof("ExpandVolume: volumeID: %q, opId: %q", volumeID, taskInfo.ActivationId)
	// Get the task results for the given task.
	var taskResult cnstypes.BaseCnsVolumeOperationResult
	taskResult, finalErr = getTaskResultFromTaskInfo(ctx, taskInfo)
	if finalErr != nil {
		log.Errorf("failed to get task result for task %s and volume ID %s with error: %v",
			task.Reference().Value, volumeID, finalErr)
		faultType = ExtractFaultTypeFromErr(ctx, finalErr)
		return faultType, finalErr
	}
	if taskResult == nil {
		return csifault.CSITaskResultEmptyFault,
			logger.LogNewErrorf(log, "CNS returned no result for the ExpandVolume task: %q, opID: %q",
				taskInfo.Task.Value, taskInfo.ActivationId)
	}

	volumeOperationRes := taskResult.GetCnsVolumeOperationResult()
	if volumeOperationRes.Fault != nil {
		// Check for CnsNotRegisteredFault and attempt to re-register the volume
		// Only handle this for WORKLOAD cluster flavor
		if m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload &&
			IsCnsNotRegisteredFault(ctx, volumeOperationRes.Fault) {
			// If we've already retried once, return error to prevent infinite loop
			if hasRetriedAfterReregister {
				faultType = ExtractFaultTypeFromVolumeResponseResult(ctx, volumeOperationRes)
				volumeOperationDetails = createRequestDetails(instanceName, "", "",
					volumeOperationDetails.Capacity, quotaInfo,
					volumeOperationDetails.OperationDetails.TaskInvocationTimestamp,
					task.Reference().Value, "", taskInfo.ActivationId, taskInvocationStatusError,
					volumeOperationRes.Fault.LocalizedMessage, "")
				return faultType, logger.LogNewErrorf(log, "failed to extend volume after re-registration. "+
					"volumeID: %q, fault: CnsNotRegisteredFault, opID: %q", volumeID, taskInfo.ActivationId)
			}
			log.Infof("observed CnsNotRegisteredFault while expanding volume: %q. "+
				"Attempting to re-register volume", volumeID)
			if err := m.reRegisterVolume(ctx, vc, volumeID); err != nil {
				log.Errorf("failed to re-register volume %q: %v", volumeID, err)
				faultType = ExtractFaultTypeFromVolumeResponseResult(ctx, volumeOperationRes)
				volumeOperationDetails = createRequestDetails(instanceName, "", "",
					volumeOperationDetails.Capacity, quotaInfo, volumeOperationDetails.OperationDetails.TaskInvocationTimestamp,
					task.Reference().Value, "", taskInfo.ActivationId, taskInvocationStatusError,
					fmt.Sprintf("failed to re-register volume: %v", err), "")
				return faultType, logger.LogNewErrorf(log, "failed to re-register volume %q: %v", volumeID, err)
			}
			log.Infof("Successfully re-registered volume %q. Retrying expandVolumeWithImprovedIdempotency", volumeID)
			// Fetch the CNS client again, as in deleteVolumeWithImprovedIdempotency.
			var connectErr error
			cnsClient, connectErr = vc.ConnectCnsClient(ctx)
			if connectErr != nil {
				return ExtractFaultTypeFromErr(ctx, connectErr), connectErr
			}
			// Retry the operation after successful re-registration
			return m.expandVolumeWithImprovedIdempotency(ctx, vc, cnsClient, volumeID, size, extraParams, true)
		}
		if _, ok := volumeOperationRes.Fault.Fault.(*cnstypes.CnsFault); ok {
			log.Debugf("ExtendVolume task %s returned with CnsFault. Querying CNS to "+
				"determine if volume with ID %s was successfully expanded.",
				task.Reference().Value, volumeID)
			if validateVolumeCapacity(ctx, m, vc, volumeID, size) {
				log.Infof("ExpandVolume: Volume expanded successfully to size %d. volumeID: %q, task: %q",
					volumeOperationDetails.Capacity, volumeID, task.Reference().Value)
				volumeOperationDetails = createRequestDetails(instanceName, "", "",
					volumeOperationDetails.Capacity, quotaInfo,
					volumeOperationDetails.OperationDetails.TaskInvocationTimestamp, task.Reference().Value,
					"", volumeOperationDetails.OperationDetails.TaskID, taskInvocationStatusSuccess, "", "")
				return "", nil
			}
		}
		faultType = ExtractFaultTypeFromVolumeResponseResult(ctx, volumeOperationRes)
		volumeOperationDetails = createRequestDetails(instanceName, "", "",
			volumeOperationDetails.Capacity, quotaInfo, volumeOperationDetails.OperationDetails.TaskInvocationTimestamp,
			task.Reference().Value, "", taskInfo.ActivationId, taskInvocationStatusError,
			volumeOperationRes.Fault.LocalizedMessage, "")
		log.Errorf("ExpandVolume fault details for volume %q: %s", volumeID, spew.Sdump(volumeOperationRes.Fault))
		return faultType, logger.LogNewErrorf(log, "failed to expand volume %q: %s (fault %q, opID %q)",
			volumeID, describeFault(volumeOperationRes.Fault), faultType, taskInfo.ActivationId)
	}

	log.Infof("ExpandVolume: Volume expanded successfully to size %d. volumeID: %q, opId: %q",
		volumeOperationDetails.Capacity, volumeID, taskInfo.ActivationId)
	volumeOperationDetails = createRequestDetails(instanceName, "", "",
		volumeOperationDetails.Capacity, quotaInfo, volumeOperationDetails.OperationDetails.TaskInvocationTimestamp,
		task.Reference().Value, "", taskInfo.ActivationId, taskInvocationStatusSuccess, "", "")
	if volumeOperationDetails.Capacity >= size {
		return "", nil
	}
	// Return an error if the new size is less than the requested size.
	// The volume will be expanded again on a retry.
	return csifault.CSIInternalFault, logger.LogNewErrorf(log,
		"volume expanded to size %d MB but %d MB were requested; the expansion will be retried",
		volumeOperationDetails.Capacity, size)
}

// QueryVolume returns volumes matching the given filter.
func (m *defaultManager) QueryVolume(ctx context.Context,
	queryFilter cnstypes.CnsQueryFilter) (*cnstypes.CnsQueryResult, error) {
	return m.queryVolume(ctx, m.vc(), queryFilter)
}

// queryVolume is QueryVolume on the given VirtualCenter. Operations that query a volume after
// their own work (the snapshot capacity lookups) call it with the VirtualCenter they loaded.
func (m *defaultManager) queryVolume(ctx context.Context, vc *cnsvsphere.VirtualCenter,
	queryFilter cnstypes.CnsQueryFilter) (*cnstypes.CnsQueryResult, error) {
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	internalQueryVolume := func() (*cnstypes.CnsQueryResult, error) {
		log := logger.GetLogger(ctx)
		err := validateManager(ctx, vc)
		if err != nil {
			return nil, err
		}
		// Set up the VC connection.
		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			log.Errorf("ConnectCns failed with err: %+v", err)
			return nil, err
		}
		// Call the CNS QueryVolume.
		res, err := cnsClient.QueryVolume(ctx, &queryFilter)
		if err != nil {
			log.Errorf("CNS QueryVolume failed from vCenter %q with err: %v", vc.Config.Host, err)
			return nil, err
		}
		return updateQueryResult(ctx, vc, res)
	}
	start := time.Now()
	resp, err := internalQueryVolume()
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsQueryVolumeOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsQueryVolumeOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}
	return resp, err
}

// QueryAllVolume returns all volumes matching the given filter and selection.
func (m *defaultManager) QueryAllVolume(ctx context.Context, queryFilter cnstypes.CnsQueryFilter,
	querySelection cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error) {
	return m.queryAllVolume(ctx, m.vc(), queryFilter, querySelection)
}

// queryAllVolume is QueryAllVolume on the VirtualCenter the calling operation loaded.
func (m *defaultManager) queryAllVolume(ctx context.Context, vc *cnsvsphere.VirtualCenter,
	queryFilter cnstypes.CnsQueryFilter, querySelection cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error) {
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	internalQueryAllVolume := func() (*cnstypes.CnsQueryResult, error) {
		log := logger.GetLogger(ctx)
		err := validateManager(ctx, vc)
		if err != nil {
			return nil, err
		}
		// Set up the VC connection.
		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			log.Errorf("ConnectCns failed with err: %+v", err)
			return nil, err
		}
		// Call the CNS QueryAllVolume.
		res, err := cnsClient.QueryAllVolume(ctx, queryFilter, querySelection)
		if err != nil {
			log.Errorf("CNS QueryAllVolume failed from vCenter %q with err: %v", vc.Config.Host, err)
			return nil, err
		}
		return updateQueryResult(ctx, vc, res)
	}
	start := time.Now()
	resp, err := internalQueryAllVolume()
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsQueryAllVolumeOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsQueryAllVolumeOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}
	return resp, err
}

// QueryVolumeInfo calls the CNS QueryVolumeInfo API and return a task, from
// which CnsQueryVolumeInfoResult is extracted.
func (m *defaultManager) QueryVolumeInfo(ctx context.Context,
	volumeIDList []cnstypes.CnsVolumeId) (*cnstypes.CnsQueryVolumeInfoResult, error) {
	vc := m.vc()
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	internalQueryVolumeInfo := func() (*cnstypes.CnsQueryVolumeInfoResult, error) {
		log := logger.GetLogger(ctx)
		err := validateManager(ctx, vc)
		if err != nil {
			return nil, err
		}
		// Set up the VC connection.
		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			log.Errorf("ConnectCns failed with err: %+v", err)
			return nil, err
		}
		// Call the CNS QueryVolumeInfo.
		queryVolumeInfoTask, err := cnsClient.QueryVolumeInfo(ctx, volumeIDList)
		if err != nil {
			log.Errorf("CNS QueryAllVolume failed from vCenter %q with err: %v", vc.Config.Host, err)
			return nil, err
		}

		// Get the taskInfo.
		var taskInfo *vim25types.TaskInfo
		taskInfo, err = m.waitOnTask(ctx, queryVolumeInfoTask.Reference())

		if err != nil || taskInfo == nil {
			log.Errorf("failed to get QueryVolumeInfo taskInfo from vCenter %q with err: %v",
				vc.Config.Host, err)
			return nil, err
		}
		log.Infof("QueryVolumeInfo: volumeIDList: %v, opId: %q", volumeIDList, taskInfo.ActivationId)
		// Get the task results for the given task.
		taskResult, err := cns.GetTaskResult(ctx, taskInfo)
		if err != nil {
			log.Errorf("unable to find QueryVolumeInfo task result from vCenter %q: taskID %s and result %v",
				vc.Config.Host, taskInfo.Task.Value, taskResult)
			return nil, err
		}
		if taskResult == nil {
			return nil, logger.LogNewErrorf(log, "CNS returned no result for the QueryVolumeInfo task: %q, opID: %q",
				taskInfo.Task.Value, taskInfo.ActivationId)
		}
		volumeOperationRes := taskResult.GetCnsVolumeOperationResult()
		if volumeOperationRes.Fault != nil {
			log.Errorf("QueryVolumeInfo fault details for volumes %v: %s", volumeIDList,
				spew.Sdump(volumeOperationRes.Fault))
			return nil, logger.LogNewErrorf(log, "failed to query volume info for volumes %v: %s (opID %q)",
				volumeIDList, describeFault(volumeOperationRes.Fault), taskInfo.ActivationId)
		}
		volumeInfoResult := interface{}(taskResult).(*cnstypes.CnsQueryVolumeInfoResult)
		log.Infof("QueryVolumeInfo successfully returned volumeInfo volumeIDList %v:, opId: %q",
			volumeIDList, taskInfo.ActivationId)
		return volumeInfoResult, nil
	}
	start := time.Now()
	resp, err := internalQueryVolumeInfo()
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsQueryVolumeInfoOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsQueryVolumeInfoOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}
	return resp, err
}

func (m *defaultManager) RelocateVolume(ctx context.Context,
	relocateSpecList ...cnstypes.BaseCnsVolumeRelocateSpec) (*object.Task, error) {
	vc := m.vc()
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	internalRelocateVolume := func() (*object.Task, error) {
		log := logger.GetLogger(ctx)
		err := validateManager(ctx, vc)
		if err != nil {
			log.Errorf("validateManager failed with err: %+v", err)
			return nil, err
		}

		// Set up the VC connection.
		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			log.Errorf("ConnectCns failed with err: %+v", err)
			return nil, err
		}
		res, err := cnsClient.RelocateVolume(ctx, relocateSpecList...)
		if err != nil {
			log.Errorf("CNS RelocateVolume failed from vCenter %q with err: %v", vc.Config.Host, err)
			return nil, err
		}
		return res, err
	}
	start := time.Now()
	resp, err := internalRelocateVolume()
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsRelocateVolumeOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsRelocateVolumeOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}
	return resp, err
}

// ConfigureVolumeACLs configures net permissions for a given CnsVolumeACLConfigureSpec.
func (m *defaultManager) ConfigureVolumeACLs(ctx context.Context, spec cnstypes.CnsVolumeACLConfigureSpec) error {
	vc := m.vc()
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	internalConfigureVolumeACLs := func() error {
		log := logger.GetLogger(ctx)
		err := validateManager(ctx, vc)
		if err != nil {
			return err
		}
		// Set up the VC connection.
		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			log.Errorf("ConnectCns failed with err: %+v", err)
			return err
		}

		var task *object.Task
		var taskInfo *vim25types.TaskInfo

		task, err = cnsClient.ConfigureVolumeACLs(ctx, spec)
		if err != nil {
			log.Errorf("CNS ConfigureVolumeACLs failed from vCenter %q with err: %v", vc.Config.Host, err)
			return err
		}

		// Get the taskInfo.
		taskInfo, err = m.waitOnTask(ctx, task.Reference())

		if err != nil {
			log.Errorf("failed to get ConfigureVolumeACLs taskInfo from vCenter %q with err: %v",
				vc.Config.Host, err)
			return err
		}
		// Get the taskResult.
		taskResult, err := cns.GetTaskResult(ctx, taskInfo)
		if err != nil {
			log.Errorf("unable to find ConfigureVolumeACLs result from vCenter %q: taskID %q opId %q result: %+v err: %v",
				vc.Config.Host, taskInfo.Task.Value, taskInfo.ActivationId, taskResult, err)
			return err
		}

		if taskResult == nil {
			log.Errorf("ConfigureVolumeACLs spec for the task with no result: %s", spew.Sdump(spec))
			return logger.LogNewErrorf(log,
				"CNS returned no result for the ConfigureVolumeACLs task on volume %q (opID %q)",
				spec.VolumeId.Id, taskInfo.ActivationId)
		}
		volumeOperationRes := taskResult.GetCnsVolumeOperationResult()
		if volumeOperationRes.Fault != nil {
			log.Errorf("ConfigureVolumeACLs fault details for volume %q: %s. spec: %s",
				spec.VolumeId.Id, spew.Sdump(volumeOperationRes.Fault), spew.Sdump(spec))
			return logger.LogNewErrorf(log,
				"failed to apply ConfigureVolumeACLs on volume %q: %s (opID %q)",
				spec.VolumeId.Id, describeFault(volumeOperationRes.Fault), taskInfo.ActivationId)
		}

		log.Infof("ConfigureVolumeACLs: Volume ACLs configured successfully. VolumeName: %q, opId: %q, volumeID: %q",
			spec.VolumeId.Id, taskInfo.ActivationId, volumeOperationRes.VolumeId.Id)
		return nil
	}
	start := time.Now()
	err := internalConfigureVolumeACLs()
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsConfigureVolumeACLOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsConfigureVolumeACLOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}
	return err
}

// RegisterDisk registers a virtual disk as a First Class Disk.
// This method helps in registering VCP volumes as FCD using vslm endpoint
// The method takes 2 parameters, path and name. Path refers to backingDiskURLPath
// containing the vmdkPath and name is any given string for the FCD.
// RegisterDisk API takes this name as optional parameter, so it need not be
// a unique string or anything.
func (m *defaultManager) RegisterDisk(ctx context.Context, path string, name string) (string, error) {
	vc := m.vc()
	log := logger.GetLogger(ctx)
	err := validateManager(ctx, vc)
	if err != nil {
		log.Errorf("failed to validate volume manager with err: %+v", err)
		return "", err
	}
	// Set up the VC connection.
	err = vc.ConnectVslm(ctx)
	if err != nil {
		log.Errorf("ConnectVslm failed with err: %+v", err)
		return "", err
	}
	globalObjectManager := vslm.NewGlobalObjectManager(vc.VslmClient)
	vStorageObject, err := globalObjectManager.RegisterDisk(ctx, path, name)
	if err != nil {
		alreadyExists, objectID := cnsvsphere.IsAlreadyExists(err)
		if alreadyExists {
			log.Infof("vStorageObject: %q, already exists and registered as FCD, returning success", objectID)
			return objectID, nil
		}
		log.Errorf("failed to register virtual disk %q as first class disk with err: %v", path, err)
		return "", err
	}
	return vStorageObject.Config.Id.Id, nil
}

// RetrieveVStorageObject helps in retreiving virtual disk information for
// a given volume id.
func (m *defaultManager) RetrieveVStorageObject(ctx context.Context,
	volumeID string) (*vim25types.VStorageObject, error) {
	vc := m.vc()
	log := logger.GetLogger(ctx)
	err := validateManager(ctx, vc)
	if err != nil {
		log.Errorf("failed to validate volume manager with err: %+v", err)
		return nil, err
	}
	// Set up the VC connection
	err = vc.ConnectVslm(ctx)
	if err != nil {
		log.Errorf("ConnectVslm failed with err: %+v", err)
		return nil, err
	}
	globalObjectManager := vslm.NewGlobalObjectManager(vc.VslmClient)
	vStorageObject, err := globalObjectManager.Retrieve(ctx, vim25types.ID{Id: volumeID})
	if err != nil {
		log.Errorf("failed to retrieve virtual disk for volumeID %q with err: %v", volumeID, err)
		return nil, err
	}
	log.Infof("Successfully retrieved vStorageObject object for volumeID: %q", volumeID)
	log.Debugf("vStorageObject for volumeID: %q is %+v", volumeID, vStorageObject)
	return vStorageObject, nil
}

// QueryVolumeAsync returns volumes matching the given filter by using
// CnsQueryAsync API. QueryVolumeAsync takes querySelection spec which helps
// to specify which fields for the query entities to be returned. All volume
// fields would be returned as part of the CnsQueryResult if the querySelection
// parameters are not specified.
func (m *defaultManager) QueryVolumeAsync(ctx context.Context, queryFilter cnstypes.CnsQueryFilter,
	querySelection *cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error) {
	return m.queryVolumeAsync(ctx, m.vc(), queryFilter, querySelection)
}

// queryVolumeAsync is QueryVolumeAsync on the VirtualCenter the calling operation loaded.
func (m *defaultManager) queryVolumeAsync(ctx context.Context, vc *cnsvsphere.VirtualCenter,
	queryFilter cnstypes.CnsQueryFilter, querySelection *cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error) {
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	log := logger.GetLogger(ctx)
	err := validateManager(ctx, vc)
	if err != nil {
		log.Errorf("validateManager failed with err: %+v", err)
		return nil, err
	}
	// Set up the VC connection.
	vimClient, cnsClient, err := vc.ConnectCnsClients(ctx)
	if err != nil {
		log.Errorf("ConnectCns failed with err: %+v", err)
		return nil, err
	}
	about := vimClient.ServiceContent.About
	isvSphere70U3orAbove, err := cnsvsphere.IsvSphereVersion70U3orAbove(ctx, about)
	if err != nil {
		return nil, logger.LogNewErrorf(log,
			"Error while checking the vSphere Version %q to invoke QueryVolumeAsync, Err= %+v",
			about.Version, err)
	}
	if !isvSphere70U3orAbove {
		msg := fmt.Sprintf("QueryVolumeAsync is not supported in vSphere Version %q",
			about.Version)
		log.Warnf(msg)
		return nil, cnsvsphere.ErrNotSupported
	}

	// Call the CNS QueryVolumeAsync.
	queryVolumeAsyncTask, err := cnsClient.QueryVolumeAsync(ctx, queryFilter, querySelection)
	if err != nil {
		log.Errorf("CNS QueryVolumeAsync failed from vCenter %q with err: %v", vc.Config.Host, err)
		return nil, err
	}
	var queryVolumeAsyncTaskInfo *vim25types.TaskInfo
	queryVolumeAsyncTaskInfo, err = m.waitOnTask(ctx, queryVolumeAsyncTask.Reference())

	if err != nil {
		log.Errorf("CNS QueryVolumeAsync failed to get TaskInfo with err: %v", err)
		return nil, err
	}
	queryVolumeAsyncTaskResult, err := cns.GetTaskResult(ctx, queryVolumeAsyncTaskInfo)
	if err != nil {
		log.Errorf("CNS QueryVolumeAsync failed to get TaskResult with err: %v", err)
		return nil, err
	}
	if queryVolumeAsyncTaskResult == nil {
		return nil, logger.LogNewErrorf(log, "CNS returned no result for the QueryVolumeAsync task: %q, opID: %q",
			queryVolumeAsyncTaskInfo.Task.Value, queryVolumeAsyncTaskInfo.ActivationId)
	}
	volumeOperationRes := queryVolumeAsyncTaskResult.GetCnsVolumeOperationResult()
	if volumeOperationRes.Fault != nil {
		log.Errorf("QueryVolumeAsync fault details: %s", spew.Sdump(volumeOperationRes.Fault))
		return nil, logger.LogNewErrorf(log,
			"failed to query volumes using CnsQueryVolumeAsync: %s (opID %q)",
			describeFault(volumeOperationRes.Fault), queryVolumeAsyncTaskInfo.ActivationId)
	}
	queryVolumeAsyncResult := interface{}(queryVolumeAsyncTaskResult).(*cnstypes.CnsAsyncQueryResult)
	log.Infof("QueryVolumeAsync successfully returned CnsQueryResult, opId: %q", queryVolumeAsyncTaskInfo.ActivationId)
	log.Debugw("QueryVolumeAsync returned CnsQueryResult", "queryResult", queryVolumeAsyncResult.QueryResult)
	return &queryVolumeAsyncResult.QueryResult, nil
}

func (m *defaultManager) QuerySnapshots(ctx context.Context, snapshotQueryFilter cnstypes.CnsSnapshotQueryFilter) (
	*cnstypes.CnsSnapshotQueryResult, error) {
	return m.querySnapshots(ctx, m.vc(), snapshotQueryFilter)
}

// querySnapshots is QuerySnapshots on the VirtualCenter the calling operation loaded.
func (m *defaultManager) querySnapshots(ctx context.Context, vc *cnsvsphere.VirtualCenter,
	snapshotQueryFilter cnstypes.CnsSnapshotQueryFilter) (*cnstypes.CnsSnapshotQueryResult, error) {
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	internalQuerySnapshots := func() (*cnstypes.CnsSnapshotQueryResult, error) {
		log := logger.GetLogger(ctx)
		err := validateManager(ctx, vc)
		if err != nil {
			return nil, err
		}
		// Set up the VC connection.
		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			log.Errorf("ConnectCns failed with err: %+v", err)
			return nil, err
		}
		// Call the CNS QuerySnapshots.
		querySnapshotsTask, err := cnsClient.QuerySnapshots(ctx, snapshotQueryFilter)
		if err != nil {
			log.Errorf("Failed to get the task of CNS QuerySnapshots with err: %v", err)
			return nil, err
		}
		var querySnapshotsTaskInfo *vim25types.TaskInfo
		querySnapshotsTaskInfo, err = m.waitOnTask(ctx, querySnapshotsTask.Reference())

		if err != nil {
			log.Errorf("failed to get taskInfo for QuerySnapshots task from vCenter %q with err: %v",
				vc.Config.Host, err)
			return nil, err
		}
		res, err := cns.GetQuerySnapshotsTaskResult(ctx, querySnapshotsTaskInfo)
		if err != nil {
			log.Errorf("failed to get task result for QuerySnapshots task %s with error: %v",
				querySnapshotsTask.Reference().Value, err)
			return nil, err
		}
		return res, err
	}
	start := time.Now()
	resp, err := internalQuerySnapshots()
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusQuerySnapshotsOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusQuerySnapshotsOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}
	return resp, err
}

// terminalCreateSnapshotError logs msg and returns an error that wraps ErrTaskFailed. It marks a CNS
// CreateSnapshot task that is known to have ended, so the caller may end the request with a final result.
func terminalCreateSnapshotError(ctx context.Context, msg string) error {
	err := fmt.Errorf("%w: %s", ErrTaskFailed, msg)
	logger.GetLogger(ctx).Error(err)
	return err
}

// wrapCreateSnapshotError logs and returns cause with context added. Unlike logger.LogNewErrorf it keeps cause
// in the chain, so callers can still match ErrTaskMonitoring (the task may still run) and ErrTaskFailed.
func wrapCreateSnapshotError(ctx context.Context, cause error, format string, args ...interface{}) error {
	err := fmt.Errorf("%s: %w", fmt.Sprintf(format, args...), cause)
	logger.GetLogger(ctx).Error(err)
	return err
}

// Helper function for create snapshot with different behaviors in the idempotency handling
// depends on whether the improved idempotency FSS is enabled.
func (m *defaultManager) createSnapshotWithImprovedIdempotencyCheck(ctx context.Context, vc *cnsvsphere.VirtualCenter,
	cnsClient *cns.Client,
	volumeID string, snapshotName string, extraParams interface{}) (*CnsSnapshotInfo, error) {
	log := logger.GetLogger(ctx)
	var (
		// Reference to the CreateSnapshot task on CNS.
		createSnapshotsTask *object.Task
		// invokedNewCreateSnapshotTask is true when this call started a new CreateSnapshot task on CNS, and
		// false when it resumed a pending task started by an earlier attempt, whose result may be stale.
		invokedNewCreateSnapshotTask bool
		// Name of the CnsVolumeOperationRequest instance.
		instanceName = snapshotName + "-" + operationNameID(volumeID)
		// Local instance of CreateSnapshot details that needs to be persisted.
		volumeOperationDetails *cnsvolumeoperationrequest.VolumeOperationRequestDetails
		// error
		err                        error
		quotaInfo                  *cnsvolumeoperationrequest.QuotaDetails
		isStorageQuotaM2FSSEnabled bool
	)
	if extraParams != nil {
		createSnapParams, ok := extraParams.(*CreateSnapshotExtraParams)
		if !ok {
			return nil, logger.LogNewErrorf(log, "unrecognised type for CreateSnapshot params: %+v", extraParams)
		}
		log.Debugf("Received CreateSnapshot extraParams: %+v", *createSnapParams)

		isStorageQuotaM2FSSEnabled = createSnapParams.IsStorageQuotaM2FSSEnabled
		if isStorageQuotaM2FSSEnabled && m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
			quotaInfo = &cnsvolumeoperationrequest.QuotaDetails{
				Reserved:                  createSnapParams.Capacity,
				StoragePolicyId:           createSnapParams.StoragePolicyID,
				StorageClassName:          createSnapParams.StorageClassName,
				VolumeAttributesClassName: createSnapParams.VolumeAttributesClassName,
				Namespace:                 createSnapParams.Namespace,
			}
			log.Infof("QuotaInfo during CreateSnapshot call: %+v", *quotaInfo)
		}
	}
	if m.idempotencyHandlingEnabled {
		if m.operationStore == nil {
			return nil, logger.LogNewError(log, "operation store cannot be nil")
		}

		volumeOperationDetails, err = m.operationStore.GetRequestDetails(ctx, instanceName)
		switch {
		case err == nil:
			// Validate if previous operation was successful.
			if volumeOperationDetails.OperationDetails.TaskStatus == taskInvocationStatusSuccess &&
				volumeOperationDetails.VolumeID != "" && volumeOperationDetails.SnapshotID != "" {
				log.Infof("Snapshot with name %q and id %q on Volume %q is already created on CNS with opId: %q.",
					instanceName, volumeOperationDetails.SnapshotID, volumeOperationDetails.VolumeID,
					volumeOperationDetails.OperationDetails.OpID)
				cnsSnapshotInfo := &CnsSnapshotInfo{
					SnapshotID:             volumeOperationDetails.SnapshotID,
					SourceVolumeID:         volumeOperationDetails.VolumeID,
					SnapshotDescription:    volumeOperationDetails.Name,
					ChangedBlockTrackingId: volumeOperationDetails.ChangedBlockTrackingId,
				}
				if isStorageQuotaM2FSSEnabled && m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
					// The persisted size was measured by an earlier attempt; measure it again.
					aggregatedSnapshotCapacityInMb, err := queryAggregatedSnapshotCapacityInMb(ctx, m, vc, volumeID)
					if err != nil {
						return nil, err
					}
					cnsSnapshotInfo.AggregatedSnapshotCapacityInMb = aggregatedSnapshotCapacityInMb
				}
				if volumeOperationDetails.QuotaDetails != nil {
					if !volumeOperationDetails.QuotaDetails.SnapshotLatestOperationCompleteTime.IsZero() {
						cnsSnapshotInfo.SnapshotLatestOperationCompleteTime =
							volumeOperationDetails.QuotaDetails.SnapshotLatestOperationCompleteTime.Time
					}
				}
				return cnsSnapshotInfo, nil
			}
			// Validate if previous operation was PartiallyFailed. If yes, return error from here itself instead
			// of making a CNS call. If we don't return from here, then orphan snapshot gets created in each CNS call
			// and we want to avoid more orphan snapshots being created.
			// User will have to manually cleanup the snapshot that got created, but whose post-processing failed.
			if volumeOperationDetails.OperationDetails.TaskStatus == taskInvocationStatusPartiallyFailed &&
				volumeOperationDetails.VolumeID != "" && volumeOperationDetails.SnapshotID != "" {
				return nil, terminalCreateSnapshotError(ctx, fmt.Sprintf("Snapshot with name %q and id %q on "+
					"volume %q is created on CNS, but post-processing failed. You need to manually cleanup "+
					"this snapshot.",
					instanceName, volumeOperationDetails.SnapshotID, volumeOperationDetails.VolumeID))
			}
			// Validate if previous operation is pending.
			if IsTaskPending(volumeOperationDetails) {
				log.Infof("Snapshot with name %s has CreateSnapshot task %s pending on CNS.",
					instanceName,
					volumeOperationDetails.OperationDetails.TaskID)
				taskMoRef := vim25types.ManagedObjectReference{
					Type:  "Task",
					Value: volumeOperationDetails.OperationDetails.TaskID,
				}
				resumed, taskErr := newTaskOnCurrentClient(vc, taskMoRef)
				if taskErr != nil {
					log.Error(taskErr)
					return nil, taskErr
				}
				createSnapshotsTask = resumed
			}
		case apierrors.IsNotFound(err):
			// Instance doesn't exist. This is likely the first attempt to create the snapshot.
			volumeOperationDetails = createRequestDetails(
				instanceName, volumeID, "", 0, quotaInfo, metav1.Now(), "", "", "",
				taskInvocationStatusInProgress, "", "")
		default:
			return nil, err
		}
	} else {
		// get snapshot task details from an in-memory map
		createSnapshotsTask = getPendingCreateSnapshotTaskFromMap(ctx, instanceName)
	}

	defer func() {
		// Persist the operation details before returning if the improved idempotency is enabled. Only success or error
		// needs to be stored as InProgress details are stored when the task is created on CNS.
		if m.idempotencyHandlingEnabled &&
			volumeOperationDetails != nil && volumeOperationDetails.OperationDetails != nil &&
			volumeOperationDetails.OperationDetails.TaskStatus != taskInvocationStatusInProgress {
			taskStatus := volumeOperationDetails.OperationDetails.TaskStatus
			if isStorageQuotaM2FSSEnabled && m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
				if (taskStatus == taskInvocationStatusSuccess || taskStatus == taskInvocationStatusError) &&
					volumeOperationDetails.QuotaDetails != nil {
					volumeOperationDetails.QuotaDetails.Reserved = resource.NewQuantity(0,
						resource.BinarySI)
					log.Infof("Setting the reserved field for VolumeOperationDetails instance %s to 0",
						volumeOperationDetails.Name)
				}
			}
			if err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails); err != nil {
				log.Warnf("failed to store CreateSnapshot details with error: %v", err)
			}
		}
	}()

	if createSnapshotsTask == nil {
		createSnapshotsTask, err = invokeCNSCreateSnapshot(ctx, vc, cnsClient, volumeID, instanceName, "")
		if err != nil {
			if m.idempotencyHandlingEnabled {
				volumeOperationDetails = createRequestDetails(instanceName, volumeID, "", 0, quotaInfo,
					volumeOperationDetails.OperationDetails.TaskInvocationTimestamp, "", "", "",
					taskInvocationStatusError, err.Error(), "")
			}
			return nil, logger.LogNewErrorf(log, "failed to create snapshot with error: %v", err)
		}
		invokedNewCreateSnapshotTask = true

		if m.idempotencyHandlingEnabled {
			// Persist the volume operation details.
			volumeOperationDetails = createRequestDetails(instanceName, volumeID, "", 0, quotaInfo,
				volumeOperationDetails.OperationDetails.TaskInvocationTimestamp,
				createSnapshotsTask.Reference().Value, "", "", taskInvocationStatusInProgress, "", "")
			if err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails); err != nil {
				// Don't return if CreateSnapshot details can't be stored.
				log.Warnf("failed to store CreateSnapshot details with error: %v", err)
			}
		} else {
			// store task details into snapshotTaskMap
			var taskDetails createSnapshotTaskDetails
			taskDetails.task = createSnapshotsTask
			taskDetails.expirationTime = time.Now().Add(time.Hour * time.Duration(
				defaultOpsExpirationTimeInHours))
			func() {
				// put the snapshotTaskMap update operation with locking into an anonymous func
				// to ensure the deferred unlock is called right after the update.
				snapshotTaskMapLock.Lock()
				defer snapshotTaskMapLock.Unlock()
				snapshotTaskMap[instanceName] = &taskDetails
			}()

		}
	}

	// Get the taskInfo and more!
	var createSnapshotsTaskInfo *vim25types.TaskInfo
	createSnapshotsTaskInfo, err = m.waitOnTask(ctx, createSnapshotsTask.Reference())

	if err != nil {
		if cnsvsphere.IsManagedObjectNotFound(err, createSnapshotsTask.Reference()) {
			log.Infof("CreateSnapshot task %s not found in vCenter. Querying CNS "+
				"to determine if the snapshot %s was successfully created.",
				createSnapshotsTask.Reference().Value, instanceName)
			queriedCnsSnapshot, ok, queryErr := lookupCreatedSnapshot(ctx, m, vc, volumeID, instanceName)
			if queryErr != nil {
				// Whether the snapshot exists is unknown. The record stays InProgress, so a retry looks again.
				// The query error is flattened: a failed query task must not read as a failed CreateSnapshot.
				return nil, logger.LogNewErrorf(log, "CreateSnapshot task %s not found in vCenter and the "+
					"snapshot %s on volume %q could not be looked up in CNS, retry later: %v",
					createSnapshotsTask.Reference().Value, instanceName, volumeID, queryErr)
			}
			if ok {
				log.Infof("CreateSnapshot: Snapshot with name %s on volume %q is confirmed to be created "+
					"successfully with SnapshotID %q", instanceName, volumeID, queriedCnsSnapshot.SnapshotId.Id)
				cnsSnapshotInfo := &CnsSnapshotInfo{
					SnapshotID:                          queriedCnsSnapshot.SnapshotId.Id,
					SourceVolumeID:                      volumeID,
					SnapshotDescription:                 snapshotName,
					SnapshotLatestOperationCompleteTime: queriedCnsSnapshot.CreateTime,
					ChangedBlockTrackingId:              queriedCnsSnapshot.ChangedBlockTrackingId,
				}
				if isStorageQuotaM2FSSEnabled && m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
					log.Infof("get aggregated Snapshot Capacity for volume with volumeID %q", volumeID)
					aggregatedSnapshotCapacityInMb, err := queryAggregatedSnapshotCapacityInMb(ctx, m, vc, volumeID)
					if err != nil {
						return nil, logger.LogNewErrorf(log, "Failed to get aggregated snapshot size for volume %q with"+
							" error %v", volumeID, err)
					}
					log.Infof("Fetched aggregated Snapshot Capacity is %d for volume with volumeID %q",
						aggregatedSnapshotCapacityInMb, volumeID)
					cnsSnapshotInfo.AggregatedSnapshotCapacityInMb = aggregatedSnapshotCapacityInMb
					aggregatedSnapshotCapacity := resource.NewQuantity(aggregatedSnapshotCapacityInMb*MbInBytes, resource.BinarySI)
					quotaInfo.AggregatedSnapshotSize = aggregatedSnapshotCapacity
					quotaInfo.SnapshotLatestOperationCompleteTime.Time = queriedCnsSnapshot.CreateTime
					log.Infof("Snapshot %q for volume %q confirmed to be created, update quotainfo: %+v",
						queriedCnsSnapshot.SnapshotId.Id, volumeID, *quotaInfo)
				}

				// Create the volumeOperationDetails object for persistence
				volumeOperationDetails = createRequestDetails(
					instanceName, volumeID, queriedCnsSnapshot.SnapshotId.Id, 0, quotaInfo,
					volumeOperationDetails.OperationDetails.TaskInvocationTimestamp,
					createSnapshotsTask.Reference().Value, "",
					"", taskInvocationStatusSuccess, "", queriedCnsSnapshot.ChangedBlockTrackingId)
				log.Warnf("Using create snapshot timestamp %q instead of create snapshot task"+
					" completion time for snapshot %q and volumeID %q",
					queriedCnsSnapshot.CreateTime, volumeOperationDetails.SnapshotID, volumeID)
				return cnsSnapshotInfo, nil
			} else {
				errMsg := fmt.Sprintf("snapshot %q on volume %q was not found in CNS and task %s is marked failed",
					snapshotName, volumeID, createSnapshotsTask.Reference().Value)
				volumeOperationDetails = createRequestDetails(instanceName, volumeID, "", 0, quotaInfo,
					volumeOperationDetails.OperationDetails.TaskInvocationTimestamp,
					createSnapshotsTask.Reference().Value, "", "", taskInvocationStatusError, errMsg, "")
				return nil, terminalCreateSnapshotError(ctx, errMsg)
			}
		}
		// The error keeps ErrTaskMonitoring or ErrTaskFailed, which tell the caller whether the task may still run.
		return nil, wrapCreateSnapshotError(ctx, err, "Failed to get taskInfo for CreateSnapshots task "+
			"from vCenter %q", vc.Config.Host)
	}
	log.Infof("CreateSnapshots: VolumeID: %q, opId: %q", volumeID, createSnapshotsTaskInfo.ActivationId)

	// Get the taskResult
	createSnapshotsTaskResult, err := cns.GetTaskResult(ctx, createSnapshotsTaskInfo)
	if err != nil || createSnapshotsTaskResult == nil {
		return nil, logger.LogNewErrorf(log, "unable to find the task result for CreateSnapshots task "+
			"from vCenter %q. taskID: %q, opId: %q createResults: %+v",
			vc.Config.Host, createSnapshotsTaskInfo.Task.Value, createSnapshotsTaskInfo.ActivationId,
			createSnapshotsTaskResult)
	}

	// Handle snapshot operation result
	createSnapshotsOperationRes := createSnapshotsTaskResult.GetCnsVolumeOperationResult()
	if createSnapshotsOperationRes.Fault != nil {
		// Check for CnsNotRegisteredFault and attempt to re-register the volume
		// Only handle this for WORKLOAD cluster flavor
		if m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload &&
			IsCnsNotRegisteredFault(ctx, createSnapshotsOperationRes.Fault) {
			log.Infof("observed CnsNotRegisteredFault while creating snapshot %q on volume: %q. "+
				"Attempting to re-register volume", instanceName, volumeID)
			if err := m.reRegisterVolume(ctx, vc, volumeID); err != nil {
				log.Errorf("failed to re-register volume %q: %v", volumeID, err)
			}
			// Continue to return the fault so the operation can be retried
			errMsg := fmt.Sprintf("failed to create snapshot %q on volume %q with fault: CnsNotRegisteredFault, opID: %q",
				instanceName, volumeID, createSnapshotsTaskInfo.ActivationId)
			if m.idempotencyHandlingEnabled {
				volumeOperationDetails = createRequestDetails(instanceName, volumeID, "", 0, nil,
					volumeOperationDetails.OperationDetails.TaskInvocationTimestamp, createSnapshotsTask.Reference().Value,
					"", createSnapshotsTaskInfo.ActivationId, taskInvocationStatusError, errMsg, "")
			}
			return nil, terminalCreateSnapshotError(ctx, errMsg)
		}
		log.Errorf("CreateSnapshot fault details for snapshot %q on volume %q: %s",
			instanceName, volumeID, spew.Sdump(createSnapshotsOperationRes.Fault))
		errMsg := fmt.Sprintf("failed to create snapshot %q on volume %q: %s (opID %q)",
			instanceName, volumeID, describeFault(createSnapshotsOperationRes.Fault),
			createSnapshotsTaskInfo.ActivationId)
		if m.idempotencyHandlingEnabled {
			// If we get CnsSnapshotCreatedFault, then it means that snapshot creation is successful, but something in
			// post-processing failed. Persist this task as PartiallyFailed status along with relevant details.
			err = soap.WrapVimFault(createSnapshotsOperationRes.Fault.Fault)
			if cnsvsphere.IsCnsSnapshotCreatedFaultError(err) {
				errMsg = fmt.Sprintf("snapshot %q on volume %q got created, but post-processing failed. "+
					"Fault: %s, opID: %q", instanceName, volumeID, describeFault(createSnapshotsOperationRes.Fault),
					createSnapshotsTaskInfo.ActivationId)
				snapshotId := createSnapshotsOperationRes.Fault.Fault.(*cnstypes.CnsSnapshotCreatedFault).SnapshotId.Id
				volumeOperationDetails = createRequestDetails(instanceName, volumeID, snapshotId, 0, nil,
					volumeOperationDetails.OperationDetails.TaskInvocationTimestamp, createSnapshotsTask.Reference().Value,
					"", createSnapshotsTaskInfo.ActivationId, taskInvocationStatusPartiallyFailed, errMsg, "")
				return nil, terminalCreateSnapshotError(ctx, errMsg)
			}
			volumeOperationDetails = createRequestDetails(instanceName, volumeID, "", 0, nil,
				volumeOperationDetails.OperationDetails.TaskInvocationTimestamp, createSnapshotsTask.Reference().Value,
				"", createSnapshotsTaskInfo.ActivationId, taskInvocationStatusError, errMsg, "")
		} else {
			// Remove the task details from map when the current task fails
			func() {
				// put the snapshotTaskMap update operation with locking into an anonymous func
				// to ensure the deferred unlock is called right after the update.
				snapshotTaskMapLock.Lock()
				defer snapshotTaskMapLock.Unlock()
				if _, ok := snapshotTaskMap[instanceName]; ok {
					log.Debugf("Deleted task for %s from snapshotTaskMap because the task has failed",
						instanceName)
					delete(snapshotTaskMap, instanceName)
				}
			}()
		}

		return nil, terminalCreateSnapshotError(ctx, errMsg)
	}

	snapshotCreateResult := interface{}(createSnapshotsTaskResult).(*cnstypes.CnsSnapshotCreateResult)
	cnsSnapshotInfo := &CnsSnapshotInfo{
		SnapshotID:                          snapshotCreateResult.Snapshot.SnapshotId.Id,
		SourceVolumeID:                      snapshotCreateResult.Snapshot.VolumeId.Id,
		SnapshotDescription:                 snapshotCreateResult.Snapshot.Description,
		SnapshotLatestOperationCompleteTime: *createSnapshotsTaskInfo.CompleteTime,
		ChangedBlockTrackingId:              snapshotCreateResult.Snapshot.ChangedBlockTrackingId,
	}
	if isStorageQuotaM2FSSEnabled && m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
		aggregatedSnapshotCapacityInMb := snapshotCreateResult.AggregatedSnapshotCapacityInMb
		if !invokedNewCreateSnapshotTask {
			// A resumed task may have completed before this call; measure the size now.
			aggregatedSnapshotCapacityInMb, err = queryAggregatedSnapshotCapacityInMb(ctx, m, vc, volumeID)
			if err != nil {
				return nil, err
			}
		}
		log.Infof("For volumeID %q new AggregatedSnapshotSize is %d and SnapshotLatestOperationCompleteTime is %q",
			volumeID, aggregatedSnapshotCapacityInMb, *createSnapshotsTaskInfo.CompleteTime)
		cnsSnapshotInfo.AggregatedSnapshotCapacityInMb = aggregatedSnapshotCapacityInMb
		aggregatedSnapshotCapacity := resource.NewQuantity(aggregatedSnapshotCapacityInMb*MbInBytes,
			resource.BinarySI)
		quotaInfo.AggregatedSnapshotSize = aggregatedSnapshotCapacity
		quotaInfo.SnapshotLatestOperationCompleteTime.Time = *createSnapshotsTaskInfo.CompleteTime
		log.Infof("Update quotainfo on successful snapshot %q creation for volume %q: %+v",
			cnsSnapshotInfo.SnapshotID, volumeID, *quotaInfo)
	}
	if m.idempotencyHandlingEnabled {
		// create the volumeOperationDetails object for persistence
		volumeOperationDetails = createRequestDetails(
			instanceName, cnsSnapshotInfo.SourceVolumeID, cnsSnapshotInfo.SnapshotID, 0, quotaInfo,
			volumeOperationDetails.OperationDetails.TaskInvocationTimestamp, createSnapshotsTask.Reference().Value,
			"", createSnapshotsTaskInfo.ActivationId, taskInvocationStatusSuccess, "", cnsSnapshotInfo.ChangedBlockTrackingId)
	}

	log.Infof("CreateSnapshot: Snapshot created successfully. VolumeID: %q, SnapshotID: %q, changedBlockTrackingId: %q, "+
		"SnapshotCreateTime: %q, opId: %q", cnsSnapshotInfo.SourceVolumeID, cnsSnapshotInfo.SnapshotID,
		cnsSnapshotInfo.ChangedBlockTrackingId,
		cnsSnapshotInfo.SnapshotLatestOperationCompleteTime, createSnapshotsTaskInfo.ActivationId)

	return cnsSnapshotInfo, nil
}

// createSnapshotWithTransaction is a helper function used to create a snapshot with CSI transaction support.
// It is invoked when the feature flag "csi-transaction-support" is enabled.
// This function ensures that no orphaned snapshots are left behind on the vSphere backend
// in case of failures during the snapshot creation process
func (m *defaultManager) createSnapshotWithTransaction(ctx context.Context, vc *cnsvsphere.VirtualCenter,
	cnsClient *cns.Client,
	volumeID string, snapshotName string, extraParams interface{}) (*CnsSnapshotInfo, string, error) {
	log := logger.GetLogger(ctx)
	var (
		// Reference to the CreateSnapshot task on CNS.
		createSnapshotsTask *object.Task
		// Name of the CnsVolumeOperationRequest instance.
		instanceName = snapshotName + "-" + operationNameID(volumeID)
		// Local instance of CreateSnapshot details that needs to be persisted.
		volumeOperationDetails *cnsvolumeoperationrequest.VolumeOperationRequestDetails
		// error
		err                        error
		quotaInfo                  *cnsvolumeoperationrequest.QuotaDetails
		isStorageQuotaM2FSSEnabled bool
	)
	// By default, external-snapshotter sets the snapshot name prefix to "snapshot-".
	// This logic will break if the prefix configuration is changed.
	// In Supervisor deployments, we assume this configuration remains unchanged by admin/DevOps.
	// In Vanilla deployments, we publish the deployment manifest with the default configuration to ensure consistency.
	if !strings.HasPrefix(snapshotName, "snapshot-") {
		return nil, csifault.CSIInternalFault,
			logger.LogNewErrorf(log, "invalid snapshotName %q: must start with 'snapshot-'", snapshotName)
	}
	snapshotID := strings.TrimPrefix(snapshotName, "snapshot-")
	if extraParams != nil {
		createSnapParams, ok := extraParams.(*CreateSnapshotExtraParams)
		if !ok {
			return nil, csifault.CSIInternalFault,
				logger.LogNewErrorf(log, "unrecognised type for CreateSnapshot params: %+v", extraParams)
		}
		log.Debugf("Received CreateSnapshot extraParams: %+v", *createSnapParams)

		isStorageQuotaM2FSSEnabled = createSnapParams.IsStorageQuotaM2FSSEnabled
		if isStorageQuotaM2FSSEnabled && m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
			quotaInfo = &cnsvolumeoperationrequest.QuotaDetails{
				Reserved:                  createSnapParams.Capacity,
				StoragePolicyId:           createSnapParams.StoragePolicyID,
				StorageClassName:          createSnapParams.StorageClassName,
				VolumeAttributesClassName: createSnapParams.VolumeAttributesClassName,
				Namespace:                 createSnapParams.Namespace,
			}
			log.Infof("QuotaInfo during CreateSnapshot call: %+v", *quotaInfo)
		}
	}
	if m.operationStore == nil {
		return nil, csifault.CSIInternalFault, logger.LogNewError(log, "operation store cannot be nil")
	}
	volumeOperationDetails, err = m.operationStore.GetRequestDetails(ctx, instanceName)
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, csifault.CSIInternalFault, err
	}
	defer func() {
		// Persist the operation details before returning if the improved idempotency is enabled. Only success or error
		// needs to be stored as InProgress details are stored when the task is created on CNS.
		if volumeOperationDetails != nil && volumeOperationDetails.OperationDetails != nil &&
			volumeOperationDetails.OperationDetails.TaskStatus != taskInvocationStatusInProgress {
			taskStatus := volumeOperationDetails.OperationDetails.TaskStatus
			if isStorageQuotaM2FSSEnabled && m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
				if (taskStatus == taskInvocationStatusSuccess || taskStatus == taskInvocationStatusError) &&
					volumeOperationDetails.QuotaDetails != nil {
					volumeOperationDetails.QuotaDetails.Reserved = resource.NewQuantity(0,
						resource.BinarySI)
					log.Infof("Setting the reserved field for VolumeOperationDetails instance %s to 0",
						volumeOperationDetails.Name)
				}
			}
			if err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails); err != nil {
				log.Warnf("failed to store CreateSnapshot details with error: %v", err)
			}
		}
	}()
	volumeOperationDetails = createRequestDetails(instanceName, volumeID, "", 0, quotaInfo,
		metav1.Now(),
		"", "", "", taskInvocationStatusInProgress, "", "")
	if err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails); err != nil {
		// Don't return if CreateSnapshot details can't be stored.
		log.Warnf("failed to store CreateSnapshot details with error: %v", err)
	}
	createSnapshotsTask, err = invokeCNSCreateSnapshot(ctx, vc, cnsClient, volumeID, instanceName, snapshotID)
	if err != nil {
		volumeOperationDetails = createRequestDetails(instanceName, volumeID, "", 0, quotaInfo,
			volumeOperationDetails.OperationDetails.TaskInvocationTimestamp, "", "", "",
			taskInvocationStatusError, err.Error(), "")
		faultType := ExtractFaultTypeFromErr(ctx, err)
		return nil, faultType, logger.LogNewErrorf(log, "failed to create snapshot with error: %v", err)
	}
	// Persist the volume operation details.
	volumeOperationDetails = createRequestDetails(instanceName, volumeID, "", 0, quotaInfo,
		volumeOperationDetails.OperationDetails.TaskInvocationTimestamp,
		createSnapshotsTask.Reference().Value, "", "", taskInvocationStatusInProgress, "", "")
	if err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails); err != nil {
		// Don't return if CreateSnapshot details can't be stored.
		log.Warnf("failed to store CreateSnapshot details with error: %v", err)
	}

	var createSnapshotsTaskInfo *vim25types.TaskInfo
	var faultType string
	createSnapshotsTaskInfo, err = m.waitOnTask(ctx, createSnapshotsTask.Reference())
	if err != nil {
		if createSnapshotsTaskInfo != nil && IsNotSupportedFault(ctx, createSnapshotsTaskInfo.Error) {
			faultType = "vim25:NotSupported"
			err = fmt.Errorf("failed to create snapshot with fault: %q", faultType)
		} else {
			faultType = ExtractFaultTypeFromErr(ctx, err)
		}
		volumeOperationDetails = createRequestDetails(instanceName, volumeID, "", 0, quotaInfo,
			volumeOperationDetails.OperationDetails.TaskInvocationTimestamp, "", "", "",
			taskInvocationStatusError, err.Error(), "")
		return nil, faultType, wrapCreateSnapshotError(ctx, err, "Failed to get taskInfo for CreateSnapshots "+
			"task from vCenter %q", vc.Config.Host)
	}
	log.Infof("CreateSnapshots: VolumeID: %q, opId: %q", volumeID, createSnapshotsTaskInfo.ActivationId)
	createSnapshotsTaskResult, err := cns.GetTaskResult(ctx, createSnapshotsTaskInfo)
	if err != nil || createSnapshotsTaskResult == nil {
		return nil, "", logger.LogNewErrorf(log, "unable to find the task result for CreateSnapshots task: %q "+
			"from vCenter %q with err: %v", createSnapshotsTaskInfo.Task.Value, vc.Config.Host, err)
	}
	snapshotCreateResult, ok := createSnapshotsTaskResult.(*cnstypes.CnsSnapshotCreateResult)
	if !ok || snapshotCreateResult == nil {
		return nil, "", logger.LogNewErrorf(log,
			"invalid task result: got %T with value %+v", createSnapshotsTaskResult, createSnapshotsTaskResult)
	}
	if snapshotCreateResult.Fault != nil {
		// Check for CnsNotRegisteredFault and attempt to re-register the volume
		// Only handle this for WORKLOAD cluster flavor
		if m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload &&
			IsCnsNotRegisteredFault(ctx, snapshotCreateResult.Fault) {
			log.Infof("observed CnsNotRegisteredFault while creating snapshot %q on volume: %q. "+
				"Attempting to re-register volume", instanceName, volumeID)
			if err := m.reRegisterVolume(ctx, vc, volumeID); err != nil {
				log.Errorf("failed to re-register volume %q: %v", volumeID, err)
			}
			// Continue to return the fault so the operation can be retried
			return nil, csifault.CSIInternalFault, terminalCreateSnapshotError(ctx, fmt.Sprintf(
				"failed to create snapshot %q on volume %q with fault: CnsNotRegisteredFault",
				instanceName, volumeID))
		}
		log.Errorf("CreateSnapshot fault details for snapshot %q on volume %q: %s",
			instanceName, volumeID, spew.Sdump(snapshotCreateResult.Fault))
		return nil, "", terminalCreateSnapshotError(ctx, fmt.Sprintf(
			"failed to create snapshot %q on volume %q: %s (opID %q)",
			instanceName, volumeID, describeFault(snapshotCreateResult.Fault),
			createSnapshotsTaskInfo.ActivationId))
	}
	cnsSnapshotInfo := &CnsSnapshotInfo{
		SnapshotID:                          snapshotCreateResult.Snapshot.SnapshotId.Id,
		SourceVolumeID:                      snapshotCreateResult.Snapshot.VolumeId.Id,
		SnapshotDescription:                 snapshotCreateResult.Snapshot.Description,
		SnapshotLatestOperationCompleteTime: *createSnapshotsTaskInfo.CompleteTime,
		ChangedBlockTrackingId:              snapshotCreateResult.Snapshot.ChangedBlockTrackingId,
	}
	if isStorageQuotaM2FSSEnabled && m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
		log.Infof("For volumeID %q new AggregatedSnapshotSize is %d and SnapshotLatestOperationCompleteTime is %q",
			volumeID, snapshotCreateResult.AggregatedSnapshotCapacityInMb, *createSnapshotsTaskInfo.CompleteTime)
		cnsSnapshotInfo.AggregatedSnapshotCapacityInMb = snapshotCreateResult.AggregatedSnapshotCapacityInMb
		aggregatedSnapshotCapacity := resource.NewQuantity(snapshotCreateResult.AggregatedSnapshotCapacityInMb*MbInBytes,
			resource.BinarySI)
		quotaInfo.AggregatedSnapshotSize = aggregatedSnapshotCapacity
		quotaInfo.SnapshotLatestOperationCompleteTime.Time = *createSnapshotsTaskInfo.CompleteTime
		log.Infof("Update quotainfo on successful snapshot %q creation for volume %q: %+v",
			cnsSnapshotInfo.SnapshotID, volumeID, *quotaInfo)
	}
	// create the volumeOperationDetails object for persistence
	volumeOperationDetails = createRequestDetails(
		instanceName, cnsSnapshotInfo.SourceVolumeID, cnsSnapshotInfo.SnapshotID, 0, quotaInfo,
		volumeOperationDetails.OperationDetails.TaskInvocationTimestamp, createSnapshotsTask.Reference().Value,
		"", createSnapshotsTaskInfo.ActivationId, taskInvocationStatusSuccess, "", cnsSnapshotInfo.ChangedBlockTrackingId)

	log.Infof("CreateSnapshot: Snapshot created successfully. VolumeID: %q, SnapshotID: %q, "+
		"changedBlockTrackingId: %q, SnapshotCreateTime: %q, opId: %q",
		cnsSnapshotInfo.SourceVolumeID, cnsSnapshotInfo.SnapshotID,
		cnsSnapshotInfo.ChangedBlockTrackingId, cnsSnapshotInfo.SnapshotLatestOperationCompleteTime,
		createSnapshotsTaskInfo.ActivationId)

	return cnsSnapshotInfo, "", nil
}

// The snapshotName parameter denotes the snapshot description required by CNS CreateSnapshot API.
// This parameter is expected to be filled with the CSI CreateSnapshotRequest Name,
// which is generated by the CSI snapshotter sidecar.
func (m *defaultManager) CreateSnapshot(
	ctx context.Context, volumeID string, snapshotName string, extraParams interface{}) (*CnsSnapshotInfo, error) {
	vc := m.vc()
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	internalCreateSnapshot := func() (*CnsSnapshotInfo, error) {
		log := logger.GetLogger(ctx)
		err := validateManager(ctx, vc)
		if err != nil {
			return nil, err
		}
		// Set up the VC connection
		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			return nil, logger.LogNewErrorf(log, "ConnectCns failed with err: %+v", err)
		}
		var createSnapParams *CreateSnapshotExtraParams
		if extraParams != nil {
			var typeAssertOk bool
			createSnapParams, typeAssertOk = extraParams.(*CreateSnapshotExtraParams)
			if !typeAssertOk {
				return nil, logger.LogNewErrorf(log, "unrecognised type for CreateSnapshot params: %+v", extraParams)
			}
		}
		if createSnapParams != nil && createSnapParams.IsCSITransactionSupportEnabled {
			cnssnapshotInfo, fault, err := m.createSnapshotWithTransaction(ctx, vc, cnsClient, volumeID,
				snapshotName, extraParams)
			if err != nil {
				if IsNotSupportedFaultType(ctx, fault) {
					log.Infof("Creating Snapshot with Transaction is not supported. " +
						"Re-creating Snapshot without setting Snapshot ID in the spec")
					return m.createSnapshotWithImprovedIdempotencyCheck(ctx, vc, cnsClient, volumeID, snapshotName, extraParams)
				} else {
					return nil, wrapCreateSnapshotError(ctx, err, "failed to create snapshot")
				}
			}
			return cnssnapshotInfo, nil

		} else {
			return m.createSnapshotWithImprovedIdempotencyCheck(ctx, vc, cnsClient, volumeID, snapshotName, extraParams)
		}
	}

	start := time.Now()
	cnsSnapshotInfo, err := internalCreateSnapshot()
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsCreateSnapshotOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsCreateSnapshotOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}
	return cnsSnapshotInfo, err
}

// Helper function for create snapshot with different behaviors in the idempotency handling
// depends on whether the improved idempotency FSS is enabled.
func (m *defaultManager) deleteSnapshotWithImprovedIdempotencyCheck(
	ctx context.Context, vc *cnsvsphere.VirtualCenter,
	cnsClient *cns.Client, volumeID string, snapshotID string,
	extraParams interface{}) (*CnsSnapshotInfo, error) {
	log := logger.GetLogger(ctx)
	var (
		// Reference to the DeleteVolume task on CNS.
		deleteSnapshotTask *object.Task
		// invokedNewDeleteSnapshotTask is true when this call started a new DeleteSnapshot task on CNS, and
		// false when it resumed a pending task started by an earlier attempt, whose result may be stale.
		invokedNewDeleteSnapshotTask bool
		// Name of the CnsVolumeOperationRequest instance.
		instanceName = "deletesnapshot-" + operationNameID(volumeID) + "-" + operationNameID(snapshotID)
		// quotaInfo consists of values required to populate QuotaDetails in CnsVolumeOperationRequest CR.
		quotaInfo *cnsvolumeoperationrequest.QuotaDetails
		// Local instance of DeleteSnapshot details that needs to be persisted.
		volumeOperationDetails *cnsvolumeoperationrequest.VolumeOperationRequestDetails
		// error
		err error
		// StorageQuotaM2
		isStorageQuotaM2FSSEnabled bool
		// cnsSnapshotInfo
		cnsSnapshotInfo *CnsSnapshotInfo
	)

	if extraParams != nil {
		deleteSnapParams, ok := extraParams.(*DeletesnapshotExtraParams)
		if !ok {
			return nil, logger.LogNewErrorf(log, "unrecognised type for Deletesnapshot params: %+v", extraParams)
		}
		log.Infof("Received Deletesnapshot extraParams: %+v", *deleteSnapParams)
		isStorageQuotaM2FSSEnabled = deleteSnapParams.IsStorageQuotaM2FSSEnabled
		if isStorageQuotaM2FSSEnabled && m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
			quotaInfo = &cnsvolumeoperationrequest.QuotaDetails{
				Reserved:                  deleteSnapParams.Capacity,
				StoragePolicyId:           deleteSnapParams.StoragePolicyID,
				StorageClassName:          deleteSnapParams.StorageClassName,
				VolumeAttributesClassName: deleteSnapParams.VolumeAttributesClassName,
				Namespace:                 deleteSnapParams.Namespace,
			}
			log.Infof("QuotaInfo during DeleteSnapshot call: %+v", *quotaInfo)
		}
	}
	// Get the taskInfo
	var deleteSnapshotsTaskInfo *vim25types.TaskInfo
	if m.idempotencyHandlingEnabled {
		if m.operationStore == nil {
			return nil, logger.LogNewError(log, "operation store cannot be nil")
		}

		volumeOperationDetails, err = m.operationStore.GetRequestDetails(ctx, instanceName)
		switch {
		case err == nil:
			if volumeOperationDetails.OperationDetails != nil {
				// Validate if previous attempt was successful.
				if volumeOperationDetails.OperationDetails.TaskStatus == taskInvocationStatusSuccess {
					log.Infof("Snapshot id %q on Volume %q is already deleted on CNS with opId: %q.",
						snapshotID, volumeID, volumeOperationDetails.OperationDetails.OpID)
					cnsSnapshotInfo = &CnsSnapshotInfo{
						SnapshotID:     volumeOperationDetails.SnapshotID,
						SourceVolumeID: volumeOperationDetails.VolumeID,
					}
					if isStorageQuotaM2FSSEnabled && m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
						// The persisted size was measured by an earlier attempt; measure it again.
						aggregatedSnapshotCapacityInMb, err := queryAggregatedSnapshotCapacityInMb(ctx, m, vc, volumeID)
						if err != nil {
							return nil, err
						}
						cnsSnapshotInfo.AggregatedSnapshotCapacityInMb = aggregatedSnapshotCapacityInMb
						if volumeOperationDetails.QuotaDetails != nil {
							if !volumeOperationDetails.QuotaDetails.SnapshotLatestOperationCompleteTime.IsZero() {
								cnsSnapshotInfo.SnapshotLatestOperationCompleteTime =
									volumeOperationDetails.QuotaDetails.SnapshotLatestOperationCompleteTime.Time
							}
						}
					}
					return cnsSnapshotInfo, nil
				}
				// Validate if previous operation is pending.
				if IsTaskPending(volumeOperationDetails) {
					taskMoRef := vim25types.ManagedObjectReference{
						Type:  "Task",
						Value: volumeOperationDetails.OperationDetails.TaskID,
					}
					resumed, taskErr := newTaskOnCurrentClient(vc, taskMoRef)
					if taskErr != nil {
						log.Error(taskErr)
						return nil, taskErr
					}
					deleteSnapshotTask = resumed
				}
			}
		case apierrors.IsNotFound(err):
			volumeOperationDetails = createRequestDetails(instanceName, "", "", 0, nil, metav1.Now(),
				"", "", "", taskInvocationStatusInProgress, "", "")
		default:
			return nil, err
		}
	}

	defer func() {
		// Persist the operation details before returning. Only success or error
		// needs to be stored as InProgress details are stored when the task is
		// created on CNS.
		if m.idempotencyHandlingEnabled &&
			volumeOperationDetails != nil && volumeOperationDetails.OperationDetails != nil &&
			volumeOperationDetails.OperationDetails.TaskStatus != taskInvocationStatusInProgress {
			if err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails); err != nil {
				log.Warnf("failed to store DeleteSnapshot operation details with error: %v", err)
			}
		}
	}()

	if deleteSnapshotTask == nil {

		deleteSnapshotTask, err = invokeCNSDeleteSnapshot(ctx, vc, cnsClient, volumeID, snapshotID)
		if err != nil {
			if cnsvsphere.IsNotFoundError(err) {
				log.Infof("SnapshotID: %q on volume with volumeID: %q, not found, thus returning success",
					snapshotID, volumeID)
				if isStorageQuotaM2FSSEnabled && m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
					//  return updated cnssnapshotinfo
					aggregatedSnapshotCapacityInMb, err := queryAggregatedSnapshotCapacityInMb(ctx, m, vc, volumeID)
					if err != nil {
						return nil, logger.LogNewErrorf(log,
							"Failed to get aggregated snapshot size for volume %q with error %v", volumeID, err)
					}
					currentTime := time.Now()
					log.Infof("unable to get operation completion time for snapshot %d "+
						"will use current time %v instead", snapshotID, currentTime)
					cnsSnapshotInfo = &CnsSnapshotInfo{
						SnapshotID:                          snapshotID,
						SourceVolumeID:                      volumeID,
						AggregatedSnapshotCapacityInMb:      aggregatedSnapshotCapacityInMb,
						SnapshotLatestOperationCompleteTime: currentTime,
					}
					aggregatedSnapshotCapacity := resource.NewQuantity(aggregatedSnapshotCapacityInMb*MbInBytes, resource.BinarySI)
					quotaInfo.AggregatedSnapshotSize = aggregatedSnapshotCapacity
					quotaInfo.SnapshotLatestOperationCompleteTime.Time = currentTime
				}

				if m.idempotencyHandlingEnabled {
					volumeOperationDetails = createRequestDetails(instanceName, "", "", 0, quotaInfo,
						metav1.Now(), "", "", "", taskInvocationStatusSuccess, "", "")
					if err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails); err != nil {
						log.Warnf("failed to store DeleteSnapshot operation details with error: %v", err)
					}
				}
				return cnsSnapshotInfo, nil
			}

			if m.idempotencyHandlingEnabled {
				volumeOperationDetails = createRequestDetails(instanceName, "", "", 0,
					nil, metav1.Now(), "", "", "", taskInvocationStatusError,
					err.Error(), "")
				if err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails); err != nil {
					log.Warnf("failed to store DeleteSnapshot operation details with error: %v", err)
				}
			}
			return nil, logger.LogNewErrorf(log, "CNS DeleteSnapshot failed from the vCenter %q with err: %v",
				vc.Config.Host, err)
		}
		invokedNewDeleteSnapshotTask = true
		if m.idempotencyHandlingEnabled {
			volumeOperationDetails = createRequestDetails(instanceName, "", "", 0, nil,
				metav1.Now(), deleteSnapshotTask.Reference().Value, "", "", taskInvocationStatusInProgress, "", "")
			if err := m.operationStore.StoreRequestDetails(ctx, volumeOperationDetails); err != nil {
				log.Warnf("failed to store DeleteSnapshot operation details with error: %v", err)
			}
		}
	}

	deleteSnapshotsTaskInfo, err = m.waitOnTask(ctx, deleteSnapshotTask.Reference())
	if err != nil {
		if cnsvsphere.IsManagedObjectNotFound(err, deleteSnapshotTask.Reference()) {
			log.Infof("Snapshot %q on volume %q might have already been deleted "+
				"with the error %v. Calling CNS QuerySnapshots API to confirm it", snapshotID, volumeID, err)
			if validateSnapshotDeleted(ctx, m, vc, volumeID, snapshotID) {
				if isStorageQuotaM2FSSEnabled && m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
					log.Infof("get aggregated Snapshot Capacity for volume with volumeID %q", volumeID)
					aggregatedSnapshotCapacityInMb, err := queryAggregatedSnapshotCapacityInMb(ctx, m, vc, volumeID)
					if err != nil {
						return nil, logger.LogNewErrorf(log, "Failed to get aggregated snapshot size for volume %q with"+
							" error %v", volumeID, err)
					}
					currentTime := time.Now()
					log.Infof("unable to get operation completion time for snapshot %d "+
						"will use current time %v instead", snapshotID, currentTime)
					cnsSnapshotInfo = &CnsSnapshotInfo{
						SnapshotID:                          snapshotID,
						SourceVolumeID:                      volumeID,
						AggregatedSnapshotCapacityInMb:      aggregatedSnapshotCapacityInMb,
						SnapshotLatestOperationCompleteTime: currentTime,
					}
					log.Infof("Fetched aggregated Snapshot Capacity is %d for volume with volumeID %q",
						aggregatedSnapshotCapacityInMb, volumeID)
					aggregatedSnapshotCapacity := resource.NewQuantity(aggregatedSnapshotCapacityInMb*MbInBytes, resource.BinarySI)
					quotaInfo.AggregatedSnapshotSize = aggregatedSnapshotCapacity
					quotaInfo.SnapshotLatestOperationCompleteTime.Time = currentTime
					log.Infof("Snapshot %q for volume %q confirmed to be deleted, update quotainfo: %+v",
						snapshotID, volumeID, *quotaInfo)
				}
				if m.idempotencyHandlingEnabled {
					// Create the volumeOperationDetails object for persistence
					volumeOperationDetails = createRequestDetails(instanceName, "", "", 0, quotaInfo,
						volumeOperationDetails.OperationDetails.TaskInvocationTimestamp,
						deleteSnapshotTask.Reference().Value, "", volumeOperationDetails.OperationDetails.OpID,
						taskInvocationStatusSuccess, "", "")
				}
				log.Infof("DeleteSnapshot: Snapshot %q on volume %q is confirmed to be deleted successfully",
					snapshotID, volumeID)
				return cnsSnapshotInfo, nil
			}
		}

		volumeOperationDetails = createRequestDetails(instanceName, "", "", 0, nil,
			volumeOperationDetails.OperationDetails.TaskInvocationTimestamp, deleteSnapshotTask.Reference().Value, "",
			volumeOperationDetails.OperationDetails.TaskID, taskInvocationStatusError, err.Error(), "")

		return nil, logger.LogNewErrorf(log, "Failed to get taskInfo for DeleteSnapshots task from vCenter %q with err: %v",
			vc.Config.Host, err)
	}

	log.Infof("DeleteSnapshot: VolumeID: %q, SnapshotID: %q, opId: %q", volumeID, snapshotID,
		deleteSnapshotsTaskInfo.ActivationId)

	// Get the taskResult
	deleteSnapshotsTaskResult, err := getTaskResultFromTaskInfo(ctx, deleteSnapshotsTaskInfo)
	if err != nil {
		return nil, logger.LogNewErrorf(log, "failed to get the task result for DeleteSnapshots task "+
			"from vCenter %q. taskID: %q, opId: %q createResults: %+v", vc.Config.Host,
			deleteSnapshotsTaskInfo.Task.Value, deleteSnapshotsTaskInfo.ActivationId, deleteSnapshotsTaskResult)
	}
	if deleteSnapshotsTaskResult == nil {
		return nil, logger.LogNewErrorf(log, "task result is empty for DeleteSnapshot task: %q, opID: %q",
			deleteSnapshotsTaskInfo.Task.Value, deleteSnapshotsTaskInfo.ActivationId)
	}

	// Handle snapshot operation result
	deleteSnapshotsOperationRes := deleteSnapshotsTaskResult.GetCnsVolumeOperationResult()
	if deleteSnapshotsOperationRes.Fault != nil {
		// Check for CnsNotRegisteredFault and attempt to re-register the volume
		// Only handle this for WORKLOAD cluster flavor
		if m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload &&
			IsCnsNotRegisteredFault(ctx, deleteSnapshotsOperationRes.Fault) {
			log.Infof("observed CnsNotRegisteredFault while deleting snapshot %q on volume: %q. "+
				"Attempting to re-register volume", snapshotID, volumeID)
			if err := m.reRegisterVolume(ctx, vc, volumeID); err != nil {
				log.Errorf("failed to re-register volume %q: %v", volumeID, err)
			}
			// Continue to return the fault so the operation can be retried
			errMsg := fmt.Sprintf("failed to delete snapshot %q on volume %q. fault: CnsNotRegisteredFault, opId: %q",
				snapshotID, volumeID, deleteSnapshotsTaskInfo.ActivationId)
			if m.idempotencyHandlingEnabled {
				volumeOperationDetails = createRequestDetails(instanceName, "", "", 0, nil,
					volumeOperationDetails.OperationDetails.TaskInvocationTimestamp, deleteSnapshotTask.Reference().Value,
					"", deleteSnapshotsTaskInfo.ActivationId, taskInvocationStatusError, errMsg, "")
			}
			return nil, logger.LogNewError(log, errMsg)
		}

		err = soap.WrapVimFault(deleteSnapshotsOperationRes.Fault.Fault)

		isInvalidArgumentError := cnsvsphere.IsInvalidArgumentError(err)
		var invalidProperty string
		if isInvalidArgumentError {
			invalidProperty = deleteSnapshotsOperationRes.Fault.Fault.(*vim25types.InvalidArgument).InvalidProperty
		}

		// Ignore errors, NotFound and InvalidArgument, in DeleteSnapshot
		if cnsvsphere.IsVimFaultNotFoundError(err) {
			log.Infof("Snapshot %q on volume %q might have already been deleted "+
				"with the error %v. Ignore the error for DeleteSnapshot", snapshotID, volumeID,
				spew.Sdump(deleteSnapshotsOperationRes.Fault))
		} else if isInvalidArgumentError && invalidProperty == "" {
			log.Infof("Snapshot %q on volume %q might have already been deleted "+
				"with the error %v. Ignore the error for DeleteSnapshot", snapshotID, volumeID,
				spew.Sdump(deleteSnapshotsOperationRes.Fault))
		} else {
			log.Errorf("DeleteSnapshot fault details for snapshot %q on volume %q: %s",
				snapshotID, volumeID, spew.Sdump(deleteSnapshotsOperationRes.Fault))
			errMsg := fmt.Sprintf("failed to delete snapshot %q on volume %q: %s (opID %q)",
				snapshotID, volumeID, describeFault(deleteSnapshotsOperationRes.Fault),
				deleteSnapshotsTaskInfo.ActivationId)

			if m.idempotencyHandlingEnabled {
				volumeOperationDetails = createRequestDetails(instanceName, "", "", 0, nil,
					volumeOperationDetails.OperationDetails.TaskInvocationTimestamp, deleteSnapshotTask.Reference().Value,
					"", deleteSnapshotsTaskInfo.ActivationId, taskInvocationStatusError, errMsg, "")
			}

			return nil, logger.LogNewError(log, errMsg)
		}
	}
	if isStorageQuotaM2FSSEnabled && m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
		snapshotDeleteResult := interface{}(deleteSnapshotsTaskResult).(*cnstypes.CnsSnapshotDeleteResult)
		aggregatedSnapshotCapacityInMb := snapshotDeleteResult.AggregatedSnapshotCapacityInMb
		if !invokedNewDeleteSnapshotTask {
			// A resumed task may have completed before this call; measure the size now.
			aggregatedSnapshotCapacityInMb, err = queryAggregatedSnapshotCapacityInMb(ctx, m, vc, volumeID)
			if err != nil {
				return nil, err
			}
		}
		cnsSnapshotInfo = &CnsSnapshotInfo{
			SnapshotID:                          snapshotDeleteResult.SnapshotId.Id,
			SourceVolumeID:                      snapshotDeleteResult.VolumeId.Id,
			SnapshotLatestOperationCompleteTime: *deleteSnapshotsTaskInfo.CompleteTime,
			AggregatedSnapshotCapacityInMb:      aggregatedSnapshotCapacityInMb,
		}
		aggregatedSnapshotCapacity := resource.NewQuantity(aggregatedSnapshotCapacityInMb*MbInBytes,
			resource.BinarySI)
		quotaInfo.AggregatedSnapshotSize = aggregatedSnapshotCapacity
		quotaInfo.SnapshotLatestOperationCompleteTime.Time = *deleteSnapshotsTaskInfo.CompleteTime
		log.Infof("Snapshot %q for volume %q is deleted successfully, update quotainfo: %+v",
			snapshotID, volumeID, *quotaInfo)
	}
	if m.idempotencyHandlingEnabled {
		// create the volumeOperationDetails object for persistence
		volumeOperationDetails = createRequestDetails(instanceName, "", "", 0, quotaInfo,
			volumeOperationDetails.OperationDetails.TaskInvocationTimestamp, deleteSnapshotTask.Reference().Value, "",
			deleteSnapshotsTaskInfo.ActivationId, taskInvocationStatusSuccess, "", "")
	}
	log.Infof("DeleteSnapshot: Snapshot %q on volume %q is deleted successfully. opId: %q", snapshotID,
		volumeID, deleteSnapshotsTaskInfo.ActivationId)

	return cnsSnapshotInfo, nil
}

func (m *defaultManager) DeleteSnapshot(ctx context.Context, volumeID string, snapshotID string,
	extraParams interface{}) (*CnsSnapshotInfo, error) {
	vc := m.vc()
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	internalDeleteSnapshot := func() (*CnsSnapshotInfo, error) {
		log := logger.GetLogger(ctx)
		err := validateManager(ctx, vc)
		if err != nil {
			return nil, err
		}
		// Set up the VC connection
		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			log.Errorf("ConnectCns failed with err: %+v", err)
			return nil, err
		}

		return m.deleteSnapshotWithImprovedIdempotencyCheck(ctx, vc, cnsClient, volumeID, snapshotID, extraParams)
	}

	start := time.Now()
	cnsSnapshotInfo, err := internalDeleteSnapshot()
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsDeleteSnapshotOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsDeleteSnapshotOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}
	return cnsSnapshotInfo, err
}

// ProtectVolumeFromVMDeletion helps set keepAfterDeleteVm control flag for given volumeID
func (m *defaultManager) ProtectVolumeFromVMDeletion(ctx context.Context, volumeID string) error {
	vc := m.vc()
	log := logger.GetLogger(ctx)
	err := validateManager(ctx, vc)
	if err != nil {
		log.Errorf("failed to validate volume manager with err: %+v", err)
		return err
	}
	// Read through VimClient, under ClientMutex: Disconnect can clear vc.Client at any time.
	vimClient := vc.VimClient()
	if vimClient == nil {
		return logger.LogNewErrorf(log, "vCenter %q has no active client, cannot determine its version",
			vc.Config.Host)
	}
	about := vimClient.ServiceContent.About
	isvSphere80U3orAbove, err := cnsvsphere.IsvSphereVersion80U3orAbove(ctx, about)
	if err != nil {
		return logger.LogNewErrorf(log,
			"Error while checking the vSphere Version %q Err= %+v",
			about.Version, err)
	}
	if !isvSphere80U3orAbove {
		log.Info("Set keepAfterDeleteVm control flag using Vslm APIs")
		// Set up the VC connection
		err = vc.ConnectVslm(ctx)
		if err != nil {
			log.Errorf("ConnectVslm failed with err: %+v", err)
			return err
		}
		globalObjectManager := vslm.NewGlobalObjectManager(vc.VslmClient)
		err = globalObjectManager.SetControlFlags(ctx, vim25types.ID{Id: volumeID}, []string{
			string(vim25types.VslmVStorageObjectControlFlagKeepAfterDeleteVm)})
		if err != nil {
			log.Errorf("failed to set control flag keepAfterDeleteVm for volumeID %q with err: %v", volumeID, err)
			return err
		}
		log.Infof("Successfully set keepAfterDeleteVm control flag for volumeID: %q", volumeID)
	} else {
		// Re-Register volume again to set the control flag
		// This code flow does not call Vslm API to set the control flag
		querySelection := cnstypes.CnsQuerySelection{
			Names: []string{
				string(cnstypes.QuerySelectionNameTypeVolumeType),
				string(cnstypes.QuerySelectionNameTypeVolumeName),
				"VOLUME_METADATA",
			},
		}
		queryFilter := cnstypes.CnsQueryFilter{
			VolumeIds: []cnstypes.CnsVolumeId{{Id: volumeID}},
		}
		queryResult, err := m.queryVolumeAsync(ctx, vc, queryFilter, &querySelection)
		if err != nil {
			log.Errorf("failed to set control flag keepAfterDeleteVm for "+
				"volumeID %q QueryVolumeAsync failed with err: %v.", volumeID, err)
			return err
		}
		if len(queryResult.Volumes) == 0 {
			return logger.LogNewErrorf(log, "failed to set control flag keepAfterDeleteVm "+
				"for volumeID %q QueryVolumeAsync did not return volume.", volumeID)
		}
		createSpec := &cnstypes.CnsVolumeCreateSpec{
			Name:       queryResult.Volumes[0].Name,
			VolumeType: queryResult.Volumes[0].VolumeType,
			Metadata: cnstypes.CnsVolumeMetadata{
				ContainerCluster:      queryResult.Volumes[0].Metadata.ContainerCluster,
				ContainerClusterArray: queryResult.Volumes[0].Metadata.ContainerClusterArray,
			},
		}
		createSpec.BackingObjectDetails = &cnstypes.CnsBlockBackingDetails{BackingDiskId: volumeID}
		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			return logger.LogNewErrorf(log, "failed to connect to CNS to register volume %q: %v", volumeID, err)
		}
		_, _, err = m.createVolume(ctx, vc, cnsClient, createSpec)
		// Note: m.createVolume handles CnsAlreadyRegisteredFault and does not return error for that case
		// For other failure we will mark this Operation as failed.
		if err != nil {
			log.Errorf("failed to register volume %q with createSpec: %v. error: %+v",
				volumeID, createSpec, err)
			return err
		}
		log.Infof("Successfully re-registered volume to set control flag to " +
			"protect volume from vm deletion")
	}
	return nil
}

// UnprotectVolumeFromVMDeletion clears the keepAfterDeleteVm control flag for
// the given volumeID using the VSLM endpoint. Unlike ClearVolumeControlFlags
// (CNS API, vSphere 9.2+), VSLM is broadly available on older vSphere too.
//
// This is the inverse of ProtectVolumeFromVMDeletion's pre-8.0u3 path. We call
// methods.VslmClearVStorageObjectControlFlags directly (rather than the
// govmomi GlobalObjectManager.ClearControlFlags wrapper) because the wrapper
// does not accept a control-flags slice and would clear ALL flags on the FCD,
// including enableChangedBlockTracking when CBT is on.
func (m *defaultManager) UnprotectVolumeFromVMDeletion(ctx context.Context, volumeID string) error {
	vc := m.vc()
	ctx, cancel := ensureOperationContextHasATimeout(ctx)
	defer cancel()
	log := logger.GetLogger(ctx)
	if err := validateManager(ctx, vc); err != nil {
		log.Errorf("failed to validate volume manager with err: %+v", err)
		return err
	}
	if err := vc.ConnectVslm(ctx); err != nil {
		log.Errorf("ConnectVslm failed with err: %+v", err)
		return err
	}
	globalObjectManager := vslm.NewGlobalObjectManager(vc.VslmClient)
	req := vslmtypes.VslmClearVStorageObjectControlFlags{
		This:         globalObjectManager.Reference(),
		Id:           vim25types.ID{Id: volumeID},
		ControlFlags: []string{string(vim25types.VslmVStorageObjectControlFlagKeepAfterDeleteVm)},
	}
	if _, err := vslmmethods.VslmClearVStorageObjectControlFlags(ctx, vc.VslmClient, &req); err != nil {
		log.Errorf("failed to clear keepAfterDeleteVm for volumeID %q with err: %v", volumeID, err)
		return err
	}
	log.Infof("Successfully cleared keepAfterDeleteVm control flag for volumeID: %q", volumeID)
	return nil
}

// SetVolumeControlFlags sets control flags for the given volume.
func (m *defaultManager) SetVolumeControlFlags(ctx context.Context, volumeID string, controlFlags []string) error {
	vc := m.vc()
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	internalSetVolumeControlFlags := func() error {
		log := logger.GetLogger(ctx)
		err := validateManager(ctx, vc)
		if err != nil {
			log.Errorf("failed to validate volume manager with err: %+v", err)
			return err
		}

		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			log.Errorf("ConnectCns failed with err: %+v", err)
			return err
		}

		log.Infof("Setting control flags %v for volumeID: %q", controlFlags, volumeID)
		err = cnsClient.SetVolumeControlFlags(ctx, []cnstypes.CnsVolumeControlFlagsSpec{{
			VolumeId:     cnstypes.CnsVolumeId{Id: volumeID},
			ControlFlags: controlFlags,
		}})
		if err != nil {
			log.Errorf("failed to set control flags %v for volumeID %q with err: %v", controlFlags, volumeID, err)
			return err
		}
		log.Infof("Successfully set control flags %v for volumeID: %q", controlFlags, volumeID)
		return nil
	}
	start := time.Now()
	err := internalSetVolumeControlFlags()
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsSetVolumeControlFlagsOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsSetVolumeControlFlagsOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}
	return err
}

// ClearVolumeControlFlags clears control flags for the given volume.
func (m *defaultManager) ClearVolumeControlFlags(ctx context.Context, volumeID string, controlFlags []string) error {
	vc := m.vc()
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	internalClearVolumeControlFlags := func() error {
		log := logger.GetLogger(ctx)
		err := validateManager(ctx, vc)
		if err != nil {
			log.Errorf("failed to validate volume manager with err: %+v", err)
			return err
		}

		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			log.Errorf("ConnectCns failed with err: %+v", err)
			return err
		}

		log.Infof("Clearing control flags %v for volumeID: %q", controlFlags, volumeID)
		err = cnsClient.ClearVolumeControlFlags(ctx, []cnstypes.CnsVolumeControlFlagsSpec{{
			VolumeId:     cnstypes.CnsVolumeId{Id: volumeID},
			ControlFlags: controlFlags,
		}})
		if err != nil {
			log.Errorf("failed to clear control flags %v for volumeID %q with err: %v", controlFlags, volumeID, err)
			return err
		}
		log.Infof("Successfully cleared control flags %v for volumeID: %q", controlFlags, volumeID)
		return nil
	}
	start := time.Now()
	err := internalClearVolumeControlFlags()
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsClearVolumeControlFlagsOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsClearVolumeControlFlagsOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}
	return err
}

// GetAllManagerInstances returns all Manager instances
func GetAllManagerInstances(ctx context.Context) map[commontypes.FQDN]*defaultManager {
	newManagerInstanceMap := make(map[commontypes.FQDN]*defaultManager)
	if len(managerInstanceMap) != 0 {
		newManagerInstanceMap = managerInstanceMap
	} else if managerInstance != nil {
		newManagerInstanceMap[managerInstance.vc().Config.Host] = managerInstance
	}
	return newManagerInstanceMap
}

// ReRegisterVolume re-registers a volume to CNS when CnsNotRegisteredFault is encountered.
// This is useful when a volume operation fails with CnsNotRegisteredFault.
func (m *defaultManager) ReRegisterVolume(ctx context.Context, volumeID string) error {
	return m.reRegisterVolume(ctx, m.vc(), volumeID)
}

// reRegisterVolume is ReRegisterVolume on the VirtualCenter the calling operation loaded.
func (m *defaultManager) reRegisterVolume(ctx context.Context, vc *cnsvsphere.VirtualCenter, volumeID string) error {
	log := logger.GetLogger(ctx)
	log.Infof("ReRegisterVolume: Attempting to re-register volume %q to CNS", volumeID)

	// Config.Username is empty when the vCenter is authenticated through the
	// shared session manager, and holds a PEM certificate under cert-based
	// authentication, so it cannot be used directly. Note this path calls
	// m.createVolume rather than the public CreateVolume, so it does not go
	// through setupConnection, which is what corrects VSphereUser on the other
	// create paths -- whatever is recorded here is what CNS keeps.
	username, err := vc.ConfiguredOrActiveUser(ctx)
	if err != nil {
		return logger.LogNewErrorf(log,
			"failed to determine the vCenter user to re-register volume %q with: %v", volumeID, err)
	}

	containerCluster := cnsvsphere.GetContainerCluster(m.clusterId,
		username,
		m.clusterFlavor, m.clusterDistribution)
	containerClusterArray := []cnstypes.CnsContainerCluster{containerCluster}

	volumeName := "pvc-" + volumeID

	createSpec := &cnstypes.CnsVolumeCreateSpec{
		Name:       volumeName,
		VolumeType: string(cnstypes.CnsVolumeTypeBlock),
		Metadata: cnstypes.CnsVolumeMetadata{
			ContainerCluster:      containerCluster,
			ContainerClusterArray: containerClusterArray,
		},
		BackingObjectDetails: &cnstypes.CnsBlockBackingDetails{
			BackingDiskId: volumeID,
		},
	}

	log.Debugf("ReRegisterVolume: Re-registering volume %q with spec: %+v", volumeID, spew.Sdump(createSpec))
	cnsClient, err := vc.ConnectCnsClient(ctx)
	if err != nil {
		return logger.LogNewErrorf(log, "ReRegisterVolume: failed to connect to CNS for volume %q: %v", volumeID, err)
	}
	_, faultType, err := m.createVolume(ctx, vc, cnsClient, createSpec)
	if err != nil {
		// Check if it's CnsVolumeAlreadyExistsFault or CnsAlreadyRegisteredFault
		// which means the volume is already registered (race condition or already fixed)
		if IsCnsVolumeAlreadyExistsFault(ctx, faultType) {
			log.Infof("ReRegisterVolume: Volume %q is already registered (possibly registered by another operation)", volumeID)
			return nil
		}
		return logger.LogNewErrorf(log, "failed to re-register volume %q: %v", volumeID, err)
	}

	log.Infof("ReRegisterVolume: Successfully re-registered volume %q to CNS", volumeID)
	return nil
}

// queryAggregatedSnapshotCapacityInMb is QueryAggregatedSnapshotCapacityInMb for the snapshot
// helpers: it queries the VirtualCenter the operation loaded instead of loading m's again, so a
// reload during the operation cannot send the lookup to another vCenter. Tests replace it.
var queryAggregatedSnapshotCapacityInMb = func(ctx context.Context, m *defaultManager,
	vc *cnsvsphere.VirtualCenter, volumeID string) (int64, error) {
	return aggregatedSnapshotCapacityInMb(ctx, volumeID,
		func(ctx context.Context, queryFilter cnstypes.CnsQueryFilter) (*cnstypes.CnsQueryResult, error) {
			return m.queryVolume(ctx, vc, queryFilter)
		})
}

// QueryAggregatedSnapshotCapacityInMb returns the aggregated snapshot capacity, in MB, that CNS
// currently records for the block volume volumeID. -1 means CNS cannot report it.
func QueryAggregatedSnapshotCapacityInMb(ctx context.Context, m Manager, volumeID string) (int64, error) {
	return aggregatedSnapshotCapacityInMb(ctx, volumeID, m.QueryVolume)
}

// aggregatedSnapshotCapacityInMb queries volumeID with queryVolume and returns its aggregated
// snapshot capacity in MB.
func aggregatedSnapshotCapacityInMb(ctx context.Context, volumeID string,
	queryVolume func(context.Context, cnstypes.CnsQueryFilter) (*cnstypes.CnsQueryResult, error)) (int64, error) {
	log := logger.GetLogger(ctx)
	queryResult, err := queryVolume(ctx, cnstypes.CnsQueryFilter{
		VolumeIds: []cnstypes.CnsVolumeId{{Id: volumeID}},
	})
	if err != nil {
		return 0, logger.LogNewErrorf(log, "failed to query volume %q from CNS. Error: %v", volumeID, err)
	}
	if queryResult == nil || len(queryResult.Volumes) == 0 {
		return 0, logger.LogNewErrorf(log, "CNS query did not return volume %q", volumeID)
	}
	details, ok := queryResult.Volumes[0].BackingObjectDetails.(*cnstypes.CnsBlockBackingDetails)
	if !ok || details == nil {
		return 0, logger.LogNewErrorf(log, "CNS query did not return block backing details for volume %q",
			volumeID)
	}
	log.Infof("received aggregated snapshot capacity %d MB for volume %q", details.AggregatedSnapshotCapacityInMb,
		volumeID)
	return details.AggregatedSnapshotCapacityInMb, nil
}

// compileBatchAttachTaskResult consolidates Batch AttachVolume API's task result.
func compileBatchAttachTaskResult(ctx context.Context, m *defaultManager, vc *cnsvsphere.VirtualCenter,
	result cnstypes.BaseCnsVolumeOperationResult, vm *cnsvsphere.VirtualMachine,
	activationId string) (BatchAttachResult, error) {
	log := logger.GetLogger(ctx)
	volumeOperationResult := result.GetCnsVolumeOperationResult()
	volumeId := volumeOperationResult.VolumeId.Id
	if volumeId == "" {
		return BatchAttachResult{},
			logger.LogNewErrorf(log,
				"volumeID is empty for BatchAttachVolume operation result. OpId: %q", activationId)
	}

	// Add volumeID to the result.
	batchAttachResult := BatchAttachResult{VolumeID: volumeId}

	fault := volumeOperationResult.Fault
	if fault != nil {
		// Check for CnsNotRegisteredFault and attempt to re-register the volume
		if IsCnsNotRegisteredFault(ctx, fault) {
			log.Infof("observed CnsNotRegisteredFault while batch attaching volume: %q to vm: %q. "+
				"Attempting to re-register volume", volumeId, vm.String())
			if err := m.reRegisterVolume(ctx, vc, volumeId); err != nil {
				log.Errorf("failed to re-register volume %q: %v", volumeId, err)
			}
			// Continue to set the fault so the operation can be retried
		}
		// In case of failure, set faultType and error.
		faultType := ExtractFaultTypeFromVolumeResponseResult(ctx, volumeOperationResult)
		batchAttachResult.FaultType = faultType
		log.Errorf("failed to attach cns volume: %q to node vm: %q. fault: %q. opId: %q",
			volumeId, vm.String(), faultType, activationId)
		msg := fmt.Sprintf("failed to attach cns volume: %q Error: %s",
			volumeId, volumeOperationResult.Fault.LocalizedMessage)
		batchAttachResult.Error = errors.New(msg)
		log.Infof("Constructed batch attach result for volume %s with failure", volumeId)
		return batchAttachResult, nil
	}

	attachResult, ok := result.(*cnstypes.CnsVolumeAttachResult)
	if !ok {
		return batchAttachResult, logger.LogNewErrorf(log, "type assertion failed: "+
			"expected *cnstypes.CnsVolumeAttachResult, got %T", result)
	}
	// In case of success, set DiskUUID, and set error as nil.
	diskUUID := attachResult.DiskUUID
	batchAttachResult.DiskUUID = diskUUID
	batchAttachResult.Error = nil

	log.Infof("Constructed batch attach result for volume %s with success", volumeId)
	return batchAttachResult, nil
}

// constructBatchAttachSpecList constructs the CnsVolumeAttachDetachSpec list by
// going through all volumes batchAttachRequest.
func constructBatchAttachSpecList(ctx context.Context, vm *cnsvsphere.VirtualMachine,
	batchAttachRequest []BatchAttachRequest) ([]cnstypes.CnsVolumeAttachDetachSpec, error) {
	log := logger.GetLogger(ctx)
	var cnsAttachSpecList []cnstypes.CnsVolumeAttachDetachSpec
	for _, volume := range batchAttachRequest {
		// Initialise cnsAttachDetachSpec
		cnsAttachDetachSpec := cnstypes.CnsVolumeAttachDetachSpec{
			VolumeId: cnstypes.CnsVolumeId{
				Id: volume.VolumeID,
			},
			Vm:              vm.Reference(),
			Sharing:         volume.SharingMode,
			DiskMode:        volume.DiskMode,
			VolumeEncrypted: volume.VolumeEncrypted,
			BackingTypeName: cnstypes.CnsVolumeBackingType(volume.BackingType),
		}

		// Set controllerKey and unitNumber only if they are provided by the user.
		if volume.ControllerKey != nil {
			cnsAttachDetachSpec.ControllerKey = volume.ControllerKey
		}
		if volume.UnitNumber != nil {
			cnsAttachDetachSpec.UnitNumber = volume.UnitNumber
		}
		cnsAttachSpecList = append(cnsAttachSpecList, cnsAttachDetachSpec)
	}

	log.Infof("Constructed CnsVolumeAttachDetachSpec for VM %s", vm.UUID)
	return cnsAttachSpecList, nil

}

// BatchAttachVolumes calls CNS Attach Volume API with a list of volumes for a single VM.
func (m *defaultManager) BatchAttachVolumes(ctx context.Context,
	vm *cnsvsphere.VirtualMachine,
	batchAttachRequest []BatchAttachRequest) ([]BatchAttachResult, string, error) {
	vc := m.vc()
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	internalBatchAttachVolumes := func() ([]BatchAttachResult, string, error) {
		log := logger.GetLogger(ctx)
		var faultType string
		batchAttachResult := make([]BatchAttachResult, 0)

		log.Infof("Starting batch attach for VM %s", vm.UUID)

		err := validateManager(ctx, vc)
		if err != nil {
			log.Errorf("failed to validate manger. Err: %s", err)
			faultType = ExtractFaultTypeFromErr(ctx, err)
			return batchAttachResult, faultType, err
		}
		// Set up the VC connection.
		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			log.Errorf("ConnectCns failed with err: %s", err)
			faultType = ExtractFaultTypeFromErr(ctx, err)
			return batchAttachResult, faultType, err
		}

		// Construct the CNS AttachSpec list.
		cnsAttachSpecList, err := constructBatchAttachSpecList(ctx, vm, batchAttachRequest)
		if err != nil {
			log.Errorf("constructBatchAttachSpecList failed with err: %v", err)
			faultType = ExtractFaultTypeFromErr(ctx, err)
			return batchAttachResult, faultType, err
		}

		// Call the CNS AttachVolume.
		task, err := cnsClient.AttachVolume(ctx, cnsAttachSpecList)
		if err != nil {
			log.Errorf("CNS AttachVolume failed from vCenter %q with err: %v", vc.Config.Host, err)
			faultType = ExtractFaultTypeFromErr(ctx, err)
			return batchAttachResult, faultType, err
		}

		// Get the taskInfo.
		taskInfo, err := m.waitOnTask(ctx, task.Reference())
		if err != nil || taskInfo == nil {
			log.Errorf("failed to wait for task completion. Err: %s", err)
			if err != nil {
				faultType = ExtractFaultTypeFromErr(ctx, err)
			} else {
				faultType = csifault.CSITaskInfoEmptyFault
			}
			return batchAttachResult, faultType, err
		}

		taskResults, err := cns.GetTaskResultArray(ctx, taskInfo)
		if err != nil {
			faultType = ExtractFaultTypeFromErr(ctx, err)
			log.Errorf("unable to find BatchAttachVolumes result from vCenter %q with taskID %s and attachResults %+v",
				vc.Config.Host, taskInfo.Task.Value, taskResults)
			return batchAttachResult, faultType, err
		}

		if taskResults == nil {
			return batchAttachResult, csifault.CSITaskResultEmptyFault,
				logger.LogNewErrorf(log, "CNS returned no result for the BatchAttachVolumes task: %q, opId: %q",
					taskInfo.Task.Value, taskInfo.ActivationId)
		}

		volumesThatFailedToAttach := make([]string, 0)
		for _, result := range taskResults {
			currentBatchAttachResult, err := compileBatchAttachTaskResult(ctx, m, vc, result, vm, taskInfo.ActivationId)
			if err != nil {
				log.Errorf("failed to compile task results. Err: %s", err)
				return []BatchAttachResult{}, csifault.CSIInternalFault, err
			}
			if currentBatchAttachResult.Error != nil {
				// If this volume could not get attached, add it to volumesThatFailedToAttach list.
				volumesThatFailedToAttach = append(volumesThatFailedToAttach, currentBatchAttachResult.VolumeID)
			}
			// Add result for each volume to batchAttachResult
			batchAttachResult = append(batchAttachResult, currentBatchAttachResult)
		}

		var overallError error
		var errMsg string
		if len(volumesThatFailedToAttach) != 0 {
			quotedIDs := make([]string, 0, len(volumesThatFailedToAttach))
			for _, id := range volumesThatFailedToAttach {
				quotedIDs = append(quotedIDs, fmt.Sprintf("%q", id))
			}
			errMsg = strings.Join(quotedIDs, ",")
			perVolumeErrs := make([]string, 0, len(volumesThatFailedToAttach))
			for _, res := range batchAttachResult {
				if res.Error != nil {
					perVolumeErrs = append(perVolumeErrs, fmt.Sprintf("%q: %v", res.VolumeID, res.Error))
				}
			}
			perVolumeMsg := strings.Join(perVolumeErrs, "; ")
			if perVolumeMsg == "" {
				perVolumeMsg = "no per-volume error was reported"
			}
			overallError = fmt.Errorf("failed to attach volumes %s to the node VM %q (opID %q): %s",
				errMsg, vm.UUID, taskInfo.ActivationId, perVolumeMsg)
			return batchAttachResult, csifault.CSIBatchAttachFault, overallError
		}
		log.Infof("BatchAttach: all volumes attached successfully with opID %s", taskInfo.ActivationId)
		return batchAttachResult, "", nil
	}

	log := logger.GetLogger(ctx)
	start := time.Now()
	batchAttachResult, faultType, err := internalBatchAttachVolumes()
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsBatchAttachVolumeOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
		log.Errorf("CNS BatchAttachVolumes failed with err: %s", err)
		return batchAttachResult, faultType, err
	}

	prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsBatchAttachVolumeOpType,
		prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())

	return batchAttachResult, faultType, err
}

// SyncVolume creates a new volume given its spec.
func (m *defaultManager) SyncVolume(ctx context.Context, syncVolumeSpecs []cnstypes.CnsSyncVolumeSpec) (string, error) {
	vc := m.vc()
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	internalSyncVolumeInfo := func() (string, error) {
		log := logger.GetLogger(ctx)
		err := validateManager(ctx, vc)
		var faultType string
		if err != nil {
			faultType = ExtractFaultTypeFromErr(ctx, err)
			log.Errorf("failed to validate manager with error: %v", err)
			return faultType, err
		}
		// Set up the VC connection.
		var cnsClient *cns.Client
		cnsClient, err = vc.ConnectCnsClient(ctx)
		if err != nil {
			faultType = ExtractFaultTypeFromErr(ctx, err)
			log.Errorf("ConnectCns failed with err: %+v", err)
			return faultType, err
		}
		// Call the CNS QueryVolumeInfo.
		syncVolumeInfoTask, err := cnsClient.SyncVolume(ctx, syncVolumeSpecs)
		if err != nil {
			faultType = ExtractFaultTypeFromErr(ctx, err)
			log.Errorf("CNS SyncVolume failed from vCenter %q with err: %v", vc.Config.Host, err)
			return faultType, err
		}

		// Get the taskInfo.
		var taskInfo *vim25types.TaskInfo
		taskInfo, err = m.waitOnTask(ctx, syncVolumeInfoTask.Reference())
		if err != nil || taskInfo == nil {
			log.Errorf("failed to get SyncVolume taskInfo from vCenter %q with err: %v",
				vc.Config.Host, err)
			if err != nil {
				faultType = ExtractFaultTypeFromErr(ctx, err)
			} else {
				faultType = csifault.CSITaskInfoEmptyFault
			}
			return faultType, err
		}
		log.Infof("SyncVolume: CnsSyncVolumeSpecs: %v, opId: %q", syncVolumeSpecs, taskInfo.ActivationId)
		if taskInfo.State != vim25types.TaskInfoStateSuccess {
			log.Errorf("Failed to sync volume. Error: %+v \n", taskInfo.Error)
			// taskInfo.Error can be nil on a non-success task state; guard the dereference.
			if taskInfo.Error == nil {
				err = fmt.Errorf("failed to sync volume metadata with CNS: task %q ended in state %q "+
					"without an error",
					taskInfo.Task.Value, taskInfo.State)
			} else {
				err = fmt.Errorf("failed to sync volume metadata with CNS: %s", taskInfo.Error.LocalizedMessage)
			}
			return csifault.CSIInternalFault, err
		}
		return "", nil
	}
	start := time.Now()
	faultType, err := internalSyncVolumeInfo()
	log := logger.GetLogger(ctx)
	log.Debugf("internalSyncVolumeInfo: returns fault %q for CnsSyncVolumeSpecs %v", faultType, syncVolumeSpecs)
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsQueryVolumeInfoOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusCnsQueryVolumeInfoOpType,
			prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	}
	return faultType, err
}

func (m *defaultManager) IsListViewReady() bool {
	if m.listViewIf == nil {
		return false
	}
	return m.listViewIf.IsListViewReady()
}

func (m *defaultManager) SetListViewNotReady(ctx context.Context) {
	if m.listViewIf != nil {
		m.listViewIf.SetListViewNotReady(ctx)
	}
}

// UnregisterVolume unregisters a volume from CNS.
// If unregisterDisk is true, it will also unregister the disk from FCD.
func (m *defaultManager) UnregisterVolume(ctx context.Context, volumeID string, unregisterDisk bool) (string, error) {
	ctx, cancelFunc := ensureOperationContextHasATimeout(ctx)
	defer cancelFunc()
	start := time.Now()
	faultType, err := m.unregisterVolume(ctx, m.vc(), volumeID, unregisterDisk)
	if err != nil {
		prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusUnregisterVolumeOpType,
			prometheus.PrometheusFailStatus).Observe(time.Since(start).Seconds())
		return faultType, err
	}

	prometheus.CnsControlOpsHistVec.WithLabelValues(prometheus.PrometheusUnregisterVolumeOpType,
		prometheus.PrometheusPassStatus).Observe(time.Since(start).Seconds())
	return "", nil
}

func (m *defaultManager) unregisterVolume(ctx context.Context, vc *cnsvsphere.VirtualCenter,
	volumeID string, unregisterDisk bool) (string, error) {
	log := logger.GetLogger(ctx).With("volumeID", volumeID, "unregisterDisk", unregisterDisk)

	if vc == nil {
		return "", errors.New("virtual Center connection not established")
	}

	cnsClient, err := vc.ConnectCnsClient(ctx)
	if err != nil {
		log.Errorf("connecting to CNS failed with err: %v", err)
		return ExtractFaultTypeFromErr(ctx, err), fmt.Errorf(
			"connecting to CNS failed: %w. Check vCenter connectivity and credentials in the vSphere config secret", err)
	}

	targetVolumeType := "FCD"
	if unregisterDisk {
		targetVolumeType = "LEGACY_DISK"
	}
	spec := []cnstypes.CnsUnregisterVolumeSpec{
		{
			VolumeId:         cnstypes.CnsVolumeId{Id: volumeID},
			TargetVolumeType: targetVolumeType,
		},
	}
	task, err := cnsClient.UnregisterVolume(ctx, spec)
	if err != nil {
		log.Errorf("CNS UnregisterVolume failed from vCenter %q with err: %v",
			vc.Config.Host, err)
		return ExtractFaultTypeFromErr(ctx, err), err
	}

	taskInfo, err := m.waitOnTask(ctx, task.Reference())
	if err != nil {
		log.Errorf("failed to wait for UnregisterVolume task completion from vCenter %q with err: %v",
			vc.Config.Host, err)
		return ExtractFaultTypeFromErr(ctx, err), err
	}

	if taskInfo == nil {
		msg := "taskInfo is nil for UnregisterVolume task"
		log.Errorf("%s from vCenter %q. taskID: %q",
			msg, vc.Config.Host, task.Reference().Value)
		return csifault.CSITaskInfoEmptyFault, fmt.Errorf("CNS returned no task information for the "+
			"UnregisterVolume task of volume %q", volumeID)
	}

	log.Infof("processing UnregisterVolume task: %q, opId: %q",
		taskInfo.Task.Value, taskInfo.ActivationId)
	res, err := getTaskResultFromTaskInfo(ctx, taskInfo)
	if err != nil {
		log.Errorf("failed to get the task result for UnregisterVolume task from vCenter %q with err: %v",
			vc.Config.Host, err)
		return ExtractFaultTypeFromErr(ctx, err), err
	}

	if res == nil {
		msg := "task result is nil for UnregisterVolume task"
		log.Errorf("%s from vCenter %q. taskID: %q, opId: %q", msg,
			vc.Config.Host, taskInfo.Task.Value, taskInfo.ActivationId)
		return csifault.CSITaskResultEmptyFault, fmt.Errorf("CNS returned no result for the "+
			"UnregisterVolume task of volume %q", volumeID)
	}

	volOpRes := res.GetCnsVolumeOperationResult()
	if volOpRes.Fault != nil {
		// Check for CnsNotRegisteredFault and attempt to re-register the volume
		// Note: CnsNotRegisteredFault only occurs when unregisterDisk is true
		// Only handle this for WORKLOAD cluster flavor
		if m.clusterFlavor == cnstypes.CnsClusterFlavorWorkload && unregisterDisk &&
			IsCnsNotRegisteredFault(ctx, volOpRes.Fault) {
			log.Infof("observed CnsNotRegisteredFault while unregistering volume: %q (unregisterDisk=%v). "+
				"Attempting to re-register volume", volumeID, unregisterDisk)
			if err := m.reRegisterVolume(ctx, vc, volumeID); err != nil {
				log.Errorf("failed to re-register volume %q: %v", volumeID, err)
			}
			// Continue to return the fault so the operation can be retried
			msg := "volume operation result contains CnsNotRegisteredFault"
			fault := ExtractFaultTypeFromVolumeResponseResult(ctx, volOpRes)
			log.Errorf("%s from vCenter %q. fault: %q, opId: %q", msg,
				vc.Config.Host, fault, taskInfo.ActivationId)
			return fault, fmt.Errorf("failed to unregister volume %q: CNS reported fault %q; "+
				"re-registration of the volume was attempted", volumeID, fault)
		}
		msg := "volume operation result contains fault"
		fault := ExtractFaultTypeFromVolumeResponseResult(ctx, volOpRes)
		log.Errorf("%s from vCenter %q. fault: %q, opId: %q", msg,
			vc.Config.Host, fault, taskInfo.ActivationId)
		return fault, fmt.Errorf("failed to unregister volume %q: %s (fault %q)",
			volumeID, describeFault(volOpRes.Fault), fault)
	}

	log.Infof("volume %q unregistered successfully", volumeID)
	return "", nil
}

// vslmNewClientFunc creates a VSLM client (overridable in unit tests).
var vslmNewClientFunc = vslm.NewClient

// DiskArea is a byte range reported as allocated or changed on an FCD snapshot.
type DiskArea struct {
	Offset uint64
	Length uint64
}

// QueryAllocatedDiskAreasHook calls CNS QueryAllocatedDiskAreas; unit tests may replace it.
var QueryAllocatedDiskAreasHook = func(ctx context.Context, vcenter *cnsvsphere.VirtualCenter,
	volumeID cnstypes.CnsVolumeId, snapshotID cnstypes.CnsSnapshotId, startingOffset int64) (
	*vim25types.DiskChangeInfo, error) {
	client, err := vcenter.ConnectCnsClient(ctx)
	if err != nil {
		return nil, err
	}
	return queryAllocatedDiskAreas(ctx, client, volumeID, snapshotID, startingOffset)
}

func queryAllocatedDiskAreas(ctx context.Context, client *cns.Client,
	volumeID cnstypes.CnsVolumeId, snapshotID cnstypes.CnsSnapshotId, startingOffset int64) (
	*vim25types.DiskChangeInfo, error) {
	queryTask, err := client.QueryAllocatedDiskAreas(ctx, volumeID, snapshotID, startingOffset, nil)
	if err != nil {
		return nil, err
	}
	taskInfo, err := cns.GetTaskInfo(ctx, queryTask)
	if err != nil {
		return nil, err
	}
	if taskInfo == nil {
		return nil, errors.New("CNS QueryAllocatedDiskAreas returned no task info")
	}
	batch, ok := taskInfo.Result.(cnstypes.CnsVolumeOperationBatchResult)
	if !ok || len(batch.VolumeResults) != 1 {
		return nil, errors.New("CNS QueryAllocatedDiskAreas task did not return one volume result")
	}
	result, ok := batch.VolumeResults[0].(*cnstypes.CnsQueryAllocatedDiskAreasResult)
	if !ok || result == nil {
		return nil, fmt.Errorf("unexpected CNS QueryAllocatedDiskAreas result type %T", batch.VolumeResults[0])
	}
	if result.Fault != nil {
		message := task.FaultString(result.Fault)
		if result.Fault.Fault == nil {
			return nil, errors.New(message)
		}
		return nil, fmt.Errorf("%s: %w", message, soap.WrapVimFault(result.Fault.Fault))
	}
	if result.DiskChangeInfo == nil {
		return nil, errors.New("CNS QueryAllocatedDiskAreas returned no disk change info")
	}
	return result.DiskChangeInfo, nil
}

func runQueryChangedDiskAreasViaVslm(
	ctx context.Context,
	vim25Client *vim25.Client,
	volumeID, snapshotID vim25types.ID,
	startingOffset int64,
	changeID string,
) (*vim25types.DiskChangeInfo, error) {
	if vim25Client == nil {
		return nil, fmt.Errorf("vim25 client is nil")
	}
	vslmClient, err := vslmNewClientFunc(ctx, vim25Client)
	if err != nil {
		return nil, fmt.Errorf("failed to create VSLM client: %v", err)
	}
	// The VSLM endpoint (/vslm/sdk) uses fully-qualified VMODL type names in xsi:type
	// (e.g. "vmodl.fault.InvalidArgument") whereas govmomi's type registry only contains
	// short names (e.g. "InvalidArgument"). Extend the client's TypeFunc to strip the
	// "vmodl.fault." prefix before the second lookup so fault details decode correctly.
	existing := vslmClient.Types
	vslmClient.Types = func(name string) (reflect.Type, bool) {
		if t, ok := existing(name); ok {
			return t, ok
		}
		return existing(strings.TrimPrefix(name, "vmodl.fault."))
	}
	globalObjectManager := vslm.NewGlobalObjectManager(vslmClient)
	return globalObjectManager.QueryChangedDiskAreas(ctx, volumeID, snapshotID, startingOffset, changeID)
}

// defaultQueryChangedDiskAreasHook is the production VSLM path; tests may replace QueryChangedDiskAreasHook.
func defaultQueryChangedDiskAreasHook(
	ctx context.Context,
	vcenter *cnsvsphere.VirtualCenter,
	volumeID, snapshotID vim25types.ID,
	startingOffset int64,
	changeID string,
) (*vim25types.DiskChangeInfo, error) {
	if vcenter == nil || vcenter.Client == nil {
		return nil, fmt.Errorf("vCenter is not connected")
	}
	return runQueryChangedDiskAreasViaVslm(ctx, vcenter.Client.Client, volumeID, snapshotID, startingOffset, changeID)
}

// QueryChangedDiskAreasHook calls VSLM QueryChangedDiskAreas; unit tests may replace it.
var QueryChangedDiskAreasHook = defaultQueryChangedDiskAreasHook

func runRetrieveSnapshotDetailsViaVslm(ctx context.Context, vim25Client *vim25.Client,
	volumeID vim25types.ID, snapshotID vim25types.ID) (*vim25types.VStorageObjectSnapshotDetails, error) {
	if vim25Client == nil {
		return nil, fmt.Errorf("vim25 client is nil")
	}
	vslmClient, err := vslmNewClientFunc(ctx, vim25Client)
	if err != nil {
		return nil, fmt.Errorf("failed to create VSLM client: %v", err)
	}
	globalObjectManager := vslm.NewGlobalObjectManager(vslmClient)
	return globalObjectManager.RetrieveSnapshotDetails(ctx, volumeID, snapshotID)
}

// defaultRetrieveSnapshotDetailsHook is the production VSLM path; tests may replace RetrieveSnapshotDetailsHook.
func defaultRetrieveSnapshotDetailsHook(ctx context.Context, vcenter *cnsvsphere.VirtualCenter,
	volumeID vim25types.ID, snapshotID vim25types.ID) (*vim25types.VStorageObjectSnapshotDetails, error) {
	if vcenter == nil || vcenter.Client == nil {
		return nil, fmt.Errorf("vCenter is not connected")
	}
	return runRetrieveSnapshotDetailsViaVslm(ctx, vcenter.Client.Client, volumeID, snapshotID)
}

// RetrieveSnapshotDetailsHook calls VSLM RetrieveSnapshotDetails; unit tests may replace it.
var RetrieveSnapshotDetailsHook = defaultRetrieveSnapshotDetailsHook

// ConnectVslmHook sets up the VSLM client on the vCenter before any VSLM call.
// Defined as a hook so unit tests can replace it without needing a live vCenter.
var ConnectVslmHook = func(ctx context.Context, vc *cnsvsphere.VirtualCenter) error {
	return vc.ConnectVslm(ctx)
}

func (m *defaultManager) connectVirtualCenter(ctx context.Context) (*cnsvsphere.VirtualCenter, error) {
	vc := m.vc()
	log := logger.GetLogger(ctx)
	err := validateManager(ctx, vc)
	if err != nil {
		log.Errorf("failed to validate volume manager with err: %+v", err)
		return nil, err
	}
	if err = ConnectVslmHook(ctx, vc); err != nil {
		log.Errorf("ConnectVslm failed with err: %+v", err)
		return nil, err
	}
	return vc, nil
}

func (m *defaultManager) queryFCDBlocks(ctx context.Context, volumeID, snapshotID, changeID string,
	startingOffset uint64) ([]DiskArea, uint64, error) {
	vcenter, err := m.connectVirtualCenter(ctx)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to get vCenter from volume manager: %v", err)
	}

	vslmVolumeID := vim25types.ID{Id: volumeID}
	vslmSnapshotID := vim25types.ID{Id: snapshotID}

	diskChangeInfo, err := QueryChangedDiskAreasHook(
		ctx, vcenter, vslmVolumeID, vslmSnapshotID, int64(startingOffset), changeID)
	if err != nil {
		return nil, 0, TranslateCbtVslmError(ctx, err)
	}

	diskAreas, nextOffset := diskAreasFromChangeInfo(diskChangeInfo)
	return diskAreas, nextOffset, nil
}

func diskAreasFromChangeInfo(diskChangeInfo *vim25types.DiskChangeInfo) ([]DiskArea, uint64) {
	var diskAreas []DiskArea
	for _, area := range diskChangeInfo.ChangedArea {
		diskAreas = append(diskAreas, DiskArea{
			Offset: uint64(area.Start),
			Length: uint64(area.Length),
		})
	}
	nextOffset := uint64(diskChangeInfo.StartOffset + diskChangeInfo.Length)
	return diskAreas, nextOffset
}

// QueryFCDAllocatedBlocks returns allocated block ranges for an FCD snapshot.
func (m *defaultManager) QueryFCDAllocatedBlocks(ctx context.Context, volumeID, snapshotID string,
	startingOffset uint64) ([]DiskArea, uint64, error) {
	ctx, cancel := ensureOperationContextHasATimeout(ctx)
	defer cancel()
	log := logger.GetLogger(ctx)
	log.Debugf("QueryFCDAllocatedBlocks: volume=%s snapshot=%s offset=%d",
		volumeID, snapshotID, startingOffset)

	vc := m.vc()
	if err := validateManager(ctx, vc); err != nil {
		return nil, 0, fmt.Errorf("failed to get vCenter from volume manager: %v", err)
	}
	diskChangeInfo, err := QueryAllocatedDiskAreasHook(ctx, vc, cnstypes.CnsVolumeId{Id: volumeID},
		cnstypes.CnsSnapshotId{Id: snapshotID}, int64(startingOffset))
	if err != nil {
		return nil, 0, TranslateCbtCnsError(ctx, err)
	}
	diskAreas, nextOffset := diskAreasFromChangeInfo(diskChangeInfo)
	log.Debugf("QueryFCDAllocatedBlocks: returned %d allocated areas, next offset %d", len(diskAreas), nextOffset)
	return diskAreas, nextOffset, nil
}

// QueryFCDChangedBlocks returns changed block ranges using FCD VSLM QueryChangedDiskAreas with baseChangeID.
func (m *defaultManager) QueryFCDChangedBlocks(ctx context.Context, volumeID, targetSnapshotID, baseChangeID string,
	startingOffset uint64) ([]DiskArea, uint64, error) {
	log := logger.GetLogger(ctx)
	log.Debugf("QueryFCDChangedBlocks: volume=%s target=%s offset=%d",
		volumeID, targetSnapshotID, startingOffset)

	diskAreas, nextOffset, err := m.queryFCDBlocks(ctx, volumeID, targetSnapshotID, baseChangeID, startingOffset)
	if err == nil {
		log.Debugf("QueryFCDChangedBlocks: returned %d changed areas, next offset %d", len(diskAreas), nextOffset)
	}
	return diskAreas, nextOffset, err
}

// TranslateCbtVslmError maps legacy VSLM changed-area faults to CSI gRPC error codes.
func TranslateCbtVslmError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if !soap.IsSoapFault(err) {
		return logger.LogNewErrorCodef(logger.GetLogger(ctx), codes.Internal, "failed to query changed blocks: %v", err)
	}
	var vimFault vim25types.BaseMethodFault
	// If fault extraction fails, vimFault stays nil and translates to Internal.
	fault.As(err, &vimFault)
	return translateCbtVimFault(ctx, vimFault, "changed", err.Error())
}

// TranslateCbtCnsError maps CNS allocated-area SOAP and task faults to CSI gRPC error codes.
func TranslateCbtCnsError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	var vimFault vim25types.BaseMethodFault
	// If fault extraction fails, vimFault stays nil and translates to Internal.
	fault.As(err, &vimFault)
	if cnsFault, ok := vimFault.(*cnstypes.CnsFault); ok && cnsFault.FaultCause != nil {
		vimFault = cnsFault.FaultCause.Fault
	}
	switch vimFault.(type) {
	case *vim25types.NotSupported:
		return logger.LogNewErrorCodef(logger.GetLogger(ctx), codes.Unimplemented,
			"disk-area query is not supported: %v", err)
	case *cnstypes.CnsVolumeNotFoundFault:
		vimFault = &vim25types.NotFound{}
	case *cnstypes.CnsSnapshotNotFoundFault:
		return logger.LogNewErrorCodef(logger.GetLogger(ctx), codes.NotFound, "snapshot not found: %v", err)
	}
	return translateCbtVimFault(ctx, vimFault, "allocated", err.Error())
}

func translateCbtVimFault(ctx context.Context, vimFault vim25types.BaseMethodFault, blockType, errMsg string) error {
	const (
		cbtFaultNoTrack         = "vim.hostd.vmsvc.cbt.noTrack"
		cbtFaultNoEpoch         = "vim.hostd.vmsvc.cbt.noEpoch"
		cbtFaultCannotGetChange = "vim.hostd.vmsvc.cbt.cannotGetChanges"

		propStartOffset = "startOffset"
		propSnapshotID  = "snapshotId"
		propChangeID    = "changeId"
		propDeviceKey   = "deviceKey"
	)

	log := logger.GetLogger(ctx)
	switch f := vimFault.(type) {
	case *vim25types.FileFault:
		msgID := ""
		if len(f.FaultMessage) > 0 {
			msgID = f.FaultMessage[0].Key
		} else {
			if strings.Contains(errMsg, cbtFaultNoTrack) {
				msgID = cbtFaultNoTrack
			} else if strings.Contains(errMsg, cbtFaultNoEpoch) {
				msgID = cbtFaultNoEpoch
			} else if strings.Contains(errMsg, cbtFaultCannotGetChange) {
				msgID = cbtFaultCannotGetChange
			}
		}
		switch msgID {
		case cbtFaultNoTrack:
			return logger.LogNewErrorCodef(log, codes.FailedPrecondition,
				"CBT disabled or not enabled. The caller should perform a full backup instead: %s", errMsg)
		case cbtFaultNoEpoch:
			return logger.LogNewErrorCodef(log, codes.FailedPrecondition,
				"Cannot get current epoch when changeId=*. The caller should perform a full backup instead: %s", errMsg)
		case cbtFaultCannotGetChange:
			if strings.Contains(strings.ToLower(errMsg), "corrupt") {
				return logger.LogNewErrorCodef(log, codes.FailedPrecondition,
					"ctk file corrupted. The caller should perform a full backup instead: %s", errMsg)
			}
			return logger.LogNewErrorCodef(log, codes.InvalidArgument,
				"changeID mismatch. The caller should correct the error and resubmit the call: %s", errMsg)
		default:
			return logger.LogNewErrorCodef(log, codes.Internal,
				"vCenter reported an internal error while querying %s blocks: %s", blockType, errMsg)
		}
	case *vim25types.SystemError:
		return logger.LogNewErrorCodef(log, codes.Internal,
			"Internal system error. CSI driver should retry the operation: %s", errMsg)
	case *vim25types.InvalidArgument:
		if f.InvalidProperty == propStartOffset || strings.Contains(errMsg, propStartOffset) {
			return logger.LogNewErrorCodef(log, codes.OutOfRange,
				"start offset specified beyond volume size. The caller should specify a valid offset: %s", errMsg)
		}
		if f.InvalidProperty == propSnapshotID || strings.Contains(errMsg, propSnapshotID) {
			return logger.LogNewErrorCodef(log, codes.NotFound,
				"snapshot ID not found for FCD. The caller should re-check that these objects exist: %s", errMsg)
		}
		if f.InvalidProperty == propChangeID || strings.Contains(errMsg, propChangeID) {
			return logger.LogNewErrorCodef(log, codes.InvalidArgument,
				"invalid format for changeID. The caller should correct the error and resubmit the call: %s", errMsg)
		}
		if f.InvalidProperty == propDeviceKey || strings.Contains(errMsg, propDeviceKey) {
			return logger.LogNewErrorCodef(log, codes.InvalidArgument,
				"Device key doesn't exist, Disk has no backing, or Disk backing "+
					"type doesn't support CBT. The caller should correct the "+
					"error and resubmit the call: %s", errMsg)
		}
		return logger.LogNewErrorCodef(log, codes.InvalidArgument,
			"invalid argument %s: %s", f.InvalidProperty, errMsg)
	case *vim25types.NotFound:
		return logger.LogNewErrorCodef(log, codes.NotFound,
			"FCD not found in VC inventory. The caller should re-check that these objects exist: %s", errMsg)
	}

	return logger.LogNewErrorCodef(log, codes.Internal,
		"failed to query %s blocks: %s", blockType, errMsg)
}

// describeFault returns the fault type, localized message and, when present, the
// underlying cause of a CNS task fault, for use in error messages.
func describeFault(fault *vim25types.LocalizedMethodFault) string {
	if fault == nil {
		return "no fault details returned by CNS"
	}
	desc := ""
	if fault.Fault != nil {
		desc = strings.TrimPrefix(fmt.Sprintf("%T", fault.Fault), "*types.")
	}
	if fault.LocalizedMessage != "" {
		if desc != "" {
			desc += ": "
		}
		desc += fault.LocalizedMessage
	}
	if desc == "" {
		desc = "no fault details returned by CNS"
	}
	if fault.Fault != nil {
		if mf := fault.Fault.GetMethodFault(); mf != nil && mf.FaultCause != nil {
			cause := ""
			if mf.FaultCause.Fault != nil {
				cause = strings.TrimPrefix(fmt.Sprintf("%T", mf.FaultCause.Fault), "*types.")
			}
			if mf.FaultCause.LocalizedMessage != "" {
				if cause != "" {
					cause += ": "
				}
				cause += mf.FaultCause.LocalizedMessage
			}
			if cause != "" {
				desc += " (cause: " + cause + ")"
			}
		}
	}
	return desc
}

// newTaskOnCurrentClient returns a Task for taskMoRef on vc's current vim client, which it reads
// under ClientMutex: Disconnect, which runs on a configuration reload, can set vc.Client to nil at
// any time. Only the paths that resume a recorded task or re-wrap a cached one call this, so the
// extra ClientMutex hold, a pointer read, stays off the common path.
func newTaskOnCurrentClient(vc *cnsvsphere.VirtualCenter,
	taskMoRef vim25types.ManagedObjectReference) (*object.Task, error) {
	vimClient := vc.VimClient()
	if vimClient == nil {
		return nil, fmt.Errorf("vCenter %q has no active client, cannot resume task %q",
			vc.Config.Host, taskMoRef.Value)
	}
	return object.NewTask(vimClient, taskMoRef), nil
}
