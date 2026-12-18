package syncer

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/wait"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/utils/intreevsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"

	"github.com/davecgh/go-spew/spew"
	jsonpatch "github.com/evanphx/json-patch/v5"
	cnstypes "github.com/vmware/govmomi/cns/types"
	vimtypes "github.com/vmware/govmomi/vim25/types"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	apitypes "k8s.io/apimachinery/pkg/types"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	storagepolicyusagev1alpha3 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagepolicy/v1alpha3"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/migration"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/utils"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

const (
	// These are the values required for geenrating events on a K8s object

	// Syncer component name
	syncerComponent = "VSphere CSI Syncer"
	// reason for PV creation failure when static volume provioining fails
	staticVolumeProvisioningFailure = "static volume provisioning failed"
	// reason for successful PV creation for static volumes
	staticVolumeProvisioningSuccessReason = "static volume provisioning succeeded"
	// message for successful PV creation for static volumes
	staticVolumeProvisioningSuccessMessage = "Successfully created container volume"

	// allowedRetriesToPatchStoragePolicyUsage indicates number of retries allowed for patching StoragePolicyUsage CR
	allowedRetriesToPatchStoragePolicyUsage = 5
	// volumdIDLimitPerQuery is set to 1000
	volumdIDLimitPerQuery = 1000
)

// getPVsInBoundAvailableOrReleased return PVs in Bound, Available or Released
// state.
var getPVsInBoundAvailableOrReleased = func(ctx context.Context,
	metadataSyncer *metadataSyncInformer) ([]*v1.PersistentVolume, error) {
	log := logger.GetLogger(ctx)
	var pvsInDesiredState []*v1.PersistentVolume
	log.Debugf("FullSync: Getting all PVs in Bound, Available or Released state")
	// Get all PVs from kubernetes.
	allPVs, err := metadataSyncer.pvLister.List(labels.Everything())
	if err != nil {
		return nil, err
	}
	for _, pv := range allPVs {
		if (pv.Spec.CSI != nil && pv.Spec.CSI.Driver == csitypes.Name) || (intreevsphere.FromPV(pv) != nil &&
			isValidvSphereVolume(ctx, pv)) {
			log.Debugf("FullSync: pv %v is in state %v", pv.Name, pv.Status.Phase)
			if pv.Status.Phase == v1.VolumeBound || pv.Status.Phase == v1.VolumeAvailable ||
				pv.Status.Phase == v1.VolumeReleased {
				pvsInDesiredState = append(pvsInDesiredState, pv)
			}
		}
	}
	return pvsInDesiredState, nil
}

// getBoundPVs is a helper function for VolumeHealthStatus feature and returns
// PVs in Bound state.
func getBoundPVs(ctx context.Context, metadataSyncer *metadataSyncInformer) ([]*v1.PersistentVolume, error) {
	log := logger.GetLogger(ctx)
	var boundPVs []*v1.PersistentVolume
	// Get all PVs from kubernetes.
	allPVs, err := metadataSyncer.pvLister.List(labels.Everything())
	if err != nil {
		return nil, err
	}
	for _, pv := range allPVs {
		if pv.Spec.CSI != nil && pv.Spec.CSI.Driver == csitypes.Name {
			log.Debugf("getBoundPVs: pv %s with volumeHandle %s is in state %v",
				pv.Name, pv.Spec.CSI.VolumeHandle, pv.Status.Phase)
			if pv.Status.Phase == v1.VolumeBound {
				boundPVs = append(boundPVs, pv)
			}
		}
	}
	return boundPVs, nil
}

// fullSyncGetInlineMigratedVolumesInfo is a helper function for retrieving
// inline PV information from Pods.
func fullSyncGetInlineMigratedVolumesInfo(ctx context.Context,
	metadataSyncer *metadataSyncInformer, migrationFeatureState bool) (map[string]string, error) {
	log := logger.GetLogger(ctx)
	inlineVolumes := make(map[string]string)
	// Get all Pods from kubernetes.
	allPods, err := metadataSyncer.podLister.List(labels.Everything())
	if err != nil {
		log.Errorf("FullSync: failed to fetch the list of pods with err: %+v", err)
		return nil, err
	}
	for _, pod := range allPods {
		for _, volume := range pod.Spec.Volumes {
			// Check if migration is ON and volumes if of type vSphereVolume.
			if migrationFeatureState && intreevsphere.FromVolume(&volume) != nil {
				volumeHandle, err := volumeMigrationService.GetVolumeID(ctx,
					&migration.VolumeSpec{VolumePath: intreevsphere.FromVolume(&volume).VolumePath,
						StoragePolicyName: intreevsphere.FromVolume(&volume).StoragePolicyName}, true)
				if err != nil {
					log.Warnf(
						"FullSync: Failed to get VolumeID from volumeMigrationService for volumePath: %s with error %+v",
						intreevsphere.FromVolume(&volume).VolumePath, err)
					continue
				}
				inlineVolumes[volumeHandle] = intreevsphere.FromVolume(&volume).VolumePath
			}
		}
	}
	return inlineVolumes, nil
}

// IsValidVolume determines if the given volume mounted by a POD is a valid
// vsphere volume. Returns the pv and pvc object if true.
func IsValidVolume(ctx context.Context, volume v1.Volume, pod *v1.Pod,
	metadataSyncer *metadataSyncInformer) (bool, *v1.PersistentVolume, *v1.PersistentVolumeClaim) {
	log := logger.GetLogger(ctx)
	pvcName := volume.PersistentVolumeClaim.ClaimName
	// Get pvc attached to pod.
	pvc, err := metadataSyncer.pvcLister.PersistentVolumeClaims(pod.Namespace).Get(pvcName)
	if err != nil {
		log.Errorf("Error getting Persistent Volume Claim for volume %s with err: %v", volume.Name, err)
		return false, nil, nil
	}

	// Get pv object attached to pvc.
	pv, err := metadataSyncer.pvLister.Get(pvc.Spec.VolumeName)
	if err != nil {
		log.Errorf("Error getting Persistent Volume for PVC %s in volume %s with err: %v", pvc.Name, volume.Name, err)
		return false, nil, nil
	}
	if pv.Spec.CSI == nil {
		// Verify volume is a in-tree VCP volume.
		if intreevsphere.FromPV(pv) != nil {
			// Check if migration feature switch is enabled.
			if !isValidvSphereVolume(ctx, pv) {
				return false, nil, nil
			}
		} else {
			log.Debugf("Volume %q is not a valid vSphere volume", pv.Name)
			return false, nil, nil
		}
	} else {
		if pv.Spec.CSI.Driver != csitypes.Name {
			log.Debugf("Pod %s in namespace %s has a volume %s which is not provisioned by vSphere CSI driver",
				pod.Name, pod.Namespace, pv.Name)
			return false, nil, nil
		}
	}
	return true, pv, pvc
}

// fullSyncGetQueryResults returns list of CnsQueryResult retrieved using
// queryFilter with offset and limit to query volumes using pagination
// if volumeIds is empty, then all volumes from CNS will be retrieved by
// pagination.
func fullSyncGetQueryResults(ctx context.Context, volumeIds []cnstypes.CnsVolumeId, clusterID string,
	volumeManager volumes.Manager, metadataSyncer *metadataSyncInformer,
	querySelection *cnstypes.CnsQuerySelection) ([]*cnstypes.CnsQueryResult, error) {
	log := logger.GetLogger(ctx)
	log.Debugf("FullSync: fullSyncGetQueryResults is called with volumeIds %v for clusterID %s",
		volumeIds, clusterID)
	var volumeIdsBatchesToFilter [][]cnstypes.CnsVolumeId
	for i := 0; i < len(volumeIds); i += volumdIDLimitPerQuery {
		end := i + volumdIDLimitPerQuery
		if end > len(volumeIds) {
			end = len(volumeIds)
		}
		volumeIdsBatchesToFilter = append(volumeIdsBatchesToFilter, volumeIds[i:end])
	}

	var allQueryResults []*cnstypes.CnsQueryResult
	for _, volumeIdsBatch := range volumeIdsBatchesToFilter {
		queryFilter := cnstypes.CnsQueryFilter{
			VolumeIds: volumeIdsBatch,
		}
		if clusterID != "" {
			queryFilter.ContainerClusterIds = []string{clusterID}
		}
		queryResult, err := utils.QueryVolumeUtil(ctx, volumeManager, queryFilter, querySelection)
		if err != nil {
			return nil, logger.LogNewErrorCodef(log, codes.Internal,
				"queryVolumeUtil failed with err=%+v", err.Error())
		}
		if queryResult == nil {
			log.Info("Observed empty queryResult")
			continue
		}
		allQueryResults = append(allQueryResults, queryResult)
	}
	return allQueryResults, nil
}

// getPVCKey helps to get the PVC name from PVC object.
func getPVCKey(ctx context.Context, obj interface{}) (string, error) {
	log := logger.GetLogger(ctx)

	if unknown, ok := obj.(cache.DeletedFinalStateUnknown); ok && unknown.Obj != nil {
		obj = unknown.Obj
	}
	objKey, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
	if err != nil {
		log.Errorf("Failed to get key from object: %v", err)
		return "", err
	}
	log.Infof("getPVCKey: PVC key %s", objKey)
	return objKey, nil
}

// HasMigratedToAnnotationUpdate returns true if the migrated-to annotation
// is found in the newer object.
func HasMigratedToAnnotationUpdate(ctx context.Context, prevAnnotations map[string]string,
	newAnnotations map[string]string, objectName string) bool {
	log := logger.GetLogger(ctx)
	// Checking if the migrated-to annotation is found in the newer object.
	if _, annMigratedToFound := newAnnotations[common.AnnMigratedTo]; annMigratedToFound {
		if _, annMigratedToFound = prevAnnotations[common.AnnMigratedTo]; !annMigratedToFound {
			log.Debugf("Received %v annotation update for %q", common.AnnMigratedTo, objectName)
			return true
		}
	}
	log.Debugf("%v annotation not found for %q", common.AnnMigratedTo, objectName)
	return false
}

// isValidvSphereVolumeClaim returns true if the given PVC metadata of a vSphere
// Volume (in-tree volume) has migrated-to annotation on the PVC, or if the PVC
// was provisioned by CSI driver using in-tree storage class.
func isValidvSphereVolumeClaim(ctx context.Context, pvcMetadata metav1.ObjectMeta) bool {
	log := logger.GetLogger(ctx)
	// Checking if the migrated-to annotation is found in the PVC metadata.
	if annotation, annMigratedToFound := pvcMetadata.Annotations[common.AnnMigratedTo]; annMigratedToFound {
		if annotation == csitypes.Name &&
			(pvcMetadata.Annotations[common.AnnBetaStorageProvisioner] == common.InTreePluginName ||
				pvcMetadata.Annotations[common.AnnStorageProvisioner] == common.InTreePluginName) {
			log.Debugf("%v annotation found with value %q for PVC: %q",
				common.AnnMigratedTo, csitypes.Name, pvcMetadata.Name)
			return true
		}
	} else { // Checking if the PVC was provisioned by CSI.
		if pvcMetadata.Annotations[common.AnnBetaStorageProvisioner] == csitypes.Name ||
			pvcMetadata.Annotations[common.AnnStorageProvisioner] == csitypes.Name {
			log.Debugf("%v or %v annotation found with value %q for PVC: %q",
				common.AnnBetaStorageProvisioner, common.AnnStorageProvisioner, csitypes.Name, pvcMetadata.Name)
			return true
		}
	}
	return false
}

// isValidvSphereVolume returns true if the given PV is of a vSphere
// Volume (in-tree volume),
// or if the PV was provisioned by CSI driver using in-tree storage class.
func isValidvSphereVolume(ctx context.Context, pv *v1.PersistentVolume) bool {
	log := logger.GetLogger(ctx)
	// Check if PV is in-tree Static vSphere PV
	if intreevsphere.FromPV(pv) != nil {
		_, ok := pv.Annotations[common.AnnDynamicallyProvisioned]
		if !ok {
			// when intreevsphere.FromPV(pv) is not nil and "pv.kubernetes.io/provisioned-by" annotation is not present on the PV
			// PV is in-tree static vSphere PV
			log.Debugf("PV: %q is statically created in-tree vSphere volume", pv.Name)
			return true
		}
	}
	// Check if the migrated-to annotation is found on the PV.
	if annotation, annMigratedToFound := pv.ObjectMeta.Annotations[common.AnnMigratedTo]; annMigratedToFound {
		if annotation == csitypes.Name &&
			pv.ObjectMeta.Annotations[common.AnnDynamicallyProvisioned] == common.InTreePluginName {
			log.Debugf("%v annotation found with value %q for PV: %q",
				common.AnnMigratedTo, csitypes.Name, pv.Name)
			return true
		}
	}
	if pv.ObjectMeta.Annotations[common.AnnDynamicallyProvisioned] == csitypes.Name {
		log.Debugf("%v annotation found with value %q for PV: %q",
			common.AnnDynamicallyProvisioned, csitypes.Name, pv.Name)
		return true
	}
	return false
}

// isFVSPersistentVolume returns true when the supplied PV was provisioned by the new
// vSAN FileVolumeService on the supervisor. Detection relies on the FVS volume-id
// prefix carried in pv.Spec.CSI.VolumeHandle which is set by the supervisor controller
// when routing through the FileVolume CR workflow. The volume-handle check is delegated
// to the shared helper common.IsFVSVolumeHandle so the guest-cluster
// ControllerPublish/Unpublish path and this metadata syncer agree on the predicate.
//
// This is the supervisor-side identification helper. Guest clusters cannot rely on the
// volume handle (which is opaque to them) and use common.IsFVSStorageClassName instead.
func isFVSPersistentVolume(pv *v1.PersistentVolume) bool {
	if pv == nil || pv.Spec.CSI == nil {
		return false
	}
	return common.IsFVSVolumeHandle(pv.Spec.CSI.VolumeHandle)
}

// shouldSkipFVSMetadataPush decides whether the metadata syncer / full-sync should
// skip pushing volume metadata for the supplied PV in the supervisor cluster.
// Returns true only when the VsanFileVolumeService capability is enabled AND the
// PV carries the FVS volume-id prefix. Volumes provisioned via the legacy CNS path
// continue to receive metadata updates as before.
func shouldSkipFVSMetadataPushSupervisor(pv *v1.PersistentVolume) bool {
	if !IsVsanFileVolumeServiceEnabled {
		return false
	}
	return isFVSPersistentVolume(pv)
}

// shouldSkipFVSMetadataPushGuest decides whether the guest-cluster metadata syncer /
// full-sync should skip pushing CnsVolumeMetadata for a PVC/PV pair. Returns true
// only when the guest FVS gate IsVsanFileVolumeServiceEnabled is true (PVCSI FSS plus
// supervisor capability, set at init) AND the PVC's storage class matches an FVS
// storage class. The PV is checked as a fallback when the PVC reference is nil but
// the PV carries the storage class name.
func shouldSkipFVSMetadataPushGuest(pvc *v1.PersistentVolumeClaim, pv *v1.PersistentVolume) bool {
	if !IsVsanFileVolumeServiceEnabled {
		return false
	}
	if common.IsFVSPersistentVolumeClaim(pvc) {
		return true
	}
	if pv != nil && common.IsFVSStorageClassName(pv.Spec.StorageClassName) {
		return true
	}
	return false
}

// shouldSkipGuestMetadataPush decides whether the pvCSI syncer must skip a PVC/PV pair
// entirely: no CnsVolumeMetadata, and no other object created or patched in the Supervisor.
// It is true for guest-local NFS volumes, which exist only in the guest cluster and have no
// Supervisor PVC, and for FVS-backed volumes (see shouldSkipFVSMetadataPushGuest).
func shouldSkipGuestMetadataPush(pvc *v1.PersistentVolumeClaim, pv *v1.PersistentVolume) bool {
	return common.IsGuestNFSPersistentVolume(pv) || shouldSkipFVSMetadataPushGuest(pvc, pv)
}

// excludeGuestNFSPVs returns pvList without the guest-local NFS volumes. The pvCSI full sync
// resolves each PV's volume handle to a Supervisor PVC, which guest NFS volumes do not have.
func excludeGuestNFSPVs(pvList []*v1.PersistentVolume) []*v1.PersistentVolume {
	filtered := make([]*v1.PersistentVolume, 0, len(pvList))
	for _, pv := range pvList {
		if common.IsGuestNFSPersistentVolume(pv) {
			continue
		}
		filtered = append(filtered, pv)
	}
	return filtered
}

// IsFileVolume returns true for PVs that have accessMode as RWX or ROM
// and volumeMode as FileSystem.
func IsFileVolume(pv *v1.PersistentVolume) bool {
	if pv == nil {
		return false
	}
	if len(pv.Spec.AccessModes) == 0 {
		return false
	}
	for _, accessMode := range pv.Spec.AccessModes {
		if accessMode == v1.ReadWriteMany || accessMode == v1.ReadOnlyMany {
			if isSharedDiskEnabled {
				// According to Kubernetes API, if VolumeMode is nil, it is implied to be Filesystem.
				if pv.Spec.VolumeMode == nil || *pv.Spec.VolumeMode != v1.PersistentVolumeBlock {
					return true
				}
			} else {
				return true
			}
		}
	}
	return false
}

// IsSharedDiskVolume returns true for block PVs that have accessMode as RWX or ROM.
func IsSharedDiskVolume(pv *v1.PersistentVolume) bool {
	if !isSharedDiskEnabled {
		return false
	}
	if pv == nil {
		return false
	}
	if len(pv.Spec.AccessModes) == 0 {
		return false
	}
	for _, accessMode := range pv.Spec.AccessModes {
		if accessMode == v1.ReadWriteMany || accessMode == v1.ReadOnlyMany {
			// A nil VolumeMode implies Filesystem, so it must be explicitly set to Block.
			if pv.Spec.VolumeMode != nil && *pv.Spec.VolumeMode == v1.PersistentVolumeBlock {
				return true
			}
		}
	}
	return false
}

// initVolumeMigrationService is a helper method to initialize
// volumeMigrationService in Syncer.
func initVolumeMigrationService(ctx context.Context, metadataSyncer *metadataSyncInformer) error {
	log := logger.GetLogger(ctx)
	// This check prevents unnecessary RLocks on the volumeMigration instance.
	if volumeMigrationService != nil {
		return nil
	}
	var err error
	var volManager volumes.Manager

	if len(metadataSyncer.configInfo.GetCfg().VirtualCenter) > 1 {
		// Migration feature switch is enabled and multi vCenter feature is enabled, and
		// Kubernetes Cluster is spread on multiple vCenter Servers.
		return logger.LogNewErrorf(log,
			"volume-migration feature is not supported on Multi-vCenter deployment")
	}

	// It is a single VC setup with Multi VC FSS enabled, we need to pick up the one and only volume manager in inventory.
	vCenter := metadataSyncer.configInfo.GetCfg().Global.VCenterIP
	cnsVolumeMgr, volMgrFound := metadataSyncer.volumeManagers[vCenter]
	if !volMgrFound {
		return logger.LogNewErrorf(log, "could not get volume manager for the vCenter: %q", vCenter)
	}
	volManager = cnsVolumeMgr

	volumeMigrationService, err = migration.GetVolumeMigrationService(ctx,
		&volManager, metadataSyncer.configInfo.GetCfg(), true)
	if err != nil {
		log.Errorf("failed to get migration service. Err: %v", err)
		return err
	}
	return nil
}

// getConfig is a wrapper function in syncer container to get the
// config from vSphere Config Secret. If cluster ID is not provided
// in the secret, then we read it from the immutable ConfigMap
// which was created during csi controller initialization.
func getConfig(ctx context.Context) (*cnsconfig.Config, error) {
	var clusterID string
	log := logger.GetLogger(ctx)

	cfg, err := cnsconfig.GetConfig(ctx)
	if err != nil {
		log.Errorf("failed to read config. Error: %+v", err)
		return nil, err
	}
	CSINamespace := common.GetCSINamespace()
	if cfg.Global.ClusterID == "" {
		cmData, err := commonco.ContainerOrchestratorUtility.GetConfigMap(ctx,
			cnsconfig.ClusterIDConfigMapName, CSINamespace)
		if err == nil {
			// Get the clusterID value stored in the existing immutable ConfigMap.
			clusterID = cmData["clusterID"]
			log.Infof("Cluster ID value read from the ConfigMap is %s", clusterID)
		} else {
			return nil, logger.LogNewErrorf(log, "cluster ID is not available in "+
				"vSphere config secret and in immutable ConfigMap")
		}
		cfg.Global.ClusterID = clusterID
		cnsconfig.GeneratedVanillaClusterID = clusterID
	} else {
		if _, err := commonco.ContainerOrchestratorUtility.GetConfigMap(ctx,
			cnsconfig.ClusterIDConfigMapName, CSINamespace); err == nil {
			return nil, logger.LogNewErrorf(log, "Cluster ID is present in vSphere Config Secret "+
				"as well as in %s ConfigMap. Please remove the cluster ID from vSphere Config "+
				"Secret.", cnsconfig.ClusterIDConfigMapName)
		}
	}
	return cfg, nil
}

// SyncerInitConfigInfo initializes the ConfigurationInfo struct
func SyncerInitConfigInfo(ctx context.Context) (*cnsconfig.ConfigurationInfo, error) {
	log := logger.GetLogger(ctx)
	cfg, err := getConfig(ctx)
	if err != nil {
		log.Errorf("failed to read config. Error: %+v", err)
		return nil, err
	}
	configInfo := cnsconfig.NewConfigurationInfo(cfg)
	return configInfo, nil
}

// getVcHostAndVolumeManagerForVolumeID returns VC host and the corresponding
// volume manager that can access the given volume on VC.
// In case of a single VC setup, we simply return
// the metadataSyncer's host and volumeManager fields.
func getVcHostAndVolumeManagerForVolumeID(ctx context.Context,
	metadataSyncer *metadataSyncInformer,
	volumeID string) (commontypes.FQDN, volumes.Manager, error) {
	log := logger.GetLogger(ctx)
	log.Debugf("Getting VC from in-memory map for volume %s", volumeID)

	// For WORKLOAD cluster type, return the single volumeManager since
	// volumeManagers map is not populated
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
		if metadataSyncer.volumeManager == nil {
			return commontypes.FQDN{}, nil, logger.LogNewErrorf(log,
				"volume manager not initialized for WORKLOAD cluster")
		}
		return metadataSyncer.host, metadataSyncer.volumeManager, nil
	}

	if len(metadataSyncer.configInfo.GetCfg().VirtualCenter) == 1 {
		vCenter := metadataSyncer.configInfo.GetCfg().Global.VCenterIP
		cnsVolumeMgr, volMgrFound := metadataSyncer.volumeManagers[vCenter]
		if !volMgrFound {
			return commontypes.FQDN{}, nil, logger.LogNewErrorf(log,
				"could not get volume manager for the vCenter: %q", vCenter)
		}
		log.Debugf("Identified VC %s for single VC setup for volume %s", vCenter, volumeID)

		return vCenter, cnsVolumeMgr, nil
	}

	if volumeInfoService != nil {
		vCenterStr, err := volumeInfoService.GetvCenterForVolumeID(ctx, volumeID)
		if err != nil {
			log.Errorf("failed to get vCenter for the volumeID: %q with err=%+v", volumeID, err)
			return commontypes.FQDN{}, nil, logger.LogNewErrorf(log,
				"failed to get vCenter for the volumeID: %q with err=%+v", volumeID, err)
		}
		vCenter := commontypes.NewFQDN(vCenterStr)
		volumeManager, volumeManagerfound := metadataSyncer.volumeManagers[vCenter]
		if !volumeManagerfound {
			return commontypes.FQDN{}, nil, logger.LogNewErrorf(log,
				"could not get volume manager for the vCenter: %q", vCenter)
		}

		log.Debugf("Identified VC %s for multi VC setup for volume %s", vCenter, volumeID)
		return vCenter, volumeManager, nil
	}

	return commontypes.FQDN{}, nil, logger.LogNewErrorf(log,
		"failed to get VC host and volume manager. VolumeInfoService is not initialized.")
}

// getTopologySegmentsFromNodeAffinityRules prepares a list of topology segments from the
// nodeAffinity rules defined on the PV.
func getTopologySegmentsFromNodeAffinityRules(ctx context.Context,
	pv *v1.PersistentVolume) []map[string][]string {
	log := logger.GetLogger(ctx)
	topologySegments := make([]map[string][]string, 0)

	if pv.Spec.NodeAffinity != nil {
		if pv.Spec.NodeAffinity.Required != nil {
			if pv.Spec.NodeAffinity.Required.NodeSelectorTerms != nil {
				for _, nodeSelector := range pv.Spec.NodeAffinity.Required.NodeSelectorTerms {
					if nodeSelector.MatchExpressions == nil {
						continue
					}
					// Get topology segments on PV
					currentTopoSegments := make(map[string][]string)
					for _, topology := range nodeSelector.MatchExpressions {
						currentTopoSegments[topology.Key] = append(currentTopoSegments[topology.Key], topology.Values...)
					}
					topologySegments = append(topologySegments, currentTopoSegments)
				}
			}
		}
	}

	log.Debugf("Consolidated topology segments: %+v", topologySegments)
	return topologySegments
}

// getZonesFromNodeAffinityRules returns the sorted, de-duplicated zones listed on the PV's
// required nodeAffinity, across all node selector terms. The zone order in the PV is not
// stable, so the result is sorted to let callers compare it with what CNS returns.
func getZonesFromNodeAffinityRules(pv *v1.PersistentVolume) []string {
	if pv == nil || pv.Spec.NodeAffinity == nil || pv.Spec.NodeAffinity.Required == nil {
		return nil
	}
	var zones []string
	for _, term := range pv.Spec.NodeAffinity.Required.NodeSelectorTerms {
		for _, expr := range term.MatchExpressions {
			if expr.Key == v1.LabelTopologyZone && expr.Operator == v1.NodeSelectorOpIn {
				zones = append(zones, expr.Values...)
			}
		}
	}
	slices.Sort(zones)
	return slices.Compact(zones)
}

// getHostnameFromNodeAffinityRules returns the lower-cased kubernetes.io/hostname of a
// host-local PV, or "" when the PV is not one. A host-local PV names its zone and its host
// in the same node selector term. The terms are alternatives, so every term must name a
// zone and a host: a term that does not constrain the host lets the volume be used on
// other hosts, and the PV is then not host-local. The result is also empty when the terms
// name more than one host, because a single host cannot then be chosen. A PV that names a
// hostname without a zone predates host-local provisioning and has no host here.
func getHostnameFromNodeAffinityRules(pv *v1.PersistentVolume) string {
	if pv == nil || pv.Spec.NodeAffinity == nil || pv.Spec.NodeAffinity.Required == nil {
		return ""
	}
	hostnames := map[string]struct{}{}
	for _, term := range pv.Spec.NodeAffinity.Required.NodeSelectorTerms {
		var hasZone bool
		var termHostnames []string
		for _, expr := range term.MatchExpressions {
			if expr.Operator != v1.NodeSelectorOpIn {
				continue
			}
			switch expr.Key {
			case v1.LabelTopologyZone:
				hasZone = hasZone || len(expr.Values) > 0
			case v1.LabelHostname:
				termHostnames = append(termHostnames, expr.Values...)
			}
		}
		if !hasZone || len(termHostnames) == 0 {
			return ""
		}
		for _, hostname := range termHostnames {
			hostnames[strings.ToLower(hostname)] = struct{}{}
		}
	}
	if len(hostnames) != 1 {
		return ""
	}
	for hostname := range hostnames {
		return hostname
	}
	return ""
}

// getHostMoIDsForAffinity returns a snapshot of the node name to ESXi host MoID map when
// host affinity can be sent, and nil otherwise. The result is never nil when host affinity
// can be sent, even before the map is populated, because getCnsVolumeAffinity reads nil as
// "send no host". The snapshot is taken once per use so that every volume in a full sync
// cycle is resolved against the same map.
func getHostMoIDsForAffinity(ctx context.Context, metadataSyncer *metadataSyncInformer) map[string]string {
	if metadataSyncer == nil || metadataSyncer.coCommonInterface == nil ||
		metadataSyncer.clusterFlavor != cnstypes.CnsClusterFlavorWorkload ||
		!IsCnsVolumeAffinityEnabled || !IsHostLocalStorageEnabled {
		return nil
	}
	if hostMoIDs := metadataSyncer.coCommonInterface.GetNodeNameToHostMoIDMap(ctx); hostMoIDs != nil {
		return hostMoIDs
	}
	return map[string]string{}
}

// getCnsVolumeAffinity returns the affinity to record in CNS for a PV, or nil when none
// should be sent. Affinity is sent only on a Supervisor with the capability enabled, for
// block volumes whose PV carries a zone. The field is omitted rather than sent empty for
// other PVs, so CNS never gains affinity for a volume that has none and keeps whatever it
// already holds.
//
// The host of a host-local PV is added only when hostMoIDs, from getHostMoIDsForAffinity,
// is not nil, which keeps the capability gating; see getHostLocalHostMoID for where the
// host comes from.
func getCnsVolumeAffinity(pv *v1.PersistentVolume, clusterFlavor cnstypes.CnsClusterFlavor,
	hostMoIDs map[string]string) *cnstypes.CnsVolumeAffinity {
	if clusterFlavor != cnstypes.CnsClusterFlavorWorkload || !IsCnsVolumeAffinityEnabled ||
		pv == nil || pv.Spec.CSI == nil || IsFileVolume(pv) {
		return nil
	}
	zones := getZonesFromNodeAffinityRules(pv)
	if len(zones) == 0 {
		return nil
	}
	affinity := &cnstypes.CnsVolumeAffinity{Zones: zones}
	if hostMoIDs != nil {
		if hostMoID := getHostLocalHostMoID(pv, hostMoIDs); hostMoID != "" {
			affinity.Host = &vimtypes.ManagedObjectReference{Type: "HostSystem", Value: hostMoID}
		}
	}
	return affinity
}

// getHostLocalHostMoID returns the MoID of the ESXi host backing a host-local PV, or ""
// when the PV is not host-local or its host is not known yet.
//
// Under the HostLocalStorage + PodVM v2 contract the PV node affinity names only the zone,
// and the backing host MoID is recorded on the PV instead: in the AnnESXiHostMoID volume
// attribute, set from the CreateVolume response and by CnsRegisterVolume, and in the
// AnnPodVMHostPinned annotation, set by CnsRegisterVolume. That recorded host is used as is.
//
// A legacy host-local PV names its host by kubernetes.io/hostname in its node affinity, and
// that node is resolved through hostMoIDs. A node that is not in the map yet leaves the
// host out and is never guessed; a later call with a fuller map adds it.
func getHostLocalHostMoID(pv *v1.PersistentVolume, hostMoIDs map[string]string) string {
	if pv.Spec.CSI != nil {
		if hostMoID := pv.Spec.CSI.VolumeAttributes[common.AnnESXiHostMoID]; hostMoID != "" {
			return hostMoID
		}
	}
	if hostMoID := pv.Annotations[common.AnnPodVMHostPinned]; hostMoID != "" {
		return hostMoID
	}
	if hostname := getHostnameFromNodeAffinityRules(pv); hostname != "" {
		return hostMoIDs[hostname]
	}
	return ""
}

// Based on the topology segments, this function locates
// the right VC for the given volume. If overlapping topology segments are found in nodeAffinity rules,
// error is returned.
func getVcHostFromTopologySegments(ctx context.Context, topologySegments []map[string][]string,
	volumeName string) (commontypes.FQDN, error) {
	log := logger.GetLogger(ctx)
	var vcHost commontypes.FQDN

	if len(topologySegments) == 0 {
		return commontypes.FQDN{}, logger.LogNewErrorf(log,
			"Invalid volume %s as it does not have node affinity rules", volumeName)
	}

	for _, topology := range topologySegments {

		vc, err := getVCForTopologySegments(ctx, topology)
		if err != nil {
			return commontypes.FQDN{}, logger.LogNewErrorf(log,
				"failed to get VC host and volume manager. Error %+v.", err)
		}

		if !vcHost.IsEmpty() && !vcHost.Equal(vc) {
			return commontypes.FQDN{}, logger.LogNewErrorf(log,
				"Found topology segments from 2 different VCs %s and %s."+
					"Error %+v.", vcHost, vc, err)
		}
		vcHost = commontypes.NewFQDN(vc)
	}

	log.Debugf("Identified VC %s from topology segments for volume %s", vcHost, volumeName)

	return vcHost, nil
}

// Given a VC, this method returns the volume manager for it to invoke CNS APIs.
func getVolManagerForVcHost(ctx context.Context, vc commontypes.FQDN,
	metadataSyncer *metadataSyncInformer) (volumes.Manager, error) {
	log := logger.GetLogger(ctx)

	// For WORKLOAD cluster type, return the single volumeManager since
	// volumeManagers map is not populated
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
		if metadataSyncer.volumeManager == nil {
			return nil, logger.LogNewErrorf(log,
				"volume manager not initialized for WORKLOAD cluster")
		}
		return metadataSyncer.volumeManager, nil
	}

	// For other cluster types (Vanilla, Guest), use the volumeManagers map
	cnsVolumeMgr, volMgrFound := metadataSyncer.volumeManagers[vc]
	if !volMgrFound {
		return nil, logger.LogNewErrorf(log,
			"could not get volume manager for the vCenter: %q", vc)
	}

	return cnsVolumeMgr, nil
}

// getVcHostAndVolumeManagerFromPvNodeAffinity returns VC host and the corresponding
// volume manager that can access the given volume on VC based on the nodeAffinity rules.
func getVcHostAndVolumeManagerFromPvNodeAffinity(ctx context.Context, pv *v1.PersistentVolume,
	metadataSyncer *metadataSyncInformer) (commontypes.FQDN, volumes.Manager, error) {
	log := logger.GetLogger(ctx)

	log.Debugf("Getting VC from topology segments for volume %s", pv.Name)

	topologySegments := getTopologySegmentsFromNodeAffinityRules(ctx, pv)
	vcHost, err := getVcHostFromTopologySegments(ctx, topologySegments, pv.Name)
	if err != nil {
		return commontypes.FQDN{}, nil, err
	}

	volManager, err := getVolManagerForVcHost(ctx, vcHost, metadataSyncer)
	if err != nil {
		return commontypes.FQDN{}, nil, err
	}

	return vcHost, volManager, nil
}

// getPVsInBoundAvailableOrReleasedForVc sends back all K8s volumes in "Bound", "Available"
// or "Released" states, associated with the given VC.
// In case of a multi VC setup, it will also filter out all the
// in-tree PVs as well as file share volumes.
// For all K8s volumes, the corresponding VC is looked up from the in-memory map.
// In case this info is not available, it is obtained from PV's nodeAffinity rules.
func getPVsInBoundAvailableOrReleasedForVc(ctx context.Context, metadataSyncer *metadataSyncInformer,
	vc commontypes.FQDN) ([]*v1.PersistentVolume, error) {

	log := logger.GetLogger(ctx)
	k8svolumes := make([]*v1.PersistentVolume, 0)

	// get all K8s volumes in "Bound", "Available" or "Released" states.
	allPvs, err := getPVsInBoundAvailableOrReleased(ctx, metadataSyncer)
	if err != nil {
		return nil, err
	}

	// For a single VC setup, send back all volumes.
	if len(metadataSyncer.configInfo.GetCfg().VirtualCenter) == 1 {
		return allPvs, nil
	}

	// PVs for which VC could not be found from in-memory map.
	leftOutPvs := make([]*v1.PersistentVolume, 0)

	for _, pv := range allPvs {
		// Check if the PV is an in-tree volume.
		if pv.Spec.CSI == nil {
			if intreevsphere.FromPV(pv) != nil {
				return nil, logger.LogNewErrorf(log,
					"In-tree volumes are not supported on a multi VC set up."+
						"Found in-tree volume %q.", pv.Name)
			}
			return nil, logger.LogNewErrorf(log,
				"Invalid PV %s with empty volume handle.", pv.Name)
		}

		if volumeInfoService == nil {
			return nil, logger.LogNewErrorf(log, "VolumeInfoService is not initialized.")
		}

		volumeID := pv.Spec.CSI.VolumeHandle
		// Look up VC from in-memory map.
		vCenter, err := volumeInfoService.GetvCenterForVolumeID(ctx, volumeID)
		if err != nil {
			log.Errorf("failed to get vCenter for the volumeID: %q with err=%+v", volumeID, err)
			leftOutPvs = append(leftOutPvs, pv)
			continue
		}

		if vc.Equal(vCenter) {
			k8svolumes = append(k8svolumes, pv)
		}
	}

	if len(leftOutPvs) != 0 {
		for _, volume := range leftOutPvs {
			if !IsFileVolume(volume) {
				// Try to locate the VC for all the left out PVs from their nodeAffinity rules.
				topologySegments := getTopologySegmentsFromNodeAffinityRules(ctx, volume)
				vCenter, err := getVcHostFromTopologySegments(ctx, topologySegments, volume.Name)
				if err != nil {
					log.Debugf("Failed to find which VC volume %+v belongs to from nodeAffinityRules",
						volume.Spec.CSI.VolumeHandle)
					continue
				}

				if vCenter == vc {
					k8svolumes = append(k8svolumes, volume)
				}
			}

		}
	}

	k8svolumeIDs := make([]string, 0)
	for _, volume := range k8svolumes {
		k8svolumeIDs = append(k8svolumeIDs, volume.Spec.CSI.VolumeHandle)
	}
	log.Debugf("List of K8s volumes for VC %s: %+v", vc, k8svolumeIDs)

	return k8svolumes, nil
}

// createVolumeOnMultiVc attempts to create a static volume on each VC until it gets SUCCESS.
// If while creating the volume, CNS returns CnsAlreadyRegisteredFault,
// it means that the volume does not need to be re-created.
func createVolumeOnMultiVc(ctx context.Context, pv *v1.PersistentVolume,
	metadataSyncer *metadataSyncInformer, volumeType string, metadataList []cnstypes.BaseCnsEntityMetadata,
	volumeHandle string) (commontypes.FQDN, volumes.Manager, error) {
	log := logger.GetLogger(ctx)

	vcconfigs, err := cnsvsphere.GetVirtualCenterConfigs(ctx, metadataSyncer.configInfo.GetCfg())
	if err != nil {
		return commontypes.FQDN{}, nil, logger.LogNewErrorf(log, "failed to get VirtualCenterConfigs. err: %v", err)
	}

	for _, vcconfig := range vcconfigs {
		log.Debugf("Attempting to create volume on VC %s", vcconfig.Host)
		volManager, err := getVolManagerForVcHost(ctx, vcconfig.Host, metadataSyncer)
		if err != nil {
			continue
		}
		err = createCnsVolume(ctx, pv, metadataSyncer, volManager, volumeType, vcconfig.Host, metadataList, volumeHandle)
		if err == nil {
			return vcconfig.Host, volManager, nil
		}
		log.Debugf("Failed to create volume %q on VC %s", volumeHandle, vcconfig.Host)
	}
	return commontypes.FQDN{}, nil, logger.LogNewErrorf(log,
		"Failed to create volume %s on any of the VCs", volumeHandle)
}

func generateEventOnPv(ctx context.Context, pv *v1.PersistentVolume,
	eventType string, failureReason string, errorMsg string) {
	log := logger.GetLogger(ctx)

	eventBroadcaster := record.NewBroadcaster()
	k8sClient, err := k8s.NewClient(ctx)
	if err != nil {
		log.Errorf("Failed to create k8s client. Err: %v", err)
		return
	}

	eventBroadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: k8sClient.CoreV1().Events("")})
	eventRecorder := eventBroadcaster.NewRecorder(scheme.Scheme, v1.EventSource{Component: syncerComponent})
	eventRecorder.Event(pv, eventType, failureReason, errorMsg)
}

func createCnsVolume(ctx context.Context, pv *v1.PersistentVolume,
	metadataSyncer *metadataSyncInformer, cnsVolumeMgr volumes.Manager, volumeType string,
	vcHost commontypes.FQDN, metadataList []cnstypes.BaseCnsEntityMetadata, volumeHandle string) error {
	log := logger.GetLogger(ctx)

	vcHostObj, vcHostObjFound := metadataSyncer.configInfo.GetCfg().VirtualCenter[vcHost]
	if !vcHostObjFound {
		return logger.LogNewErrorf(log,
			"Failed to find VC host for given volume: %q.", volumeHandle)
	}

	containerCluster := cnsvsphere.GetContainerCluster(clusterIDforVolumeMetadata,
		vcHostObj.User, metadataSyncer.clusterFlavor,
		metadataSyncer.configInfo.GetCfg().Global.ClusterDistribution)

	createSpec := &cnstypes.CnsVolumeCreateSpec{
		Name:       pv.Name,
		VolumeType: volumeType,
		Metadata: cnstypes.CnsVolumeMetadata{
			ContainerCluster:      containerCluster,
			ContainerClusterArray: []cnstypes.CnsContainerCluster{containerCluster},
			EntityMetadata:        metadataList,
			Affinity: getCnsVolumeAffinity(pv, metadataSyncer.clusterFlavor,
				getHostMoIDsForAffinity(ctx, metadataSyncer)),
		},
	}

	if volumeType == common.BlockVolumeType {
		createSpec.BackingObjectDetails = &cnstypes.CnsBlockBackingDetails{
			CnsBackingObjectDetails: cnstypes.CnsBackingObjectDetails{},
			BackingDiskId:           pv.Spec.CSI.VolumeHandle,
		}
	} else {
		createSpec.BackingObjectDetails = &cnstypes.CnsVsanFileShareBackingDetails{
			CnsFileBackingDetails: cnstypes.CnsFileBackingDetails{
				BackingFileId: pv.Spec.CSI.VolumeHandle,
			},
		}
	}
	log.Debugf("vSphere CSI Driver is creating volume %q with create spec %+v",
		pv.Name, spew.Sdump(createSpec))
	_, _, err := cnsVolumeMgr.CreateVolume(ctx, createSpec, nil)
	if err != nil {
		log.Errorf("Failed to create disk %s with error %+v", pv.Name, err)
		return err
	} else {
		log.Infof("vSphere CSI Driver has successfully marked volume: %q as the container volume.",
			pv.Spec.CSI.VolumeHandle)
		if len(metadataSyncer.configInfo.GetCfg().VirtualCenter) > 1 {
			// Create CNSVolumeInfo CR for the volume ID.
			err = volumeInfoService.CreateVolumeInfo(ctx, pv.Spec.CSI.VolumeHandle, vcHost.String())
			if err != nil {
				log.Errorf("Failed to store volumeID %q for vCenter %q in CNSVolumeInfo CR. Error: %+v",
					pv.Spec.CSI.VolumeHandle, vcHost, err)
				return err
			}
		}
	}
	return nil
}

func createMissingFileVolumeInfoCrs(ctx context.Context, metadataSyncer *metadataSyncInformer) {

	log := logger.GetLogger(ctx)

	// Get all K8s volumes in "Bound", "Available" or "Released" states.
	allPvs, err := getPVsInBoundAvailableOrReleased(ctx, metadataSyncer)
	if err != nil {
		log.Errorf("Failed to get PVs in the cluster. Err: %v", err)
		return
	}

	fileVolumes := make([]*v1.PersistentVolume, 0)
	for _, pv := range allPvs {
		if pv.Spec.CSI == nil {
			if intreevsphere.FromPV(pv) != nil {
				log.Errorf("In-tree volumes are not supported on a multi VC set up."+
					"Found in-tree volume %s.", pv.Name)
				return
			}
			log.Errorf("Invalid PV %s with empty volume handle.", pv.Name)
			return
		}
		// Check if the PV is a file volume.
		if IsFileVolume(pv) {
			fileVolumes = append(fileVolumes, pv)
		}
	}

	if len(fileVolumes) == 0 {
		log.Debugf("There are no file volumes on the cluster")
		return
	}

	fileVolumesWithMissingCrs := make([]*v1.PersistentVolume, 0)
	if volumeInfoService == nil {
		log.Errorf("VolumeInfoService is not initialized")
		return
	}

	for _, pv := range fileVolumes {
		crExists, err := volumeInfoService.VolumeInfoCrExistsForVolume(ctx, pv.Spec.CSI.VolumeHandle)
		if err != nil {
			log.Errorf("Failed to find VolumeInfo CR for volume %s."+
				"Error: %+v", pv.Spec.CSI.VolumeHandle, err)
			continue
		}
		// Create VolumeInfo CR if not found.
		if !crExists {
			fileVolumesWithMissingCrs = append(fileVolumesWithMissingCrs, pv)
		}
	}

	if len(fileVolumesWithMissingCrs) == 0 {
		log.Debugf("There are no missing volume info CRs for file volumes")
		return
	}

	// This is a best effort attempt.
	// If some of the PVs could not be created, it can be attempted in the next cycle.
	for _, pv := range fileVolumesWithMissingCrs {

		var metadataList []cnstypes.BaseCnsEntityMetadata
		pvMetadata := cnsvsphere.GetCnsKubernetesEntityMetaData(pv.Name, pv.GetLabels(), false,
			string(cnstypes.CnsKubernetesEntityTypePV), "", clusterIDforVolumeMetadata, nil)
		metadataList = append(metadataList, cnstypes.BaseCnsEntityMetadata(pvMetadata))

		_, _, err = createVolumeOnMultiVc(ctx, pv, metadataSyncer,
			common.FileVolumeType, metadataList, pv.Spec.CSI.VolumeHandle)
		if err == nil {
			if !isDynamicallyCreatedVolume(ctx, pv) {
				generateEventOnPv(ctx, pv, v1.EventTypeNormal,
					staticVolumeProvisioningSuccessReason, staticVolumeProvisioningSuccessMessage)
			}
		}
	}
}

func isDynamicallyCreatedVolume(ctx context.Context, pv *v1.PersistentVolume) bool {
	isdynamicCSIPV := false
	if pv.Spec.CSI != nil {
		_, isdynamicCSIPV = pv.Spec.CSI.VolumeAttributes[attribCSIProvisionerID]
	}
	return isdynamicCSIPV
}

func getPatchData(oldObj, newObj interface{}) ([]byte, error) {
	oldData, err := json.Marshal(oldObj)
	if err != nil {
		return nil, fmt.Errorf("marshal old object failed: %v", err)
	}
	newData, err := json.Marshal(newObj)
	if err != nil {
		return nil, fmt.Errorf("marshal new object failed: %v", err)
	}
	patchBytes, err := jsonpatch.CreateMergePatch(oldData, newData)
	if err != nil {
		return nil, fmt.Errorf("CreateMergePatch failed: %v", err)
	}
	return patchBytes, nil
}

// storagePolicyUsageConflictBackoff is the backoff used by UpdateStoragePolicyUsage when the
// StoragePolicyUsage CR is modified concurrently between the read and the patch.
var storagePolicyUsageConflictBackoff = wait.Backoff{
	Steps:    10,
	Duration: 50 * time.Millisecond,
	Factor:   1.5,
	Jitter:   0.2,
}

// PatchStoragePolicyUsage patches the StoragePolicyUsage CR based on old and new objects.
// The patch carries oldObj's resourceVersion, so the API server rejects it with a Conflict
// error if the CR was modified after oldObj was read. A Conflict is returned immediately
// (re-sending the same stale patch can never succeed); callers that compute newObj from
// oldObj should use UpdateStoragePolicyUsage, which re-reads and re-applies the change.
// Other errors are retried; a retry after a write that committed but lost its response
// returns a Conflict rather than applying the change twice.
func PatchStoragePolicyUsage(ctx context.Context, cnsOperatorClient client.Client,
	oldObj *storagepolicyusagev1alpha3.StoragePolicyUsage,
	newObj *storagepolicyusagev1alpha3.StoragePolicyUsage) error {
	_, err := patchStoragePolicyUsageWithRetries(ctx, cnsOperatorClient, oldObj, newObj)
	return err
}

// patchStoragePolicyUsageWithRetries sends the versioned patch from oldObj to newObj, resending
// the same patch on non-Conflict errors up to allowedRetriesToPatchStoragePolicyUsage times. The
// patch can never be applied twice since it carries oldObj's resourceVersion. retried reports
// whether an earlier attempt failed with a non-Conflict error; such an attempt may have committed
// before its response was lost, so a Conflict after it may be caused by this caller's own write.
func patchStoragePolicyUsageWithRetries(ctx context.Context, cnsOperatorClient client.Client,
	oldObj *storagepolicyusagev1alpha3.StoragePolicyUsage,
	newObj *storagepolicyusagev1alpha3.StoragePolicyUsage) (retried bool, err error) {
	log := logger.GetLogger(ctx)
	// Try to patch StoragePolicyUsage CR for allowedRetries times
	allowedRetries := allowedRetriesToPatchStoragePolicyUsage
	attempt := 0
	for {
		attempt++
		err = patchStoragePolicyUsageOnce(ctx, cnsOperatorClient, oldObj, newObj)
		if err == nil || apierrors.IsConflict(err) {
			return attempt > 1, err
		}
		if attempt >= allowedRetries {
			log.Errorf("failed to patch StoragePolicyUsage instance %q on namespace %q, Error: %+v",
				oldObj.Name, oldObj.Namespace, err)
			return true, err
		}
		log.Warnf("attempt %d, failed to patch StoragePolicyUsage instance %q on namespace %q with error %+v, "+
			"will retry...", attempt, oldObj.Name, oldObj.Namespace, err)
		time.Sleep(100 * time.Millisecond)
	}
}

// patchStoragePolicyUsageOnce sends a single status merge patch from oldObj to newObj that carries
// oldObj's resourceVersion, so the API server rejects it with a Conflict if the CR has changed.
func patchStoragePolicyUsageOnce(ctx context.Context, cnsOperatorClient client.Client,
	oldObj *storagepolicyusagev1alpha3.StoragePolicyUsage,
	newObj *storagepolicyusagev1alpha3.StoragePolicyUsage) error {
	log := logger.GetLogger(ctx)
	patch, err := getPatchData(oldObj, newObj)
	if err != nil {
		log.Errorf("error fetching PatchData StoragePolicyUsage CR. err: %v", err)
		return err
	}
	patch, err = addResourceVersion(patch, oldObj.ResourceVersion)
	if err != nil {
		log.Errorf("error adding resourceVersion to PatchData StoragePolicyUsage CR. err: %v", err)
		return err
	}
	err = cnsOperatorClient.Status().Patch(ctx, oldObj, client.RawPatch(apitypes.MergePatchType, patch))
	if apierrors.IsConflict(err) {
		log.Infof("StoragePolicyUsage instance %q on namespace %q was modified concurrently, "+
			"patch based on resourceVersion %q rejected", oldObj.Name, oldObj.Namespace, oldObj.ResourceVersion)
	} else if err == nil {
		log.Debugf("Successfully patched StoragePolicyUsage instance %q on namespace %q",
			oldObj.Name, oldObj.Namespace)
	}
	return err
}

// patchSnapshotUsedOnce writes only Used, including when quotaUsage was absent at
// the earlier GET. Retry belongs to the caller so it can re-read and recompute.
func patchSnapshotUsedOnce(ctx context.Context, cnsOperatorClient client.Client,
	spu *storagepolicyusagev1alpha3.StoragePolicyUsage, used *resource.Quantity) error {
	patch, err := json.Marshal(map[string]interface{}{"status": map[string]interface{}{
		"quotaUsage": map[string]interface{}{"used": used.String()}}})
	if err != nil {
		return err
	}
	return cnsOperatorClient.Status().Patch(ctx, spu.DeepCopy(), client.RawPatch(apitypes.MergePatchType, patch))
}

// patchMissingSnapshotCapacityAnnotation sets or removes the missing snapshot aggregated capacity
// annotation on the StoragePolicyUsage CR with a single merge patch.
func patchMissingSnapshotCapacityAnnotation(ctx context.Context, cnsOperatorClient client.Client,
	spu *storagepolicyusagev1alpha3.StoragePolicyUsage, missing bool) error {
	var value interface{}
	if missing {
		value = "true"
	}
	patch, err := json.Marshal(map[string]interface{}{"metadata": map[string]interface{}{
		"annotations": map[string]interface{}{common.MissingSnapshotAggregatedCapacity: value}}})
	if err != nil {
		return err
	}
	return cnsOperatorClient.Patch(ctx, spu.DeepCopy(), client.RawPatch(apitypes.MergePatchType, patch))
}

// UpdateStoragePolicyUsage applies mutate to the StoragePolicyUsage CR and patches its status
// with optimistic concurrency. spu must be a copy previously read from the API server; it is
// used for the first attempt. mutate receives a deep copy of the current CR to modify, and
// returns false to skip the patch. If the CR was modified concurrently, the latest copy is
// re-fetched into spu and mutate is re-applied to it, so relative changes (e.g. adding to
// Reserved/Used) are never lost. mutate may be called more than once.
// Transient (non-Conflict) patch errors are retried by resending the same versioned patch,
// which can never be applied twice. If a Conflict follows such an error, the earlier attempt
// may have committed before its response was lost, so an error is returned instead of
// re-running mutate, which could apply the change twice.
func UpdateStoragePolicyUsage(ctx context.Context, cnsOperatorClient client.Client,
	spu *storagepolicyusagev1alpha3.StoragePolicyUsage,
	mutate func(patched *storagepolicyusagev1alpha3.StoragePolicyUsage) bool) error {
	log := logger.GetLogger(ctx)
	key := apitypes.NamespacedName{Namespace: spu.Namespace, Name: spu.Name}
	first := true
	return retry.RetryOnConflict(storagePolicyUsageConflictBackoff, func() error {
		if !first {
			log.Infof("re-fetching StoragePolicyUsage instance %q on namespace %q after conflict",
				key.Name, key.Namespace)
			// Fetch into a fresh object so fields cleared on the server don't survive from the
			// stale copy, and so spu is left intact if the Get fails.
			latest := &storagepolicyusagev1alpha3.StoragePolicyUsage{}
			if err := cnsOperatorClient.Get(ctx, key, latest); err != nil {
				return err
			}
			*spu = *latest
		}
		first = false
		patched := spu.DeepCopy()
		if !mutate(patched) {
			return nil
		}
		retried, err := patchStoragePolicyUsageWithRetries(ctx, cnsOperatorClient, spu, patched)
		if retried && apierrors.IsConflict(err) {
			// Not wrapped, so RetryOnConflict does not re-run mutate.
			return fmt.Errorf("StoragePolicyUsage instance %q on namespace %q may have been updated by an "+
				"earlier attempt that failed with a transient error; not re-applying the change: %v",
				key.Name, key.Namespace, err)
		}
		return err
	})
}

// addResourceVersion sets the resource version for the patch obj
func addResourceVersion(patchBytes []byte, resourceVersion string) ([]byte, error) {
	var patchMap map[string]interface{}
	err := json.Unmarshal(patchBytes, &patchMap)
	if err != nil {
		return nil, fmt.Errorf("error unmarshalling patch: %v", err)
	}
	u := unstructured.Unstructured{Object: patchMap}
	a, err := meta.Accessor(&u)
	if err != nil {
		return nil, fmt.Errorf("error creating accessor: %v", err)
	}
	a.SetResourceVersion(resourceVersion)
	versionBytes, err := json.Marshal(patchMap)
	if err != nil {
		return nil, fmt.Errorf("error marshalling json patch: %v", err)
	}
	return versionBytes, nil
}

// hasClusterDistributionSet checks volume information obtained from CNS queryvolume API and check
// expected cluster distribution is set for specific clusterID in ContainerClusterArray associated with volume
// for Volumes Created from TKG Cluster, QueryVolume returns two entries for containerClusterArray
// one for clusterFlavor: "WORKLOAD" and clusterDistribution "SupervisorCluster" and
// another for clusterFlavor: "GUEST_CLUSTER" clusterDistribution: "TKGService"
func hasClusterDistributionSet(ctx context.Context, volume cnstypes.CnsVolume,
	clusterIDforVolumeMetadata string, expectedClusterDistribution string) bool {
	log := logger.GetLogger(ctx)
	for _, containerCluster := range volume.Metadata.ContainerClusterArray {
		if clusterIDforVolumeMetadata == containerCluster.ClusterId &&
			containerCluster.ClusterDistribution == expectedClusterDistribution {
			log.Debugf("Volume %s has cluster distribution set to %s",
				volume.Name, containerCluster.ClusterDistribution)
			return true
		}
	}
	return false
}

// generateVolumeAccessibleTopologyFromPVCAnnotation returns accessible topologies generated using
// PVC annotation "csi.vsphere.volume-accessible-topology".
//
// A Supervisor PVC with the cns.vmware.com/esxi-host-moid annotation was provisioned with
// HostLocalStorage + PodVM v2; its topology is built from the zone plus that host MoID
// (common.GuestAccessibleTopology). Every other PVC, including HostLocalStorage volumes,
// returns the annotation as is.
func generateVolumeAccessibleTopologyFromPVCAnnotation(claim *v1.PersistentVolumeClaim) (
	[]map[string]string, error) {
	if claim.Annotations[common.AttributeESXiHostMoID] != "" {
		return common.GuestAccessibleTopology(claim)
	}
	volumeAccessibleTopology := claim.Annotations[common.AnnVolumeAccessibleTopology]
	volumeAccessibleTopologyArray := make([]map[string]string, 0)
	err := json.Unmarshal([]byte(volumeAccessibleTopology), &volumeAccessibleTopologyArray)
	if err != nil {
		return nil, fmt.Errorf("failed to parse annotation: %q value %v from the claim: %q, namespace: %q. "+
			"err: %v", common.AnnVolumeAccessibleTopology, volumeAccessibleTopology,
			claim.Name, claim.Namespace, err)
	}
	return volumeAccessibleTopologyArray, nil
}

// translateTopologyHostKey returns a copy of segments with fromKey renamed to
// toKey. If keepHostKey is false, fromKey is dropped instead of renamed
// (used when the host-local FSS/capability is disabled, so a host-scoped
// key is never forwarded across the guest/supervisor boundary where the
// other side wouldn't recognize it, or would misinterpret its value).
// Segments without fromKey are returned unchanged.
func translateTopologyHostKey(segments map[string]string, fromKey, toKey string,
	keepHostKey bool) map[string]string {
	val, ok := segments[fromKey]
	if !ok {
		return segments
	}
	translated := make(map[string]string, len(segments))
	for k, v := range segments {
		if k != fromKey {
			translated[k] = v
		}
	}
	if keepHostKey {
		translated[toKey] = val
	}
	return translated
}

// vmOperatorAPIGroup is the API group for vmoperator VirtualMachine resources.
const vmOperatorAPIGroup = "vmoperator.vmware.com"

// hasVMOwnerRef checks if a PVC has an ownerReference pointing to a VirtualMachine.
// Returns true if any ownerReference has Kind=VirtualMachine and APIVersion
// contains the vmoperator.vmware.com API group.
func hasVMOwnerRef(pvc *v1.PersistentVolumeClaim) bool {
	if pvc == nil {
		return false
	}
	for _, ownerRef := range pvc.OwnerReferences {
		if ownerRef.Kind == "VirtualMachine" &&
			len(ownerRef.APIVersion) > len(vmOperatorAPIGroup) &&
			ownerRef.APIVersion[:len(vmOperatorAPIGroup)] == vmOperatorAPIGroup {
			return true
		}
	}
	return false
}

// handleVMOwnerRefChange detects changes in VM ownerRef between old and new PVC
// and calls the appropriate volume manager method to set or clear the
// keepAfterDeleteVm control flag. When clearing the flag, it also sets an
// annotation on the PVC to prevent repeated VSLM calls on syncer restarts.
//
// When a VM ownerRef is added → clear keepAfterDeleteVm (volume tied to VM lifecycle)
// When a VM ownerRef is removed (and PVC not being deleted) → set keepAfterDeleteVm
func handleVMOwnerRefChange(ctx context.Context, oldPvc, newPvc *v1.PersistentVolumeClaim,
	volumeID string, volumeManager volumes.Manager, k8sClient clientset.Interface) {
	log := logger.GetLogger(ctx)

	oldHasVMOwner := hasVMOwnerRef(oldPvc)
	newHasVMOwner := hasVMOwnerRef(newPvc)

	if oldHasVMOwner == newHasVMOwner {
		return
	}

	if newHasVMOwner {
		log.Infof("VM ownerRef added to PVC %s/%s; clearing keepAfterDeleteVm for volume %s",
			newPvc.Namespace, newPvc.Name, volumeID)
		if err := volumeManager.UnprotectVolumeFromVMDeletion(ctx, volumeID); err != nil {
			log.Errorf("Failed to clear keepAfterDeleteVm for volume %s (PVC %s/%s): %v",
				volumeID, newPvc.Namespace, newPvc.Name, err)
			return
		}
		// Set annotation to prevent repeated VSLM calls on syncer restarts
		if err := setVMDeleteProtectionClearedAnnotation(ctx, k8sClient, newPvc); err != nil {
			log.Errorf("Failed to set protection-cleared annotation on PVC %s/%s: %v",
				newPvc.Namespace, newPvc.Name, err)
		}
		return
	}

	if !newPvc.DeletionTimestamp.IsZero() {
		log.Debugf("VM ownerRef removed from PVC %s/%s but PVC has deletion timestamp; "+
			"skipping keepAfterDeleteVm restore for volume %s",
			newPvc.Namespace, newPvc.Name, volumeID)
		return
	}

	log.Infof("VM ownerRef removed from PVC %s/%s; setting keepAfterDeleteVm for volume %s",
		newPvc.Namespace, newPvc.Name, volumeID)
	if err := volumeManager.ProtectVolumeFromVMDeletion(ctx, volumeID); err != nil {
		log.Errorf("Failed to set keepAfterDeleteVm for volume %s (PVC %s/%s): %v",
			volumeID, newPvc.Namespace, newPvc.Name, err)
		return
	}
	// Remove the annotation since protection is restored
	if err := removeVMDeleteProtectionClearedAnnotation(ctx, k8sClient, newPvc); err != nil {
		log.Errorf("Failed to remove protection-cleared annotation from PVC %s/%s: %v",
			newPvc.Namespace, newPvc.Name, err)
	}
}

// setVMDeleteProtectionClearedAnnotation sets the annotation indicating that
// keepAfterDeleteVm has been cleared due to VM ownerRef presence.
func setVMDeleteProtectionClearedAnnotation(ctx context.Context, k8sClient clientset.Interface,
	pvc *v1.PersistentVolumeClaim) error {
	log := logger.GetLogger(ctx)
	if k8sClient == nil {
		return fmt.Errorf("k8sClient is nil")
	}

	// Fetch fresh PVC to avoid conflicts
	freshPVC, err := k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(ctx, pvc.Name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("failed to get PVC %s/%s: %v", pvc.Namespace, pvc.Name, err)
	}

	// Check if annotation is already set
	if freshPVC.Annotations != nil && freshPVC.Annotations[common.AnnVMDeleteProtectionCleared] == "true" {
		return nil
	}

	metav1.SetMetaDataAnnotation(&freshPVC.ObjectMeta, common.AnnVMDeleteProtectionCleared, "true")
	_, err = k8sClient.CoreV1().PersistentVolumeClaims(freshPVC.Namespace).Update(ctx, freshPVC, metav1.UpdateOptions{})
	if err != nil {
		return fmt.Errorf("failed to update PVC %s/%s: %v", freshPVC.Namespace, freshPVC.Name, err)
	}
	log.Infof("Set %s annotation on PVC %s/%s", common.AnnVMDeleteProtectionCleared, pvc.Namespace, pvc.Name)
	return nil
}

// removeVMDeleteProtectionClearedAnnotation removes the annotation when
// keepAfterDeleteVm protection is restored (VM ownerRef removed).
func removeVMDeleteProtectionClearedAnnotation(ctx context.Context, k8sClient clientset.Interface,
	pvc *v1.PersistentVolumeClaim) error {
	log := logger.GetLogger(ctx)
	if k8sClient == nil {
		return fmt.Errorf("k8sClient is nil")
	}

	// Fetch fresh PVC to avoid conflicts
	freshPVC, err := k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(ctx, pvc.Name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("failed to get PVC %s/%s: %v", pvc.Namespace, pvc.Name, err)
	}

	// Check if annotation exists
	if freshPVC.Annotations == nil || freshPVC.Annotations[common.AnnVMDeleteProtectionCleared] == "" {
		return nil
	}

	delete(freshPVC.Annotations, common.AnnVMDeleteProtectionCleared)
	_, err = k8sClient.CoreV1().PersistentVolumeClaims(freshPVC.Namespace).Update(ctx, freshPVC, metav1.UpdateOptions{})
	if err != nil {
		return fmt.Errorf("failed to update PVC %s/%s: %v", freshPVC.Namespace, freshPVC.Name, err)
	}
	log.Infof("Removed %s annotation from PVC %s/%s", common.AnnVMDeleteProtectionCleared, pvc.Namespace, pvc.Name)
	return nil
}

// clearKeepAfterDeleteVmForExistingPVC clears the keepAfterDeleteVm flag for
// a PVC that has a VM ownerRef but hasn't been processed yet (e.g., on CSI
// driver upgrade). This is called from pvcAdded to handle existing PVCs.
// Returns true if the flag was cleared, false otherwise.
func clearKeepAfterDeleteVmForExistingPVC(ctx context.Context, pvc *v1.PersistentVolumeClaim,
	volumeID string, volumeManager volumes.Manager, k8sClient clientset.Interface) bool {
	log := logger.GetLogger(ctx)

	// Skip if PVC doesn't have VM ownerRef
	if !hasVMOwnerRef(pvc) {
		return false
	}

	// Skip if already processed (annotation present)
	if pvc.Annotations != nil && pvc.Annotations[common.AnnVMDeleteProtectionCleared] == "true" {
		log.Debugf("PVC %s/%s already has protection-cleared annotation; skipping",
			pvc.Namespace, pvc.Name)
		return false
	}

	// Skip if PVC is being deleted
	if !pvc.DeletionTimestamp.IsZero() {
		log.Debugf("PVC %s/%s has deletion timestamp; skipping keepAfterDeleteVm clear",
			pvc.Namespace, pvc.Name)
		return false
	}

	log.Infof("Existing PVC %s/%s has VM ownerRef; clearing keepAfterDeleteVm for volume %s",
		pvc.Namespace, pvc.Name, volumeID)

	if err := volumeManager.UnprotectVolumeFromVMDeletion(ctx, volumeID); err != nil {
		log.Errorf("Failed to clear keepAfterDeleteVm for volume %s (PVC %s/%s): %v",
			volumeID, pvc.Namespace, pvc.Name, err)
		return false
	}

	// Set annotation to prevent repeated VSLM calls
	if err := setVMDeleteProtectionClearedAnnotation(ctx, k8sClient, pvc); err != nil {
		log.Errorf("Failed to set protection-cleared annotation on PVC %s/%s: %v",
			pvc.Namespace, pvc.Name, err)
	}

	return true
}

// restoreKeepAfterDeleteVmForDetachedPVC restores the keepAfterDeleteVm flag for
// a PVC that has the protection-cleared annotation but no longer has a VM ownerRef.
// This handles failed pvcUpdated events during upgrade/restart.
// Returns true if the flag was restored, false otherwise.
func restoreKeepAfterDeleteVmForDetachedPVC(ctx context.Context, pvc *v1.PersistentVolumeClaim,
	volumeID string, volumeManager volumes.Manager, k8sClient clientset.Interface) bool {
	log := logger.GetLogger(ctx)

	// Skip if PVC has VM ownerRef (protection should remain cleared)
	if hasVMOwnerRef(pvc) {
		return false
	}

	// Skip if annotation not present (nothing to restore)
	if pvc.Annotations == nil || pvc.Annotations[common.AnnVMDeleteProtectionCleared] != "true" {
		return false
	}

	// Skip if PVC is being deleted
	if !pvc.DeletionTimestamp.IsZero() {
		log.Debugf("PVC %s/%s has deletion timestamp; skipping keepAfterDeleteVm restore",
			pvc.Namespace, pvc.Name)
		return false
	}

	log.Infof("PVC %s/%s has protection-cleared annotation but no VM ownerRef; "+
		"restoring keepAfterDeleteVm for volume %s", pvc.Namespace, pvc.Name, volumeID)

	if err := volumeManager.ProtectVolumeFromVMDeletion(ctx, volumeID); err != nil {
		log.Errorf("Failed to restore keepAfterDeleteVm for volume %s (PVC %s/%s): %v",
			volumeID, pvc.Namespace, pvc.Name, err)
		return false
	}

	// Remove annotation since protection is restored
	if err := removeVMDeleteProtectionClearedAnnotation(ctx, k8sClient, pvc); err != nil {
		log.Errorf("Failed to remove protection-cleared annotation from PVC %s/%s: %v",
			pvc.Namespace, pvc.Name, err)
	}

	return true
}
