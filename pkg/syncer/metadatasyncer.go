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

package syncer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/davecgh/go-spew/spew"
	"github.com/fsnotify/fsnotify"
	"github.com/go-co-op/gocron"
	snapshotv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	cnstypes "github.com/vmware/govmomi/cns/types"
	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/informers"
	clientset "k8s.io/client-go/kubernetes"
	restclient "k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/config"

	"github.com/go-logr/zapr"
	apiextensionsclientset "k8s.io/apiextensions-api/pkg/client/clientset/clientset"
	cr_log "sigs.k8s.io/controller-runtime/pkg/log"
	cnsoperatorv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	storagepolicyv1alpha2 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagepolicy/v1alpha2"
	storagepolicyv1alpha3 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagepolicy/v1alpha3"
	sqperiodicsyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagequotaperiodicsync/v1alpha1"
	fvsapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/filevolume"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/migration"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/node"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/runtimeconfig"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/utils"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/utils/intreevsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco/k8sorchestrator"
	commoncotypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
	cnsfilevolumeclientv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsoperator/cnsfilevolumeclient/v1alpha1"
	triggercsifullsyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsoperator/triggercsifullsync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo"
	cnsvolumeinfov1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeoperationrequest"
	cnsvolumeoperationrequestv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeoperationrequest/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/csinodetopology"
	csinodetopologyv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/csinodetopology/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/featurestates"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/vsphereinfra"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/storagepool"
)

var (
	// volumeMigrationService holds the pointer to VolumeMigration instance.
	volumeMigrationService migration.VolumeMigrationService
	// volumeInfoService holds the pointer to VolumeInfo instance.
	volumeInfoService cnsvolumeinfo.VolumeInfoService
	// volumeTopologyService holds the pointer to ControllerTopologyService instance.
	volumeTopologyService commoncotypes.ControllerTopologyService
	// COInitParams stores the input params required for initiating the
	// CO agnostic orchestrator for the syncer container.
	COInitParams interface{}

	// MetadataSyncer instance for the syncer container.
	MetadataSyncer *metadataSyncInformer

	// Contains list of clusterComputeResourceMoIds on which supervisor cluster is deployed.
	clusterComputeResourceMoIds = make([]string, 0)
	clusterIDforVolumeMetadata  string

	// isSharedDiskEnabled is true if shared disks are supported on the supervisor cluster
	isSharedDiskEnabled bool

	// cnsvolumeoperationrequestInitialSyncComplete tracks whether the initial cache sync
	// for CnsVolumeOperationRequest informer is complete. This prevents quota double-counting
	// during syncer restarts when existing CRs trigger AddFunc events. int32 is used to avoid
	// race conditions by enabling atomic operation to set the value to 1 when the informer cache is synced.
	cnsvolumeoperationrequestInitialSyncComplete int32
	// nodeMgr stores the manager to interact with nodeVMs.
	nodeMgr node.Manager
	// IsPodVMOnStretchSupervisorFSSEnabled is true when PodVMOnStretchedSupervisor FSS is enabled.
	IsPodVMOnStretchSupervisorFSSEnabled bool
	// IsLinkedCloneSupportFSSEnabled is true when linked-clone-support FSS is enabled.
	IsLinkedCloneSupportFSSEnabled bool
	// IsVMPVCStoragePolicyMutabilityEnabled is true when the VM/PVC storage-policy mutability
	// feature is enabled. On the Supervisor this is driven solely by the
	// VMPVCStoragePolicyMutability WCP capability; on a Guest it additionally requires the paired
	// VMPVCStoragePolicyMutabilityFSS internal FSS. Callers must read this cached value rather than
	// calling IsFSSEnabled with either name directly: the capability name only resolves on the
	// Supervisor and the FSS name only resolves on a Guest, so a single hardcoded name silently
	// evaluates to false on the other flavor.
	IsVMPVCStoragePolicyMutabilityEnabled bool
	// IsCNSBatchRelocatePolicySyncEnabled is true when the CNS batch relocate policy sync is
	// enabled: on the Supervisor the CNSBatchRelocatePolicySync WCP capability (the
	// CnsVolumePolicySync controller); on a Guest additionally the paired
	// CNSBatchRelocatePolicySyncFSS internal FSS for guest item handling. It is read once at startup,
	// because each IsFSSEnabled check of a disabled late-enabled capability is a GET on the
	// Capabilities CR; when WCP enables the capability later, HandleLateEnablementOfCapability
	// restarts the syncer, which then reads it as true. On the Supervisor,
	// InitWorkloadPolicySyncCapabilities sets it before the CNS operator starts.
	// On a Guest, InitMetadataSyncer sets it.
	IsCNSBatchRelocatePolicySyncEnabled bool
	workloadPolicySyncCapsMu            sync.Mutex
	workloadPolicySyncCapsLatched       bool
	// IsCSITransactionSupportEnabled is true when csi-transaction-support FSS is enabled.
	IsCSITransactionSupportEnabled bool
	// IsMultipleClustersPerVsphereZoneFSSEnabled is true when supports_multiple_clusters_per_zone FSS is enabled
	IsMultipleClustersPerVsphereZoneFSSEnabled bool
	// IsCnsVolumeAffinityEnabled is true when the supports_cns_volume_affinity capability is
	// enabled. It is latched at startup: the syncer restarts when the capability flips to
	// enabled, so event handlers read this value instead of calling IsFSSEnabled, which
	// re-reads the capabilities CR on every call for late-enablement capabilities.
	IsCnsVolumeAffinityEnabled bool
	// IsHostLocalStorageEnabled is true when the supports_host_local_storage capability is
	// enabled. Together with IsCnsVolumeAffinityEnabled it lets the syncer send the host of
	// a host-local volume. It is latched at startup for the same reason.
	IsHostLocalStorageEnabled bool
	// ResourceAPIgroupPVC is an empty string as PVC belongs to the core resource group denoted by `""`.
	ResourceAPIgroupPVC = ""

	// ResourceAPIgroupSnapshot is API group for volume snapshot
	ResourceAPIgroupSnapshot = "snapshot.storage.k8s.io"

	// isStorageQuotaM2FSSEnabled is true if the Snapshot Storage Quota feature is enabled, false otherwise.
	isStorageQuotaM2FSSEnabled bool

	// IsWorkloadDomainIsolationSupported is true when Workload_Domain_Isolation_Supported FSS is enabled.
	IsWorkloadDomainIsolationSupported bool

	// IsVsanFileVolumeServiceEnabled is the effective vSAN File Volume / FVS gate for this
	// syncer process (exactly one cluster flavor applies):
	//   - Supervisor (workload): set from common.VsanFileVolumeService (supports_vsan_fileservice).
	//   - Guest: set to true only when both PVCSI internal FSS and supervisor capability
	//     are enabled: IsPVCSIFSSEnabled(VsanFileVolumeServiceSupportFSS) &&
	//     IsFSSEnabled(VsanFileVolumeServiceSupportFSS) (same keys as before).
	// When true, metadata syncer / full-sync skip FVS-backed volume CNS / CnsVolumeMetadata paths.
	IsVsanFileVolumeServiceEnabled bool

	// PeriodicSyncIntervalInMin the time interval to run sync for
	PeriodicSyncIntervalInMin time.Duration
)

const (
	ResourceKindPVC                      = "PersistentVolumeClaim"
	ResourceKindSnapshot                 = "VolumeSnapshot"
	PVCQuotaExtensionServiceName         = "volume.cns.vsphere.vmware.com"
	SnapQuotaExtensionServiceName        = "snapshot.cns.vsphere.vmware.com"
	VMExtensionServiceName               = "vmware-system-vmop-webhook-service"
	VMSnapshotExtensionServiceName       = "snapshot-vmware-system-vmop-webhook-service"
	PodVMQuotaExtensionServiceName       = "podvm.cns.vsphere.vmware.com"
	StorageQuotaPeriodicSyncInstanceName = "storage-quota-periodic-sync"
	FileVolumePrefix                     = "file:"
)

// newInformer returns uninitialized metadataSyncInformer.
func newInformer() *metadataSyncInformer {
	return &metadataSyncInformer{}
}

// InitWorkloadPolicySyncCapabilities latches the Workload capabilities that gate the
// CnsVolumePolicySync controller and VAC mutability once at startup and starts a
// HandleLateEnablementOfCapability watcher for whichever is currently disabled. Calling it before
// launching InitCnsOperator and InitMetadataSyncer ensures both goroutines see identical values
// instead of re-reading late-enabled capabilities independently.
func InitWorkloadPolicySyncCapabilities(ctx context.Context) {
	workloadPolicySyncCapsMu.Lock()
	defer workloadPolicySyncCapsMu.Unlock()
	if workloadPolicySyncCapsLatched {
		return
	}
	IsVMPVCStoragePolicyMutabilityEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
		common.VMPVCStoragePolicyMutability)
	if !IsVMPVCStoragePolicyMutabilityEnabled {
		go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx,
			cnstypes.CnsClusterFlavorWorkload, common.VMPVCStoragePolicyMutability, "", "")
	}
	IsCNSBatchRelocatePolicySyncEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
		common.CNSBatchRelocatePolicySync)
	if !IsCNSBatchRelocatePolicySyncEnabled {
		go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx,
			cnstypes.CnsClusterFlavorWorkload, common.CNSBatchRelocatePolicySync, "", "")
	}
	workloadPolicySyncCapsLatched = true
}

// getFullSyncIntervalInMin returns the FullSyncInterval.
// If environment variable FULL_SYNC_INTERVAL_MINUTES is set and valid,
// return the interval value read from environment variable.
// Otherwise, use the default value 30 minutes.
func getFullSyncIntervalInMin(ctx context.Context) int {
	log := logger.GetLogger(ctx)
	fullSyncIntervalInMin := defaultFullSyncIntervalInMin
	if v := os.Getenv("FULL_SYNC_INTERVAL_MINUTES"); v != "" {
		if value, err := strconv.Atoi(v); err == nil {
			if value <= 0 {
				log.Warnf("FullSync: fullSync interval set in env variable FULL_SYNC_INTERVAL_MINUTES %s "+
					"is equal or less than 0, will use the default interval", v)
			} else if value > defaultFullSyncIntervalInMin {
				log.Warnf("FullSync: fullSync interval set in env variable FULL_SYNC_INTERVAL_MINUTES %s "+
					"is larger than max value can be set, will use the default interval", v)
			} else {
				fullSyncIntervalInMin = value
				log.Infof("FullSync: fullSync interval is set to %d minutes", fullSyncIntervalInMin)
			}
		} else {
			log.Warnf("FullSync: fullSync interval set in env variable FULL_SYNC_INTERVAL_MINUTES %s "+
				"is invalid, will use the default interval", v)
		}
	}
	return fullSyncIntervalInMin
}

// getCBTSyncIntervalInMin returns the CBTSync interval in minutes.
// If environment variable CBT_SYNC_INTERVAL_MINUTES is set and valid (positive integer),
// return that value. Otherwise use defaultCBTSyncIntervalInMin.
func getCBTSyncIntervalInMin(ctx context.Context) int {
	log := logger.GetLogger(ctx)
	intervalInMin := defaultCBTSyncIntervalInMin
	if v := os.Getenv("CBT_SYNC_INTERVAL_MINUTES"); v != "" {
		if value, err := strconv.Atoi(v); err == nil {
			if value <= 0 {
				log.Warnf("CBTSync: interval set in env variable CBT_SYNC_INTERVAL_MINUTES %s "+
					"is equal or less than 0, will use the default interval", v)
			} else if value > defaultCBTSyncIntervalInMin {
				log.Warnf("CBTSync: interval set in env variable CBT_SYNC_INTERVAL_MINUTES %s "+
					"is larger than max value can be set, will use the default interval", v)
			} else {
				intervalInMin = value
				log.Infof("CBTSync: interval is set to %d minutes", intervalInMin)
			}
		} else {
			log.Warnf("CBTSync: interval set in env variable CBT_SYNC_INTERVAL_MINUTES %s "+
				"is invalid, will use the default interval", v)
		}
	}
	return intervalInMin
}

// getVolumeHealthIntervalInMin returns the VolumeHealthInterval.
// If environment variable VOLUME_HEALTH_STATUS_INTERVAL_MINUTES is set and valid,
// return the interval value read from environment variable.
// Otherwise, use the default value 5 minutes.
func getVolumeHealthIntervalInMin(ctx context.Context) int {
	log := logger.GetLogger(ctx)
	volumeHealthIntervalInMin := defaultVolumeHealthIntervalInMin
	if v := os.Getenv("VOLUME_HEALTH_INTERVAL_MINUTES"); v != "" {
		if value, err := strconv.Atoi(v); err == nil {
			if value <= 0 {
				log.Warnf("VolumeHealth: VolumeHealth interval set in env variable VOLUME_HEALTH_INTERVAL_MINUTES %s "+
					"is equal or less than 0, will use the default interval", v)
			} else {
				volumeHealthIntervalInMin = value
				log.Infof("VolumeHealth: VolumeHealth interval is set to %d minutes", volumeHealthIntervalInMin)
			}
		} else {
			log.Warnf("VolumeHealth: VolumeHealth interval set in env variable VOLUME_HEALTH_INTERVAL_MINUTES %s "+
				"is invalid, will use the default interval", v)
		}
	}
	return volumeHealthIntervalInMin
}

// getPVtoBackingDiskObjectIdIntervalInMin returns pv to backingdiskobjectid interval.
func getPVtoBackingDiskObjectIdIntervalInMin(ctx context.Context) int {
	log := logger.GetLogger(ctx)
	pvtoBackingDiskObjectIdIntervalInMin := defaultPVtoBackingDiskObjectIdIntervalInMin
	if v := os.Getenv("PV_TO_BACKINGDISKOBJECTID_INTERVAL_MINUTES"); v != "" {
		if value, err := strconv.Atoi(v); err == nil {
			if value <= 0 {
				log.Warnf("PVtoBackingDiskObjectId: PVtoBackingDiskObjectId interval set in env variable "+
					"PV_TO_BACKINGDISKOBJECTID_INTERVAL_MINUTES %s is equal or less than 0, will use the "+
					"default interval", v)
			} else {
				pvtoBackingDiskObjectIdIntervalInMin = value
				log.Infof("PVtoBackingDiskObjectId: PVtoBackingDiskObjectId interval is set to %d minutes",
					pvtoBackingDiskObjectIdIntervalInMin)
			}
		} else {
			log.Warnf("PVtoBackingDiskObjectId: PVtoBackingDiskObjectId interval set in env variable "+
				"PV_TO_BACKINGDISKOBJECTID_INTERVAL_MINUTES %s is invalid, will use the default interval", v)
		}
	}
	return pvtoBackingDiskObjectIdIntervalInMin
}

// csiNodeRegistrationRequired reports whether the syncer must watch Nodes to create CSINodes.
// PodVM v2 needs the same watcher as PodVMOnStretchedSupervisor: a VirtualNode has no spherelet
// to register it, so without this no VirtualNode CSINode is ever created and no PodVM v2 volume
// can be published. One call covers both capabilities; calling InitializeCSINodes twice would
// install duplicate Node handlers.
func csiNodeRegistrationRequired(ctx context.Context, podVMOnStretchedSupervisor bool,
	co commonco.COCommonInterface) bool {
	return podVMOnStretchedSupervisor || co.IsPodVMV2EnabledAtStartup(ctx)
}

// InitMetadataSyncer initializes the Metadata Sync Informer.
func InitMetadataSyncer(ctx context.Context, clusterFlavor cnstypes.CnsClusterFlavor,
	configInfo *cnsconfig.ConfigurationInfo) error {
	log := logger.GetLogger(ctx)
	cr_log.SetLogger(zapr.NewLogger(log.Desugar()))
	var err error
	log.Infof("Initializing MetadataSyncer")
	metadataSyncer := newInformer()
	MetadataSyncer = metadataSyncer
	metadataSyncer.configInfo = configInfo

	isStorageQuotaM2FSSEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.StorageQuotaM2)
	// Create the kubernetes client from config.
	k8sClient, err := k8s.NewClient(ctx)
	if err != nil {
		log.Errorf("Creating Kubernetes client failed. Err: %v", err)
		return err
	}

	// Initialize the k8s orchestrator interface.
	metadataSyncer.coCommonInterface, err = commonco.GetContainerOrchestratorInterface(ctx,
		common.Kubernetes, clusterFlavor, COInitParams)
	if err != nil {
		log.Errorf("Failed to create CO agnostic interface. Error: %v", err)
		return err
	}
	metadataSyncer.clusterFlavor = clusterFlavor
	clusterIDforVolumeMetadata = configInfo.GetCfg().Global.ClusterID
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
		isSharedDiskEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.SharedDiskFss)
		if !configInfo.GetCfg().Global.InsecureFlag && configInfo.GetCfg().Global.CAFile != cnsconfig.SupervisorCAFilePath {
			log.Warnf("Invalid CA file: %q is set in the vSphere Config Secret. "+
				"Setting correct CA file: %q", configInfo.GetCfg().Global.CAFile, cnsconfig.SupervisorCAFilePath)
			configInfo.GetCfg().Global.CAFile = cnsconfig.SupervisorCAFilePath
		}
		if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.TKGsHA) {
			clusterComputeResourceMoIds, _, err = common.GetClusterComputeResourceMoIds(ctx)
			if err != nil {
				log.Errorf("failed to get clusterComputeResourceMoIds. err: %v", err)
				return err
			}
			if len(clusterComputeResourceMoIds) > 0 {
				if configInfo.GetCfg().Global.SupervisorID == "" {
					return logger.LogNewError(log, "supervisor-id is not set in the vsphere-config-secret")
				}
			}
			clusterIDforVolumeMetadata = configInfo.GetCfg().Global.SupervisorID
		}
		IsPodVMOnStretchSupervisorFSSEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
			common.PodVMOnStretchedSupervisor)
		if csiNodeRegistrationRequired(ctx, IsPodVMOnStretchSupervisorFSSEnabled,
			commonco.ContainerOrchestratorUtility) {
			// Start watching on nodes to create CSINodes, if not already present.
			err = commonco.ContainerOrchestratorUtility.InitializeCSINodes(ctx)
			if err != nil {
				return logger.LogNewErrorf(log, "failed to initialize CSINodes creation. Error: %+v", err)
			}
		}

		// Check if finalizer is added on CnsFileVolumeClient CRs, if not then add a finalizer.
		// We want to protect CnsFileVolumeClient from getting abruptly deleted, as it is being used
		// in CnsFileAccessConfig CR. So, in case of upgrade we will add finalizer if it is missing.
		err = addFinalizerOnCnsFileVolumeClientCRs(ctx)
		if err != nil {
			log.Errorf("Failed to add finalizer on CnsFileVolumeClient CRs. Error: %v", err)
			return err
		}

		// Currently we are checking if capability workload-domain-isolation is enabled or not.
		// If it is not enabled, then we are checking its value in capabilities CR after every 2 mins
		// and once it gets enabled, we restart the CSI syncer container on supervisor.
		// NOTE: We can add other capabilities here when similar functionality is required. For
		// workload-domain-isolation feature we are restarting the container when capability changes
		// dynamically from false to true, but for other features instead of restarting CSI container,
		// if possible we can implement some init() function which can initialize required things when
		// capability value changes from false to true.
		IsWorkloadDomainIsolationSupported = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
			common.WorkloadDomainIsolation)
		if !IsWorkloadDomainIsolationSupported {
			// Workload_Domain_Isolation_Supported Capability is disabled
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, clusterFlavor,
				common.WorkloadDomainIsolation,
				"", "")
		} else {
			// Workload_Domain_Isolation_Supported Capability is enabled, checking if FSS is set as enabled
			// This is required for backward compatibility of released TKR versions on newer version of supervisor
			// we are already enabling FSS in HandleLateEnablementOfCapability, this code block is required to cover a case
			// when capability gets enabled but container is not running or driver is installed with capability
			// already enabled on supervisor cluster
			IsWorkloadDomainIsolationFSSEnabled :=
				commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.WorkloadDomainIsolationFSS)
			if !IsWorkloadDomainIsolationFSSEnabled {
				// if workload-domain-isolation FSS is not enabled in config-map, update config-map is set this FSS
				// as true
				err = commonco.ContainerOrchestratorUtility.EnableFSS(ctx, common.WorkloadDomainIsolationFSS)
				if err != nil {
					log.Errorf("failed to enable CNS-CSI FSS %q, err: %+v",
						common.WorkloadDomainIsolationFSS, err)
					os.Exit(1)
				}
			}
			volumeTopologyService, err = commonco.ContainerOrchestratorUtility.InitTopologyServiceInController(ctx)
			if err != nil {
				log.Errorf("failed to init topology manager. err: %v", err)
				return err
			}
			log.Infof("Successfully initialized Topology service in syncer")
		}
		IsLinkedCloneSupportFSSEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
			common.LinkedCloneSupport)
		if !IsLinkedCloneSupportFSSEnabled {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx,
				clusterFlavor, common.LinkedCloneSupport, "", "")
		}
		IsCSITransactionSupportEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
			common.FCDTransactionSupport)
		if !IsCSITransactionSupportEnabled {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, clusterFlavor,
				common.FCDTransactionSupport, "", "")
		}
		IsMultipleClustersPerVsphereZoneFSSEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
			common.MultipleClustersPerVsphereZone)
		if !IsMultipleClustersPerVsphereZoneFSSEnabled {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, clusterFlavor,
				common.MultipleClustersPerVsphereZone, "", "")
		}
		if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
			common.WCPMobilityNonDisruptiveImport) {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, clusterFlavor,
				common.WCPMobilityNonDisruptiveImport, "", "")
		}
		// HostLocalStorageSupport gates host-local volume registration via CNSRegisterVolume. If the
		// capability is not enabled yet (e.g. VC upgraded before the supervisor), poll the capabilities
		// CR and restart the syncer container when it flips to enabled so the feature becomes active.
		IsHostLocalStorageEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
			common.HostLocalStorageSupport)
		if !IsHostLocalStorageEnabled {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, clusterFlavor,
				common.HostLocalStorageSupport, "", "")
		}
		// CnsVolumeAffinity gates sending the volume affinity to CNS. If the capability is not
		// enabled yet (e.g. VC upgraded before the supervisor), poll the capabilities CR and restart
		// the syncer container when it flips to enabled so the feature becomes active.
		IsCnsVolumeAffinityEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
			common.CnsVolumeAffinity)
		if !IsCnsVolumeAffinityEnabled {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, clusterFlavor,
				common.CnsVolumeAffinity, "", "")
		}
		// PodVMV2Support selects, at startup, the VirtualNode host-ownership inventory and the
		// CSINode topology keys for VirtualNodes. Restart the syncer when it flips to enabled.
		// Keyed on the latched startup value so this decision cannot disagree with the one the
		// orchestrator already made; see IsPodVMV2EnabledAtStartup.
		if !commonco.ContainerOrchestratorUtility.IsPodVMV2EnabledAtStartup(ctx) {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, clusterFlavor,
				common.PodVMV2Support, "", "")
		}
		if !isSharedDiskEnabled {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx,
				clusterFlavor, common.SharedDiskFss, "", "")
		}
		if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.VSphereDPLPModernApp) {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx,
				clusterFlavor, common.VSphereDPLPModernApp, "", "")
		}
		if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
			common.SupportsSnapServiceLocalProtection) {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx,
				clusterFlavor, common.SupportsSnapServiceLocalProtection, "", "")
		}
		// Only the capability can turn on later. The attached-volume-snapshot-protection FSS is read at
		// startup by the code that uses it, and takes effect on restart.
		isAttachedDiskSnapshotCapabilityEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
			common.SupportsAttachedDiskSnapshotProtection)
		if !isAttachedDiskSnapshotCapabilityEnabled {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx,
				clusterFlavor, common.SupportsAttachedDiskSnapshotProtection, "", "")
		}
		IsVsanFileVolumeServiceEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
			common.VsanFileVolumeService)
		if !IsVsanFileVolumeServiceEnabled {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, clusterFlavor,
				common.VsanFileVolumeService, "", "")
		}
		InitWorkloadPolicySyncCapabilities(ctx)
		if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.SupportsExposingStoragePolicyAttributes) {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, clusterFlavor,
				common.SupportsExposingStoragePolicyAttributes, "", "")
		} else {
			// SupportsExposingStoragePolicyAttributes is enabled — start the shared
			// vSphere inventory watcher used by ClusterSPI and InfraSPI controllers.
			// Fail now if there is no vCenter instance; the watcher then gets the current instance on each
			// session, as a reload replaces it.
			if _, vcErr := cnsvsphere.GetCurrentVirtualCenterInstance(ctx, configInfo); vcErr != nil {
				return logger.LogNewErrorf(log, "failed to get vCenter instance for inventory watcher: %v", vcErr)
			}
			vsphereinfra.StartInventoryWatcher(ctx, func(ctx context.Context) (*cnsvsphere.VirtualCenter, error) {
				return cnsvsphere.GetCurrentVirtualCenterInstance(ctx, configInfo)
			})
		}
		if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.SupportsPerNamespaceNetworkProviders) {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, clusterFlavor,
				common.SupportsPerNamespaceNetworkProviders, "", "")
		}
		if IsVsanFileVolumeServiceEnabled {
			fvsScheme := runtime.NewScheme()
			if err = fvsapis.AddToScheme(fvsScheme); err != nil {
				return logger.LogNewErrorf(log, "failed to add FileVolume API types to scheme: %v", err)
			}
			restConfig, cfgErr := config.GetConfig()
			if cfgErr != nil {
				return logger.LogNewErrorf(log, "failed to get Kubernetes config for FileVolume client: %v", cfgErr)
			}
			metadataSyncer.fileVolumeClient, err = client.New(restConfig, client.Options{Scheme: fvsScheme})
			if err != nil {
				return logger.LogNewErrorf(log, "failed to create FileVolume client: %v", err)
			}
			log.Info("Initialized FileVolume client for volume health")
		}
	}

	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorGuest {
		// If workload-domain-isolation FSS is not enabled on guest cluster, then check the capabilities CR in
		// supervisor cluster every 2 mins to check if there is a change in Workload_Domain_Isolation_Supported
		// capability value from false to true. If so, restart the CSI controller container on guest.
		// NOTE: We can add other capabilities here when similar functionality is required. For
		// workload-isolation-domain feature we are restarting the container when capability changes dynamically from
		// false to true, but for other features instead of restarting CSI container, if possible we can implement
		// some init() function which can initialize required things when capability value changes from false to true.
		if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.WorkloadDomainIsolationFSS) {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, clusterFlavor,
				common.WorkloadDomainIsolation,
				metadataSyncer.configInfo.GetCfg().GC.Port, metadataSyncer.configInfo.GetCfg().GC.Endpoint)
		}
		linkedClonePVCSIFSS := commonco.ContainerOrchestratorUtility.IsPVCSIFSSEnabled(ctx, common.LinkedCloneSupportFSS)
		linkedCloneCapability := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.LinkedCloneSupportFSS)
		IsLinkedCloneSupportFSSEnabled = linkedClonePVCSIFSS && linkedCloneCapability
		// Start the late enablement watcher only if the PVCSI internal FSS is enabled, but the current supervisor
		// capability is disabled.
		if linkedClonePVCSIFSS && !linkedCloneCapability {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx,
				clusterFlavor, common.LinkedCloneSupport,
				metadataSyncer.configInfo.GetCfg().GC.Port, metadataSyncer.configInfo.GetCfg().GC.Endpoint)
		}
		vsanFilePVCSIFSS := commonco.ContainerOrchestratorUtility.IsPVCSIFSSEnabled(
			ctx, common.VsanFileVolumeServiceSupportFSS)
		vsanFileServiceEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(
			ctx, common.VsanFileVolumeServiceSupportFSS)
		IsVsanFileVolumeServiceEnabled = vsanFilePVCSIFSS && vsanFileServiceEnabled
		if vsanFilePVCSIFSS && !vsanFileServiceEnabled {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx,
				clusterFlavor, common.VsanFileVolumeService,
				metadataSyncer.configInfo.GetCfg().GC.Port, metadataSyncer.configInfo.GetCfg().GC.Endpoint)
		}
		// vks-register-volume is effective only when the pvCSI FSS is true and the paired Supervisor
		// capability is activated. If the guest is upgraded before the Supervisor (or VC), the pvCSI FSS
		// is on but the capability is off, so the VKSRegisterVolume controller does not start. Watch the
		// capability and restart the syncer when it turns on, so the feature starts once the Supervisor
		// is upgraded with the capability enabled.
		vksRegisterVolumePVCSIFSS := commonco.ContainerOrchestratorUtility.IsPVCSIFSSEnabled(
			ctx, common.VKSRegisterVolume)
		vksRegisterVolumeEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(
			ctx, common.VKSRegisterVolume)
		if vksRegisterVolumePVCSIFSS && !vksRegisterVolumeEnabled {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx,
				clusterFlavor, common.WCPFeatureStateAssociatedWithPVCSI[common.VKSRegisterVolume],
				metadataSyncer.configInfo.GetCfg().GC.Port, metadataSyncer.configInfo.GetCfg().GC.Endpoint)
		}
		// Resolve the VM/PVC storage-policy mutability feature using the pvCSI FSS name. The
		// capability name used on the Supervisor is not a key in the guest internal FSS ConfigMap,
		// so it must not be passed to IsPVCSIFSSEnabled/IsFSSEnabled here.
		vacPolicyMutabilityPVCSIFSS := commonco.ContainerOrchestratorUtility.IsPVCSIFSSEnabled(
			ctx, common.VMPVCStoragePolicyMutabilityFSS)
		vacPolicyMutabilityCapability := commonco.ContainerOrchestratorUtility.IsFSSEnabled(
			ctx, common.VMPVCStoragePolicyMutabilityFSS)
		IsVMPVCStoragePolicyMutabilityEnabled = vacPolicyMutabilityPVCSIFSS && vacPolicyMutabilityCapability
		// Start the late enablement watcher only if the PVCSI internal FSS is enabled, but the
		// current supervisor capability is disabled.
		if vacPolicyMutabilityPVCSIFSS && !vacPolicyMutabilityCapability {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx,
				clusterFlavor, common.VMPVCStoragePolicyMutability,
				metadataSyncer.configInfo.GetCfg().GC.Port, metadataSyncer.configInfo.GetCfg().GC.Endpoint)
		}
		// The guest policy sync feature needs the pvCSI FSS and the Supervisor capability. As with
		// VM/PVC storage-policy mutability, both are looked up by the pvCSI FSS name, which
		// IsFSSEnabled maps to the capability on the Supervisor.
		policySyncPVCSIFSS := commonco.ContainerOrchestratorUtility.IsPVCSIFSSEnabled(
			ctx, common.CNSBatchRelocatePolicySyncFSS)
		policySyncCapability := commonco.ContainerOrchestratorUtility.IsFSSEnabled(
			ctx, common.CNSBatchRelocatePolicySyncFSS)
		IsCNSBatchRelocatePolicySyncEnabled = policySyncPVCSIFSS && policySyncCapability
		// Start the late enablement watcher only if the pvCSI FSS is enabled, but the current
		// Supervisor capability is disabled.
		if policySyncPVCSIFSS && !policySyncCapability {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx,
				clusterFlavor, common.CNSBatchRelocatePolicySync,
				metadataSyncer.configInfo.GetCfg().GC.Port, metadataSyncer.configInfo.GetCfg().GC.Endpoint)
		}
		// Full-sync backfill and the CSINodeTopology reconciler read the HostLocalStorage + PodVM v2
		// check from cached capabilities, and the reconciler latches it at startup. Restart the syncer
		// when a capability it still needs is enabled, so a guest upgraded before its Supervisor picks it up.
		for _, capability := range commonco.HostLocalStorageAndPodVMV2CapabilitiesToWatchInGuest(ctx,
			commonco.ContainerOrchestratorUtility) {
			go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx,
				clusterFlavor, capability,
				metadataSyncer.configInfo.GetCfg().GC.Port, metadataSyncer.configInfo.GetCfg().GC.Endpoint)
		}
	}

	// Initialize cnsDeletionMap used by Full Sync.
	cnsDeletionMap = make(map[commontypes.FQDN]map[string]bool)
	// Initialize pvMissingLabeledMap used by Full Sync.
	pvMissingLabeledMap = make(map[commontypes.FQDN]map[string]bool)
	// Initialize cnsCreationMap used by Full Sync.
	cnsCreationMap = make(map[commontypes.FQDN]map[string]bool)
	// Initialize volumeOperationsLock map
	volumeOperationsLockMapMu.Lock()
	volumeOperationsLock = make(map[commontypes.FQDN]*sync.Mutex)
	volumeOperationsLockMapMu.Unlock()
	// Initialize volumeInfoCrDeletionMap used by Full Sync.
	volumeInfoCrDeletionMap = make(map[commontypes.FQDN]map[string]bool)

	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorGuest {
		if err := metadataSyncer.configureGuestSupervisor(ctx, metadataSyncer.configInfo.GetCfg(),
			k8s.GetRestClientConfigForSupervisor, cnsconfig.GetSupervisorNamespace); err != nil {
			return err
		}
		metadataSyncer.guestClient = k8sClient

		// Warm up the cached snapshot clients so the first delete event / full sync does not pay the
		// creation cost. Non-fatal: getCachedSnapshotClients lazily (re)creates and caches them on
		// first use if this fails.
		if _, _, _, snapErr := getCachedSnapshotClients(ctx, metadataSyncer.guestSupervisor); snapErr != nil {
			log.Warnf("InitMetadataSyncer: failed to pre-create snapshot clients; "+
				"will create on first use. Err: %v", snapErr)
		}
	} else if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
		// Initialize volume manager with vcenter credentials
		vcconfig, err := cnsvsphere.GetVirtualCenterConfig(ctx, configInfo.GetCfg())
		var vCenter *cnsvsphere.VirtualCenter
		if err == nil {
			vCenter, err = cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
		}
		if err != nil {
			return err
		}
		err = vCenter.ConnectCns(ctx)
		if err != nil {
			return logger.LogNewErrorf(log, "error while connecting cns. err=%v", err)
		}
		vCenter.Config.ReloadVCConfigForNewClient = true
		metadataSyncer.host = vCenter.Config.Host

		initFullSyncStateForHost(metadataSyncer.host)

		volumeManager, err := volumes.GetManager(ctx, vCenter,
			nil, false, false, false, metadataSyncer.clusterFlavor,
			configInfo.GetCfg().Global.SupervisorID, configInfo.GetCfg().Global.ClusterDistribution)
		if err != nil {
			return logger.LogNewErrorf(log, "failed to create an instance of volume manager. err=%v", err)
		}
		metadataSyncer.volumeManager = volumeManager

		// Initialize a CnsOperator client for supervisor-mode operations
		// (e.g. CNSVolumeInfo and StoragePolicyUsage patches during
		// VMPVCStoragePolicyMutability storage-policy migrations).
		k8sConfig, err := k8s.GetKubeConfig(ctx)
		if err != nil {
			return logger.LogNewErrorf(log, "failed to get Kubernetes config for CnsOperator client. Err: %v", err)
		}
		metadataSyncer.cnsOperatorClient, err = k8s.NewClientForGroup(ctx, k8sConfig, cnsoperatorv1alpha1.GroupName)
		if err != nil {
			return logger.LogNewErrorf(log, "failed to create CnsOperator client for WCP mode. Err: %v", err)
		}

		// Initialize supervisor client for PVC annotation updates (e.g., VM delete protection).
		metadataSyncer.supervisorClient, err = k8s.NewSupervisorClient(ctx, k8sConfig)
		if err != nil {
			return logger.LogNewErrorf(log, "failed to create supervisorClient for WCP mode. Err: %v", err)
		}

		if metadataSyncer.coCommonInterface.IsFSSEnabled(ctx, common.CSISVFeatureStateReplication) {
			svParams, ok := COInitParams.(k8sorchestrator.K8sSupervisorInitParams)
			if !ok {
				return fmt.Errorf("expected orchestrator params of type K8sSupervisorInitParams, got %T instead",
					COInitParams)
			}
			go func() {
				err := featurestates.StartSvFSSReplicationService(ctx, svParams.SupervisorFeatureStatesConfigInfo.Name,
					svParams.SupervisorFeatureStatesConfigInfo.Namespace)
				if err != nil {
					log.Errorf("error starting supervisor FSS ReplicationService. Error: %+v", err)
					os.Exit(1)
				}
			}()
		}
		if IsPodVMOnStretchSupervisorFSSEnabled {
			log.Info("Loading CnsVolumeInfo Service to persist mapping for VolumeID to storage policy info")
			volumeInfoService, err = cnsvolumeinfo.InitVolumeInfoService(ctx)
			if err != nil {
				return logger.LogNewErrorf(log, "error initializing volumeInfoService. Error: %+v", err)
			}
			if volumeInfoService != nil {
				log.Infof("Successfully initialized VolumeInfoService")
			}
			err = initCnsVolumeOperationRequestCRInformer(ctx, k8sConfig)
			if err != nil {
				return logger.LogNewErrorf(log, "failed to start CnsVolumeOperationRequest informer on %q instances. Error: %v",
					cnsvolumeoperationrequest.CRDSingular, err)
			}
			isStorageQuotaM2Enabled := metadataSyncer.coCommonInterface.IsFSSEnabled(ctx, common.StorageQuotaM2)
			if isStorageQuotaM2Enabled {
				// Start snapshot Used reconciliation from the shared CnsVolumeInfo informer.
				if err := startSnapshotSPUReconciler(ctx); err != nil {
					log.Errorf("failed to start snapshot %s Used reconciler. Error: %v",
						storagepolicyv1alpha3.CRDSingular, err)
					os.Exit(1)
				}
			}
		}

	} else {
		// code block only applicable to Vanilla
		// Initialize volume manager with vcenter credentials for Vanilla flavor
		vcconfigs, err := cnsvsphere.GetVirtualCenterConfigs(ctx, configInfo.GetCfg())
		if err != nil {
			return logger.LogNewErrorf(log, "failed to get VirtualCenterConfigs. err: %v", err)
		}
		metadataSyncer.volumeManagers = make(map[commontypes.FQDN]volumes.Manager)
		var multivCenterTopologyDeployment bool
		if len(vcconfigs) > 1 {
			multivCenterTopologyDeployment = true
		}
		for _, vcconfig := range vcconfigs {
			vcconfig.ReloadVCConfigForNewClient = true
			vCenter, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
			if err != nil {
				return logger.LogNewErrorf(log, "failed to get vCenterInstance for vCenter Host: %q, err: %v",
					vcconfig.Host, err)
			}
			volumeManager, err := volumes.GetManager(ctx, vCenter,
				nil, false, true,
				multivCenterTopologyDeployment, metadataSyncer.clusterFlavor, configInfo.GetCfg().Global.ClusterID,
				configInfo.GetCfg().Global.ClusterDistribution)
			if err != nil {
				return logger.LogNewErrorf(log, "failed to create an instance of volume manager. err=%v", err)
			}

			metadataSyncer.volumeManagers[vcconfig.Host] = volumeManager
			initFullSyncStateForHost(vcconfig.Host)
		}
		// If it is a multi VC deployment, initialize volumeInfoService
		if len(vcconfigs) > 1 && volumeInfoService == nil {
			volumeInfoService, err = cnsvolumeinfo.InitVolumeInfoService(ctx)
			if err != nil {
				return logger.LogNewErrorf(log, "error initializing volumeInfoService. Error: %+v", err)
			}
		}
		// Add informer on CSINodeTopology instances and update metadataSyncer.topologyVCMap parameter.
		nodeMgr = node.GetManager(ctx)
		k8sConfig, err := k8s.GetKubeConfig(ctx)
		if err != nil {
			return logger.LogNewErrorf(log, "failed to get kubeconfig with error: %v", err)
		}
		metadataSyncer.topologyVCMap = make(map[string]map[commontypes.FQDN]struct{})
		err = startTopologyCRInformer(ctx, k8sConfig)
		if err != nil {
			return logger.LogNewErrorf(log, "failed to start informer on %q instances. Error: %v",
				csinodetopology.CRDSingular, err)
		}
	}

	cfgPath := cnsconfig.GetConfigPath(ctx)
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		log.Errorf("failed to create fsnotify watcher. err=%v", err)
		return err
	}
	go func() {
		for {
			log.Debugf("Waiting for event on fsnotify watcher")
			select {
			case event, ok := <-watcher.Events:
				if !ok {
					return
				}
				log.Debugf("fsnotify event: %q", event.String())
				if event.Op&fsnotify.Remove == fsnotify.Remove {
					if clusterFlavor != cnstypes.CnsClusterFlavorWorkload &&
						clusterFlavor != cnstypes.CnsClusterFlavorGuest {
						// Only Vanilla Code block
						reloadConfigErr := ReloadConfiguration(metadataSyncer, false)
						if reloadConfigErr == nil {
							log.Infof("Successfully reloaded configuration from: %q", cfgPath)
						} else {
							log.Errorf("failed to reload configuration will retry again in 5 seconds. err: %+v", reloadConfigErr)
						}
					} else {
						for {
							reloadConfigErr := ReloadConfiguration(metadataSyncer, false)
							if reloadConfigErr == nil {
								log.Infof("Successfully reloaded configuration from: %q", cfgPath)
								break
							}
							log.Errorf("failed to reload configuration will retry again in 5 seconds. err: %+v", reloadConfigErr)
							time.Sleep(5 * time.Second)
						}
					}
				}
				// Handling create event for reconnecting to VC when ca file is
				// rotated. In Supervisor cluster, ca file gets rotated at the path
				// /etc/vmware/wcp/tls/vmca.pem. WCP handles ca file rotation by
				// creating a /etc/vmware/wcp/tls/vmca.pem.tmp file with new
				// contents, then rename it back to /etc/vmware/wcp/tls/vmca.pem.
				// For such operations, fsnotify handles the event as a CREATE
				// event. The conditions below also ensures that the event is for
				// the expected ca file path.
				// When the CA bundle is a ConfigMap volume, a rotation shows up as a Create of the
				// volume's ..data symlink instead (see runtimeconfig.IsCAFileRotation).
				runtimeconfig.HandleCAFileEvent(ctx, event, func() error {
					return ReloadConfiguration(metadataSyncer, true)
				})
			case err, ok := <-watcher.Errors:
				if !ok {
					log.Errorf("fsnotify error: %+v", err)
					return
				}
			}
			log.Debugf("fsnotify event processed")
		}
	}()
	cfgDirPath := filepath.Dir(cfgPath)
	log.Infof("Adding watch on path: %q", cfgDirPath)
	err = watcher.Add(cfgDirPath)
	if err != nil {
		log.Errorf("failed to watch on path: %q. err=%v", cfgDirPath, err)
		return err
	}
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
		caFileDirPath := filepath.Dir(cnsconfig.SupervisorCAFilePath)
		log.Infof("Adding watch on path: %q", caFileDirPath)
		err = watcher.Add(caFileDirPath)
		if err != nil {
			log.Errorf("failed to watch on path: %q. err=%v", caFileDirPath, err)
			return err
		}
		// Reconnect when the vCenter credentials change, and reload when the vSAN file volume
		// settings change. Both are no-ops unless the runtime config FSS is on.
		err = runtimeconfig.StartReloading(ctx, configInfo.GetCfg(), syncerReloader{metadataSyncer})
		if err != nil {
			return logger.LogNewErrorf(log, "failed to watch the runtime configuration sources. err=%v", err)
		}
	}

	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorGuest {
		log.Infof("Adding watch on path: %q", cnsconfig.DefaultpvCSIProviderPath)
		err = watcher.Add(cnsconfig.DefaultpvCSIProviderPath)
		if err != nil {
			log.Errorf("failed to watch on path: %q. err=%v", cnsconfig.DefaultpvCSIProviderPath, err)
			return err
		}
	}

	// Set up kubernetes resource listeners for metadata syncer.
	metadataSyncer.k8sInformerManager = k8s.NewInformer(ctx, k8sClient)

	// Initialize listers BEFORE registering listeners. This ensures that when
	// pvcAdded is called, it can look up PVs via pvLister without nil panics.
	metadataSyncer.pvLister = metadataSyncer.k8sInformerManager.GetPVLister()
	metadataSyncer.pvcLister = metadataSyncer.k8sInformerManager.GetPVCLister()
	metadataSyncer.podLister = metadataSyncer.k8sInformerManager.GetPodLister()

	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload ||
		metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorVanilla {
		// Full sync backfills attachment VM identity after upgrades. Supervisor
		// CBT and workload-type reconciliation also reuse this informer.
		metadataSyncer.k8sInformerManager.InitVolumeAttachmentInformer()
		metadataSyncer.vaLister = metadataSyncer.k8sInformerManager.GetVolumeAttachmentLister()
	}

	// Register PV listener first, then PVC listener. This ordering ensures that
	// when pvcAdded runs during informer sync, the PV cache is already populated.
	err = metadataSyncer.k8sInformerManager.AddPVListener(
		ctx,
		func(obj interface{}) {
			pvAdded(obj, metadataSyncer)
		}, // Add.
		func(oldObj interface{}, newObj interface{}) { // Update.
			pvUpdated(oldObj, newObj, metadataSyncer)
		},
		func(obj interface{}) { // Delete.
			pvDeleted(obj, metadataSyncer)
		})
	if err != nil {
		return logger.LogNewErrorf(log, "failed to listen on PVs. Error: %v", err)
	}
	err = metadataSyncer.k8sInformerManager.AddPVCListener(
		ctx,
		func(obj interface{}) { // Add.
			pvcAdded(obj, metadataSyncer)
		},
		func(oldObj interface{}, newObj interface{}) { // Update.
			pvcUpdated(oldObj, newObj, metadataSyncer)
		},
		func(obj interface{}) { // Delete.
			pvcDeleted(obj, metadataSyncer)
		})
	if err != nil {
		return logger.LogNewErrorf(log, "failed to listen on PVCs. Error: %v", err)
	}
	// Storage-policy migration discovery gets its own PVC listener. Each
	// listener is processed by its own goroutine, so a backlog in pvcUpdated
	// does not delay starting the migration watchers. Only Supervisor PVCs
	// carry the Mobility Operator migration annotations.
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
		err = metadataSyncer.k8sInformerManager.AddPVCListener(
			ctx,
			nil, // Add.
			func(oldObj interface{}, newObj interface{}) { // Update.
				pvcUpdatedForMigration(oldObj, newObj, metadataSyncer)
			},
			func(obj interface{}) { // Delete.
				pvcDeletedForMigration(obj)
			})
		if err != nil {
			return logger.LogNewErrorf(log, "failed to listen on PVCs for storage policy migration. Error: %v", err)
		}
	}
	err = metadataSyncer.k8sInformerManager.AddPodListener(
		ctx,
		func(obj interface{}) { // Add.
			podAdded(obj, metadataSyncer)
		},
		func(oldObj interface{}, newObj interface{}) { // Update.
			podUpdated(oldObj, newObj, metadataSyncer)
		},
		func(obj interface{}) { // Delete.
			podDeleted(obj, metadataSyncer)
		})
	if err != nil {
		return logger.LogNewErrorf(log, "failed to listen on pods. Error: %v", err)
	}

	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorGuest &&
		metadataSyncer.coCommonInterface.IsFSSEnabled(ctx, common.ImprovedVolumeVisibility) {
		snapshotterClient, err := k8s.NewSnapshotterClient(ctx)
		if err != nil {
			return logger.LogNewErrorf(log, "failed to create snapshotter client. Error: %v", err)
		}

		metadataSyncer.k8sInformerManager.SetSnapshotInformerFactory(snapshotterClient)
		err = metadataSyncer.k8sInformerManager.AddSnapshotListener(
			ctx, nil, nil,
			func(obj any) {
				snapshotDeleted(obj, metadataSyncer)
			})
		if err != nil {
			return logger.LogNewErrorf(log, "failed to listen on snapshot delete events. Error: %v", err)
		}
	}

	stopCh := metadataSyncer.k8sInformerManager.Listen()
	if stopCh == nil {
		return logger.LogNewError(log, "Failed to sync informer caches")
	}
	log.Infof("Initialized metadata syncer")
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorGuest {
		stopPolicySync := startGuestPolicySync(ctx, stopCh, IsCNSBatchRelocatePolicySyncEnabled,
			IsVMPVCStoragePolicyMutabilityEnabled, func(ctx context.Context) {
				runGuestPolicySync(ctx, metadataSyncer, guestPolicySyncVACServed, cnsconfig.GetSupervisorNamespace,
					guestPVCPatchOnce(k8sClient.CoreV1().RESTClient()), common.DefaultFeatureEnablementCheckInterval)
			})
		defer stopPolicySync()
	}

	// Recover migration watchers for existing PVCs with migration annotations.
	// This ensures that migration watchers are properly started after syncer restart.
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
		initMigrationWatchersOnStartup(ctx, metadataSyncer)
	}

	fullSyncTicker := time.NewTicker(time.Duration(getFullSyncIntervalInMin(ctx)) * time.Minute)
	defer fullSyncTicker.Stop()
	// Trigger full sync.
	// If TriggerCsiFullSync feature gate is enabled, use TriggerCsiFullSync to
	// trigger full sync. If not, directly invoke full sync methods.
	if metadataSyncer.coCommonInterface.IsFSSEnabled(ctx, common.TriggerCsiFullSync) {
		log.Infof("%q feature flag is enabled. Using TriggerCsiFullSync API to trigger full sync",
			common.TriggerCsiFullSync)
		// Get a config to talk to the apiserver.
		restConfig, err := config.GetConfig()
		if err != nil {
			log.Errorf("failed to get Kubernetes config. Err: %+v", err)
			return err
		}

		cnsOperatorClient, err := k8s.NewClientForGroup(ctx, restConfig, cnsoperatorv1alpha1.GroupName)
		if err != nil {
			log.Errorf("Failed to create CnsOperator client. Err: %+v", err)
			return err
		}
		go func() {
			for ; true; <-fullSyncTicker.C {
				ctx, log = logger.GetNewContextWithLogger()
				log.Infof("periodic fullSync is triggered")
				triggerCsiFullSyncInstance, err := getTriggerCsiFullSyncInstance(ctx, cnsOperatorClient)
				if err != nil {
					log.Warnf("Unable to get the trigger full sync instance. Err: %+v", err)
					continue
				}

				// Update TriggerCsiFullSync instance if full sync is not already in progress
				if triggerCsiFullSyncInstance.Status.InProgress {
					log.Info("There is a full sync already in progress. Ignoring this current cycle of periodic full sync")
				} else if !triggerCsiFullSyncInstance.Status.InProgress &&
					triggerCsiFullSyncInstance.Spec.TriggerSyncID != triggerCsiFullSyncInstance.Status.LastTriggerSyncID {
					log.Info("FullSync is already triggered. Ignoring this current cycle of periodic full sync")
				} else {
					triggerCsiFullSyncInstance.Spec.TriggerSyncID = triggerCsiFullSyncInstance.Spec.TriggerSyncID + 1
					err = updateTriggerCsiFullSyncInstance(ctx, cnsOperatorClient, triggerCsiFullSyncInstance)
					if err != nil {
						log.Errorf("Failed to update TriggerCsiFullSync instance: %+v to increment the TriggerFullSyncId. "+
							"Error: %v", triggerCsiFullSyncInstance, err)
					} else {
						log.Infof("Incremented TriggerSyncID from %d to %d as part of periodic run to trigger full sync",
							triggerCsiFullSyncInstance.Spec.TriggerSyncID-1, triggerCsiFullSyncInstance.Spec.TriggerSyncID)
					}
				}
			}
		}()
	} else {
		log.Infof("%q feature flag is not enabled. Using the traditional way to directly invoke full sync",
			common.TriggerCsiFullSync)

		go func() {
			for ; true; <-fullSyncTicker.C {
				log.Infof("fullSync is triggered")
				if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorGuest {
					err := PvcsiFullSync(ctx, metadataSyncer)
					if err != nil {
						log.Infof("pvCSI full sync failed with error: %+v", err)
					}
				} else if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
					err := CsiFullSync(ctx, metadataSyncer, metadataSyncer.configInfo.GetCfg().Global.VCenterIP)
					if err != nil {
						log.Infof("CSI full sync failed with error: %+v", err)
					}
				} else {
					if len(metadataSyncer.configInfo.GetCfg().VirtualCenter) == 1 {
						err := CsiFullSync(ctx, metadataSyncer, metadataSyncer.configInfo.GetCfg().Global.VCenterIP)
						if err != nil {
							log.Infof("CSI full sync failed with error: %+v", err)
						}
					} else {
						vcconfigs, err := cnsvsphere.GetVirtualCenterConfigs(ctx, metadataSyncer.configInfo.GetCfg())
						if err != nil {
							log.Errorf("Failed to get all virtual configs for CSI full sync. Error: %+v", err)
						}

						log.Debugf("Starting full sync for Multi VC setup with %d VCs", len(vcconfigs))
						createMissingFileVolumeInfoCrs(ctx, metadataSyncer)

						var csiFulSyncWg sync.WaitGroup
						for _, vc := range vcconfigs {
							csiFulSyncWg.Add(1)
							vCenter := vc
							go func() {
								defer csiFulSyncWg.Done()
								// TODO: Create/delete volumeInfo CRs if it was missed by metadatasyncer.
								err := CsiFullSync(ctx, metadataSyncer, vCenter.Host)
								if err != nil {
									log.Infof("CSI full sync failed with error: %+v for VC %s", err, vCenter.Host)
								}
							}()
						}
						csiFulSyncWg.Wait()
					}
				}
			}
		}()
	}

	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload &&
		metadataSyncer.coCommonInterface.IsFSSEnabled(ctx, common.CSI_Backup_API) {
		cbtSyncTicker := time.NewTicker(time.Duration(getCBTSyncIntervalInMin(ctx)) * time.Minute)
		defer cbtSyncTicker.Stop()
		go func() {
			for range cbtSyncTicker.C {
				ctx, log = logger.GetNewContextWithLogger()
				log.Infof("periodic CBTSync is triggered")
				runPeriodicCBTSync(ctx, metadataSyncer)
			}
		}()
	}

	// Trigger get pv to backingDiskObjectId mapping on vanilla cluster
	pvToBackingDiskObjectIdFSSEnabled := metadataSyncer.coCommonInterface.IsFSSEnabled(ctx,
		common.PVtoBackingDiskObjectIdMapping)
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorVanilla && pvToBackingDiskObjectIdFSSEnabled {
		pvToBackingDiskObjectIdMappingTicker := time.NewTicker(time.Duration(
			getPVtoBackingDiskObjectIdIntervalInMin(ctx)) * time.Minute)
		defer pvToBackingDiskObjectIdMappingTicker.Stop()

		var pvToBackingDiskObjectIdSupportCheck bool
		vcconfigs, err := cnsvsphere.GetVirtualCenterConfigs(ctx, configInfo.GetCfg())
		if err != nil {
			return logger.LogNewErrorf(log, "failed to get VirtualCenterConfigs. err: %v", err)
		}
		var pvToBackingDiskObjectIdSupportedByVc bool
		for _, vcconfig := range vcconfigs {
			vCenter, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
			if err != nil {
				return logger.LogNewErrorf(log, "failed to get vCenterInstance for vCenter Host: %q, err: %v", vcconfig.Host, err)
			}
			// All VCs in the deployment must support PV to Backing Disk Object ID feature.
			pvToBackingDiskObjectIdSupportedByVc = common.CheckPVtoBackingDiskObjectIdSupport(ctx, vCenter)
			if !pvToBackingDiskObjectIdSupportedByVc {
				pvToBackingDiskObjectIdSupportCheck = false
				break
			} else {
				pvToBackingDiskObjectIdSupportCheck = true
			}
		}

		if pvToBackingDiskObjectIdSupportCheck {
			go func() {
				for ; true; <-pvToBackingDiskObjectIdMappingTicker.C {
					ctx, log = logger.GetNewContextWithLogger()
					log.Info("get pv to backingDiskObjectId mapping is triggered")

					vcconfigs, err := cnsvsphere.GetVirtualCenterConfigs(ctx, configInfo.GetCfg())
					if err != nil {
						log.Error(log, "failed to get VirtualCenterConfigs. err: %v", err)
						return
					}
					// Update mapping for all VCs.
					for _, vcconfig := range vcconfigs {
						csiGetPVtoBackingDiskObjectIdMapping(ctx, k8sClient, metadataSyncer, vcconfig.Host)
					}

				}
			}()
		}
	}

	volumeHealthTicker := time.NewTicker(time.Duration(getVolumeHealthIntervalInMin(ctx)) * time.Minute)
	defer volumeHealthTicker.Stop()

	// Trigger get volume health status.
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
		go func() {
			for ; true; <-volumeHealthTicker.C {
				ctx, log = logger.GetNewContextWithLogger()
				log.Infof("getVolumeHealthStatus is triggered")
				csiGetVolumeHealthStatus(ctx, k8sClient, metadataSyncer)
			}
		}()
		if IsPodVMOnStretchSupervisorFSSEnabled {
			// Trigger StoragePolicyQuota reconciler to handle add/delete event on StoragePolicyQuota.
			storageQuotaEnablementTicker := time.NewTicker(common.DefaultFeatureEnablementCheckInterval)
			defer storageQuotaEnablementTicker.Stop()
			go func() {
				for ; true; <-storageQuotaEnablementTicker.C {
					ctx, log = logger.GetNewContextWithLogger()
					if err := initStoragePolicyQuotaReconciler(ctx, metadataSyncer); err != nil {
						log.Warnf("Error while initializing StoragePolicyQuota reconciler. Err:%+v. "+
							"Retry will be triggered at %v",
							err, time.Now().Add(common.DefaultFeatureEnablementCheckInterval))
						continue
					}
					break
				}
			}()
			isStorageQuotaM2Enabled := metadataSyncer.coCommonInterface.IsFSSEnabled(ctx, common.StorageQuotaM2)
			if isStorageQuotaM2Enabled {
				// start periodic sync for storage quota
				err := initStorageQuotaPeriodicSync(ctx, metadataSyncer)
				if err != nil {
					log.Errorf("initStorageQuotaPeriodicSync: Failed to initialize the storagequota "+
						"periodic sync, with error Error: %v", err)
					os.Exit(1)
				}
			}
		}
	}
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorGuest {
		volumeHealthEnablementTicker := time.NewTicker(common.DefaultFeatureEnablementCheckInterval)
		defer volumeHealthEnablementTicker.Stop()
		// Trigger volume health reconciler.
		go func() {
			for ; true; <-volumeHealthEnablementTicker.C {
				ctx, log := logger.GetNewContextWithLogger()
				if err := initVolumeHealthReconciler(ctx, k8sClient, metadataSyncer); err != nil {
					log.Warnf("Error while initializing volume health reconciler. Err:%+v. Retry will be triggered at %v",
						err, time.Now().Add(common.DefaultFeatureEnablementCheckInterval))
					continue
				}
				break
			}
		}()

		volumeResizeEnablementTicker := time.NewTicker(common.DefaultFeatureEnablementCheckInterval)
		defer volumeResizeEnablementTicker.Stop()
		// Trigger resize reconciler.
		go func() {
			for ; true; <-volumeResizeEnablementTicker.C {
				ctx, log := logger.GetNewContextWithLogger()
				if err := initResizeReconciler(ctx, k8sClient, metadataSyncer); err != nil {
					log.Warnf("Error while initializing volume resize reconciler. Err:%+v. Retry will be triggered at %v",
						err, time.Now().Add(common.DefaultFeatureEnablementCheckInterval))
					continue
				}
				break
			}
		}()
	}

	<-stopCh
	return nil
}

// addFinalizerOnCnsFileVolumeClientCRs checks and adds finalizer on CnsFileVolumeClient CRs if it is missing.
func addFinalizerOnCnsFileVolumeClientCRs(ctx context.Context) error {
	log := logger.GetLogger(ctx).WithOptions()
	cfg, err := config.GetConfig()
	if err != nil {
		msg := fmt.Sprintf("Failed to get config. Err: %+v", err)
		log.Error(msg)
		return err
	}
	apiextensionsClientSet, err := apiextensionsclientset.NewForConfig(cfg)
	if err != nil {
		log.Errorf("failed to create Kubernetes client using config. Err: %+v", err)
		return err
	}
	_, err = apiextensionsClientSet.ApiextensionsV1().CustomResourceDefinitions().Get(ctx,
		"cnsfilevolumeclients.cns.vmware.com", metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			log.Infof("CR instance cnsfilevolumeclients.cns.vmware.com is not registered. " +
				"skipping to add finalizer on CNSFileVolumeClient Instances")
			return nil
		} else {
			log.Errorf("failed to check if CnsFileAccessConfig CR is registered. Err: %v", err)
			return err
		}
	}
	cnsOperatorClient, err := k8s.NewClientForGroup(ctx, cfg, cnsoperatorv1alpha1.GroupName)
	if err != nil {
		log.Errorf("failed to create CnsOperator client. Err: %+v", err)
		return err
	}
	// Get the list of all CnsFileVolumeClient CRs from all supervisor namespaces.
	cnsFileVolumeClientList := &cnsfilevolumeclientv1alpha1.CnsFileVolumeClientList{}
	err = cnsOperatorClient.List(ctx, cnsFileVolumeClientList)
	if err != nil {
		log.Errorf("failed to list CnsFileVolumeClient CRs from all supervisor namespaces. Error: %+v",
			err)
		return err
	}

	for _, cnsFileVolumeClient := range cnsFileVolumeClientList.Items {
		// If cnsFileVolumeClient instance is marked for deletion, then no need to add finalizer
		if cnsFileVolumeClient.DeletionTimestamp == nil {
			cnsFinalizerExists := false
			// Check if finalizer already exists.
			for _, finalizer := range cnsFileVolumeClient.Finalizers {
				if finalizer == cnsoperatortypes.CNSFinalizer {
					cnsFinalizerExists = true
					break
				}
			}
			if !cnsFinalizerExists {
				// Add finalizer.
				cnsFileVolumeClient.Finalizers = append(cnsFileVolumeClient.Finalizers,
					cnsoperatortypes.CNSFinalizer)
				err = cnsOperatorClient.Update(ctx, &cnsFileVolumeClient)
				if err != nil {
					log.Errorf("failed to update CnsFileVolumeClient instance: %q on namespace: %q. Error: %+v",
						cnsFileVolumeClient.Name, cnsFileVolumeClient.Namespace, err)
					return err
				}
				log.Infof("successfully added finalizer on CnsFileVolumeClient instance: %q on namespace: %q",
					cnsFileVolumeClient.Name, cnsFileVolumeClient.Namespace)
			}
		}
	}
	return nil
}

func initStorageQuotaPeriodicSync(ctx context.Context, metadataSyncer *metadataSyncInformer) error {
	log := logger.GetLogger(ctx).WithOptions()
	if int(PeriodicSyncIntervalInMin.Minutes()) == 0 {
		log.Info("initStorageQuotaPeriodicSync: sync interval is set to 0, " +
			"will skip the Periodic Sync for storage quota")
		return nil
	}
	// create storagequotaperiodicsync CR

	log.Info("initStorageQuotaPeriodicSync: Initialize the storage quota periodic sync")
	restConfig, err := config.GetConfig()
	if err != nil {
		log.Errorf("initStorageQuotaPeriodicSync: failed to get Kubernetes config. Err: %+v", err)
		return err
	}
	cnsOperatorClient, err := k8s.NewClientForGroup(ctx, restConfig, cnsoperatorv1alpha1.GroupName)
	if err != nil {
		log.Errorf("initStorageQuotaPeriodicSync: failed to create CnsOperator client. Err: %+v", err)
		return err
	}
	sqPeriodicSync := &sqperiodicsyncv1alpha1.StorageQuotaPeriodicSync{
		ObjectMeta: metav1.ObjectMeta{
			Name:      StorageQuotaPeriodicSyncInstanceName,
			Namespace: common.GetCSINamespace(),
		},
		Spec: sqperiodicsyncv1alpha1.StorageQuotaPeriodicSyncSpec{
			SyncIntervalInMinutes: int(PeriodicSyncIntervalInMin.Minutes()),
		},
	}

	err = cnsOperatorClient.Get(ctx, k8stypes.NamespacedName{
		Namespace: sqPeriodicSync.Namespace,
		Name:      sqPeriodicSync.Name},
		sqPeriodicSync)
	if err != nil {
		if apierrors.IsNotFound(err) {
			log.Info("initStorageQuotaPeriodicSync: StorageQuotaPeriodicSync CR not found, create new instance")
			if err := cnsOperatorClient.Create(ctx, sqPeriodicSync); err != nil {
				msg := fmt.Sprintf("initStorageQuotaPeriodicSync: failed to create StorageQuotaPeriodicSync:"+
					" %q/%q. Error: %v",
					sqPeriodicSync.Namespace, sqPeriodicSync.Name, err)
				log.Error(msg)
				return err
			}
			err = cnsOperatorClient.Get(ctx, k8stypes.NamespacedName{
				Namespace: sqPeriodicSync.Namespace,
				Name:      sqPeriodicSync.Name},
				sqPeriodicSync)
			if err != nil {
				log.Errorf("initStorageQuotaPeriodicSync: failed to fetch StorageQuotaPeriodicSync instance "+
					" with name %q Error: %+v",
					StorageQuotaPeriodicSyncInstanceName, err)
				return err
			}
		} else {
			log.Errorf("initStorageQuotaPeriodicSync: failed to fetch StorageQuotaPeriodicSync instance"+
				" with name %q Error: %+v",
				StorageQuotaPeriodicSyncInstanceName, err)
			return err
		}
	}
	if sqPeriodicSync.Spec.SyncIntervalInMinutes != int(PeriodicSyncIntervalInMin.Minutes()) {
		rawPatch := client.MergeFromWithOptions(
			sqPeriodicSync.DeepCopy(),
			client.MergeFromWithOptimisticLock{})
		oldInterval := sqPeriodicSync.Spec.SyncIntervalInMinutes

		sqPeriodicSync.Spec.SyncIntervalInMinutes = int(PeriodicSyncIntervalInMin.Minutes())
		err = cnsOperatorClient.Patch(ctx, sqPeriodicSync, rawPatch)
		if err != nil {
			log.Errorf("initStorageQuotaPeriodicSync: failed to patch StorageQuotaPeriodicSync instance"+
				" with name %q Error: %+v",
				StorageQuotaPeriodicSyncInstanceName, err)
			sqPeriodicSync.Spec.SyncIntervalInMinutes = oldInterval
			log.Infof("initStorageQuotaPeriodicSync: Initializing periodic sync with previous interval value, %d ",
				oldInterval)
		}
	}

	// start cron job
	s := gocron.NewScheduler(time.UTC)
	job, err := s.Every(sqPeriodicSync.Spec.SyncIntervalInMinutes).Minute().Do(func() {
		go syncStorageQuotaReserved(ctx, cnsOperatorClient, metadataSyncer)
	})
	if err != nil {
		log.Errorf("initStorageQuotaPeriodicSync: cannot start periodic sync for StorageQuota instance %q, Error: %+v",
			sqPeriodicSync.Name, err)
		return err
	}
	// Make sure a single job runs(no overlapping jobs)
	job.SingletonMode()
	s.StartAsync()
	log.Info("initStorageQuotaPeriodicSync: Cron is setup for periodic storage quota sync")
	return nil
}

func syncStorageQuotaReserved(ctx context.Context,
	cnsOperatorClient client.Client, metadataSyncer *metadataSyncInformer) {
	log := logger.GetLogger(ctx)

	// fetching storagepolicyquota
	log.Info("syncStorageQuotaReserved: Sync started for storage quota")
	spqList := &storagepolicyv1alpha3.StoragePolicyQuotaList{}
	err := cnsOperatorClient.List(ctx, spqList, &client.ListOptions{})
	if err != nil {
		log.Errorf("syncStorageQuotaReserved: failed to fetch storage policy quota instances, Error: %+v", err)
		return
	}
	log.Debugf("syncStorageQuotaReserved: Retrieved StoragePolicyQuota instances for syncing", "Count: %d",
		len(spqList.Items))
	namespaces := make(map[string]string)
	// create namespace map to be able to calculate reserved namespace wise
	for _, spq := range spqList.Items {
		namespaces[spq.Namespace] = ""
	}
	// fetch pv list
	volumeMap, err := fetchPVs(ctx, metadataSyncer)
	if err != nil {
		log.Errorf("syncStorageQuotaReserved: failed to fetch persistentvolume instances, Error: %+v", err)
		return
	}
	var totalStoragePolicyReserved map[string]*resource.Quantity
	var hasValidData bool
	expectedReservedValues := []sqperiodicsyncv1alpha1.ExpectedReservedValues{}
	log.Debug("syncStorageQuotaReserved: iterate through namespaces and calcuate reserved values")
	// loop over namespaces and calcuate reserved values
	for ns := range namespaces {
		totalStoragePolicyReserved = make(map[string]*resource.Quantity)
		hasValidData = false
		log.Debugf("syncStorageQuotaReserved: processing storage quota sync for namespace %q", ns)
		// calculate extension resource's storagepolicyusage reserved values for given namespace
		// (includes VM, VM Snapshot, PodVM etc. extension resources)
		spuExtensionReserved, err := calculateExtensionResourceSPUReservedForNamespace(ctx,
			cnsOperatorClient, ns)
		if err != nil {
			log.Errorf("syncStorageQuotaReserved: error while calculating expected extension "+
				"StoragePolicyUsage reserved value, Error: %v", err)
			continue
		}
		if spuExtensionReserved != nil {
			if !validateReservedValues(spuExtensionReserved) {
				log.Errorf("syncStorageQuotaReserved: error while calculating expected extension "+
					"StoragePolicyUsage reserved value for namespace %s, Error: %v", ns,
					errors.New("expected reserved is negative value"))
				continue
			}
			hasValidData = true
			totalStoragePolicyReserved = mergeStoragePolicyReserved(spuExtensionReserved, totalStoragePolicyReserved)
		}

		// calculate pending and under expansion PVC's reserved values for given namespace
		pvcReserved, pvcUnresolvedPolicyIDs, err := calculatePVCReservedForNamespace(ctx, volumeMap, ns,
			metadataSyncer)
		if err != nil {
			log.Errorf("syncStorageQuotaReserved: error while calculating expected PVC reserved value for"+
				" given namespace %q, Error: %v", ns, err)
			continue
		}
		if pvcReserved != nil {
			if !validateReservedValues(pvcReserved) {
				log.Errorf("syncStorageQuotaReserved: error while calculating expected PVC reserved value for"+
					" given namespace %q, Error: %v", ns, errors.New("expected reserved is negative value"))
				continue
			}
			hasValidData = true
			totalStoragePolicyReserved = mergeStoragePolicyReserved(pvcReserved, totalStoragePolicyReserved)
		}

		// calculate reserved values for not ready snapshots
		vsReserved, vsUnresolvedPolicyIDs, err := calculateVolumeSnapshotReservedForNamespace(ctx, ns, metadataSyncer)
		if err != nil {
			log.Errorf("syncStorageQuotaReserved: error while calculating expected VolumeSnapshot reserved value for"+
				" given namespace %q, Error: %v", ns, err)
			continue
		}
		if vsReserved != nil {
			if !validateReservedValues(vsReserved) {
				log.Errorf("syncStorageQuotaReserved: error while calculating expected VolumeSnapshot reserved value for"+
					" given namespace %q, Error: %v", ns, errors.New("expected reserved is negative value"))
				continue
			}
			hasValidData = true
			totalStoragePolicyReserved = mergeStoragePolicyReserved(vsReserved, totalStoragePolicyReserved)
		}

		// Check if the VM/PVC storage-policy mutability FSS is enabled before accounting for
		// in-flight ModifyVolume (VolumeAttributesClass change) operations.
		if IsVMPVCStoragePolicyMutabilityEnabled {
			// calculate reserved values for PVCs undergoing a ModifyVolume operation
			modifyVolumeReserved, err := calculateModifyVolumeReservedForNamespace(ctx, ns, metadataSyncer)
			if err != nil {
				log.Errorf("syncStorageQuotaReserved: error while calculating expected ModifyVolume reserved value"+
					" for given namespace %q, Error: %v", ns, err)
				continue
			}
			if modifyVolumeReserved != nil {
				if !validateReservedValues(modifyVolumeReserved) {
					log.Errorf("syncStorageQuotaReserved: error while calculating expected ModifyVolume reserved value"+
						" for given namespace %q, Error: %v", ns, errors.New("expected reserved is negative value"))
					continue
				}
				hasValidData = true
				totalStoragePolicyReserved = mergeStoragePolicyReserved(modifyVolumeReserved, totalStoragePolicyReserved)
			}
		}

		// Check if storage policy reservation related FSS is enabled
		if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.WCPMobilityNonDisruptiveImport) {
			// calculate expected reserved values for StoragePolicyReservation CRs for given namespace
			sprReserved, err := calculateSPRReservedForNamespace(ctx, cnsOperatorClient, ns)
			if err != nil {
				log.Errorf("syncStorageQuotaReserved: error while calculating expected reserved value for"+
					" StoragePolicyReservation in namespace %q, Error: %v", ns, err)
				continue
			}
			if sprReserved != nil {
				if !validateReservedValues(sprReserved) {
					log.Errorf("syncStorageQuotaReserved: error while calculating expected reserved value for"+
						" StoragePolicyReservation in namespace %q, Error: %v", ns,
						errors.New("expected reserved is negative value"))
					continue
				}
				hasValidData = true
				totalStoragePolicyReserved = mergeStoragePolicyReserved(sprReserved, totalStoragePolicyReserved)
			}
		}
		// A PVC or snapshot whose quota owner could not be resolved was skipped. Do not publish an expected
		// reserved value for the storage policies it may be charged to, as it would leave the skipped object out;
		// those policies are corrected in a later cycle.
		for _, unresolvedPolicyIDs := range []map[string]struct{}{pvcUnresolvedPolicyIDs, vsUnresolvedPolicyIDs} {
			for policyID := range unresolvedPolicyIDs {
				log.Infof("syncStorageQuotaReserved: not publishing expected reserved value for storage policy %q "+
					"in namespace %q in this cycle", policyID, ns)
				delete(totalStoragePolicyReserved, policyID)
			}
		}
		if hasValidData && len(totalStoragePolicyReserved) > 0 {
			expectedReservedValues = append(expectedReservedValues, sqperiodicsyncv1alpha1.ExpectedReservedValues{
				Namespace: ns,
				Reserved:  totalStoragePolicyReserved,
			})
		}

	}
	lastSyncTime := metav1.NewTime(time.Now())
	updateStorageQuotaPeriodicSyncCR(ctx, cnsOperatorClient, expectedReservedValues, lastSyncTime)
	log.Debug("syncStorageQuotaReserved: updated the StorageQuotaPeriodicSync CR")
}

func validateReservedValues(reservedValueMap map[string]*resource.Quantity) bool {
	for _, policyReservedValue := range reservedValueMap {
		if policyReservedValue.Cmp(resource.MustParse("0")) < 0 {
			return false
		}
	}
	return true
}

// mergeStoragePolicyReserved will sum up  and return the total reserved value
func mergeStoragePolicyReserved(storagePolicyReserved,
	totalStoragepolicyReserved map[string]*resource.Quantity) map[string]*resource.Quantity {
	for spid, reserved := range storagePolicyReserved {
		if _, ok := totalStoragepolicyReserved[spid]; !ok {
			totalStoragepolicyReserved[spid] = resource.NewQuantity(0, resource.BinarySI)
		}
		totalStoragepolicyReserved[spid].Add(*reserved)
	}
	return totalStoragepolicyReserved
}

// calculateExtensionResourceSPUReservedForNamespace computes the expected reserved
// values for StoragePolicyUsage (SPU) for extension-managed resources (VM, VM Snapshot, PodVM etc.)
func calculateExtensionResourceSPUReservedForNamespace(ctx context.Context,
	cnsOperatorClient client.Client, namespace string) (map[string]*resource.Quantity, error) {
	log := logger.GetLogger(ctx)
	log.Debugf("calculateExtensionResourceSPUReservedForNamespace: Fetching "+
		"StoragePolicyUsage for namespace %q", namespace)
	supList := &storagepolicyv1alpha3.StoragePolicyUsageList{}
	err := cnsOperatorClient.List(ctx, supList, &client.ListOptions{Namespace: namespace})
	if err != nil {
		return nil, err
	}
	storagePolicyToReservedMap := make(map[string]*resource.Quantity)
	for _, storagePolicyUsage := range supList.Items {
		if storagePolicyUsage.Spec.ResourceExtensionName == VMExtensionServiceName ||
			storagePolicyUsage.Spec.ResourceExtensionName == VMSnapshotExtensionServiceName ||
			storagePolicyUsage.Spec.ResourceExtensionName == PodVMQuotaExtensionServiceName {
			log.Debugf("calculateExtensionResourceSPUReservedForNamespace: Processing "+
				"StoragePolicyUsage Name: %q, Namespace: %q", storagePolicyUsage.Name,
				storagePolicyUsage.Namespace)
			if storagePolicyUsage.DeletionTimestamp != nil {
				log.Debugf("calculateExtensionResourceSPUReservedForNamespace:"+
					" StoragePolicyUsage is marked for deletion, ignoring Name: %q, Namespace: %q",
					storagePolicyUsage.Name, storagePolicyUsage.Namespace)
				continue
			}
			if storagePolicyUsage.Status.ResourceTypeLevelQuotaUsage == nil ||
				storagePolicyUsage.Status.ResourceTypeLevelQuotaUsage.Reserved == nil {
				log.Debugf("calculateExtensionResourceSPUReservedForNamespace: "+
					"StoragePolicyUsage status not populated, continue processing other resources "+
					"Name: %q, Namespace: %q", storagePolicyUsage.Name, storagePolicyUsage.Namespace)
				continue
			}
			if storagePolicyToReservedMap[storagePolicyUsage.Spec.StoragePolicyId] == nil {
				storagePolicyToReservedMap[storagePolicyUsage.Spec.StoragePolicyId] = resource.NewQuantity(0,
					resource.BinarySI)
			}
			storagePolicyToReservedMap[storagePolicyUsage.Spec.StoragePolicyId].Add(
				*storagePolicyUsage.Status.ResourceTypeLevelQuotaUsage.Reserved)
		}
	}
	return storagePolicyToReservedMap, nil
}

// calculatePendingPVCReservedForNamespace calculate the expected reserved value for PVC for namespace.
// It also returns the storage policies whose expected value could not be determined, because a PVC whose
// quota owner could not be resolved was skipped; the caller must not publish an expected value for them.
func calculatePVCReservedForNamespace(ctx context.Context, volumeMap map[string]*v1.PersistentVolume,
	namespace string, metadataSyncer *metadataSyncInformer) (map[string]*resource.Quantity, map[string]struct{},
	error) {
	log := logger.GetLogger(ctx)
	// get storageclass and storage policy ID mappings.
	scToStoragePolicyIDMap, err := fetchStorageClassToStoragePolicyMapping(ctx)
	if err != nil {
		return nil, nil, err
	}
	// fetch pvc for given namespace
	log.Debugf("calculatePVCReservedForNamespace: Fetching PersistentVolumeClaim for namespace %q", namespace)
	pvcList, err := metadataSyncer.pvcLister.PersistentVolumeClaims(namespace).List(labels.NewSelector())
	if err != nil {
		log.Errorf("calculatePVCReservedForNamespace: unable to fetch all pvc from namespace %q, Error %v",
			namespace, err)
		return nil, nil, err
	}
	storagePolicyToReservedMap := make(map[string]*resource.Quantity)
	unresolvedPolicyIDs := make(map[string]struct{})
	// vacToStoragePolicyIDMap is fetched lazily, only when a pending PVC has a VolumeAttributesClass.
	var vacToStoragePolicyIDMap map[string]string
	for _, pvc := range pvcList {
		log.Debugf("calculatePVCReservedForNamespace: Processing PersistentVolumeClaim Name: %q, Namespace: %q",
			pvc.Name, pvc.Namespace)
		if pvc.DeletionTimestamp != nil {
			log.Debugf("calculatePVCReservedForNamespace: pvc is marked for deletion, ignoring Name: %q, Namespace: %q",
				pvc.Name, pvc.Namespace)
			continue
		}
		if pvc.Status.Phase == "" {
			log.Debugf("calculatePVCReservedForNamespace: pvc status not populated, continuing processing others"+
				" Name: %q, Namespace: %q", pvc.Name, pvc.Namespace)
			continue
		}
		if pvc.Spec.StorageClassName == nil {
			log.Debugf("calculatePVCReservedForNamespace: storageclass is not provided for pvc,"+
				" continue processing other PVCs Name: %q, Namespace: %q", pvc.Name, pvc.Namespace)
			continue
		}
		if storagePolicyID, ok := scToStoragePolicyIDMap[*pvc.Spec.StorageClassName]; ok {
			if storagePolicyToReservedMap[storagePolicyID] == nil {
				storagePolicyToReservedMap[storagePolicyID] = resource.NewQuantity(0, resource.BinarySI)
			}
		}
		// A PVC with a VolumeAttributesClass is provisioned on, and reserved against, the VAC's storage
		// policy. Report that policy too, so that its stale reserved value can be corrected.
		vacPolicyID := ""
		hasVAC := IsVMPVCStoragePolicyMutabilityEnabled && pvc.Spec.VolumeAttributesClassName != nil &&
			*pvc.Spec.VolumeAttributesClassName != ""
		if hasVAC {
			if vacToStoragePolicyIDMap == nil {
				vacToStoragePolicyIDMap, err = fetchVACToStoragePolicyMapping(ctx)
				if err != nil {
					return nil, nil, err
				}
			}
			vacPolicyID = vacToStoragePolicyIDMap[*pvc.Spec.VolumeAttributesClassName]
			if vacPolicyID != "" && storagePolicyToReservedMap[vacPolicyID] == nil {
				storagePolicyToReservedMap[vacPolicyID] = resource.NewQuantity(0, resource.BinarySI)
			}
		}
		if pvc.Spec.Resources.Requests == nil {
			log.Debugf("calculatePVCReservedForNamespace: pvc resources not populated, continuing processing others"+
				" Name: %q, Namespace: %q", pvc.Name, pvc.Namespace)
			continue
		}
		// check if pvc is in pending state
		pvcSize := pvc.Spec.Resources.Requests[v1.ResourceStorage]
		if pvc.Status.Phase == v1.ClaimPending {
			if hasVAC && vacPolicyID == "" {
				// The PVC's VAC cannot be resolved to a storage policy, which is no evidence that it is reserved
				// against its StorageClass. Skip just this PVC and leave out every storage policy it may be
				// charged to, rather than publish an expected reserved value that omits it.
				for _, policyID := range candidateStoragePolicyIDsForPVC(pvc, scToStoragePolicyIDMap,
					vacToStoragePolicyIDMap) {
					unresolvedPolicyIDs[policyID] = struct{}{}
				}
				log.Warnf("calculatePVCReservedForNamespace: skipping pending PVC %s/%s: cannot resolve the "+
					"storage policy of VolumeAttributesClass %q", pvc.Namespace, pvc.Name,
					*pvc.Spec.VolumeAttributesClassName)
				continue
			}
			storagePolicyID, ok := scToStoragePolicyIDMap[*pvc.Spec.StorageClassName]
			if vacPolicyID != "" {
				storagePolicyID, ok = vacPolicyID, true
			}
			if ok {
				log.Debugf("calculatePVCReservedForNamespace: pvc is in pending state,"+
					" Name: %q, Namespace: %q adding pvc capacity to reserved", pvc.Name, pvc.Namespace)
				storagePolicyToReservedMap[storagePolicyID].Add(pvcSize)
			}
		} else if pv, ok := volumeMap[pvc.Namespace+"/"+pvc.Name]; ok {
			if pv.Spec.Capacity == nil {
				log.Debugf("calculatePVCReservedForNamespace: pv capacity not populated, continuing"+
					" Name: %q, Namespace: %q", pvc.Name, pvc.Namespace)
				continue
			}
			pvSize := pv.Spec.Capacity[v1.ResourceStorage]
			// check if pvc is under expansion
			if pvcSize.Cmp(pvSize) > 0 {
				log.Debugf("calculatePVCReservedForNamespace: pvc size being expanded"+
					" Name: %q, Namespace: %q adding pvc capacity to reserved", pvc.Name, pvc.Namespace)
				storagePolicyID, ok := scToStoragePolicyIDMap[*pvc.Spec.StorageClassName]
				// Once a volume's quota is tracked under a VolumeAttributesClass, the expansion is
				// reserved against the VAC's storage policy, not the StorageClass's.
				vacPolicyID, found, err := getVACStoragePolicyIDForPV(ctx, pvc, pv)
				if err != nil {
					// Skip just this PVC. Its quota owner is unknown, so leave out every storage policy it may
					// be charged to, rather than publish an expected reserved value that omits it.
					if vacToStoragePolicyIDMap == nil {
						vacToStoragePolicyIDMap, err = fetchVACToStoragePolicyMapping(ctx)
						if err != nil {
							return nil, nil, err
						}
					}
					for _, policyID := range candidateStoragePolicyIDsForPVC(pvc, scToStoragePolicyIDMap,
						vacToStoragePolicyIDMap) {
						unresolvedPolicyIDs[policyID] = struct{}{}
					}
					log.Warnf("calculatePVCReservedForNamespace: skipping PVC %s/%s under expansion: %v",
						pvc.Namespace, pvc.Name, err)
					continue
				}
				if found {
					storagePolicyID, ok = vacPolicyID, true
					if storagePolicyToReservedMap[storagePolicyID] == nil {
						storagePolicyToReservedMap[storagePolicyID] = resource.NewQuantity(0, resource.BinarySI)
					}
				}
				if ok {
					// get accurate expected reserved value
					pvcSize.Sub(pvSize)
					storagePolicyToReservedMap[storagePolicyID].Add(pvcSize)
				}
			}
		}
	}
	return storagePolicyToReservedMap, unresolvedPolicyIDs, nil
}

// calculateVolumeSnapshotReservedForNamespace calculate the expected reserved value for volumesnapshot for namespace
// It also returns the storage policies whose expected value could not be determined, because a snapshot whose
// source volume's quota owner could not be resolved was skipped; the caller must not publish a value for them.
func calculateVolumeSnapshotReservedForNamespace(ctx context.Context,
	namespace string, metadataSyncer *metadataSyncInformer) (map[string]*resource.Quantity, map[string]struct{},
	error) {
	log := logger.GetLogger(ctx)
	scToStoragPolicyIdMap, err := fetchStorageClassToStoragePolicyMapping(ctx)
	if err != nil {
		return nil, nil, err
	}
	log.Debugf("calculateVolumeSnapshotReservedForNamespace: Fetching VolumeSnapshots for namespace %q", namespace)
	snapshotterClient, err := k8s.NewSnapshotterClient(ctx)
	if err != nil {
		log.Errorf("calculateVolumeSnapshotReservedForNamespace: failed to get snapshotterClient with error: %v", err)
		return nil, nil, err
	}
	vsList, err := snapshotterClient.SnapshotV1().VolumeSnapshots(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Errorf("calculateVolumeSnapshotReservedForNamespace: failed to list VolumeSnapshot with"+
			" error: %v in namespace: %s", err, namespace)
		return nil, nil, err
	}
	pvcListFetched := false
	volumeClaim := &v1.PersistentVolumeClaim{}
	volumeMap := make(map[string]*v1.PersistentVolumeClaim)
	storagePolicyIdToReservedMap := make(map[string]*resource.Quantity)
	unresolvedPolicyIDs := make(map[string]struct{})
	// vacToStoragePolicyIDMap is fetched lazily, only when a source volume's quota owner cannot be resolved.
	var vacToStoragePolicyIDMap map[string]string
	for _, vs := range vsList.Items {
		if vs.DeletionTimestamp != nil {
			log.Debugf("calculateVolumeSnapshotReservedForNamespace: volumesnapshot is marked for deletion,"+
				" ignoring Name: %q, Namespace: %q",
				vs.Name, vs.Namespace)
			continue
		}
		if vs.Status != nil && vs.Status.ReadyToUse != nil && *vs.Status.ReadyToUse {
			log.Debugf("calculateVolumeSnapshotReservedForNamespace: skipping volumesnapshot"+
				" as it is ready to use, ignoring Name: %q, Namespace: %q", vs.Name, vs.Namespace)
			continue
		} else {
			log.Debugf("calculateVolumeSnapshotReservedForNamespace: Processing VolumeSnapshot"+
				" Name: %q, Namespace: %q", vs.Name, vs.Namespace)
			if !pvcListFetched {
				log.Debugf("calculateVolumeSnapshotReservedForNamespace: Fetching PersistentVolumeClaim "+
					" for Namespace: %q", vs.Namespace)
				pvcList, err := metadataSyncer.pvcLister.PersistentVolumeClaims(namespace).List(labels.NewSelector())
				if err != nil {
					log.Errorf("calculateVolumeSnapshotReservedForNamespace: unable to fetch pvc"+
						" from namespace %q, Error %v", namespace, err)
					return nil, nil, err
				}
				pvcListFetched = true
				for _, pvc := range pvcList {
					volumeMap[pvc.Namespace+"/"+pvc.Name] = pvc
				}
			}
			if vs.Spec.Source.PersistentVolumeClaimName != nil {
				volumeClaim = volumeMap[vs.Namespace+"/"+*vs.Spec.Source.PersistentVolumeClaimName]
				if volumeClaim == nil {
					log.Debugf("calculateVolumeSnapshotReservedForNamespace: PVC not found for VolumeSnapshot"+
						" Name: %q, Namespace: %q, PVC: %q", vs.Name, vs.Namespace, *vs.Spec.Source.PersistentVolumeClaimName)
					continue
				}
				if volumeClaim.Spec.StorageClassName == nil {
					log.Debugf("calculateVolumeSnapshotReservedForNamespace: StorageClassName is nil for PVC"+
						" Name: %q, Namespace: %q", volumeClaim.Name, volumeClaim.Namespace)
					continue
				}
				if volumeClaim.Spec.Resources.Requests == nil {
					log.Debugf("calculateVolumeSnapshotReservedForNamespace: PVC resources not populated"+
						" Name: %q, Namespace: %q", volumeClaim.Name, volumeClaim.Namespace)
					continue
				}
				spu, ok := scToStoragPolicyIdMap[*volumeClaim.Spec.StorageClassName]
				// Once the source volume's quota is tracked under a VolumeAttributesClass, the snapshot
				// is reserved against the VAC's storage policy, not the StorageClass's.
				if IsVMPVCStoragePolicyMutabilityEnabled && volumeClaim.Spec.VolumeName != "" &&
					pvcHasVolumeAttributesClass(volumeClaim) {
					var vacPolicyID string
					var found bool
					pv, err := metadataSyncer.pvLister.Get(volumeClaim.Spec.VolumeName)
					if err == nil {
						vacPolicyID, found, err = getVACStoragePolicyIDForPV(ctx, volumeClaim, pv)
					}
					if err != nil {
						// Skip just this snapshot. Its source volume's quota owner is unknown, so leave out
						// every storage policy it may be charged to, rather than publish a value that omits it.
						if vacToStoragePolicyIDMap == nil {
							vacToStoragePolicyIDMap, err = fetchVACToStoragePolicyMapping(ctx)
							if err != nil {
								return nil, nil, err
							}
						}
						for _, policyID := range candidateStoragePolicyIDsForPVC(volumeClaim, scToStoragPolicyIdMap,
							vacToStoragePolicyIDMap) {
							unresolvedPolicyIDs[policyID] = struct{}{}
						}
						log.Warnf("calculateVolumeSnapshotReservedForNamespace: skipping VolumeSnapshot %s/%s: "+
							"cannot resolve the quota owner of PVC %s: %v", vs.Namespace, vs.Name, volumeClaim.Name, err)
						continue
					}
					if found {
						spu, ok = vacPolicyID, true
					}
				}
				if ok {
					if storagePolicyIdToReservedMap[spu] == nil {
						storagePolicyIdToReservedMap[spu] = resource.NewQuantity(0, resource.BinarySI)
					}
					storagePolicyIdToReservedMap[spu].Add(volumeClaim.Spec.Resources.Requests[v1.ResourceStorage])
				}
			}
		}
	}
	return storagePolicyIdToReservedMap, unresolvedPolicyIDs, nil
}

// pvcHasVolumeAttributesClass returns true if the PVC requests or currently has a VolumeAttributesClass.
func pvcHasVolumeAttributesClass(pvc *v1.PersistentVolumeClaim) bool {
	return (pvc.Spec.VolumeAttributesClassName != nil && *pvc.Spec.VolumeAttributesClassName != "") ||
		(pvc.Status.CurrentVolumeAttributesClassName != nil && *pvc.Status.CurrentVolumeAttributesClassName != "")
}

// candidateStoragePolicyIDsForPVC returns the storage policies the PVC's quota may be tracked under: its
// StorageClass's and, when resolvable, those of its requested and current VolumeAttributesClasses.
func candidateStoragePolicyIDsForPVC(pvc *v1.PersistentVolumeClaim, scToStoragePolicyIDMap,
	vacToStoragePolicyIDMap map[string]string) []string {
	var policyIDs []string
	if pvc.Spec.StorageClassName != nil {
		if policyID := scToStoragePolicyIDMap[*pvc.Spec.StorageClassName]; policyID != "" {
			policyIDs = append(policyIDs, policyID)
		}
	}
	for _, vacName := range []*string{pvc.Spec.VolumeAttributesClassName, pvc.Status.CurrentVolumeAttributesClassName} {
		if vacName != nil {
			if policyID := vacToStoragePolicyIDMap[*vacName]; policyID != "" {
				policyIDs = append(policyIDs, policyID)
			}
		}
	}
	return policyIDs
}

// getVACStoragePolicyIDForPV returns the storage policy ID recorded in the CNSVolumeInfo of the PV bound to
// the given PVC, and true, if the VM/PVC storage policy mutability FSS is enabled and the volume's quota is
// tracked under a VolumeAttributesClass. It returns false, and the StorageClass's policy should be used, if
// the PVC has no VolumeAttributesClass or its CNSVolumeInfo records none. A failed CNSVolumeInfo lookup is
// returned as an error rather than as false: the record may not be visible in the informer cache yet, so it
// is no evidence that the volume belongs to its StorageClass, and the caller must retry instead.
func getVACStoragePolicyIDForPV(ctx context.Context, pvc *v1.PersistentVolumeClaim,
	pv *v1.PersistentVolume) (string, bool, error) {
	if !IsVMPVCStoragePolicyMutabilityEnabled || volumeInfoService == nil || pv == nil || pv.Spec.CSI == nil ||
		!pvcHasVolumeAttributesClass(pvc) {
		return "", false, nil
	}
	cnsVolumeInfo, err := volumeInfoService.GetVolumeInfoForVolumeID(ctx, pv.Spec.CSI.VolumeHandle)
	if err != nil {
		return "", false, fmt.Errorf("failed to get CNSVolumeInfo of PVC %s/%s with a VolumeAttributesClass: %w",
			pvc.Namespace, pvc.Name, err)
	}
	if cnsVolumeInfo.Spec.VolumeAttributeClassName == "" {
		return "", false, nil
	}
	if cnsVolumeInfo.Spec.StoragePolicyID == "" {
		return "", false, fmt.Errorf("CNSVolumeInfo of PVC %s/%s has VolumeAttributesClass %q but no storage policy",
			pvc.Namespace, pvc.Name, cnsVolumeInfo.Spec.VolumeAttributeClassName)
	}
	return cnsVolumeInfo.Spec.StoragePolicyID, true, nil
}

// calculateModifyVolumeReservedForNamespace calculates the expected reserved value for PVCs that are
// currently undergoing a ModifyVolume (VolumeAttributesClass / storage-policy mutability) operation in
// the given namespace. Until the modify completes, the PVC's capacity is anticipated consumption on the
// target storage policy that has not yet been reflected in that policy's Used, so it is counted as
// reserved against the target VAC's storage policy ID. Returns a map of storage policy ID to expected
// reserved value.
func calculateModifyVolumeReservedForNamespace(ctx context.Context,
	namespace string, metadataSyncer *metadataSyncInformer) (map[string]*resource.Quantity, error) {
	log := logger.GetLogger(ctx)
	log.Debugf("calculateModifyVolumeReservedForNamespace: Fetching PersistentVolumeClaim for namespace %q",
		namespace)
	pvcList, err := metadataSyncer.pvcLister.PersistentVolumeClaims(namespace).List(labels.NewSelector())
	if err != nil {
		log.Errorf("calculateModifyVolumeReservedForNamespace: unable to fetch all pvc from namespace %q, Error %v",
			namespace, err)
		return nil, err
	}
	// First pass: identify PVCs that have an in-flight ModifyVolume operation. Avoid listing VACs
	// unless there is at least one such PVC, which is the common case.
	var candidates []*v1.PersistentVolumeClaim
	for _, pvc := range pvcList {
		if pvc.DeletionTimestamp != nil {
			continue
		}
		// A ModifyVolume only applies to an already-provisioned (Bound) volume; a Pending PVC has no PV
		// yet and cannot have ModifyVolumeStatus populated. This guards against double-counting with
		// calculatePVCReservedForNamespace's pending-PVC branch.
		if pvc.Status.Phase != v1.ClaimBound {
			continue
		}
		if pvc.Status.ModifyVolumeStatus == nil {
			continue
		}
		// Only Pending and InProgress modify operations hold a reservation. An Infeasible modify will
		// never consume the target policy, so it must not be counted.
		status := pvc.Status.ModifyVolumeStatus.Status
		if status != v1.PersistentVolumeClaimModifyVolumePending &&
			status != v1.PersistentVolumeClaimModifyVolumeInProgress {
			continue
		}
		candidates = append(candidates, pvc)
	}
	if len(candidates) == 0 {
		return nil, nil
	}

	vacToStoragePolicyIDMap, err := fetchVACToStoragePolicyMapping(ctx)
	if err != nil {
		return nil, err
	}
	if vacToStoragePolicyIDMap == nil {
		// VolumeAttributesClass API unavailable; nothing to account for.
		return nil, nil
	}

	storagePolicyToReservedMap := make(map[string]*resource.Quantity)
	for _, pvc := range candidates {
		targetVAC := pvc.Status.ModifyVolumeStatus.TargetVolumeAttributesClassName
		if targetVAC == "" {
			log.Debugf("calculateModifyVolumeReservedForNamespace: empty target VAC for PVC %q/%q, skipping",
				pvc.Namespace, pvc.Name)
			continue
		}
		storagePolicyID, ok := vacToStoragePolicyIDMap[targetVAC]
		if !ok || storagePolicyID == "" {
			log.Debugf("calculateModifyVolumeReservedForNamespace: target VAC %q for PVC %q/%q could not be "+
				"resolved to a storage policy ID, skipping", targetVAC, pvc.Namespace, pvc.Name)
			continue
		}
		if pvc.Spec.Resources.Requests == nil {
			log.Debugf("calculateModifyVolumeReservedForNamespace: pvc resources not populated, continuing "+
				"processing others Name: %q, Namespace: %q", pvc.Name, pvc.Namespace)
			continue
		}
		if storagePolicyToReservedMap[storagePolicyID] == nil {
			storagePolicyToReservedMap[storagePolicyID] = resource.NewQuantity(0, resource.BinarySI)
		}
		pvcSize := pvc.Spec.Resources.Requests[v1.ResourceStorage]
		log.Debugf("calculateModifyVolumeReservedForNamespace: PVC %q/%q is undergoing ModifyVolume to VAC %q, "+
			"adding capacity to reserved for storage policy %q", pvc.Namespace, pvc.Name, targetVAC, storagePolicyID)
		storagePolicyToReservedMap[storagePolicyID].Add(pvcSize)
	}
	return storagePolicyToReservedMap, nil
}

// calculateSPRReservedForNamespace calculates the expected reserved capacity values for StoragePolicyReservation
// CRs in the given namespace and returns map of storage policy ID to expected reserved capacity for that policy.
func calculateSPRReservedForNamespace(ctx context.Context, cnsOperatorClient client.Client,
	namespace string) (map[string]*resource.Quantity, error) {
	log := logger.GetLogger(ctx)
	log.Debugf("calculateSPRReservedForNamespace: Fetching StoragePolicyReservation CRs for namespace %q",
		namespace)
	sprList := &storagepolicyv1alpha2.StoragePolicyReservationList{}
	err := cnsOperatorClient.List(ctx, sprList, &client.ListOptions{Namespace: namespace})
	if err != nil {
		return nil, err
	}
	if len(sprList.Items) == 0 {
		log.Debugf("calculateSPRReservedForNamespace: There are no StoragePolicyReservation CRs in namespace %q",
			namespace)
		return nil, nil
	}

	storagePolicyIdToReservedMap := make(map[string]*resource.Quantity)
	for _, storagePolicyReservation := range sprList.Items {
		log.Debugf("calculateSPRReservedForNamespace: Processing StoragePolicyReservation CR, "+
			"Name: %q, Namespace: %q", storagePolicyReservation.Name, storagePolicyReservation.Namespace)
		expectedReservedMap, err := getExpectedReservedCapacityForSPR(ctx, storagePolicyReservation)
		if err != nil {
			return nil, err
		}
		for storagePolicyId, capacity := range expectedReservedMap {
			if storagePolicyIdToReservedMap[storagePolicyId] == nil {
				storagePolicyIdToReservedMap[storagePolicyId] = resource.NewQuantity(0,
					resource.BinarySI)
			}
			storagePolicyIdToReservedMap[storagePolicyId].Add(*capacity)
		}
	}
	return storagePolicyIdToReservedMap, nil
}

// getExpectedReservedCapacityForSPR gets the expected reserved capacity for given StoragePolicyReservation.
func getExpectedReservedCapacityForSPR(ctx context.Context,
	spr storagepolicyv1alpha2.StoragePolicyReservation) (map[string]*resource.Quantity, error) {
	log := logger.GetLogger(ctx)
	log.Infof("Fetching expected reserved capacity for StoragePolicyReservation, Name: %q, Namespace: %q",
		spr.Name, spr.Namespace)

	// Calculate requested capacity by StorageClass from Spec
	requestedCapacityMap := calculateRequestedCapacityByStorageClass(spr)

	// Calculate approved capacity by StorageClass from Status
	approvedCapacityMap := calculateApprovedCapacityByStorageClass(spr)

	// Calculate expected reserved capacity by StorageClass based on requested and approved capacity map
	expectedReservedCapacityMap := calculateExpectedReservedCapacity(ctx, requestedCapacityMap,
		approvedCapacityMap)

	// Get storageclass to storage policy ID mapping
	scToStoragePolicyIDMap, err := fetchStorageClassToStoragePolicyMapping(ctx)
	if err != nil {
		return nil, err
	}

	// Convert StorageClass capacity map to StoragePolicyID capacity map
	storagePolicyExpectedReservedMap := make(map[string]*resource.Quantity)
	for storageClassName, expectedReservedCapacity := range expectedReservedCapacityMap {
		if expectedReservedCapacity.IsZero() {
			continue
		}

		log.Infof("Calculated expected reserved capacity for StorageClass: %s, "+
			"ExpectedReservedCapacity: %s", storageClassName, expectedReservedCapacity.String())
		// Get storage policy ID from StorageClass
		if storagePolicyID, ok := scToStoragePolicyIDMap[storageClassName]; ok {
			// Create storage policy ID to capacity map
			capacity := expectedReservedCapacity
			storagePolicyExpectedReservedMap[storagePolicyID] = &capacity
		} else {
			log.Errorf("Couldn't find storage policy ID for StorageClass %s in the map, continuing for "+
				"other storage classes", storageClassName)
			continue
		}
	}
	log.Infof("Successfully calculated expected reserved capacity values for StoragePolicyReservation, "+
		"Name: %q, Namespace: %q", spr.Name, spr.Namespace)
	return storagePolicyExpectedReservedMap, nil
}

// calculateRequestedCapacityByStorageClass aggregates requested capacity by StorageClass from Spec
func calculateRequestedCapacityByStorageClass(
	spr storagepolicyv1alpha2.StoragePolicyReservation) map[string]resource.Quantity {
	capacityMap := make(map[string]resource.Quantity)

	for _, requested := range spr.Spec.Requested {
		for _, reservationRequest := range requested.ReservationRequests {
			if reservationRequest.Request == nil || reservationRequest.Request.IsZero() {
				continue
			}

			if existingCapacity, exists := capacityMap[reservationRequest.StorageClassName]; exists {
				existingCapacity.Add(*reservationRequest.Request)
				capacityMap[reservationRequest.StorageClassName] = existingCapacity
			} else {
				capacityMap[reservationRequest.StorageClassName] = *reservationRequest.Request
			}
		}
	}

	return capacityMap
}

// calculateApprovedCapacityByStorageClass aggregates approved capacity by StorageClass from Status
func calculateApprovedCapacityByStorageClass(
	spr storagepolicyv1alpha2.StoragePolicyReservation) map[string]resource.Quantity {
	capacityMap := make(map[string]resource.Quantity)

	for _, approved := range spr.Status.Approved {
		// Check if Request is nil or zero
		if approved.Request == nil || approved.Request.IsZero() {
			continue
		}

		capacity := *approved.Request

		if existingCapacity, exists := capacityMap[approved.StorageClassName]; exists {
			existingCapacity.Add(capacity)
			capacityMap[approved.StorageClassName] = existingCapacity
		} else {
			capacityMap[approved.StorageClassName] = capacity
		}
	}

	return capacityMap
}

// calculateExpectedReservedCapacity calculates the difference between requested and approved capacity
// for each StorageClass and returns the map of StorageClass to expected reserved capacity
func calculateExpectedReservedCapacity(ctx context.Context, requestedMap,
	approvedMap map[string]resource.Quantity) map[string]resource.Quantity {
	log := logger.GetLogger(ctx)
	expectedReservedCapacityMap := make(map[string]resource.Quantity)

	for storageClassName, requestedCapacity := range requestedMap {
		approvedCapacity, exists := approvedMap[storageClassName]
		if !exists {
			// All requested capacity is extra if nothing is approved
			expectedReservedCapacityMap[storageClassName] = requestedCapacity
			continue
		}

		// Calculate the difference
		extraCapacity := requestedCapacity
		extraCapacity.Sub(approvedCapacity)

		// Only include positive differences (extra reserved quota)
		if extraCapacity.Sign() > 0 {
			expectedReservedCapacityMap[storageClassName] = extraCapacity
		} else if extraCapacity.Sign() < 0 {
			log.Infof("WARNING: Negative extra reserved quota found for StorageClass: %s, "+
				"ExtraCapacity: %s", storageClassName, extraCapacity.String())
		}
	}

	return expectedReservedCapacityMap
}

// updateStorageQuotaPeriodicSyncCR update the StorageQuotaPeriodSync CR status
func updateStorageQuotaPeriodicSyncCR(ctx context.Context, cnsOperatorClient client.Client,
	expectedReservedvalues []sqperiodicsyncv1alpha1.ExpectedReservedValues, lastSyncTime metav1.Time) {
	log := logger.GetLogger(ctx)
	log.Debugf("updateStorageQuotaPeriodicSyncCR: Updating StorageQuotaPeriodicSyncCR %s",
		StorageQuotaPeriodicSyncInstanceName)
	sqPeriodicSync := &sqperiodicsyncv1alpha1.StorageQuotaPeriodicSync{}
	err := cnsOperatorClient.Get(ctx,
		k8stypes.NamespacedName{
			Name:      StorageQuotaPeriodicSyncInstanceName,
			Namespace: common.GetCSINamespace()},
		sqPeriodicSync)
	if err != nil {
		log.Errorf("updateStorageQuotaPeriodicSyncCR: failed to fetch StorageQuotaPeriodicSync"+
			" instance with name %q Error: %+v", StorageQuotaPeriodicSyncInstanceName, err)
		return
	}
	oldSqPeriodicSync := sqPeriodicSync.DeepCopy()

	sqPeriodicSync.Status.ExpectedReservedValues = expectedReservedvalues
	sqPeriodicSync.Status.LastSyncTimestamp = lastSyncTime
	patch, err := getPatchData(oldSqPeriodicSync, sqPeriodicSync)
	if err != nil {
		log.Errorf("updateStorageQuotaPeriodicSyncCR: error fetching PatchData StorageQuotaPeriodicSync CR. err: %v",
			err)
		return
	}
	rawPatch := client.RawPatch(k8stypes.MergePatchType, patch)
	err = cnsOperatorClient.Status().Patch(ctx, oldSqPeriodicSync, rawPatch)
	if err != nil {
		log.Errorf("updateStorageQuotaPeriodicSyncCR: failed to update StorageQuotaPeriodicSync instance"+
			" with name %q Error: %+v", StorageQuotaPeriodicSyncInstanceName, err)
		return
	}
}

// fetchPVs will fetch pvs with pv lister
func fetchPVs(ctx context.Context, metadataSyncer *metadataSyncInformer) (map[string]*v1.PersistentVolume, error) {
	log := logger.GetLogger(ctx)
	log.Info("fetchPVs: Fetching PersistentVolumes")
	pvList, err := metadataSyncer.pvLister.List(labels.NewSelector())
	if err != nil {
		log.Errorf("fetchPVs: unable to fetch all PV, Error %v", err)
		return nil, err
	}

	volumeMap := make(map[string]*v1.PersistentVolume)
	for _, pv := range pvList {
		if pv.Spec.ClaimRef != nil && pv.Status.Phase != v1.VolumePending {
			volumeMap[pv.Spec.ClaimRef.Namespace+"/"+pv.Spec.ClaimRef.Name] = pv
		}
	}
	return volumeMap, nil
}

// fetchStorageClassToStoragePolicyMapping will fetch storageclass and returns mapping with storagepolicy id
// getVolumeManager is a variable so that tests can make the workload reload fail to get the volume manager.
var getVolumeManager = volumes.GetManager

var fetchStorageClassToStoragePolicyMapping = func(ctx context.Context) (map[string]string, error) {
	log := logger.GetLogger(ctx)
	log.Debug("fetchStorageClassToStoragePolicyMapping: Fetching StorageClass and create mapping for storageclass" +
		"and storagepolicyid")
	// Prepare map of storagepolicyID to storageclassnames.
	k8sconfig, err := k8s.GetKubeConfig(ctx)
	if err != nil {
		log.Errorf("fetchStorageClassToStoragePolicyMapping: Failed to get KubeConfig. err: %v", err)
		return nil, err
	}
	k8sClient, err := clientset.NewForConfig(k8sconfig)
	if err != nil {
		log.Errorf("fetchStorageClassToStoragePolicyMapping: Failed to create kubernetes client. Err: %+v", err)
		return nil, err
	}
	storageClassList, err := k8sClient.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Errorf("fetchStorageClassToStoragePolicyMapping: Failed to list storageclasses. Err: %+v", err)
		return nil, err
	}
	storageClassToStoragePolicy := make(map[string]string)
	for _, sc := range storageClassList.Items {
		storageClassToStoragePolicy[sc.Name] = common.GetStoragePolicyIDFromParams(sc.Parameters)
	}
	return storageClassToStoragePolicy, nil
}

// fetchVACToStoragePolicyMapping fetches all VolumeAttributesClasses and returns a mapping of
// VAC name to its storage policy ID (read from the VAC's own parameters). It returns (nil, nil)
// when the VolumeAttributesClass API is unavailable (e.g. pre-1.34 clusters), so callers can
// treat that as a soft-skip rather than an error. The FSS gate is applied by the caller.
var fetchVACToStoragePolicyMapping = func(ctx context.Context) (map[string]string, error) {
	log := logger.GetLogger(ctx)
	log.Debug("fetchVACToStoragePolicyMapping: Fetching VolumeAttributesClasses and creating mapping " +
		"for VAC name and storagepolicyid")
	// Skip if the VolumeAttributesClass API is not available on this cluster.
	vacSupported, err := vacAPIAvailableCheck(ctx)
	if err != nil {
		log.Warnf("fetchVACToStoragePolicyMapping: Could not discover VolumeAttributesClass API; "+
			"skipping VAC mapping. Err: %v", err)
		return nil, nil
	}
	if !vacSupported {
		log.Debug("fetchVACToStoragePolicyMapping: VolumeAttributesClass API not available; skipping VAC mapping")
		return nil, nil
	}
	k8sconfig, err := k8s.GetKubeConfig(ctx)
	if err != nil {
		log.Errorf("fetchVACToStoragePolicyMapping: Failed to get KubeConfig. err: %v", err)
		return nil, err
	}
	k8sClient, err := clientset.NewForConfig(k8sconfig)
	if err != nil {
		log.Errorf("fetchVACToStoragePolicyMapping: Failed to create kubernetes client. Err: %+v", err)
		return nil, err
	}
	vacList, err := k8sClient.StorageV1().VolumeAttributesClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Errorf("fetchVACToStoragePolicyMapping: Failed to list VolumeAttributesClasses. Err: %+v", err)
		return nil, err
	}
	vacToStoragePolicy := make(map[string]string)
	for i := range vacList.Items {
		vac := vacList.Items[i]
		vacToStoragePolicy[vac.Name] = getStoragePolicyIDFromVAC(&vac)
	}
	return vacToStoragePolicy, nil
}

// initCnsVolumeOperationRequestCRInformer creates and starts an informer for CnsVolumeOperationRequest custom resource.
func initCnsVolumeOperationRequestCRInformer(ctx context.Context, cfg *restclient.Config) error {
	log := logger.GetLogger(ctx)
	// Create an informer for CnsVolumeOperationRequest instances.
	dynInformer, err := k8s.GetDynamicInformer(ctx, cnsvolumeoperationrequestv1alpha1.SchemeGroupVersion.Group,
		cnsvolumeoperationrequestv1alpha1.SchemeGroupVersion.Version, cnsvolumeoperationrequest.CRDPlural,
		metav1.NamespaceAll, cfg, true)
	if err != nil {
		return logger.LogNewErrorf(log, "failed to create dynamic informer for %s CR. Error: %+v",
			cnsvolumeoperationrequest.CRDSingular, err)
	}
	cnsvolumeoperationrequestInformer := dynInformer.Informer()
	_, err = cnsvolumeoperationrequestInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			cnsvolumeoperationrequestCRAdded(obj)
		},
		UpdateFunc: func(oldObj interface{}, newObj interface{}) {
			cnsvolumeoperationrequestCRUpdated(oldObj, newObj)
		},
		DeleteFunc: func(obj interface{}) {
			cnsvolumeoperationrequestCRDeleted(obj)
		},
	})
	if err != nil {
		return logger.LogNewErrorf(log, "failed to add event handler on informer for %q CR. Error: %v",
			cnsvolumeoperationrequest.CRDPlural, err)
	}
	// Start informer.
	go func() {
		log.Infof("Informer to watch on %s CR starting..", cnsvolumeoperationrequest.CRDSingular)
		cnsvolumeoperationrequestInformer.Run(make(chan struct{}))
	}()

	// Start cache sync monitoring to prevent quota double-counting during syncer restarts
	go func() {
		log.Infof("Waiting for %s informer cache to sync...", cnsvolumeoperationrequest.CRDSingular)
		if !cache.WaitForCacheSync(ctx.Done(), cnsvolumeoperationrequestInformer.HasSynced) {
			log.Errorf("Failed to sync %s informer cache", cnsvolumeoperationrequest.CRDSingular)
			return
		}
		log.Infof("%s informer cache synced, enabling quota processing for new CRs", cnsvolumeoperationrequest.CRDSingular)
		atomic.StoreInt32(&cnsvolumeoperationrequestInitialSyncComplete, 1)
	}()
	return nil
}

// startTopologyCRInformer creates and starts an informer for CSINodeTopology custom resource.
func startTopologyCRInformer(ctx context.Context, cfg *restclient.Config) error {
	log := logger.GetLogger(ctx)
	// Create an informer for CSINodeTopology instances.
	dynInformer, err := k8s.GetDynamicInformer(ctx, csinodetopologyv1alpha1.GroupName,
		csinodetopologyv1alpha1.Version, csinodetopology.CRDPlural, metav1.NamespaceAll, cfg, true)
	if err != nil {
		return logger.LogNewErrorf(log, "failed to create dynamic informer for %s CR. Error: %+v",
			csinodetopology.CRDSingular, err)
	}
	csiNodeTopologyInformer := dynInformer.Informer()
	_, err = csiNodeTopologyInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			topoCRAdded(obj)
		},
		UpdateFunc: func(oldObj interface{}, newObj interface{}) {
			topoCRUpdated(oldObj, newObj)
		},
		DeleteFunc: func(obj interface{}) {
			topoCRDeleted(obj)
		},
	})
	if err != nil {
		return logger.LogNewErrorf(log, "failed to add event handler on informer for %q CR. Error: %v",
			csinodetopology.CRDPlural, err)
	}
	// Start informer.
	go func() {
		log.Infof("Informer to watch on %s CR starting..", csinodetopology.CRDSingular)
		csiNodeTopologyInformer.Run(make(chan struct{}))
	}()
	return nil
}

// addLabelsToTopologyVCMap adds topology label to VC mapping for given CSINodeTopology instance
// in the MetadataSyncer.topologyVCMap parameter.
func addLabelsToTopologyVCMap(ctx context.Context, nodeTopoObj csinodetopologyv1alpha1.CSINodeTopology) {
	log := logger.GetLogger(ctx)
	nodeVM, err := nodeMgr.GetNodeVMAndUpdateCache(ctx, nodeTopoObj.Spec.NodeUUID, nil)
	if err != nil {
		log.Errorf("Node %q is not yet registered in the node manager. Error: %+v",
			nodeTopoObj.Spec.NodeUUID, err)
		return
	}
	log.Infof("Topology labels %+v belong to %q VC", nodeTopoObj.Status.TopologyLabels,
		nodeVM.VirtualCenterHost)
	// Update MetadataSyncer.topologyVCMap with topology label and associated VC host.
	MetadataSyncer.topologyVCMapLock.Lock()
	defer MetadataSyncer.topologyVCMapLock.Unlock()
	for _, label := range nodeTopoObj.Status.TopologyLabels {
		if _, exists := MetadataSyncer.topologyVCMap[label.Value]; !exists {
			MetadataSyncer.topologyVCMap[label.Value] = map[commontypes.FQDN]struct{}{nodeVM.VirtualCenterHost: {}}
		} else {
			MetadataSyncer.topologyVCMap[label.Value][nodeVM.VirtualCenterHost] = struct{}{}
		}
	}
}

// cnsvolumeoperationrequestCRAdded checks if the cnsvolumeoperationrequest instance reserved field is present
// and updates the reserved field for StoragePolicyUsage CR
func cnsvolumeoperationrequestCRAdded(obj interface{}) {
	ctx, log := logger.GetNewContextWithLogger()

	// Skip quota processing during initial cache sync to prevent double-counting
	// when syncer restarts and existing CRs trigger AddFunc events
	if atomic.LoadInt32(&cnsvolumeoperationrequestInitialSyncComplete) == 0 {
		log.Debugf("cnsvolumeoperationrequestCRAdded: Skipping quota processing during initial cache sync for CR")
		return
	}

	// Verify objects received.
	var (
		cnsvolumeoperationrequestObj cnsvolumeoperationrequestv1alpha1.CnsVolumeOperationRequest
	)
	err := runtime.DefaultUnstructuredConverter.FromUnstructured(
		obj.(*unstructured.Unstructured).Object, &cnsvolumeoperationrequestObj)
	if err != nil {
		log.Errorf("cnsvolumeoperationrequestCRAdded: failed to cast object %+v to %s. Error: %+v", obj,
			cnsvolumeoperationrequest.CRDSingular, err)
		return
	}
	log.Debugf("cnsvolumeoperationrequestCRAdded: Received a CR added event for cnsvolumeoperationrequestObj %+v",
		cnsvolumeoperationrequestObj)
	// Check for the below set of conditions:
	// 1. Cnsvolumeoperationrequest object's StorageQuotaDetails should not be nil
	// 2. Cnsvolumeoperationrequest object's StorageQuotaDetails.Reserved should not be nil
	if cnsvolumeoperationrequestObj.Status.StorageQuotaDetails != nil &&
		cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved != nil {
		// Check if the value is zero. This is needed because, during Syncer restart
		// an informer add event is received for all the CRs(already created).
		// For CRs mapping to Volumes which are in Bound state, the Reserved Value will be zero.
		// So, we can safely skip the CRAdded event.
		if cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved.Value() == 0 {
			log.Debugf("cnsvolumeoperationrequestCRAdded: Received a cnsvolumeoperationrequest CR added event "+
				"for %q, with the reserved capacity as zero(0). Skipping the informer event",
				cnsvolumeoperationrequestObj.Name)
			return
		}

		cnsVolumeOperationRequestName := cnsvolumeoperationrequestObj.Name
		isSnapshot := checkOperationRequestCRForSnapshot(ctx, cnsVolumeOperationRequestName)
		storagePolicyUsageInstanceName := ""
		if isSnapshot {
			// Fetch StoragePolicyUsage instance for storageClass associated with the snapshot.
			log.Infof("Received a CR added event for snapshot operation on volumeID: %s CnsVolumeOperationRequest: %s",
				cnsvolumeoperationrequestObj.Status.VolumeID, cnsVolumeOperationRequestName)
			storagePolicyUsageInstanceName = deriveStoragePolicyUsageKeyForDeletion(
				cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.StorageClassName,
				cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.VolumeAttributesClassName) + "-" +
				storagepolicyv1alpha3.NameSuffixForSnapshot
		} else {
			// Fetch StoragePolicyUsage instance owning this volume's quota.
			log.Infof("Received a CR added event for pvc operation with volumeID: %s CnsVolumeOperationRequest: %s",
				cnsvolumeoperationrequestObj.Status.VolumeID, cnsVolumeOperationRequestName)
			storagePolicyUsageInstanceName = deriveStoragePolicyUsageKeyForDeletion(
				cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.StorageClassName,
				cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.VolumeAttributesClassName) + "-" +
				storagepolicyv1alpha3.NameSuffixForPVC
		}
		restConfig, err := config.GetConfig()
		if err != nil {
			log.Errorf("cnsvolumeoperationrequestCRAdded: failed to get Kubernetes config. Err: %+v", err)
			return
		}
		cnsOperatorClient, err := k8s.NewClientForGroup(ctx, restConfig, cnsoperatorv1alpha1.GroupName)
		if err != nil {
			log.Errorf("cnsvolumeoperationrequestCRAdded: Failed to create CnsOperator client. Err: %+v", err)
			return
		}

		storagePolicyUsageCR := &storagepolicyv1alpha3.StoragePolicyUsage{}
		err = cnsOperatorClient.Get(ctx, k8stypes.NamespacedName{
			Namespace: cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Namespace,
			Name:      storagePolicyUsageInstanceName},
			storagePolicyUsageCR)
		if err != nil {
			log.Errorf("failed to fetch %s instance with name %q from supervisor namespace %q. Error: %+v",
				storagepolicyv1alpha3.CRDSingular, storagePolicyUsageInstanceName,
				cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Namespace, err)
			return
		}
		reserved := *cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved
		err = UpdateStoragePolicyUsage(ctx, cnsOperatorClient, storagePolicyUsageCR,
			func(patchedStoragePolicyUsageCR *storagepolicyv1alpha3.StoragePolicyUsage) bool {
				if patchedStoragePolicyUsageCR.Status.ResourceTypeLevelQuotaUsage != nil &&
					patchedStoragePolicyUsageCR.Status.ResourceTypeLevelQuotaUsage.Reserved != nil {
					// If StoragePolicyUsage CR has Status.QuotaUsage fields not nil update StoragePolicyUsage reserved field
					patchedStoragePolicyUsageCR.Status.ResourceTypeLevelQuotaUsage.Reserved.Add(reserved)
				} else {
					initializeStoragePolicyUsageReservation(patchedStoragePolicyUsageCR, reserved, isSnapshot)
				}
				return true
			})
		if err != nil {
			log.Errorf("updateStoragePolicyUsage failed. err: %v", err)
			return
		}
		log.Infof("cnsvolumeoperationrequestCRAdded: Successfully increased the reserved field by %s "+
			"for storagepolicyusage CR: %s for CnsVolumeOperationRequest: %s",
			reserved.String(), storagePolicyUsageCR.Name, cnsVolumeOperationRequestName)
	}
}

// initializeStoragePolicyUsageReservation initializes the reservation when quotaUsage or Reserved
// is absent. An existing Used is always preserved: full sync and updateStoragePolicyUsageQuota write
// Used without Reserved, so replacing the whole status would reset valid usage. Snapshot Used has an
// independent writer, so it is left absent, including when it is absent in this read but is written
// before the reservation patch reaches the API server. PVC Used is initialized to zero when absent.
func initializeStoragePolicyUsageReservation(spu *storagepolicyv1alpha3.StoragePolicyUsage,
	reserved resource.Quantity, isSnapshot bool) {
	if spu.Status.ResourceTypeLevelQuotaUsage == nil {
		spu.Status.ResourceTypeLevelQuotaUsage = &storagepolicyv1alpha3.QuotaUsageDetails{}
	}
	spu.Status.ResourceTypeLevelQuotaUsage.Reserved = &reserved
	if !isSnapshot && spu.Status.ResourceTypeLevelQuotaUsage.Used == nil {
		spu.Status.ResourceTypeLevelQuotaUsage.Used = &resource.Quantity{}
	}
}

// storagePolicyUsageReserved returns the Reserved quantity of spu, or nil if it is absent.
func storagePolicyUsageReserved(spu *storagepolicyv1alpha3.StoragePolicyUsage) *resource.Quantity {
	if spu.Status.ResourceTypeLevelQuotaUsage == nil {
		return nil
	}
	return spu.Status.ResourceTypeLevelQuotaUsage.Reserved
}

// storagePolicyUsageUsed returns the Used quantity of spu, or nil if it is absent.
func storagePolicyUsageUsed(spu *storagepolicyv1alpha3.StoragePolicyUsage) *resource.Quantity {
	if spu.Status.ResourceTypeLevelQuotaUsage == nil {
		return nil
	}
	return spu.Status.ResourceTypeLevelQuotaUsage.Used
}

// addToQuotaUsage adds delta to the quantity pointed to by field, initializing it to delta when absent.
func addToQuotaUsage(field **resource.Quantity, delta resource.Quantity) {
	if *field == nil {
		qty := delta
		*field = &qty
		return
	}
	(*field).Add(delta)
}

// cnsvolumeoperationrequestCRDeleted is invoked when the the cnsvolumeoperationrequest instance is deleted
func cnsvolumeoperationrequestCRDeleted(obj interface{}) {
	ctx, log := logger.GetNewContextWithLogger()
	var cnsvolumeoperationrequestObj cnsvolumeoperationrequestv1alpha1.CnsVolumeOperationRequest
	err := runtime.DefaultUnstructuredConverter.FromUnstructured(
		obj.(*unstructured.Unstructured).Object, &cnsvolumeoperationrequestObj)
	if err != nil {
		log.Errorf("cnsvolumeoperationrequestCRDeleted: failed to cast object %+v to %s. Error: %+v", obj,
			cnsvolumeoperationrequest.CRDSingular, err)
		return
	}

	if cnsvolumeoperationrequestObj.Status.StorageQuotaDetails != nil &&
		cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved != nil {
		// Update StoragePolicyUsage reserved field
		restConfig, err := config.GetConfig()
		if err != nil {
			log.Errorf("failed to get Kubernetes config. Err: %+v", err)
			return
		}
		cnsOperatorClient, err := k8s.NewClientForGroup(ctx, restConfig, cnsoperatorv1alpha1.GroupName)
		if err != nil {
			log.Errorf("Failed to create CnsOperator client. Err: %+v", err)
			return
		}
		cnsVolumeOperationRequestName := cnsvolumeoperationrequestObj.Name
		isSnapshot := checkOperationRequestCRForSnapshot(ctx, cnsVolumeOperationRequestName)
		storagePolicyUsageInstanceName := ""
		if isSnapshot {
			// Fetch StoragePolicyUsage instance for storageClass associated with the snapshot.
			log.Infof("cnsvolumeoperationrequestCRDeleted: Delete event receieved for snapshot operation "+
				"with snapshoID %s CnsVolumeOperationRequest: %s",
				cnsvolumeoperationrequestObj.Status.SnapshotID, cnsVolumeOperationRequestName)
			storagePolicyUsageInstanceName = deriveStoragePolicyUsageKeyForDeletion(
				cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.StorageClassName,
				cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.VolumeAttributesClassName) + "-" +
				storagepolicyv1alpha3.NameSuffixForSnapshot
		} else {
			log.Infof("cnsvolumeoperationrequestCRDeleted: Delete event receieved for PVC operation "+
				"with volumeID %s CnsVolumeOperationRequest: %s",
				cnsvolumeoperationrequestObj.Status.VolumeID, cnsVolumeOperationRequestName)
			// Fetch StoragePolicyUsage instance owning this volume's quota.
			storagePolicyUsageInstanceName = deriveStoragePolicyUsageKeyForDeletion(
				cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.StorageClassName,
				cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.VolumeAttributesClassName) + "-" +
				storagepolicyv1alpha3.NameSuffixForPVC
		}
		storagePolicyUsageCR := &storagepolicyv1alpha3.StoragePolicyUsage{}
		err = cnsOperatorClient.Get(ctx, k8stypes.NamespacedName{
			Namespace: cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Namespace,
			Name:      storagePolicyUsageInstanceName},
			storagePolicyUsageCR)
		if err != nil {
			log.Errorf("failed to fetch %s instance with name %s from supervisor namespace %s. Error: %+v",
				storagepolicyv1alpha3.CRDSingular, storagePolicyUsageInstanceName,
				cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Namespace, err)
			return
		}
		// This is a case where CnsVolumeOperationRequest is cleaned up due to CreateVolume failure.
		// Hence, the "reserved" field in StoragePolicyUsage needs to be decreased based on the
		// deleted CnsVolumeOperationRequest object's "reserved" field.
		var decreased bool
		err = UpdateStoragePolicyUsage(ctx, cnsOperatorClient, storagePolicyUsageCR,
			func(patchedStoragePolicyUsageCR *storagepolicyv1alpha3.StoragePolicyUsage) bool {
				reserved := storagePolicyUsageReserved(patchedStoragePolicyUsageCR)
				decreased = reserved != nil
				if !decreased {
					log.Infof("cnsvolumeoperationrequestCRDeleted: storagepolicyusage CR: %s has no reserved field, "+
						"skipping decrease for CnsVolumeOperationRequest: %s",
						patchedStoragePolicyUsageCR.Name, cnsVolumeOperationRequestName)
					return false
				}
				reserved.Sub(*cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved)
				return true
			})
		if err != nil {
			log.Errorf("updateStoragePolicyUsage failed. err: %v", err)
			return
		}
		if !decreased {
			return
		}
		log.Infof("cnsvolumeoperationrequestCRDeleted: Successfully decreased the reserved field by %s "+
			"for storagepolicyusage CR: %s CnsVolumeOperationRequest: %s",
			cnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved.String(),
			storagePolicyUsageCR.Name, cnsVolumeOperationRequestName)
	}
}

// cnsvolumeoperationrequestCRUpdated checks if the cnsvolumeoperationrequest instance reserved field is updated
func cnsvolumeoperationrequestCRUpdated(oldObj interface{}, newObj interface{}) {
	ctx, log := logger.GetNewContextWithLogger()
	// Verify both objects received.
	var (
		oldcnsvolumeoperationrequestObj cnsvolumeoperationrequestv1alpha1.CnsVolumeOperationRequest
		newcnsvolumeoperationrequestObj cnsvolumeoperationrequestv1alpha1.CnsVolumeOperationRequest
	)
	err := runtime.DefaultUnstructuredConverter.FromUnstructured(
		newObj.(*unstructured.Unstructured).Object, &newcnsvolumeoperationrequestObj)
	if err != nil {
		log.Errorf("cnsvolumeoperationrequestCRUpdated: failed to cast new object %+v to %s. Error: %+v", newObj,
			cnsvolumeoperationrequest.CRDSingular, err)
		return
	}
	err = runtime.DefaultUnstructuredConverter.FromUnstructured(
		oldObj.(*unstructured.Unstructured).Object, &oldcnsvolumeoperationrequestObj)
	if err != nil {
		log.Errorf("cnsvolumeoperationrequestCRUpdated: failed to cast old object %+v to %s. Error: %+v", oldObj,
			cnsvolumeoperationrequest.CRDSingular, err)
		return
	}
	// Check for the below set of conditions:
	// 1. Previous Cnsvolumeoperationrequest object's StorageQuotaDetails should not be nil
	// 2. Previous Cnsvolumeoperationrequest object's StorageQuotaDetails.Reserved should not be nil
	// 3. Current Cnsvolumeoperationrequest object's StorageQuotaDetails should not be nil
	// 4. Current Cnsvolumeoperationrequest object's StorageQuotaDetails.Reserved should not be nil
	// 5. Current Cnsvolumeoperationrequest object's StorageQuotaDetails.Reserved value has changed
	if oldcnsvolumeoperationrequestObj.Status.StorageQuotaDetails != nil &&
		oldcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved != nil &&
		newcnsvolumeoperationrequestObj.Status.StorageQuotaDetails != nil &&
		newcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved != nil &&
		(oldcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved.Value() !=
			newcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved.Value()) {
		// Update StoragePolicyUsage reserved field
		restConfig, err := config.GetConfig()
		if err != nil {
			log.Errorf("failed to get Kubernetes config. Err: %+v", err)
			return
		}
		cnsOperatorClient, err := k8s.NewClientForGroup(ctx, restConfig, cnsoperatorv1alpha1.GroupName)
		if err != nil {
			log.Errorf("Failed to create CnsOperator client. Err: %+v", err)
			return
		}
		cnsVolumeOperationRequestName := newcnsvolumeoperationrequestObj.Name
		isSnapshot := checkOperationRequestCRForSnapshot(ctx, cnsVolumeOperationRequestName)
		// A reservation is released from the StoragePolicyUsage it was made against, i.e. the owner recorded
		// with it in the old object; a new reservation is made against the owner in the new object.
		quotaOwner := newcnsvolumeoperationrequestObj.Status.StorageQuotaDetails
		if newcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved.Value() <
			oldcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved.Value() {
			quotaOwner = oldcnsvolumeoperationrequestObj.Status.StorageQuotaDetails
		}
		storagePolicyUsageInstanceName := ""
		if isSnapshot {
			log.Infof("Update event receieved for snapshot operation on volumeID %s CnsVolumeOperationRequest: %s",
				newcnsvolumeoperationrequestObj.Status.VolumeID, cnsVolumeOperationRequestName)
			// Fetch StoragePolicyUsage instance for storageClass associated with the snapshot.
			storagePolicyUsageInstanceName = deriveStoragePolicyUsageKeyForDeletion(
				quotaOwner.StorageClassName, quotaOwner.VolumeAttributesClassName) + "-" +
				storagepolicyv1alpha3.NameSuffixForSnapshot

		} else {
			log.Infof("Update event receieved for volume operation on volumeID %s CnsVolumeOperationRequest: %s",
				newcnsvolumeoperationrequestObj.Status.VolumeID, cnsVolumeOperationRequestName)
			// Fetch StoragePolicyUsage instance holding this operation's reservation.
			storagePolicyUsageInstanceName = deriveStoragePolicyUsageKeyForDeletion(
				quotaOwner.StorageClassName, quotaOwner.VolumeAttributesClassName) + "-" +
				storagepolicyv1alpha3.NameSuffixForPVC
		}

		storagePolicyUsageCR := &storagepolicyv1alpha3.StoragePolicyUsage{}
		err = cnsOperatorClient.Get(ctx, k8stypes.NamespacedName{
			Namespace: quotaOwner.Namespace,
			Name:      storagePolicyUsageInstanceName},
			storagePolicyUsageCR)
		if err != nil {
			log.Errorf("failed to fetch %s instance with name %s from supervisor namespace %s. Error: %+v",
				storagepolicyv1alpha3.CRDSingular, storagePolicyUsageInstanceName,
				quotaOwner.Namespace, err)
			return
		}
		log.Infof("Fetched storagePolicyUsage CR %s", storagePolicyUsageCR.Name)
		log.Debugf("old cnsvolumeoperationrequestObj %+v and new cnsvolumeoperationrequestObj %+v",
			oldcnsvolumeoperationrequestObj, newcnsvolumeoperationrequestObj)
		if newcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved.Value() >
			oldcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved.Value() {
			// This is a case where CSI Driver container increases the value of "reserved" field in
			// CnsVolumeOperationRequest during in-flight CreateVolume/CreateSnapshot operation. And subsequently,
			// the "reserved" field in StoragePolicyUsage needs to be increased based on the
			// CnsVolumeOperationRequest "reserved" field
			var increased bool
			err := UpdateStoragePolicyUsage(ctx, cnsOperatorClient, storagePolicyUsageCR,
				func(patchedStoragePolicyUsageCR *storagepolicyv1alpha3.StoragePolicyUsage) bool {
					// Move forward only if StoragePolicyUsage CR has Status.QuotaUsage fields not nil
					increased = patchedStoragePolicyUsageCR.Status.ResourceTypeLevelQuotaUsage != nil
					if !increased {
						return false
					}
					log.Infof("Increase the reserved value in storagePolicyUsage CR %s by %d",
						patchedStoragePolicyUsageCR.Name,
						newcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved.Value())
					addToQuotaUsage(&patchedStoragePolicyUsageCR.Status.ResourceTypeLevelQuotaUsage.Reserved,
						*newcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved)
					return true
				})
			if err != nil {
				log.Errorf("updateStoragePolicyUsage failed. err: %v", err)
				return
			}
			if increased {
				log.Infof("cnsvolumeoperationrequestCRUpdated: Successfully increased the reserved field by %s "+
					"for storagepolicyusage CR: %s CnsVolumeOperationRequest: %s",
					newcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved.String(),
					storagePolicyUsageCR.Name, cnsVolumeOperationRequestName)
			}
		} else {
			// This is a case where CSI Driver container decreases the value of "reserved" value in
			// CnsVolumeOperationRequest. This change can be done in 2 scenarios:
			// 1. after a successful Create/Expand volume operation: subsequently, the "reserved" field
			// needs to be decreased and the "used" field needs to be increased in StoragePolicyUsage CR.
			// 2. when the latest CNS task tracked by the CNSVolumeOperationRequest errors out: in this case,
			// just the "reserved" field in StoragePolicyUsage needs to be decreased.
			log.Infof("Decrease the reserved value in storagePolicyUsage CR %s by %s CnsVolumeOperationRequest: %s",
				storagePolicyUsageCR.Name, oldcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved.String(),
				cnsVolumeOperationRequestName)
			var increaseUsed bool
			// usedTransferKey is set when "used" must be charged to a StoragePolicyUsage other than the one
			// holding the reservation.
			var usedTransferKey string
			if !isSnapshot {
				// Fetch the latest task of the CNSVolumeOperationRequest instance and increment
				// "used" only when the task is successful.
				latestOps := newcnsvolumeoperationrequestObj.Status.LatestOperationDetails
				latestOp := latestOps[len(latestOps)-1]
				if latestOp.TaskStatus == cnsvolumeoperationrequest.TaskInvocationStatusSuccess {
					// Idempotency guard: skip the "used" bump if a prior Success entry already
					// exists in this CR's LatestOperationDetails. A single CR represents one
					// logical create for one volume; multiple Success entries can only arise
					// from retry paths (e.g. after CnsVolumeAlreadyExistsFault) that should
					// not double-count storage usage.
					if hasPriorSuccessForVolume(latestOps, latestOp.TaskID) {
						log.Infof("cnsvolumeoperationrequestCRUpdated: skip incrementing "+
							"\"used\" for storagepolicyusage CR %s: a prior successful "+
							"task already accounted for volume %q in "+
							"CnsVolumeOperationRequest: %s (latest taskID: %s)",
							storagePolicyUsageCR.Name,
							newcnsvolumeoperationrequestObj.Status.VolumeID,
							cnsVolumeOperationRequestName, latestOp.TaskID)
					} else if currentKey, ok := getCurrentStoragePolicyUsageKeyForExpansion(ctx,
						cnsVolumeOperationRequestName); ok &&
						currentKey+"-"+storagepolicyv1alpha3.NameSuffixForPVC != storagePolicyUsageInstanceName {
						// The volume's quota has moved to another StoragePolicyUsage (e.g. a VolumeAttributesClass
						// change) since the expansion was reserved. Release the reservation from the
						// StoragePolicyUsage holding it and charge "used" to the one owning the volume now.
						log.Infof("Increase the used value in storagePolicyUsage CR %s-%s instead of %s by %s "+
							"since the volume's quota is now tracked under it. CnsVolumeOperationRequest: %s",
							currentKey, storagepolicyv1alpha3.NameSuffixForPVC, storagePolicyUsageCR.Name,
							oldcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved.String(),
							cnsVolumeOperationRequestName)
						usedTransferKey = currentKey
					} else {
						log.Debugf("Latest task %s in %s instance %s succeeded. Incrementing \"used\" "+
							"field in storagepolicyusage CR", latestOp.TaskID,
							cnsvolumeoperationrequest.CRDSingular, newcnsvolumeoperationrequestObj.Name)
						log.Infof("Increase the used value in storagePolicyUsage CR %s by %s "+
							" since the operation was successful CnsVolumeOperationRequest: %s",
							storagePolicyUsageCR.Name,
							oldcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved.String(),
							cnsVolumeOperationRequestName)
						increaseUsed = true
					}
				}
			} else {
				log.Debug("skip increase `used` capacity, for snapshot operation cnsvolumeinfo informer will increase it")
			}
			var decreasedReserved bool
			err := UpdateStoragePolicyUsage(ctx, cnsOperatorClient, storagePolicyUsageCR,
				func(patchedStoragePolicyUsageCR *storagepolicyv1alpha3.StoragePolicyUsage) bool {
					quotaUsage := patchedStoragePolicyUsageCR.Status.ResourceTypeLevelQuotaUsage
					if quotaUsage == nil {
						quotaUsage = &storagepolicyv1alpha3.QuotaUsageDetails{}
						patchedStoragePolicyUsageCR.Status.ResourceTypeLevelQuotaUsage = quotaUsage
					}
					decreasedReserved = quotaUsage.Reserved != nil
					if decreasedReserved {
						quotaUsage.Reserved.Sub(*oldcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved)
					} else {
						log.Infof("cnsvolumeoperationrequestCRUpdated: storagepolicyusage CR: %s has no reserved "+
							"field, skipping decrease for CnsVolumeOperationRequest: %s",
							patchedStoragePolicyUsageCR.Name, cnsVolumeOperationRequestName)
					}
					if increaseUsed {
						addToQuotaUsage(&quotaUsage.Used, *oldcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved)
					}
					return decreasedReserved || increaseUsed
				})
			if err != nil {
				log.Errorf("patching operation failed for StoragePolicyUsage CR: %s in namespace: %s. err: %v",
					storagePolicyUsageCR.Name, storagePolicyUsageCR.Namespace, err)
				return
			}
			if decreasedReserved {
				log.Infof("cnsvolumeoperationrequestCRUpdated: Successfully decreased the reserved field "+
					"by %s for storagepolicyusage CR: %s in namespace: %s CnsVolumeOperationRequest: %s",
					oldcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved.String(),
					storagePolicyUsageCR.Name, storagePolicyUsageCR.Namespace,
					cnsVolumeOperationRequestName)
			}
			if increaseUsed {
				log.Infof("cnsvolumeoperationrequestCRUpdated: Successfully increased the used field "+
					"by %s for storagepolicyusage CR: %s in namespace: %s CnsVolumeOperationRequest: %s",
					oldcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved.String(),
					storagePolicyUsageCR.Name, storagePolicyUsageCR.Namespace,
					cnsVolumeOperationRequestName)
			}
			if usedTransferKey != "" {
				updateStoragePolicyUsageQuota(ctx, cnsOperatorClient, usedTransferKey, quotaOwner.Namespace,
					storagepolicyv1alpha3.NameSuffixForPVC, oldcnsvolumeoperationrequestObj.Status.StorageQuotaDetails.Reserved,
					false)
			}
		}
	}
}

// getCurrentStoragePolicyUsageKeyForExpansion returns the key (see deriveStoragePolicyUsageKeyForDeletion) of
// the StoragePolicyUsage currently owning the quota of the volume expanded by the given CnsVolumeOperationRequest,
// from the volume's CNSVolumeInfo. It returns false for other operations or if the CNSVolumeInfo is unavailable.
func getCurrentStoragePolicyUsageKeyForExpansion(ctx context.Context, operationRequestName string) (string, bool) {
	volumeID, ok := strings.CutPrefix(operationRequestName, "expand-")
	if !ok || volumeID == "" || volumeInfoService == nil {
		return "", false
	}
	cnsVolumeInfo, err := volumeInfoService.GetVolumeInfoForVolumeID(ctx, volumeID)
	if err != nil {
		return "", false
	}
	return deriveStoragePolicyUsageKeyForDeletion(cnsVolumeInfo.Spec.StorageClassName,
		cnsVolumeInfo.Spec.VolumeAttributeClassName), true
}

// hasPriorSuccessForVolume returns true if latestOps contains a successful
// task entry other than the one identified by currentTaskID. This guards
// against double-counting StoragePolicyUsage.used when a retry path (e.g.
// after CnsVolumeAlreadyExistsFault) causes multiple Success entries to
// accumulate in a single CnsVolumeOperationRequest CR for the same volume.
func hasPriorSuccessForVolume(
	latestOps []cnsvolumeoperationrequestv1alpha1.OperationDetails,
	currentTaskID string,
) bool {
	for i := range latestOps {
		if latestOps[i].TaskID == currentTaskID {
			continue
		}
		if latestOps[i].TaskStatus == cnsvolumeoperationrequest.TaskInvocationStatusSuccess {
			return true
		}
	}
	return false
}

// checkOperationRequestCRForSnapshot will verify if the cnsvolumeopeationrequest CR event is generated
// for snapshot operation
func checkOperationRequestCRForSnapshot(ctx context.Context, operationReqCRName string) bool {
	cnsvolopreqInitial := ""
	if operationReqCRName != "" {
		opreqnameArr := strings.Split(operationReqCRName, "-")
		if len(opreqnameArr) > 0 {
			cnsvolopreqInitial = opreqnameArr[0]
			if cnsvolopreqInitial == "snapshot" || cnsvolopreqInitial == "deletesnapshot" {
				return true
			}
		}
	}
	return false
}

// topoCRAdded checks if the CSINodeTopology instance Status is set to Success
// and populates the MetadataSyncer.topologyVCMap with appropriate values.
func topoCRAdded(obj interface{}) {
	ctx, log := logger.GetNewContextWithLogger()
	// Verify object received.
	var nodeTopoObj csinodetopologyv1alpha1.CSINodeTopology
	err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.(*unstructured.Unstructured).Object, &nodeTopoObj)
	if err != nil {
		log.Errorf("topoCRAdded: failed to cast object %+v to %s. Error: %v", obj,
			csinodetopology.CRDSingular, err)
		return
	}
	// Check if Status is set to Success.
	if nodeTopoObj.Status.Status != csinodetopologyv1alpha1.CSINodeTopologySuccess {
		log.Infof("topoCRAdded: CSINodeTopology instance %q not yet ready. Status: %q",
			nodeTopoObj.Name, nodeTopoObj.Status.Status)
		return
	}
	addLabelsToTopologyVCMap(ctx, nodeTopoObj)
}

// topoCRUpdated checks if the CSINodeTopology instance Status is set to Success
// and populates the MetadataSyncer.topologyVCMap with appropriate values.
func topoCRUpdated(oldObj interface{}, newObj interface{}) {
	ctx, log := logger.GetNewContextWithLogger()
	// Verify both objects received.
	var (
		oldNodeTopoObj csinodetopologyv1alpha1.CSINodeTopology
		newNodeTopoObj csinodetopologyv1alpha1.CSINodeTopology
	)
	err := runtime.DefaultUnstructuredConverter.FromUnstructured(
		newObj.(*unstructured.Unstructured).Object, &newNodeTopoObj)
	if err != nil {
		log.Errorf("topoCRUpdated: failed to cast new object %+v to %s. Error: %+v", newObj,
			csinodetopology.CRDSingular, err)
		return
	}
	err = runtime.DefaultUnstructuredConverter.FromUnstructured(
		oldObj.(*unstructured.Unstructured).Object, &oldNodeTopoObj)
	if err != nil {
		log.Errorf("topoCRUpdated: failed to cast old object %+v to %s. Error: %+v", oldObj,
			csinodetopology.CRDSingular, err)
		return
	}
	// Check if there is any change in the topology labels.
	oldTopoLabelsMap := make(map[string]string)
	for _, label := range oldNodeTopoObj.Status.TopologyLabels {
		oldTopoLabelsMap[label.Key] = label.Value
	}
	newTopoLabelsMap := make(map[string]string)
	for _, label := range newNodeTopoObj.Status.TopologyLabels {
		newTopoLabelsMap[label.Key] = label.Value
	}
	// Check if there are updates to the topology labels in the Status.
	if reflect.DeepEqual(oldTopoLabelsMap, newTopoLabelsMap) {
		log.Debugf("topoCRUpdated: No change in %s CR topology labels. Ignoring the event",
			csinodetopology.CRDSingular)
		return
	}
	// Ideally a CSINodeTopology CR should never be updated after the status is set to Success but
	// in cases where this does happen, in order to maintain the correctness of domainNodeMap, we
	// will first remove the node name from previous topology labels before adding the new values.
	if oldNodeTopoObj.Status.Status == csinodetopologyv1alpha1.CSINodeTopologySuccess {
		log.Warnf("topoCRUpdated: %q instance with name %q has been updated after the Status was set to "+
			"Success. Old object - %+v. New object - %+v", csinodetopology.CRDSingular, oldNodeTopoObj.Name,
			oldNodeTopoObj, newNodeTopoObj)
		removeLabelsFromTopologyVCMap(ctx, oldNodeTopoObj)
	}
	if newNodeTopoObj.Status.Status == csinodetopologyv1alpha1.CSINodeTopologySuccess {
		addLabelsToTopologyVCMap(ctx, newNodeTopoObj)
	}
}

// topoCRDeleted removes the topology to VC mapping for the deleted CSINodeTopology
// instance from the MetadataSyncer.topologyVCMap.
func topoCRDeleted(obj interface{}) {
	ctx, log := logger.GetNewContextWithLogger()
	// Verify object received.
	if unknown, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		if unknown.Obj == nil {
			log.Errorf("topoCRDeleted: received empty DeletedFinalStateUnknown object, ignoring")
			return
		}
		obj = unknown.Obj
	}
	unstruct, ok := obj.(*unstructured.Unstructured)
	if !ok {
		log.Errorf("topoCRDeleted: received non-unstructured object %T, ignoring", obj)
		return
	}
	var nodeTopoObj csinodetopologyv1alpha1.CSINodeTopology
	err := runtime.DefaultUnstructuredConverter.FromUnstructured(unstruct.Object, &nodeTopoObj)
	if err != nil {
		log.Errorf("topoCRDeleted: failed to cast object %+v to %s type. Error: %+v",
			obj, csinodetopology.CRDSingular, err)
		return
	}
	// Delete topology labels from MetadataSyncer.topologyVCMap if the status of the CR was set to Success.
	if nodeTopoObj.Status.Status == csinodetopologyv1alpha1.CSINodeTopologySuccess {
		removeLabelsFromTopologyVCMap(ctx, nodeTopoObj)
	} else {
		log.Debugf("topoCRDeleted: %q instance with name %q and status %q deleted. "+
			"Ignoring update to topologyVCMap", csinodetopology.CRDSingular, nodeTopoObj.Name,
			nodeTopoObj.Status.Status)
	}
}

// removeLabelsFromTopologyVCMap removes the topology label to VC mapping for given CSINodeTopology
// instance in the MetadataSyncer.topologyVCMap parameter.
func removeLabelsFromTopologyVCMap(ctx context.Context, nodeTopoObj csinodetopologyv1alpha1.CSINodeTopology) {
	log := logger.GetLogger(ctx)
	nodeVM, err := nodeMgr.GetNodeVMAndUpdateCache(ctx, nodeTopoObj.Spec.NodeUUID, nil)
	if err != nil {
		log.Errorf("Node %q is not yet registered in the node manager. Error: %+v",
			nodeTopoObj.Spec.NodeUUID, err)
		return
	}
	log.Infof("Removing VC %q mapping for TopologyLabels %+v.", nodeVM.VirtualCenterHost,
		nodeTopoObj.Status.TopologyLabels)
	MetadataSyncer.topologyVCMapLock.Lock()
	defer MetadataSyncer.topologyVCMapLock.Unlock()
	for _, label := range nodeTopoObj.Status.TopologyLabels {
		delete(MetadataSyncer.topologyVCMap[label.Value], nodeVM.VirtualCenterHost)
	}
}

// getVCForTopologySegments uses the MetadataSyncer.topologyVCMap parameter to
// retrieve the VC instance for the given topology segments map.
func getVCForTopologySegments(ctx context.Context, topologySegments map[string][]string) (string, error) {
	log := logger.GetLogger(ctx)
	// vcCountMap keeps a cumulative count of the occurrences of
	// VCs across all labels in the given topology segment.
	vcCountMap := make(map[commontypes.FQDN]int)

	// Find the VC which contains all the labels given in the topologySegments.
	// For example, if topologyVCMap looks like
	// {"region-1": {"vc1": struct{}{}, "vc2": struct{}{} },
	// "zone-1": {"vc1": struct{}{} },
	// "zone-2": {"vc2": struct{}{} },}
	// For a given topologySegment, we will end up with a vcCountMap as follows: {"vc1": 1, "vc2": 2}
	// We go over the vcCountMap to check which VC has a count equal to the len(topologySegment).
	// If we get a single VC match, we return this VC.
	numTopoLabels := 0
	MetadataSyncer.topologyVCMapLock.RLock()
	defer MetadataSyncer.topologyVCMapLock.RUnlock()
	for topologyKey, labelList := range topologySegments {
		for _, label := range labelList {
			if vcList, exists := MetadataSyncer.topologyVCMap[label]; exists {
				numTopoLabels++
				for vc := range vcList {
					vcCountMap[vc] = vcCountMap[vc] + 1
				}
			} else {
				return "", logger.LogNewErrorf(log, "Topology label %q not found in topology to VC mapping.",
					topologyKey+":"+label)
			}
		}
	}
	var commonVCList []commontypes.FQDN
	for vc, count := range vcCountMap {
		// Add VCs to the commonVCList if they satisfied all the labels in the topology segment.
		if count == numTopoLabels {
			commonVCList = append(commonVCList, vc)
		}
	}
	switch {
	case len(commonVCList) > 1:
		return "", logger.LogNewErrorf(log, "Topology segment(s) %+v belong to more than one VC: %+v",
			topologySegments, commonVCList)
	case len(commonVCList) == 1:
		log.Infof("Topology segment(s) %+v belong to VC: %q", topologySegments, commonVCList[0])
		return commonVCList[0].String(), nil
	}
	return "", logger.LogNewErrorf(log, "failed to find the VC associated with topology segments %+v",
		topologySegments)
}

// getTriggerCsiFullSyncInstance gets the full sync instance with name
// "csifullsync".
func getTriggerCsiFullSyncInstance(ctx context.Context,
	client client.Client) (*triggercsifullsyncv1alpha1.TriggerCsiFullSync, error) {
	log := logger.GetLogger(ctx)
	log.Info("get triggercsifullsync instance")
	triggerCsiFullSyncInstance := &triggercsifullsyncv1alpha1.TriggerCsiFullSync{}
	key := k8stypes.NamespacedName{Namespace: "", Name: common.TriggerCsiFullSyncCRName}
	if err := client.Get(ctx, key, triggerCsiFullSyncInstance); err != nil {
		log.Errorf("error get triggercsifullsync instance %+v", err)
		return nil, err
	}
	return triggerCsiFullSyncInstance, nil
}

// updateTriggerCsiFullSyncInstance updates the full sync instance with
// name "csifullsync".
func updateTriggerCsiFullSyncInstance(ctx context.Context,
	client client.Client, instance *triggercsifullsyncv1alpha1.TriggerCsiFullSync) error {
	log := logger.GetLogger(ctx)
	log.Info("updating trigger csi fullsync instance")
	if err := client.Update(ctx, instance); err != nil {
		return err
	}
	log.Info("successfully update triggercsifullsync instance")
	return nil
}

// vcConfigChanged reports whether newVCConfig differs from currentHost/
// oldVCConfig in a way that requires reconnecting to vCenter with new
// credentials, or whether the caller has already decided a reconnect is
// required regardless (forceReconnect). Split out from ReloadConfiguration so
// this comparison can be tested without the surrounding function's much
// larger surface (VC connection, singleton reset, and process exit on
// unrecoverable errors).
func vcConfigChanged(currentHost commontypes.FQDN, oldVCConfig *cnsconfig.VirtualCenterConfig,
	newVCConfig *cnsvsphere.VirtualCenterConfig, forceReconnect bool) bool {
	return currentHost != newVCConfig.Host ||
		oldVCConfig.User != newVCConfig.Username ||
		oldVCConfig.Password != newVCConfig.Password ||
		oldVCConfig.VCSessionManagerURL != newVCConfig.VCSessionManagerURL ||
		oldVCConfig.VCSessionManagerToken != newVCConfig.VCSessionManagerToken ||
		forceReconnect
}

// syncerReloader adapts the syncer's ReloadConfiguration to runtimeconfig.Reloader.
type syncerReloader struct {
	metadataSyncer *metadataSyncInformer
}

// ReloadConfiguration implements runtimeconfig.Reloader.
func (r syncerReloader) ReloadConfiguration(reconnectToVC bool) error {
	return ReloadConfiguration(r.metadataSyncer, reconnectToVC)
}

// These are the non-secret inputs of GetRestClientConfigForSupervisor.
// Retain the actual CA bundle since the path is unchanged on rotation.
type guestSupervisorConnection struct {
	host, tokenFile, caFile, caBundle string
	qps                               float32
	burst                             int
}

// Resolve the namespace lazily so a missing provider file cannot block startup.
func readSupervisorNamespace(ctx context.Context, read func(context.Context) (string, error)) (string, error) {
	ns, err := read(ctx)
	if err != nil {
		return "", fmt.Errorf("read Supervisor namespace: %w", err)
	}
	ns = strings.TrimSpace(ns)
	if ns == "" {
		return "", errors.New("empty Supervisor namespace")
	}
	return ns, nil
}

// Call with the reload lock held. Pin the namespace before returning the clients
// to the first consumer. Subsequent changes must go through configuration reload.
func (s *metadataSyncInformer) guestSupervisorLocked(ctx context.Context,
	readNamespace func(context.Context) (string, error)) (*guestSupervisor, error) {
	sv := s.guestSupervisor
	if sv == nil {
		return nil, errors.New("guest syncer has no Supervisor clients")
	}
	if sv.namespace == "" {
		ns, err := readSupervisorNamespace(ctx, readNamespace)
		if err != nil {
			return nil, err
		}
		sv.namespace = ns
	}
	return sv, nil
}

// Each operation uses the same identity and clients from its first read through
// its last write. Release the lock before any API calls.
func (s *metadataSyncInformer) guestSupervisorForSync(ctx context.Context) (*guestSupervisor, error) {
	defer runtimeconfig.LockReload()()
	return s.guestSupervisorLocked(ctx, cnsconfigGetSupervisorNamespace)
}

func (s *metadataSyncInformer) isCurrentGuestSupervisor(sv *guestSupervisor) bool {
	defer runtimeconfig.LockReload()()
	return s.guestSupervisor == sv
}

// Called at startup or under runtimeconfig.LockReload after both clients are ready.
// Only the policy watcher needs to stop. Metadata and cleanup operations can finish.
func (s *metadataSyncInformer) replaceGuestSupervisorClients(cfg *cnsconfig.Config, sv *guestSupervisor) {
	if s.guestPolicySyncCancel != nil {
		s.guestPolicySyncCancel()
		s.guestPolicySyncCancel = nil
	}
	sv.gc = cfg.GC
	s.guestSupervisor = sv
	s.configInfo.SetCfg(cfg)
}

// Called at initialization or under the reload lock. A token-only refresh
// needs no replacement: client-go reads the rotated BearerTokenFile itself.
func (s *metadataSyncInformer) configureGuestSupervisor(ctx context.Context, cfg *cnsconfig.Config,
	build func(context.Context, string, string) *restclient.Config,
	readNamespace func(context.Context) (string, error)) error {
	rc := build(ctx, cfg.GC.Endpoint, cfg.GC.Port)
	if rc == nil {
		return errors.New("failed to load Supervisor client configuration")
	}
	tls := restclient.AnonymousClientConfig(rc)
	if err := restclient.LoadTLSFiles(tls); err != nil {
		return fmt.Errorf("read Supervisor CA: %w", err)
	}
	conn := guestSupervisorConnection{
		host: rc.Host, tokenFile: rc.BearerTokenFile, caFile: rc.CAFile, caBundle: string(tls.CAData),
		qps: rc.QPS, burst: rc.Burst,
	}
	var namespace string
	prev := s.guestSupervisor
	if prev != nil && prev.namespace != "" {
		var err error
		namespace, err = readSupervisorNamespace(ctx, readNamespace)
		if err != nil {
			return err
		}
	}
	if prev != nil && conn.tokenFile != "" && prev.connection == conn &&
		cfg.GC == prev.gc && namespace == prev.namespace {
		s.configInfo.SetCfg(cfg)
		return nil
	}
	// Keep the file-backed CA and token so long-lived informers can refresh both.
	cns, err := k8s.NewClientForGroup(ctx, rc, cnsoperatorv1alpha1.GroupName)
	if err != nil {
		return fmt.Errorf("create Supervisor CNS client: %w", err)
	}
	core, err := k8s.NewSupervisorClient(ctx, rc)
	if err != nil {
		return fmt.Errorf("create Supervisor core client: %w", err)
	}
	s.replaceGuestSupervisorClients(cfg, &guestSupervisor{namespace: namespace, connection: conn,
		core: core, cns: cns, restConfig: rc})
	return nil
}

// ReloadConfiguration reloads configuration from the secret, and update
// controller's cached configs. The function takes metadatasyncerInformer and
// reconnectToVCFromNewConfig as parameters. If reconnectToVCFromNewConfig
// is set to true, the function re-establishes connection with VC. Otherwise,
// based on the configuration data changed during reload, the function resets
// config, reloads VC connection when credentials are changed and returns
// appropriate error.
func ReloadConfiguration(metadataSyncer *metadataSyncInformer, reconnectToVCFromNewConfig bool) error {
	defer runtimeconfig.LockReload()()
	ctx, log := logger.GetNewContextWithLogger()
	log.Info("Reloading Configuration")
	var cfg *cnsconfig.Config
	var err error
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorVanilla {
		cfg, err = getConfig(ctx)
	} else {
		cfg, err = cnsconfig.GetConfig(ctx)
	}

	if err != nil {
		return logger.LogNewErrorf(log, "failed to read config. Error: %+v", err)
	}
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
		if !cfg.Global.InsecureFlag && cfg.Global.CAFile != cnsconfig.SupervisorCAFilePath {
			log.Warnf("Invalid CA file: %q is set in the vSphere Config Secret. "+
				"Setting correct CA file: %q", cfg.Global.CAFile, cnsconfig.SupervisorCAFilePath)
			cfg.Global.CAFile = cnsconfig.SupervisorCAFilePath
		}
	}

	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorGuest {
		return metadataSyncer.configureGuestSupervisor(ctx, cfg, k8s.GetRestClientConfigForSupervisor,
			cnsconfig.GetSupervisorNamespace)
	}

	if metadataSyncer.clusterFlavor != cnstypes.CnsClusterFlavorWorkload &&
		metadataSyncer.clusterFlavor != cnstypes.CnsClusterFlavorGuest {
		isStorageQuotaM2FSSEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.StorageQuotaM2)
		// Vanilla ReloadConfiguration
		newVcenterConfigs, err := cnsvsphere.GetVirtualCenterConfigs(ctx, cfg)
		if err != nil {
			return logger.LogNewErrorf(log, "failed to get VirtualCenterConfigs. err=%v", err)
		}
		if newVcenterConfigs != nil {
			for _, newVCConfig := range newVcenterConfigs {
				newVCConfig.ReloadVCConfigForNewClient = true
				if metadataSyncer.volumeManagers[newVCConfig.Host] == nil {
					log.Infof("Observed new vCenter server: %q in the config secret. "+
						"Existing syncer Container for re-initialization", newVCConfig.Host)
					unregisterAllvCenterErr := cnsvsphere.UnregisterAllVirtualCenters(ctx)
					if unregisterAllvCenterErr != nil {
						log.Warnf("failed to Unregister all vCenter servers. Error: %v. "+
							"Proceeding to exit the syncer container for re-initialization", unregisterAllvCenterErr)
					}
					os.Exit(1)
				}
				var vcenter *cnsvsphere.VirtualCenter
				vcenter, err = cnsvsphere.GetVirtualCenterInstanceForVCenterHost(ctx, newVCConfig.Host, false)
				if err != nil {
					return logger.LogNewErrorf(log, "failed to get VirtualCenter. err=%v", err)
				}
				vcenter.Config = newVCConfig
				err := metadataSyncer.volumeManagers[newVCConfig.Host].ResetManager(ctx, vcenter)
				if err != nil {
					return logger.LogNewErrorf(log, "failed to reset updated VC object in volumemanager for vCenter: %q "+
						"err=%v", newVCConfig.Host, err)
				}
			}
			if cfg != nil {
				// Update in place, as the controllers hold the same ConfigurationInfo pointer and look up the
				// vCenter from it.
				metadataSyncer.configInfo.SetCfg(cfg)
				log.Infof("updated metadataSyncer.configInfo")
			}
		}
	}

	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
		// retire, set on a reconnect, drops the previous vCenter instance once everything has switched to the
		// new one.
		var retire func(context.Context)
		newVCConfig, err := cnsvsphere.GetVirtualCenterConfig(ctx, cfg)
		if err != nil {
			return logger.LogNewErrorf(log, "failed to get VirtualCenterConfig. err=%v", err)
		}
		isStorageQuotaM2FSSEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.StorageQuotaM2)
		if newVCConfig != nil {
			var vcenter *cnsvsphere.VirtualCenter
			newVCConfig.ReloadVCConfigForNewClient = true
			vcConfig := metadataSyncer.configInfo.GetCfg().VirtualCenter[metadataSyncer.host]
			configChanged := true
			if vcConfig != nil {
				configChanged = vcConfigChanged(metadataSyncer.host, vcConfig, newVCConfig, reconnectToVCFromNewConfig)
			} else {
				log.Warnf("previous vCenter config for host %q not found during reload; forcing reconnect", metadataSyncer.host)
			}
			if configChanged {
				// Connect with the new configuration, which also checks its credentials, and keep this
				// connection: it becomes the instance the syncer uses. The current instance stays registered
				// and connected until everything has switched over to the new one
				// (ReplaceVirtualCenterInstance below), so an error on the way leaves the syncer as it was.
				vcenter = &cnsvsphere.VirtualCenter{Config: newVCConfig, ClientMutex: &sync.Mutex{}}
				if err = vcenter.Connect(ctx); err != nil {
					return logger.LogNewErrorf(log,
						"failed to connect to VirtualCenter host: %s using new credentials, Err: %+v",
						newVCConfig.Host, err)
				}
			} else {
				// Same host and credentials: the cached instance is reused and only its Config field is
				// updated.
				log.Info("Obtaining vCenterInstance")
				vcenter, err = cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, newVCConfig, false)
				if err != nil {
					return logger.LogNewErrorf(log, "failed to get VirtualCenter. err=%v", err)
				}
			}
			vcenter.Config = newVCConfig
			// Nothing uses the new connection until ResetManager runs; log it out if the reload fails before
			// that, so that a failed reload leaves no session open.
			abandon := func() {
				if configChanged {
					if err := vcenter.Disconnect(ctx); err != nil {
						log.Warnf("failed to log out of the new vCenter connection: %v", err)
					}
				}
			}
			// Get the volume manager before anything switches to the new instance. This is the last step that
			// can fail without a way back: once ResetManager points the volume manager at vcenter, abandon would
			// log out an instance that is in use, and once ReplaceVirtualCenterInstance has run, the instance it
			// replaced is in no registry and nothing would log it out.
			volumeManager, err := getVolumeManager(ctx, vcenter, nil, false, false, false,
				metadataSyncer.clusterFlavor, cfg.Global.SupervisorID, cfg.Global.ClusterDistribution)
			if err != nil {
				abandon()
				return logger.LogNewErrorf(log, "failed to create an instance of volume manager. err=%v", err)
			}
			err = metadataSyncer.volumeManager.ResetManager(ctx, vcenter)
			if err != nil {
				abandon()
				return logger.LogNewErrorf(log, "failed to reset volume manager. err=%v", err)
			}
			if configChanged {
				// Register the new instance before the syncer's host and configInfo name it, so that lookups
				// by that host find it. The previous instance and host stay registered and connected until
				// retire runs below.
				retire = cnsvsphere.ReplaceVirtualCenterInstance(ctx, vcenter, metadataSyncer.host)
			}
			metadataSyncer.volumeManager = volumeManager
			storagepool.ResetVC(ctx, vcenter)

			// Full sync indexes its per-vCenter maps by host, so they must exist for the new host
			// before it is used.
			initFullSyncStateForHost(newVCConfig.Host)
			metadataSyncer.host = newVCConfig.Host
		}
		if cfg != nil {
			// Update in place, as the controllers hold the same ConfigurationInfo pointer and look up the
			// vCenter from it.
			metadataSyncer.configInfo.SetCfg(cfg)
			log.Infof("updated metadataSyncer.configInfo")
		}
		if retire != nil {
			// Everything, including configInfo, which the CnsOperator controllers build their vCenter config
			// from, now names the new instance. Drop the previous host's entry if the host changed, and log
			// the previous instance out.
			retire(ctx)
		}
	}
	return nil
}

// initFullSyncStateForHost creates the per-vCenter maps and lock used by full sync for the given host.
// It is a no-op for a host that is already initialized, so state of a running host is never reset.
func initFullSyncStateForHost(host commontypes.FQDN) {
	if cnsDeletionMap == nil {
		cnsDeletionMap = make(map[commontypes.FQDN]map[string]bool)
	}
	if pvMissingLabeledMap == nil {
		pvMissingLabeledMap = make(map[commontypes.FQDN]map[string]bool)
	}
	if cnsCreationMap == nil {
		cnsCreationMap = make(map[commontypes.FQDN]map[string]bool)
	}
	if volumeInfoCrDeletionMap == nil {
		volumeInfoCrDeletionMap = make(map[commontypes.FQDN]map[string]bool)
	}
	if _, ok := cnsDeletionMap[host]; !ok {
		cnsDeletionMap[host] = make(map[string]bool)
	}
	if _, ok := pvMissingLabeledMap[host]; !ok {
		pvMissingLabeledMap[host] = make(map[string]bool)
	}
	if _, ok := cnsCreationMap[host]; !ok {
		cnsCreationMap[host] = make(map[string]bool)
	}
	if _, ok := volumeInfoCrDeletionMap[host]; !ok {
		volumeInfoCrDeletionMap[host] = make(map[string]bool)
	}
	volumeOperationsLockMapMu.Lock()
	defer volumeOperationsLockMapMu.Unlock()
	if volumeOperationsLock == nil {
		volumeOperationsLock = make(map[commontypes.FQDN]*sync.Mutex)
	}
	if _, ok := volumeOperationsLock[host]; !ok {
		volumeOperationsLock[host] = &sync.Mutex{}
	}
}

// LockVolumeOperations takes the volume operations lock of vCenter host and returns the
// function that releases it. The metadata syncer and full sync update CNS under this lock.
// A controller outside this package that removes a volume from CNS takes it around the
// removal, so that an update built while the volume was still registered cannot reach
// CNS after the removal and register the volume again.
//
// Until full sync state exists for host, nothing updates CNS under the lock, so there is
// nothing to wait for and the returned function does nothing.
func LockVolumeOperations(host commontypes.FQDN) (unlock func()) {
	volumeOperationsLockMapMu.RLock()
	lock := volumeOperationsLock[host]
	volumeOperationsLockMapMu.RUnlock()
	if lock == nil {
		return func() {}
	}
	lock.Lock()
	return lock.Unlock
}

// pvcAdded handles PVC add events. On Supervisor cluster, this clears the
// keepAfterDeleteVm control flag for existing PVCs that have VM ownerRefs
// but haven't been processed yet (e.g., on CSI driver upgrade/restart).
func pvcAdded(obj interface{}, metadataSyncer *metadataSyncInformer) {
	// Only process on Supervisor cluster
	if metadataSyncer == nil || metadataSyncer.clusterFlavor != cnstypes.CnsClusterFlavorWorkload {
		return
	}

	pvc, ok := obj.(*v1.PersistentVolumeClaim)
	if pvc == nil || !ok {
		return
	}

	// Skip if already processed (annotation present) - check this first to avoid
	// unnecessary PV lookups and other checks on every syncer restart/resync.
	if pvc.Annotations != nil && pvc.Annotations[common.AnnVMDeleteProtectionCleared] == "true" {
		return
	}

	ctx, log := logger.GetNewContextWithLogger()

	// Only process bound PVCs
	if pvc.Status.Phase != v1.ClaimBound {
		log.Debugf("PVCAdded: PVC %s/%s not in Bound phase; skipping", pvc.Namespace, pvc.Name)
		return
	}

	// Ensure pvLister is initialized before using it
	if metadataSyncer.pvLister == nil {
		log.Debugf("PVCAdded: pvLister not initialized yet; skipping PVC %s/%s", pvc.Namespace, pvc.Name)
		return
	}

	// Get PV object attached to PVC
	pv, err := metadataSyncer.pvLister.Get(pvc.Spec.VolumeName)
	if pv == nil || err != nil {
		if !apierrors.IsNotFound(err) {
			log.Errorf("PVCAdded: Error getting PV for PVC %s/%s: %v", pvc.Namespace, pvc.Name, err)
		}
		return
	}

	// Only process vSphere CSI volumes
	if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != csitypes.Name {
		return
	}

	// Clear keepAfterDeleteVm for existing PVCs with VM ownerRef
	clearKeepAfterDeleteVmForExistingPVC(ctx, pvc, pv.Spec.CSI.VolumeHandle,
		metadataSyncer.volumeManager, metadataSyncer.supervisorClient)
}

// pvcUpdated updates persistent volume claim metadata on VC when pvc labels
// on K8S cluster have been updated.
func pvcUpdated(oldObj, newObj interface{}, metadataSyncer *metadataSyncInformer) {
	ctx, log := logger.GetNewContextWithLogger()
	// Get old and new pvc objects.
	oldPvc, ok := oldObj.(*v1.PersistentVolumeClaim)
	if oldPvc == nil || !ok {
		return
	}
	newPvc, ok := newObj.(*v1.PersistentVolumeClaim)
	if newPvc == nil || !ok {
		return
	}
	log.Debugf("PVCUpdated: PVC Updated from %+v to %+v", oldPvc, newPvc)

	if newPvc.Status.Phase != v1.ClaimBound {
		log.Debugf("PVCUpdated: New PVC not in Bound phase")
		return
	}

	// Get pv object attached to pvc.
	pv, err := metadataSyncer.pvLister.Get(newPvc.Spec.VolumeName)
	if pv == nil || err != nil {
		if !apierrors.IsNotFound(err) {
			log.Errorf("PVCUpdated: Error getting Persistent Volume for pvc %s in namespace %s with err: %v",
				newPvc.Name, newPvc.Namespace, err)
			return
		}
		log.Infof("PVCUpdated: PV with name %s not found using PV Lister. Querying API server to get PV Info",
			newPvc.Spec.VolumeName)
		// Create the kubernetes client from config.
		k8sClient, err := k8s.NewClient(ctx)
		if err != nil {
			log.Errorf("PVCUpdated: Creating Kubernetes client failed. Err: %v", err)
			return
		}
		pv, err = k8sClient.CoreV1().PersistentVolumes().Get(ctx, newPvc.Spec.VolumeName, metav1.GetOptions{})
		if err != nil {
			log.Errorf("PVCUpdated: Error getting Persistent Volume %s from API server with err: %v",
				newPvc.Spec.VolumeName, err)
			return
		}
		log.Debugf("PVCUpdated: Found Persistent Volume %s from API server", newPvc.Spec.VolumeName)
	}

	// Verify if csi migration is ON and check if there is any label update or
	// migrated-to annotation was received for the PVC.
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorVanilla && intreevsphere.FromPV(pv) != nil {
		// If it is a multi VC setup, then skip this volume as we do not support vSphere to CSI migrated volumes
		// on a multi VC deployment.
		if len(metadataSyncer.configInfo.GetCfg().VirtualCenter) > 1 {
			log.Infof("PVCUpdated: %q is a vSphere volume claim in namespace %q."+
				"In-tree vSphere volume are not supported in a multi VC setup. Skipping update",
				newPvc.Name, newPvc.Namespace)
			return
		}

		if !isValidvSphereVolumeClaim(ctx, newPvc.ObjectMeta) {
			if !isValidvSphereVolume(ctx, pv) {
				log.Debugf("PVCUpdated: %q is not a valid vSphere volume claim in namespace %q. Skipping update",
					newPvc.Name, newPvc.Namespace)
				return
			}
		}
		if oldPvc.Status.Phase == v1.ClaimBound &&
			reflect.DeepEqual(newPvc.GetAnnotations(), oldPvc.GetAnnotations()) &&
			reflect.DeepEqual(newPvc.Labels, oldPvc.Labels) {
			log.Debugf("PVCUpdated: PVC labels and annotations have not changed for %s in namespace %s",
				newPvc.Name, newPvc.Namespace)
			return
		}
		// Verify if there is an annotation update
		if !reflect.DeepEqual(newPvc.GetAnnotations(), oldPvc.GetAnnotations()) {
			// Verify if the annotation update is related to migration. If not,
			// return.
			if !HasMigratedToAnnotationUpdate(ctx, oldPvc.GetAnnotations(), newPvc.GetAnnotations(), newPvc.Name) {
				log.Debugf("PVCUpdated: Migrated-to annotation is not added for %s in namespace %s. "+
					"Ignoring other annotation updates", newPvc.Name, newPvc.Namespace)
				// Check if there are no label update, then return.
				if !reflect.DeepEqual(newPvc.Labels, oldPvc.Labels) {
					return
				}
			}
		}
	} else {
		// Verify if pv is vsphere csi volume.
		if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != csitypes.Name {
			log.Debugf("PVCUpdated: Not a vSphere CSI Volume")
			return
		}

		// On Supervisor, manage the keepAfterDeleteVm control flag based on
		// VirtualMachine ownerRef changes. When a VM ownerRef is added, clear
		// the flag (volume lifecycle tied to VM). When removed (and PVC not
		// being deleted), restore the flag so the FCD persists independently.
		if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
			handleVMOwnerRefChange(ctx, oldPvc, newPvc, pv.Spec.CSI.VolumeHandle,
				metadataSyncer.volumeManager, metadataSyncer.supervisorClient)
		}

		// For volumes provisioned by CSI driver, verify if old and new labels are not equal.
		if oldPvc.Status.Phase == v1.ClaimBound && reflect.DeepEqual(newPvc.Labels, oldPvc.Labels) {
			log.Debugf("PVCUpdated: Old PVC and New PVC labels equal")
			return
		}
	}

	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorGuest {
		if shouldSkipGuestMetadataPush(newPvc, pv) {
			log.Infof("PVCUpdated: Skipping CnsVolumeMetadata push for FVS-backed or guest NFS PVC %q in namespace %q",
				newPvc.Name, newPvc.Namespace)
			return
		}
		// Invoke volume updated method for pvCSI.
		pvcsiVolumeUpdated(ctx, newPvc, pv.Spec.CSI.VolumeHandle, metadataSyncer)
	} else {
		if shouldSkipFVSMetadataPushSupervisor(pv) {
			log.Infof("PVCUpdated: Skipping CNS metadata push for FVS-backed PVC %q in namespace %q (volumeHandle=%q)",
				newPvc.Name, newPvc.Namespace, pv.Spec.CSI.VolumeHandle)
			return
		}
		csiPVCUpdated(ctx, newPvc, pv, metadataSyncer)
	}
}

func snapshotDeleted(obj interface{}, metadataSyncer *metadataSyncInformer) {
	ctx, log := logger.GetNewContextWithLogger()
	log = log.With("func", "snapshotDeleted")
	if unknown, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		if unknown.Obj == nil {
			log.Errorf("snapshotDeleted: received empty DeletedFinalStateUnknown object, ignoring")
			return
		}
		obj = unknown.Obj
	}
	snap, ok := obj.(*snapshotv1.VolumeSnapshot)
	if snap == nil || !ok {
		log.Warnf("Unrecognised object %+v", obj)
		return
	}

	log = log.With("snapshot", snap.Name)
	if snap.Status == nil ||
		snap.Status.BoundVolumeSnapshotContentName == nil ||
		*snap.Status.BoundVolumeSnapshotContentName == "" {
		// nothing to do here
		log.Info("snapshot doesn't have any content object created")
		return
	}

	// Remove the guest-cluster-snapshot annotation fields from the corresponding supervisor
	// VolumeSnapshot. This is a best-effort, low-latency complement to the full-sync reconcile
	// (reconcileSupervisorSnapshotAnnotations), which remains the backstop for missed events.
	pvcsiSnapshotDeleted(ctx, snap, metadataSyncer)
}

// pvcDeleted deletes pvc metadata on VC when pvc has been deleted on K8s
// cluster.
func pvcDeleted(obj interface{}, metadataSyncer *metadataSyncInformer) {
	ctx, log := logger.GetNewContextWithLogger()
	pvc, ok := obj.(*v1.PersistentVolumeClaim)
	if pvc == nil || !ok {
		log.Warnf("PVCDeleted: unrecognized object %+v", obj)
		return
	}
	log.Debugf("PVCDeleted: %+v", pvc)
	if pvc.Status.Phase != v1.ClaimBound {
		return
	}
	// Get pv object attached to pvc.
	pv, err := metadataSyncer.pvLister.Get(pvc.Spec.VolumeName)
	if pv == nil || err != nil {
		log.Errorf("PVCDeleted: Error getting Persistent Volume for pvc %s in namespace %s with err: %v",
			pvc.Name, pvc.Namespace, err)
		return
	}

	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorVanilla && intreevsphere.FromPV(pv) != nil {
		// If it is a multi VC setup, then skip this volume as we do not support vSphere to CSI migrated volumes
		// on a multi VC deployment.
		if len(metadataSyncer.configInfo.GetCfg().VirtualCenter) > 1 {
			log.Infof("PVCDeleted: %q is a vSphere volume claim in namespace %q."+
				"In-tree vSphere volume are not supported in a multi VC setup. Skipping delettion of PVC metadata.",
				pvc.Name, pvc.Namespace)
			return
		}

		if !isValidvSphereVolumeClaim(ctx, pvc.ObjectMeta) {
			if !isValidvSphereVolume(ctx, pv) {
				log.Debugf("PVCDeleted: %q is not a valid vSphere volume claim in namespace %q. "+
					"Skipping deletion of PVC metadata.", pvc.Name, pvc.Namespace)
				return
			}
		}
	} else {
		// Verify if pv is vSphere csi volume.
		if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != csitypes.Name {
			log.Debugf("PVCDeleted: Not a vSphere CSI Volume")
			return
		}
	}
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorGuest {
		if shouldSkipGuestMetadataPush(pvc, pv) {
			log.Infof("PVCDeleted: Skipping CnsVolumeMetadata delete for FVS-backed or guest NFS PVC %q in namespace %q",
				pvc.Name, pvc.Namespace)
			return
		}
		// Invoke volume deleted method for pvCSI.
		pvcsiVolumeDeleted(ctx, string(pvc.GetUID()), metadataSyncer, pv)
	} else {
		if shouldSkipFVSMetadataPushSupervisor(pv) {
			log.Infof("PVCDeleted: Skipping CNS metadata delete for FVS-backed PVC %q in namespace %q (volumeHandle=%q)",
				pvc.Name, pvc.Namespace, pv.Spec.CSI.VolumeHandle)
			return
		}
		csiPVCDeleted(ctx, pvc, pv, metadataSyncer)
	}
}

// pvAdded updates the PV labels with linkedclone's volumesnapshot uuid
func pvAdded(obj interface{}, metadataSyncer *metadataSyncInformer) {
	if !IsLinkedCloneSupportFSSEnabled {
		return
	}
	if metadataSyncer.clusterFlavor != cnstypes.CnsClusterFlavorGuest {
		return
	}
	ctx, log := logger.GetNewContextWithLogger()
	pv, ok := obj.(*v1.PersistentVolume)
	if pv == nil || !ok {
		log.Warnf("pvAdded: unrecognized object %+v", obj)
		return
	}
	log.Debugf("pvAdded: PV: %+v", pv)
	// Verify if pv is a vSphere csi volume.
	if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != csitypes.Name {
		log.Debugf("pvAdded: Not a vSphere CSI Volume. PV: %+v", pv)
		return
	}

	if pv.Spec.CSI.VolumeAttributes[common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID] == "" {
		return
	}
	sv, err := metadataSyncer.guestSupervisorForSync(ctx)
	if err != nil {
		log.Warnf("PVAdded: cannot verify fallback for PV %s: %v", pv.Name, err)
		// Still protect the source snapshot locally when fallback can't be verified.
		sv = &guestSupervisor{}
	}
	if err := protectGuestLinkedCloneSnapshot(ctx, metadataSyncer.guestClient, sv.core, sv.namespace, pv); err != nil {
		log.Warnf("PVAdded: %v", err)
	}
}

// pvUpdated updates volume metadata on VC when volume labels on K8S cluster
// have been updated.
func pvUpdated(oldObj, newObj interface{}, metadataSyncer *metadataSyncInformer) {
	ctx, log := logger.GetNewContextWithLogger()
	// Get old and new PV objects.
	oldPv, ok := oldObj.(*v1.PersistentVolume)
	if oldPv == nil || !ok {
		log.Warnf("PVUpdated: unrecognized old object %+v", oldObj)
		return
	}

	newPv, ok := newObj.(*v1.PersistentVolume)
	if newPv == nil || !ok {
		log.Warnf("PVUpdated: unrecognized new object %+v", newObj)
		return
	}
	log.Debugf("PVUpdated: PV Updated from %+v to %+v", oldPv, newPv)

	// Return if new PV status is Pending or Failed.
	if newPv.Status.Phase == v1.VolumePending || newPv.Status.Phase == v1.VolumeFailed {
		log.Debugf("PVUpdated: PV %s metadata is not updated since updated PV is in phase %s",
			newPv.Name, newPv.Status.Phase)
		return
	}
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorVanilla && intreevsphere.FromPV(newPv) != nil {

		// If it is a multi VC setup, then skip this volume as we do not support vSphere to CSI migrated volumes
		// on a multi VC deployment.
		if len(metadataSyncer.configInfo.GetCfg().VirtualCenter) > 1 {
			log.Infof("PVUpdated: %q is a vSphere volume claim in namespace %q."+
				"In-tree vSphere volume are not supported in a multi VC setup."+
				"Skipping PV update.", newPv.Name, newPv.Namespace)
			return
		}

		if !isValidvSphereVolume(ctx, newPv) {
			log.Debugf("PVUpdated: PV %q is not a valid vSphere volume. Skipping update of PV metadata.", newPv.Name)
			return
		}
		if (oldPv.Status.Phase == v1.VolumeAvailable || oldPv.Status.Phase == v1.VolumeBound) &&
			reflect.DeepEqual(newPv.GetAnnotations(), oldPv.GetAnnotations()) &&
			reflect.DeepEqual(newPv.Labels, oldPv.Labels) {
			log.Debug("PVUpdated: PV labels and annotations have not changed")
			return
		}
		// Verify if migration annotation is getting removed.
		if !reflect.DeepEqual(newPv.GetAnnotations(), oldPv.GetAnnotations()) {
			// Verify if the annotation update is related to migration.
			// If not, return.
			if !HasMigratedToAnnotationUpdate(ctx, oldPv.GetAnnotations(), newPv.GetAnnotations(), newPv.Name) {
				log.Debugf("PVUpdated: Migrated-to annotation is not added for %q. Ignoring other annotation updates",
					newPv.Name)
				// Check if there are no label update, then return.
				if !reflect.DeepEqual(newPv.Labels, oldPv.Labels) {
					return
				}
			}
		}
	} else {
		// Verify if pv is a vSphere csi volume.
		if newPv.Spec.CSI == nil || newPv.Spec.CSI.Driver != csitypes.Name {
			log.Debugf("PVUpdated: PV is not a vSphere CSI Volume: %+v", newPv)
			return
		}
		// Return if labels are unchanged.
		if (oldPv.Status.Phase == v1.VolumeAvailable || oldPv.Status.Phase == v1.VolumeBound) &&
			reflect.DeepEqual(newPv.GetLabels(), oldPv.GetLabels()) {
			log.Debugf("PVUpdated: PV labels have not changed")
			return
		}
	}
	if oldPv.Status.Phase == v1.VolumeBound && newPv.Status.Phase == v1.VolumeReleased &&
		oldPv.Spec.PersistentVolumeReclaimPolicy == v1.PersistentVolumeReclaimDelete {
		log.Debugf("PVUpdated: Volume will be deleted by controller")
		return
	}
	if newPv.DeletionTimestamp != nil {
		log.Debugf("PVUpdated: PV already deleted")
		return
	}
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorGuest {
		if shouldSkipGuestMetadataPush(nil, newPv) {
			log.Infof("PVUpdated: Skipping CnsVolumeMetadata push for FVS-backed or guest NFS PV %q (storageClass=%q)",
				newPv.Name, newPv.Spec.StorageClassName)
			return
		}
		// Invoke volume updated method for pvCSI.
		pvcsiVolumeUpdated(ctx, newPv, newPv.Spec.CSI.VolumeHandle, metadataSyncer)
	} else {
		if shouldSkipFVSMetadataPushSupervisor(newPv) {
			log.Infof("PVUpdated: Skipping CNS metadata push for FVS-backed PV %q (volumeHandle=%q)",
				newPv.Name, newPv.Spec.CSI.VolumeHandle)
			return
		}
		csiPVUpdated(ctx, newPv, oldPv, metadataSyncer)
	}
}

// pvDeleted deletes volume metadata on VC when volume has been deleted on
// K8s cluster.
func pvDeleted(obj interface{}, metadataSyncer *metadataSyncInformer) {
	ctx, log := logger.GetNewContextWithLogger()
	pv, ok := obj.(*v1.PersistentVolume)
	if pv == nil || !ok {
		log.Warnf("PVDeleted: unrecognized object %+v", obj)
		return
	}
	log.Debugf("PVDeleted: PV: %+v", pv)

	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorVanilla && intreevsphere.FromPV(pv) != nil {

		// If it is a multi VC setup, then skip this volume as we do not support vSphere to CSI migrated volumes
		// on a multi VC deployment.
		if len(metadataSyncer.configInfo.GetCfg().VirtualCenter) > 1 {
			log.Infof("PVUpdated: %q is a vSphere volume claim in namespace %q."+
				"In-tree vSphere volume are not supported in a multi VC setup."+
				"Skipping deletion of PV metadata.", pv.Name, pv.Namespace)
			return
		}

		if !isValidvSphereVolume(ctx, pv) {
			log.Debugf("PVDeleted: PV %q is not a valid vSphereVolume. Skipping deletion of PV metadata.", pv.Name)
			return
		}
	} else {
		// Verify if pv is a vSphere csi volume.
		if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != csitypes.Name {
			log.Debugf("PVDeleted: Not a vSphere CSI Volume. PV: %+v", pv)
			return
		}
	}
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorGuest {
		if shouldSkipGuestMetadataPush(nil, pv) {
			log.Infof("PVDeleted: Skipping CnsVolumeMetadata delete for FVS-backed or guest NFS PV %q (storageClass=%q)",
				pv.Name, pv.Spec.StorageClassName)
			return
		}
		// Invoke volume deleted method for pvCSI.
		pvcsiVolumeDeleted(ctx, string(pv.GetUID()), metadataSyncer, pv)
	} else {
		if shouldSkipFVSMetadataPushSupervisor(pv) {
			log.Infof("PVDeleted: Skipping CNS metadata delete for FVS-backed PV %q (volumeHandle=%q)",
				pv.Name, pv.Spec.CSI.VolumeHandle)
			return
		}
		csiPVDeleted(ctx, pv, metadataSyncer)
	}
}

// podAdded helps register inline vSphere in-tree volumes.
// NOTE: This functionality will be skipped if it is called in a multi-VC environment.
func podAdded(obj interface{}, metadataSyncer *metadataSyncInformer) {
	ctx, log := logger.GetNewContextWithLogger()
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorVanilla {
		// Get pod object.
		pod, ok := obj.(*v1.Pod)
		if pod == nil || !ok {
			log.Warnf("podAdded: unrecognized new object %+v", obj)
			return
		}
		if len(metadataSyncer.configInfo.GetCfg().VirtualCenter) > 1 {
			log.Info("podAdded: In-tree vSphere volume are not supported in a multi VC setup. " +
				"Skipping addition of Pod metadata.")
			return
		}
		// In case if feature state switch is enabled after syncer is
		// deployed, we need to initialize the volumeMigrationService.
		if err := initVolumeMigrationService(ctx, metadataSyncer); err != nil {
			log.Errorf("podAdded: failed to get migration service. Err: %v", err)
			return
		}
		for _, volume := range pod.Spec.Volumes {
			// Migrated in-line in-tree vSphere volumes
			if intreevsphere.FromVolume(&volume) != nil {
				log.Infof("Registering in-tree vSphere inline volume: %q", intreevsphere.FromVolume(&volume).VolumePath)
				volumeHandle, err := volumeMigrationService.GetVolumeID(ctx,
					&migration.VolumeSpec{VolumePath: intreevsphere.FromVolume(&volume).VolumePath}, true)
				if err != nil {
					log.Warnf("podAdded: Failed to get VolumeID from "+
						"volumeMigrationService for volumePath: %q with error %+v", intreevsphere.FromVolume(&volume).VolumePath, err)
					continue
				}
				log.Infof("Successfully registered in-tree vSphere inline volume: %q with "+
					"volume Id: %q", intreevsphere.FromVolume(&volume).VolumePath, volumeHandle)
			}
			// Migrated in-tree static vSphere volumes
			if volume.PersistentVolumeClaim != nil {
				pvc, err := metadataSyncer.pvcLister.PersistentVolumeClaims(pod.Namespace).
					Get(volume.PersistentVolumeClaim.ClaimName)
				if err != nil {
					log.Errorf("Error getting Persistent Volume Claim for volume %s with err: %v", volume.Name, err)
					continue
				}
				// Get pv object attached to pvc.
				pv, err := metadataSyncer.pvLister.Get(pvc.Spec.VolumeName)
				if err != nil {
					log.Errorf("Error getting Persistent Volume for PVC %s in volume %s with err: %v", pvc.Name, volume.Name, err)
					continue
				}
				if intreevsphere.FromPV(pv) != nil {
					_, ok := pv.Annotations[common.AnnDynamicallyProvisioned]
					if !ok {
						// in-tree statically created vSphere volume
						log.Infof("Registering in-tree Static vSphere PV: %q, Volume Path: %q",
							pv.Name, intreevsphere.FromPV(pv).VolumePath)
						volumeHandle, err := volumeMigrationService.GetVolumeID(ctx,
							&migration.VolumeSpec{VolumePath: intreevsphere.FromPV(pv).VolumePath}, true)
						if err != nil {
							log.Warnf("podAdded: Failed to get VolumeID from "+
								"volumeMigrationService for static PV: %q volumePath: %q with error %+v",
								pv.Name, intreevsphere.FromPV(pv).VolumePath, err)
							continue
						}
						log.Infof("Successfully registered in-tree vSphere inline volume: %q with "+
							"volume Id: %q", intreevsphere.FromPV(pv).VolumePath, volumeHandle)
					}
				}
			}
		}
	}
}

// podUpdated updates pod metadata on VC when pod labels have been updated on
// K8s cluster.
func podUpdated(oldObj, newObj interface{}, metadataSyncer *metadataSyncInformer) {
	ctx, log := logger.GetNewContextWithLogger()
	// Get old and new pod objects.
	oldPod, ok := oldObj.(*v1.Pod)
	if oldPod == nil || !ok {
		log.Warnf("PodUpdated: unrecognized old object %+v", oldObj)
		return
	}
	newPod, ok := newObj.(*v1.Pod)
	if newPod == nil || !ok {
		log.Warnf("PodUpdated: unrecognized new object %+v", newObj)
		return
	}

	// If old pod is in pending state and new pod is running, update metadata.
	if oldPod.Status.Phase == v1.PodPending && newPod.Status.Phase == v1.PodRunning {
		log.Debugf("PodUpdated: Pod %s calling updatePodMetadata", newPod.Name)
		// Update pod metadata.
		updatePodMetadata(ctx, newPod, metadataSyncer, false)
	}
}

// podDeleted deletes pod metadata on VC when pod has been deleted on
// K8s cluster.
func podDeleted(obj interface{}, metadataSyncer *metadataSyncInformer) {
	ctx, log := logger.GetNewContextWithLogger()
	// Get pod object.
	pod, ok := obj.(*v1.Pod)
	if pod == nil || !ok {
		log.Warnf("PodDeleted: unrecognized new object %+v", obj)
		return
	}

	log.Debugf("PodDeleted: Pod %s calling updatePodMetadata", pod.Name)
	// Update pod metadata.
	updatePodMetadata(ctx, pod, metadataSyncer, true)
}

// updatePodMetadata updates metadata for volumes attached to the pod.
func updatePodMetadata(ctx context.Context, pod *v1.Pod, metadataSyncer *metadataSyncInformer, deleteFlag bool) {
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorGuest {
		pvcsiUpdatePod(ctx, pod, metadataSyncer, deleteFlag)
	} else {
		csiUpdatePod(ctx, pod, metadataSyncer, deleteFlag)
	}

}

// csiPVCUpdated updates volume metadata for PVC objects on the VC in Vanilla
// k8s and supervisor cluster.
func csiPVCUpdated(ctx context.Context, pvc *v1.PersistentVolumeClaim,
	pv *v1.PersistentVolume, metadataSyncer *metadataSyncInformer) {
	log := logger.GetLogger(ctx)
	var (
		volumeHandle string
		err          error
		vcHost       commontypes.FQDN
		cnsVolumeMgr volumes.Manager
	)
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorVanilla && intreevsphere.FromPV(pv) != nil {
		// In case if feature state switch is enabled after syncer is deployed,
		// we need to initialize the volumeMigrationService.
		if err = initVolumeMigrationService(ctx, metadataSyncer); err != nil {
			log.Errorf("PVC Updated: Failed to get migration service. Err: %v", err)
			return
		}
		migrationVolumeSpec := &migration.VolumeSpec{VolumePath: intreevsphere.FromPV(pv).VolumePath,
			StoragePolicyName: intreevsphere.FromPV(pv).StoragePolicyName}
		volumeHandle, err = volumeMigrationService.GetVolumeID(ctx, migrationVolumeSpec, true)
		if err != nil {
			log.Errorf("PVC Updated: Failed to get VolumeID from volumeMigrationService for migration VolumeSpec: %v "+
				"with error %+v", migrationVolumeSpec, err)
			return
		}
		vcHost, cnsVolumeMgr, err = getVcHostAndVolumeManagerForVolumeID(ctx, metadataSyncer, volumeHandle)
		if err != nil {
			log.Errorf("PVCUpdated: Failed to get VC host and volume manager for the given volume: %v. "+
				"Error occoured: %+v", volumeHandle, err)
			return
		}
	} else {
		volumeFound := false
		volumeHandle = pv.Spec.CSI.VolumeHandle

		vcHost, cnsVolumeMgr, err = getVcHostAndVolumeManagerForVolumeID(ctx, metadataSyncer, volumeHandle)
		if err != nil {
			log.Errorf("PVCUpdated: Failed to get VC host and volume manager for the given volume: %v. "+
				"Error occoured: %+v", volumeHandle, err)
			return
		}
		// Following wait poll is required to avoid race condition between
		// pvcUpdated and pvUpdated. This helps avoid race condition between
		// pvUpdated and pvcUpdated handlers when static PV and PVC is created
		// almost at the same time using single YAML file.
		err = wait.PollUntilContextTimeout(ctx, 5*time.Second, time.Minute, false,
			func(ctx context.Context) (bool, error) {
				queryFilter := cnstypes.CnsQueryFilter{
					VolumeIds: []cnstypes.CnsVolumeId{{Id: volumeHandle}},
				}
				// Query with empty selection. CNS returns only the volume ID from
				// its cache.
				queryResult, err := cnsVolumeMgr.QueryAllVolume(ctx, queryFilter, cnstypes.CnsQuerySelection{})
				if err != nil {
					log.Errorf("PVCUpdated: QueryVolume failed for volume %q with err=%+v", volumeHandle, err.Error())
					return false, err
				}
				if queryResult != nil && len(queryResult.Volumes) == 1 &&
					strings.EqualFold(queryResult.Volumes[0].VolumeId.Id, volumeHandle) {
					log.Infof("PVCUpdated: volume %q found", volumeHandle)
					volumeFound = true
				}
				return volumeFound, nil
			})
		if err != nil {
			log.Errorf("PVCUpdated: Error occurred while polling to check if volume is marked as container volume. "+
				"err: %+v", err)
			return
		}

		if !volumeFound {
			// volumeFound will be false when wait poll times out.
			log.Errorf("PVCUpdated: volume: %q is not marked as the container volume. Skipping PVC entity metadata update",
				volumeHandle)
			return
		}
	}

	vcHostObj, vcHostObjFound := metadataSyncer.configInfo.GetCfg().VirtualCenter[vcHost]
	if !vcHostObjFound {
		log.Errorf("PVCUpdated: failed to find VC host for given volume: %q.", volumeHandle)
		return
	}

	// Create updateSpec.
	var metadataList []cnstypes.BaseCnsEntityMetadata
	entityReference := cnsvsphere.CreateCnsKuberenetesEntityReference(string(cnstypes.CnsKubernetesEntityTypePV),
		pv.Name, "", clusterIDforVolumeMetadata)
	pvcMetadata := cnsvsphere.GetCnsKubernetesEntityMetaData(pvc.Name, pvc.Labels, false,
		string(cnstypes.CnsKubernetesEntityTypePVC), pvc.Namespace, clusterIDforVolumeMetadata,
		[]cnstypes.CnsKubernetesEntityReference{entityReference})

	metadataList = append(metadataList, cnstypes.BaseCnsEntityMetadata(pvcMetadata))
	containerCluster := cnsvsphere.GetContainerCluster(clusterIDforVolumeMetadata,
		vcHostObj.User, metadataSyncer.clusterFlavor,
		metadataSyncer.configInfo.GetCfg().Global.ClusterDistribution)

	updateSpec := &cnstypes.CnsVolumeMetadataUpdateSpec{
		VolumeId: cnstypes.CnsVolumeId{
			Id: volumeHandle,
		},
		Metadata: cnstypes.CnsVolumeMetadata{
			ContainerCluster:      containerCluster,
			ContainerClusterArray: []cnstypes.CnsContainerCluster{containerCluster},
			EntityMetadata:        metadataList,
		},
	}

	log.Debugf("PVCUpdated: Calling UpdateVolumeMetadata with updateSpec: %+v", spew.Sdump(updateSpec))
	if err := cnsVolumeMgr.UpdateVolumeMetadata(ctx, updateSpec); err != nil {
		log.Errorf("PVCUpdated: UpdateVolumeMetadata failed with err %v", err)
	}
}

// csiPVCDeleted deletes volume metadata on VC when volume has been deleted
// on Vanilla k8s and supervisor cluster.
func csiPVCDeleted(ctx context.Context, pvc *v1.PersistentVolumeClaim,
	pv *v1.PersistentVolume, metadataSyncer *metadataSyncInformer) {
	log := logger.GetLogger(ctx)
	// Volume will be deleted by controller when reclaim policy is delete.
	if pv.Spec.PersistentVolumeReclaimPolicy == v1.PersistentVolumeReclaimDelete {
		log.Debugf("PVCDeleted: Reclaim policy is delete")
		return
	}

	// If the PV reclaim policy is retain we need to delete PVC labels.
	var metadataList []cnstypes.BaseCnsEntityMetadata
	pvcMetadata := cnsvsphere.GetCnsKubernetesEntityMetaData(pvc.Name, nil, true,
		string(cnstypes.CnsKubernetesEntityTypePVC), pvc.Namespace,
		clusterIDforVolumeMetadata, nil)
	metadataList = append(metadataList, cnstypes.BaseCnsEntityMetadata(pvcMetadata))

	var volumeHandle string
	var err error
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorVanilla && intreevsphere.FromPV(pv) != nil {
		// In case if feature state switch is enabled after syncer is deployed,
		// we need to initialize the volumeMigrationService.
		if err = initVolumeMigrationService(ctx, metadataSyncer); err != nil {
			log.Errorf("PVC Deleted: Failed to get migration service. Err: %v", err)
			return
		}
		migrationVolumeSpec := &migration.VolumeSpec{VolumePath: intreevsphere.FromPV(pv).VolumePath,
			StoragePolicyName: intreevsphere.FromPV(pv).StoragePolicyName}
		volumeHandle, err = volumeMigrationService.GetVolumeID(ctx, migrationVolumeSpec, true)
		if err != nil {
			log.Errorf("PVC Deleted: Failed to get VolumeID from volumeMigrationService for migration VolumeSpec: %v "+
				"with error %+v", migrationVolumeSpec, err)
			return
		}
	} else {
		volumeHandle = pv.Spec.CSI.VolumeHandle
	}

	vcHost, cnsVolumeMgr, err := getVcHostAndVolumeManagerForVolumeID(ctx, metadataSyncer, volumeHandle)
	if err != nil {
		log.Errorf("PVC Deleted: Failed to get VC host and volume manager for the given volume: %v. "+
			"Error occoured: %+v", volumeHandle, err)
		return
	}

	vcHostObj, vcHostObjFound := metadataSyncer.configInfo.GetCfg().VirtualCenter[vcHost]
	if !vcHostObjFound {
		log.Errorf("PVCDeleted: failed to find VC host for given volume: %q.", volumeHandle)
		return
	}

	containerCluster := cnsvsphere.GetContainerCluster(clusterIDforVolumeMetadata,
		vcHostObj.User, metadataSyncer.clusterFlavor, metadataSyncer.configInfo.GetCfg().Global.ClusterDistribution)
	updateSpec := &cnstypes.CnsVolumeMetadataUpdateSpec{
		VolumeId: cnstypes.CnsVolumeId{
			Id: volumeHandle,
		},
		Metadata: cnstypes.CnsVolumeMetadata{
			ContainerCluster:      containerCluster,
			ContainerClusterArray: []cnstypes.CnsContainerCluster{containerCluster},
			EntityMetadata:        metadataList,
		},
	}

	log.Debugf("PVCDeleted: Calling UpdateVolumeMetadata for volume %s with updateSpec: %+v",
		updateSpec.VolumeId.Id, spew.Sdump(updateSpec))

	if err := cnsVolumeMgr.UpdateVolumeMetadata(ctx, updateSpec); err != nil {
		log.Errorf("PVCDeleted: UpdateVolumeMetadata failed with err %v", err)
	}
}

// csiPVUpdated updates volume metadata on VC when volume labels on Vanilla
// k8s and supervisor cluster have been updated.
func csiPVUpdated(ctx context.Context, newPv *v1.PersistentVolume, oldPv *v1.PersistentVolume,
	metadataSyncer *metadataSyncInformer) {
	log := logger.GetLogger(ctx)
	var metadataList []cnstypes.BaseCnsEntityMetadata
	pvMetadata := cnsvsphere.GetCnsKubernetesEntityMetaData(newPv.Name, newPv.GetLabels(), false,
		string(cnstypes.CnsKubernetesEntityTypePV), "", clusterIDforVolumeMetadata, nil)
	metadataList = append(metadataList, cnstypes.BaseCnsEntityMetadata(pvMetadata))
	var (
		volumeHandle     string
		err              error
		containerCluster cnstypes.CnsContainerCluster
		cnsVolumeMgr     volumes.Manager
		vcHost           commontypes.FQDN
	)
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorVanilla && intreevsphere.FromPV(newPv) != nil {
		// In case if feature state switch is enabled after syncer is deployed,
		// we need to initialize the volumeMigrationService.
		if err = initVolumeMigrationService(ctx, metadataSyncer); err != nil {
			log.Errorf("PVUpdated: Failed to get migration service. Err: %v", err)
			return
		}
		volumeHandle, err = volumeMigrationService.GetVolumeID(ctx,
			&migration.VolumeSpec{VolumePath: intreevsphere.FromPV(newPv).VolumePath,
				StoragePolicyName: intreevsphere.FromPV(newPv).StoragePolicyName}, true)
		if err != nil {
			log.Errorf("PVUpdated: Failed to get VolumeID from volumeMigrationService for volumePath: %s with error %+v",
				intreevsphere.FromPV(newPv).VolumePath, err)
			return
		}
	} else {
		volumeHandle = newPv.Spec.CSI.VolumeHandle
	}

	// TODO: Revisit the logic for static PV update once we have a specific
	// return code from CNS for UpdateVolumeMetadata if the volume is not
	// registered as CNS volume. The issue is being tracked here:
	// https://github.com/kubernetes-sigs/vsphere-csi-driver/issues/579

	// Dynamically provisioned PVs have a volume attribute called
	// 'storage.kubernetes.io/csiProvisionerIdentity' in their CSI spec, which
	// is set by external-provisioner.
	var isdynamicCSIPV bool
	if newPv.Spec.CSI != nil {
		_, isdynamicCSIPV = newPv.Spec.CSI.VolumeAttributes[attribCSIProvisionerID]
	}

	if oldPv.Status.Phase == v1.VolumePending &&
		(newPv.Status.Phase == v1.VolumeAvailable || newPv.Status.Phase == v1.VolumeBound) &&
		!isdynamicCSIPV && newPv.Spec.CSI != nil {
		// Static PV is Created.
		var volumeType string
		if IsFileVolume(oldPv) {
			volumeType = common.FileVolumeType
		} else {
			volumeType = common.BlockVolumeType
		}
		log.Debugf("PVUpdated: observed static volume provisioning for the PV: %q with volumeType: %q",
			newPv.Name, volumeType)
		queryFilter := cnstypes.CnsQueryFilter{
			VolumeIds: []cnstypes.CnsVolumeId{{Id: oldPv.Spec.CSI.VolumeHandle}},
		}

		if len(metadataSyncer.configInfo.GetCfg().VirtualCenter) > 1 {
			if volumeType == common.BlockVolumeType {
				// If it is a multi VC deployment, figure out FCD's location based on PV's nodeAffinity rules.
				vcHost, cnsVolumeMgr, err = getVcHostAndVolumeManagerFromPvNodeAffinity(ctx, newPv, metadataSyncer)
				if err != nil {
					log.Errorf("PVUpdated: Failed to get VC host and volume manager for multi VC setup. "+
						"Error occurred: %+v", err)
					generateEventOnPv(ctx, oldPv, v1.EventTypeWarning,
						staticVolumeProvisioningFailure,
						fmt.Sprintf("Failed to identify VC for volume: %v. Check topology/nodeAffinity on "+
							"the PV and vCenter connectivity for the configured VCs", err))
					return
				}
			} else {
				// If VolumeID to VC mappping is found, volume is already created.
				// PV metadata needs to be updated
				vcHost, cnsVolumeMgr, err = getVcHostAndVolumeManagerForVolumeID(ctx, metadataSyncer, volumeHandle)
				if err != nil {
					log.Errorf("PVUpdated: Failed to get VC host and volume manager. "+
						"Error occurred: %+v", err)

					// Could not find vcHost mapping, attempt to create the volume on all VCs utill successful
					vcHost, _, err = createVolumeOnMultiVc(ctx, oldPv, metadataSyncer,
						volumeType, metadataList, volumeHandle)
					if err == nil {
						log.Infof("PVUpdated: Successfully created static file volume %q on VC %s", newPv.Name, vcHost)
					} else {
						// Failed to create static PV
						log.Errorf("PVUpdated: Failed to create static file volume %q. Error: %+v", newPv.Name, err)
						generateEventOnPv(ctx, oldPv, v1.EventTypeWarning,
							staticVolumeProvisioningFailure,
							fmt.Sprintf("Failed to create volume on any of the VCs: %v. Check vCenter "+
								"connectivity/credentials for all configured VCs in the config secret", err))
						return
					}
					return
				}
				// Volume to VC mapping already exists.
				// PV is required to be updated.
			}
		} else {
			// In case of a single VC set up, no need to look up topology segments.
			vcHost, cnsVolumeMgr, err = getVcHostAndVolumeManagerForVolumeID(ctx, metadataSyncer, volumeHandle)
			if err != nil {
				log.Errorf("PVUpdated: Failed to get VC host and volume manager for single VC setup. "+
					"Error occoured: %+v", err)
				generateEventOnPv(ctx, oldPv, v1.EventTypeWarning,
					staticVolumeProvisioningFailure,
					fmt.Sprintf("Failed to identify VC for volume: %v. Check topology/nodeAffinity on "+
						"the PV and vCenter connectivity for the configured VC", err))
				return
			}
		}

		volumeOperationsLock[vcHost].Lock()
		defer volumeOperationsLock[vcHost].Unlock()

		vcHostObj, vcHostObjFound := metadataSyncer.configInfo.GetCfg().VirtualCenter[vcHost]
		if !vcHostObjFound {
			log.Errorf("PVUpdated: failed to find VC host for given volume: %q.", volumeHandle)
			return
		}

		containerCluster = cnsvsphere.GetContainerCluster(clusterIDforVolumeMetadata,
			vcHostObj.User, metadataSyncer.clusterFlavor,
			metadataSyncer.configInfo.GetCfg().Global.ClusterDistribution)

		if volumeType == common.BlockVolumeType || len(metadataSyncer.configInfo.GetCfg().VirtualCenter) == 1 {
			// QueryAll with no selection will return only the volume ID.
			queryResult, err := cnsVolumeMgr.QueryAllVolume(ctx, queryFilter, cnstypes.CnsQuerySelection{})
			if err != nil {
				log.Errorf("PVUpdated: QueryVolume failed for volume %q with err=%+v", oldPv.Spec.CSI.VolumeHandle, err.Error())
				return
			}
			if len(queryResult.Volumes) == 0 {
				log.Infof("PVUpdated: Verified volume: %q is not marked as container volume in CNS. "+
					"Calling CreateVolume with BackingID to mark volume as Container Volume.", oldPv.Spec.CSI.VolumeHandle)
				// Call CreateVolume for Static Volume Provisioning.
				err = createCnsVolume(ctx, oldPv, metadataSyncer, cnsVolumeMgr, volumeType, vcHost, metadataList, volumeHandle)
				if err != nil {
					errMsg := fmt.Sprintf("Failed to create volume on VC %s: %v. Check vCenter connectivity "+
						"and credentials for VC %s in the config secret", vcHost, err, vcHost)
					log.Errorf(errMsg)
					generateEventOnPv(ctx, oldPv, v1.EventTypeWarning,
						staticVolumeProvisioningFailure, errMsg)
				}
				return
			} else if strings.EqualFold(queryResult.Volumes[0].VolumeId.Id, oldPv.Spec.CSI.VolumeHandle) {
				log.Infof("PVUpdated: Verified volume: %q is already marked as container volume in CNS.",
					oldPv.Spec.CSI.VolumeHandle)
				// Volume is already present in the CNS, so continue with the
				// UpdateVolumeMetadata.
			} else {
				log.Infof("PVUpdated: Queried volume: %q is other than requested volume: %q.",
					oldPv.Spec.CSI.VolumeHandle, queryResult.Volumes[0].VolumeId.Id)
				// unknown Volume is returned from the CNS, so returning from here.
				return
			}
		}
	} else {
		// This is the case where updates are detected on an existing PV.
		// Look up VC for the given volume from in-memory map.
		vcHost, cnsVolumeMgr, err = getVcHostAndVolumeManagerForVolumeID(ctx, metadataSyncer, volumeHandle)
		if err != nil {
			log.Errorf("PVUpdated: Failed to get VC host and volume manager for single VC setup. "+
				"Error occoured: %+v", err)
			return
		}

		vcHostObj, vcHostObjFound := metadataSyncer.configInfo.GetCfg().VirtualCenter[vcHost]
		if !vcHostObjFound {
			log.Errorf("PVUpdated: failed to find VC host for given volume: %q.", volumeHandle)
			return
		}

		containerCluster = cnsvsphere.GetContainerCluster(clusterIDforVolumeMetadata,
			vcHostObj.User, metadataSyncer.clusterFlavor,
			metadataSyncer.configInfo.GetCfg().Global.ClusterDistribution)
	}
	// CNS records the host of a dynamically provisioned host-local volume from the
	// placement result, so the update for such a PV sends only its zones. A PV that CSI
	// did not provision, such as one created by CnsRegisterVolume, has no placement
	// result, so its host comes from the PV node affinity.
	var hostMoIDs map[string]string
	if !isdynamicCSIPV {
		hostMoIDs = getHostMoIDsForAffinity(ctx, metadataSyncer)
	}
	// Call UpdateVolumeMetadata for all other cases.
	updateSpec := &cnstypes.CnsVolumeMetadataUpdateSpec{
		VolumeId: cnstypes.CnsVolumeId{
			Id: volumeHandle,
		},
		Metadata: cnstypes.CnsVolumeMetadata{
			ContainerCluster:      containerCluster,
			ContainerClusterArray: []cnstypes.CnsContainerCluster{containerCluster},
			EntityMetadata:        metadataList,
			Affinity:              getCnsVolumeAffinity(newPv, metadataSyncer.clusterFlavor, hostMoIDs),
		},
	}

	log.Debugf("PVUpdated: Calling UpdateVolumeMetadata for volume %q with updateSpec: %+v",
		updateSpec.VolumeId.Id, spew.Sdump(updateSpec))
	if err := cnsVolumeMgr.UpdateVolumeMetadata(ctx, updateSpec); err != nil {
		log.Errorf("PVUpdated: UpdateVolumeMetadata failed with err %v", err)
		return
	}
	log.Debugf("PVUpdated: UpdateVolumeMetadata succeed for the volume %q with updateSpec: %+v",
		updateSpec.VolumeId.Id, spew.Sdump(updateSpec))
}

// deriveStoragePolicyUsageKeyForDeletion returns the key (StorageClass name, or
// "vac-"+VolumeAttributesClass name) of the StoragePolicyUsage CR that owns a
// volume's quota, for use when decrementing "Used" on volume deletion. When the
// VM/PVC storage-policy mutability FSS is enabled, a volume's quota can be tracked
// under the VAC-keyed SPU once it has a VolumeAttributesClass (e.g. after a
// storage-policy migration via ModifyVolume); otherwise it stays on the
// StorageClass-keyed SPU. This must stay consistent with the key derivation in
// handleVACChangeForVolumeInfo, or a migrated volume's usage will be decremented
// from the wrong (stale) SPU on deletion. It is also used by the
// CnsVolumeOperationRequest handlers so that an expansion of a migrated volume
// is reserved and charged against the same VAC-keyed SPU.
func deriveStoragePolicyUsageKeyForDeletion(storageClassName, vacName string) string {
	if IsVMPVCStoragePolicyMutabilityEnabled && vacName != "" {
		return "vac-" + vacName
	}
	return storageClassName
}

// csiPVDeleted deletes volume metadata on VC when volume has been deleted on
// Vanills k8s and supervisor cluster.
func csiPVDeleted(ctx context.Context, pv *v1.PersistentVolume, metadataSyncer *metadataSyncInformer) {
	log := logger.GetLogger(ctx)
	if IsPodVMOnStretchSupervisorFSSEnabled {
		volumeInfo, err := volumeInfoService.GetVolumeInfoForVolumeID(ctx, pv.Spec.CSI.VolumeHandle)
		if err != nil {
			log.Errorf("failed to fetch CnsVolumeInfo CR. Error: %+v", err)
			return
		}
		restConfig, err := config.GetConfig()
		if err != nil {
			log.Errorf("failed to fetch kubernetes config. Error: %+v", err)
			return
		}
		cnsOperatorClient, err := k8s.NewClientForGroup(ctx, restConfig, cnsoperatorv1alpha1.GroupName)
		if err != nil {
			log.Errorf("failed to create CNSOperator client. Error: %+v", err)
			return
		}

		// Fetch StoragePolicyUsage instance owning this volume's quota.
		storagePolicyUsageInstanceName := deriveStoragePolicyUsageKeyForDeletion(
			volumeInfo.Spec.StorageClassName, volumeInfo.Spec.VolumeAttributeClassName) + "-" +
			storagepolicyv1alpha3.NameSuffixForPVC
		storagePolicyUsageCR := &storagepolicyv1alpha3.StoragePolicyUsage{}
		err = cnsOperatorClient.Get(ctx, k8stypes.NamespacedName{
			Namespace: volumeInfo.Spec.Namespace,
			Name:      storagePolicyUsageInstanceName},
			storagePolicyUsageCR)
		if err != nil {
			log.Errorf("failed to fetch %s instance with name %q from supervisor namespace %q. Error: %+v",
				storagepolicyv1alpha3.CRDSingular, storagePolicyUsageInstanceName,
				volumeInfo.Spec.Namespace, err)
			return
		}

		// Decrease the used capacity in StoragePolicyUsage instance as we are deleting the volume.
		var decreased bool
		err = UpdateStoragePolicyUsage(ctx, cnsOperatorClient, storagePolicyUsageCR,
			func(patchedStoragePolicyUsageCR *storagepolicyv1alpha3.StoragePolicyUsage) bool {
				used := storagePolicyUsageUsed(patchedStoragePolicyUsageCR)
				if used == nil {
					log.Infof("Failed to update used capacity in StoragePolicyUsage: %q in namespace: %q "+
						"StoragePolicyUsage has no used capacity. Usage field computation will be deferred to CSI full sync.",
						patchedStoragePolicyUsageCR.Name, patchedStoragePolicyUsageCR.Namespace)
					return false
				}
				decreased = used.Value() >= volumeInfo.Spec.Capacity.Value()
				if !decreased {
					log.Infof("Failed to update used capacity in StoragePolicyUsage: %q in namespace: %q "+
						"StoragePolicyUsage has used capacity as: %v Mb and is lesser than the capacity of the volume "+
						"getting deleted: %v Mb. Usage field computation will be deferred to CSI full sync.",
						patchedStoragePolicyUsageCR.Name, patchedStoragePolicyUsageCR.Namespace,
						used.ScaledValue(resource.Mega), volumeInfo.Spec.Capacity.ScaledValue(resource.Mega))
					return false
				}
				used.Sub(*volumeInfo.Spec.Capacity)
				return true
			})
		if err != nil {
			log.Errorf("updateStoragePolicyUsage failed. err: %v", err)
			return
		}
		if decreased {
			log.Infof("Successfully decreased the used capacity by %v Mb for StoragePolicyUsage: %q in namespace: %q",
				volumeInfo.Spec.Capacity.ScaledValue(resource.Mega), storagePolicyUsageCR.Name, storagePolicyUsageCR.Namespace)
		}
	}
	// Delete the CNSVolumeInfo instance for this volume.
	if pv.Spec.CSI != nil && volumeInfoService != nil {
		err := volumeInfoService.DeleteVolumeInfo(ctx, pv.Spec.CSI.VolumeHandle)
		if err != nil {
			log.Errorf("failed to delete cnsVolumeInfo CR for volume: %q. Error: %+v", pv.Spec.CSI.VolumeHandle, err)
			return
		}
	}
	if pv.Spec.ClaimRef != nil && pv.Status.Phase == v1.VolumeReleased &&
		pv.Spec.PersistentVolumeReclaimPolicy == v1.PersistentVolumeReclaimDelete {
		log.Debugf("PVDeleted: Volume deletion will be handled by Controller")
		return
	}

	if IsFileVolume(pv) {
		vcHost, cnsVolumeMgr, err := getVcHostAndVolumeManagerForVolumeID(ctx, metadataSyncer, pv.Spec.CSI.VolumeHandle)
		if err != nil {
			log.Errorf("PVDeleted: Failed to get VC host and volume manager for single VC setup. "+
				"Error occoured: %+v", err)
			return
		}

		volumeOperationsLock[vcHost].Lock()
		defer volumeOperationsLock[vcHost].Unlock()

		vcHostObj, vcHostObjFound := metadataSyncer.configInfo.GetCfg().VirtualCenter[vcHost]
		if !vcHostObjFound {
			log.Errorf("PVDeleted: failed to find VC host for given file volume: %q.", pv.Name)
			return
		}

		log.Debugf("PVDeleted: vSphere CSI Driver is calling UpdateVolumeMetadata to "+
			"delete volume metadata references for PV: %q", pv.Name)
		var metadataList []cnstypes.BaseCnsEntityMetadata
		pvMetadata := cnsvsphere.GetCnsKubernetesEntityMetaData(pv.Name, nil, true,
			string(cnstypes.CnsKubernetesEntityTypePV), "", clusterIDforVolumeMetadata, nil)
		metadataList = append(metadataList, cnstypes.BaseCnsEntityMetadata(pvMetadata))

		containerCluster := cnsvsphere.GetContainerCluster(clusterIDforVolumeMetadata,
			vcHostObj.User, metadataSyncer.clusterFlavor, metadataSyncer.configInfo.GetCfg().Global.ClusterDistribution)
		updateSpec := &cnstypes.CnsVolumeMetadataUpdateSpec{
			VolumeId: cnstypes.CnsVolumeId{
				Id: pv.Spec.CSI.VolumeHandle,
			},
			Metadata: cnstypes.CnsVolumeMetadata{
				ContainerCluster:      containerCluster,
				ContainerClusterArray: []cnstypes.CnsContainerCluster{containerCluster},
				EntityMetadata:        metadataList,
			},
		}

		log.Debugf("PVDeleted: Calling UpdateVolumeMetadata for volume %s with updateSpec: %+v",
			updateSpec.VolumeId.Id, spew.Sdump(updateSpec))
		if err := cnsVolumeMgr.UpdateVolumeMetadata(ctx, updateSpec); err != nil {
			log.Errorf("PVDeleted: UpdateVolumeMetadata failed with err %v", err)
			return
		}
		queryFilter := cnstypes.CnsQueryFilter{
			VolumeIds: []cnstypes.CnsVolumeId{
				{
					Id: pv.Spec.CSI.VolumeHandle,
				},
			},
		}
		queryResult, err := utils.QueryVolumeUtil(ctx, cnsVolumeMgr, queryFilter, nil)
		if err != nil {
			log.Error("PVDeleted: QueryVolumeUtil failed with err=%+v", err.Error())
			return
		}
		if queryResult != nil && len(queryResult.Volumes) == 1 &&
			len(queryResult.Volumes[0].Metadata.EntityMetadata) == 0 {
			log.Infof("PVDeleted: Volume: %q is not in use by any other entity. Removing CNS tag.",
				pv.Spec.CSI.VolumeHandle)
			_, err := cnsVolumeMgr.DeleteVolume(ctx, pv.Spec.CSI.VolumeHandle, false)
			if err != nil {
				log.Errorf("PVDeleted: Failed to delete volume %q with error %+v", pv.Spec.CSI.VolumeHandle, err)
				return
			}
		}

	} else {
		var (
			volumeHandle string
			vcHost       commontypes.FQDN
			err          error
			cnsVolumeMgr volumes.Manager
		)

		if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorVanilla && intreevsphere.FromPV(pv) != nil {
			// In case if feature state switch is enabled after syncer is deployed,
			// we need to initialize the volumeMigrationService.
			if err = initVolumeMigrationService(ctx, metadataSyncer); err != nil {
				log.Errorf("PVDeleted: Failed to get migration service. Err: %v", err)
				return
			}
			migrationVolumeSpec := &migration.VolumeSpec{VolumePath: intreevsphere.FromPV(pv).VolumePath,
				StoragePolicyName: intreevsphere.FromPV(pv).StoragePolicyName}
			volumeHandle, err = volumeMigrationService.GetVolumeID(ctx, migrationVolumeSpec, true)
			if err != nil {
				log.Errorf("PVDeleted: Failed to get VolumeID from volumeMigrationService for migration VolumeSpec: %v "+
					"with error %+v", migrationVolumeSpec, err)
				return
			}
		} else {
			volumeHandle = pv.Spec.CSI.VolumeHandle
		}

		vcHost, cnsVolumeMgr, err = getVcHostAndVolumeManagerForVolumeID(ctx, metadataSyncer, volumeHandle)
		if err != nil {
			log.Errorf("PVDeleted: Failed to get VC host and volume manager for single VC setup. "+
				"Error occoured: %+v", err)
			return
		}

		volumeOperationsLock[vcHost].Lock()
		defer volumeOperationsLock[vcHost].Unlock()

		if metadataSyncer.coCommonInterface.IsFSSEnabled(ctx, common.ImprovedVolumeVisibility) {
			// Retain the CNS registration and the backing disk on the storage
			// backend so the volume stays visible on CNS after the PV is
			// deleted. Full-sync's pv_missing labeling (see
			// getMissingPVVolumeUpdateSpecs in fullsync.go) picks up the
			// resulting PV-less CNS volume on its next cycle.
			log.Infof("PVDeleted: %s is enabled, skipping DeleteVolume for volume %q to retain it on CNS",
				common.ImprovedVolumeVisibility, volumeHandle)
		} else {
			log.Debugf("PVDeleted: vSphere CSI Driver is deleting volume %v", pv)

			if _, err := cnsVolumeMgr.DeleteVolume(ctx, volumeHandle, false); err != nil {
				log.Errorf("PVDeleted: Failed to delete disk %s with error %+v", volumeHandle, err)
			}
		}
		if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorVanilla && intreevsphere.FromPV(pv) != nil {
			// Delete the cnsvspherevolumemigration crd instance when PV is deleted.
			err = volumeMigrationService.DeleteVolumeInfo(ctx, volumeHandle)
			if err != nil {
				log.Errorf("PVDeleted: failed to delete volumeInfo CR for volume: %q. Error: %+v", volumeHandle, err)
				return
			}
		}
		if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorVanilla {
			if len(metadataSyncer.configInfo.GetCfg().VirtualCenter) > 1 {
				// Delete CNSVolumeInfo CR for the volume ID.
				err = volumeInfoService.DeleteVolumeInfo(ctx, volumeHandle)
				if err != nil {
					log.Errorf("failed to remove CNSVolumeInfo CR for volumeID %q. Error: %+v",
						volumeHandle, err)
				}
			}
		} else if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload &&
			IsPodVMOnStretchSupervisorFSSEnabled {
			// Delete CNSVolumeInfo CR for the volume ID.
			err = volumeInfoService.DeleteVolumeInfo(ctx, volumeHandle)
			if err != nil {
				log.Errorf("failed to remove CNSVolumeInfo CR for volumeID %q. Error: %+v",
					volumeHandle, err)
			}
		}
	}
}

// csiUpdatePod update/deletes pod CnsVolumeMetadata when pod has been
// created/deleted on Vanilla k8s and supervisor cluster have been updated.
func csiUpdatePod(ctx context.Context, pod *v1.Pod, metadataSyncer *metadataSyncInformer, deleteFlag bool) {
	log := logger.GetLogger(ctx)
	// Iterate through volumes attached to pod.
	for _, volume := range pod.Spec.Volumes {
		var (
			volumeHandle string
			metadataList []cnstypes.BaseCnsEntityMetadata
			podMetadata  *cnstypes.CnsKubernetesEntityMetadata
			err          error = nil
		)
		if volume.PersistentVolumeClaim != nil {
			valid, pv, pvc := IsValidVolume(ctx, volume, pod, metadataSyncer)
			if valid {
				// Skip FVS-backed file volumes: CNS does not own these volumes so we should not
				// push pod metadata updates for them.
				if shouldSkipFVSMetadataPushSupervisor(pv) {
					log.Infof("PodUpdated: skipping pod metadata push for FVS-backed PVC %q in namespace %q "+
						"on pod %q (volumeHandle=%q)", pvc.Name, pvc.Namespace, pod.Name, pv.Spec.CSI.VolumeHandle)
					continue
				}
				if !deleteFlag {
					// We need to update metadata for pods having corresponding PVC
					// as an entity reference.
					entityReference := cnsvsphere.CreateCnsKuberenetesEntityReference(
						string(cnstypes.CnsKubernetesEntityTypePVC), pvc.Name, pvc.Namespace,
						clusterIDforVolumeMetadata)
					podMetadata = cnsvsphere.GetCnsKubernetesEntityMetaData(pod.Name, nil,
						deleteFlag, string(cnstypes.CnsKubernetesEntityTypePOD), pod.Namespace,
						clusterIDforVolumeMetadata,
						[]cnstypes.CnsKubernetesEntityReference{entityReference})
				} else {
					// Deleting the pod metadata.
					podMetadata = cnsvsphere.GetCnsKubernetesEntityMetaData(pod.Name, nil, deleteFlag,
						string(cnstypes.CnsKubernetesEntityTypePOD), pod.Namespace,
						clusterIDforVolumeMetadata, nil)
				}
				metadataList = append(metadataList, cnstypes.BaseCnsEntityMetadata(podMetadata))
				if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorVanilla && intreevsphere.FromPV(pv) != nil {
					// In case if feature state switch is enabled after syncer is
					// deployed, we need to initialize the volumeMigrationService.
					if err = initVolumeMigrationService(ctx, metadataSyncer); err != nil {
						log.Errorf("PodUpdated: Failed to get migration service. Err: %v", err)
						return
					}
					migrationVolumeSpec := &migration.VolumeSpec{VolumePath: intreevsphere.FromPV(pv).VolumePath,
						StoragePolicyName: intreevsphere.FromPV(pv).StoragePolicyName}
					volumeHandle, err = volumeMigrationService.GetVolumeID(ctx, migrationVolumeSpec, true)
					if err != nil {
						log.Errorf("Failed to get VolumeID from volumeMigrationService for migration VolumeSpec: %v "+
							"with error %+v", migrationVolumeSpec, err)
						return
					}
				} else {
					volumeHandle = pv.Spec.CSI.VolumeHandle
				}
				if err != nil {
					log.Errorf("failed to get volume id for volume name: %q with err=%v", pv.Name, err)
					continue
				}
			} else {
				log.Debugf("Volume %q is not a valid vSphere volume for the pod %q",
					volume.PersistentVolumeClaim.ClaimName, pod.Name)
				return
			}
		} else {
			// Inline migrated volumes with no PVC.
			if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorVanilla {
				if intreevsphere.FromVolume(&volume) != nil {
					// No entity reference is supplied for inline volumes.
					podMetadata = cnsvsphere.GetCnsKubernetesEntityMetaData(pod.Name, nil, deleteFlag,
						string(cnstypes.CnsKubernetesEntityTypePOD), pod.Namespace,
						clusterIDforVolumeMetadata, nil)
					metadataList = append(metadataList, cnstypes.BaseCnsEntityMetadata(podMetadata))
					var err error
					// In case if feature state switch is enabled after syncer is
					// deployed, we need to initialize the volumeMigrationService.
					if err = initVolumeMigrationService(ctx, metadataSyncer); err != nil {
						log.Errorf("PodUpdated: Failed to get migration service. Err: %v", err)
						return
					}
					migrationVolumeSpec := &migration.VolumeSpec{VolumePath: intreevsphere.FromVolume(&volume).VolumePath}
					volumeHandle, err = volumeMigrationService.GetVolumeID(ctx, migrationVolumeSpec, true)
					if err != nil {
						log.Warnf("Failed to get VolumeID from volumeMigrationService for migration VolumeSpec: %v "+
							"with error %+v", migrationVolumeSpec, err)
						return
					}
				} else {
					log.Debugf("Volume %q is not an inline migrated vSphere volume", volume.Name)
					continue
				}
			} else {
				// For vSphere volumes we need to log the message that CSI
				// migration feature state is disabled.
				if intreevsphere.FromVolume(&volume) != nil {
					log.Debug("CSI migration feature state is disabled")
					continue
				}
				// For non vSphere volumes, do nothing and move to next volume
				// iteration.
				log.Debugf("Ignoring the update for inline volume %q for the pod %q", volume.Name, pod.Name)
				continue
			}
		}

		// Fetch vCenterHost & volumeManager for given volume, based on VC configuration
		vcHost, cnsVolumeMgr, err := getVcHostAndVolumeManagerForVolumeID(ctx, metadataSyncer, volumeHandle)
		if err != nil {
			log.Errorf("csiUpdatePod: Failed to get VC host and volume manager for the given volume: %v. "+
				"Error occoured: %+v", volumeHandle, err)
			return
		}
		vcHostObj, vcHostObjFound := metadataSyncer.configInfo.GetCfg().VirtualCenter[vcHost]
		if !vcHostObjFound {
			log.Errorf("csiUpdatePod: failed to find VC host for given volume: %q.", volumeHandle)
			return
		}

		containerCluster := cnsvsphere.GetContainerCluster(clusterIDforVolumeMetadata,
			vcHostObj.User, metadataSyncer.clusterFlavor,
			metadataSyncer.configInfo.GetCfg().Global.ClusterDistribution)
		updateSpec := &cnstypes.CnsVolumeMetadataUpdateSpec{
			VolumeId: cnstypes.CnsVolumeId{
				Id: volumeHandle,
			},
			Metadata: cnstypes.CnsVolumeMetadata{
				ContainerCluster:      containerCluster,
				ContainerClusterArray: []cnstypes.CnsContainerCluster{containerCluster},
				EntityMetadata:        metadataList,
			},
		}

		log.Debugf("Calling UpdateVolumeMetadata for volume %s with updateSpec: %+v",
			updateSpec.VolumeId.Id, spew.Sdump(updateSpec))
		if err := cnsVolumeMgr.UpdateVolumeMetadata(ctx, updateSpec); err != nil {
			log.Errorf("UpdateVolumeMetadata failed for volume %s with err: %v", volume.Name, err)
		}

	}
}

func initVolumeHealthReconciler(ctx context.Context, tkgKubeClient clientset.Interface,
	s *metadataSyncInformer) error {
	log := logger.GetLogger(ctx)
	// Get the supervisor namespace in which the guest cluster is deployed.
	sv, err := s.guestSupervisorForSync(ctx)
	if err != nil {
		log.Errorf("could not get supervisor namespace in which guest cluster was deployed. Err: %v", err)
		return err
	}
	log.Infof("supervisorNamespace %s", sv.namespace)
	log.Infof("initVolumeHealthReconciler is triggered")
	tkgInformerFactory := informers.NewSharedInformerFactory(tkgKubeClient, volumeHealthResyncPeriod)
	svcInformerFactory := informers.NewSharedInformerFactoryWithOptions(sv.core,
		volumeHealthResyncPeriod, informers.WithNamespace(sv.namespace))
	stopCh := make(chan struct{})
	defer close(stopCh)
	rc, err := NewVolumeHealthReconciler(tkgKubeClient, sv.core, volumeHealthResyncPeriod,
		tkgInformerFactory, svcInformerFactory,
		workqueue.NewTypedItemExponentialFailureRateLimiter[any](volumeHealthRetryIntervalStart,
			volumeHealthRetryIntervalMax),
		sv.namespace, stopCh,
	)
	if err != nil {
		return err
	}
	rc.Run(ctx, volumeHealthWorkers)
	return nil
}

func initResizeReconciler(ctx context.Context, tkgClient clientset.Interface,
	s *metadataSyncInformer) error {
	log := logger.GetLogger(ctx)
	sv, err := s.guestSupervisorForSync(ctx)
	if err != nil {
		log.Errorf("resize: could not get supervisor namespace in which Tanzu Kubernetes Grid was deployed. "+
			"Resize reconciler is not running for err: %v", err)
		return err
	}
	stopCh := make(chan struct{})
	defer close(stopCh)
	log.Infof("initResizeReconciler is triggered")
	// TODO: Refactor the code to use existing NewInformer function to get informerFactory
	// https://github.com/kubernetes-sigs/vsphere-csi-driver/issues/585
	informerFactory := informers.NewSharedInformerFactory(tkgClient, resizeResyncPeriod)

	rc, err := newResizeReconciler(tkgClient, sv.core, sv.namespace,
		resizeResyncPeriod, informerFactory, workqueue.NewTypedItemExponentialFailureRateLimiter[any](
			resizeRetryIntervalStart, resizeRetryIntervalMax), stopCh)
	if err != nil {
		return err
	}
	rc.Run(ctx, resizeWorkers)
	return nil
}

func initStoragePolicyQuotaReconciler(ctx context.Context, metadataSyncInformer *metadataSyncInformer) error {
	log := logger.GetLogger(ctx)
	stopCh := make(chan struct{})
	defer close(stopCh)
	log.Infof("initStoragePolicyQuotaReconciler is triggered")
	// TODO: Refactor the code to use existing NewInformer function to get informerFactory
	// https://github.com/kubernetes-sigs/vsphere-csi-driver/issues/585
	rc, err := newStoragePolicyQuotaReconciler(ctx, metadataSyncInformer,
		workqueue.NewTypedItemExponentialFailureRateLimiter[any](storagePolicyQuotaRetryIntervalStart,
			storagePolicyQuotaRetryIntervalMax), stopCh)
	if err != nil {
		log.Errorf("initStoragePolicyQuotaReconciler: err received %v", err)
		return err
	}
	rc.Run(ctx, storagePolicyQuotaWorkers)
	return nil
}

// createStoragePolicyUsageCR creates StoragePolicyUsage CR with given parameters
func createStoragePolicyUsageCR(ctx context.Context, quotaClient client.Client, name, namespace,
	storagePolicyId, storageClassName, resourceKind, resourceApiGroup,
	extensionName string) (*storagepolicyv1alpha3.StoragePolicyUsage, error) {
	log := logger.GetLogger(ctx)
	newUsageInstance := storagepolicyv1alpha3.StoragePolicyUsage{
		TypeMeta: metav1.TypeMeta{
			Kind:       cnsoperatorv1alpha1.GroupName,
			APIVersion: cnsoperatorv1alpha1.Version,
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         namespace,
			Generation:        0,
			CreationTimestamp: metav1.Time{},
		},
		Spec: storagepolicyv1alpha3.StoragePolicyUsageSpec{
			StoragePolicyId:       storagePolicyId,
			StorageClassName:      storageClassName,
			ResourceKind:          resourceKind,
			ResourceAPIgroup:      &resourceApiGroup,
			ResourceExtensionName: extensionName,
		},
	}
	err := quotaClient.Create(ctx, &newUsageInstance, &client.CreateOptions{})
	if err != nil {
		log.Errorf("Failed to create StoragePolicyUsage for policyID %v storageclass %v resourceKind %v. Err: %+v",
			storagePolicyId, storageClassName, resourceKind, err)
		return nil, err
	}
	log.Infof("Successfully created StoragePolicyUsage %q/%q for policyID %v storageclass %v resourceKind %v.",
		name, namespace, storagePolicyId, storageClassName, resourceKind)
	return &newUsageInstance, nil
}

// getOrCreateStoragePolicyUsageCR creates StoragePolicyUsage CR for given storagePolicyID & namespace,
// if not found already.
func getOrCreateStoragePolicyUsageCR(ctx context.Context, storagePolicyId string,
	namespace string, metadataSyncer *metadataSyncInformer) (*storagepolicyv1alpha3.StoragePolicyUsage,
	error) {
	var foundPvcUsageInstance, foundSnapUsageInstance bool
	log := logger.GetLogger(ctx)
	// Get storage classes associated with storage policy id of StoragePolicyQuota CR added
	config, err := k8s.GetKubeConfig(ctx)
	if err != nil {
		log.Errorf("getOrCreateStoragePolicyUsageCR: Failed to get KubeConfig. err: %v", err)
		return nil, err
	}
	k8sClient, err := clientset.NewForConfig(config)
	if err != nil {
		log.Errorf("getOrCreateStoragePolicyUsageCR: Failed to create kubernetes client. Err: %+v", err)
		return nil, err
	}
	storageQuotaClient, err := k8s.NewClientForGroup(ctx, config, cnsoperatorv1alpha1.GroupName)
	if err != nil {
		log.Errorf("getOrCreateStoragePolicyUsageCR: Failed to create CnsOperator client. Err: %+v", err)
		return nil, err
	}
	storageClassList, err := k8sClient.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Errorf("getOrCreateStoragePolicyUsageCR: Failed to list storageclasses. Err: %+v", err)
		return nil, err
	}
	isStorageQuotaM2Enabled := metadataSyncer.coCommonInterface.IsFSSEnabled(ctx, common.StorageQuotaM2)
	usageCR := &storagepolicyv1alpha3.StoragePolicyUsage{}
	// For each storage class associated with storage policy id of StoragePolicyQuota CR,
	// check if StoragePolicyUsage CR with resource type PVC or Snapshot exists.
	// If not, create one with all parameters specified.
	for _, sc := range storageClassList.Items {
		if common.GetStoragePolicyIDFromParams(sc.Parameters) == storagePolicyId {
			policyUsageList := &storagepolicyv1alpha3.StoragePolicyUsageList{}
			err := storageQuotaClient.List(ctx, policyUsageList, &client.ListOptions{
				Namespace: namespace,
			})
			if err != nil {
				log.Errorf("getOrCreateStoragePolicyUsageCR: Failed to list %v CRs in namespace %v. Err: %+v",
					cnsoperatorv1alpha1.CnsStoragePolicyUsageSingular, namespace, err)
				return nil, err
			}
			foundPvcUsageInstance = false
			foundSnapUsageInstance = false
			for _, usage := range policyUsageList.Items {
				if usage.Spec.StoragePolicyId == storagePolicyId &&
					usage.Spec.StorageClassName == sc.Name {
					if usage.Spec.ResourceKind == ResourceKindPVC {
						foundPvcUsageInstance = true
					}
					if usage.Spec.ResourceKind == ResourceKindSnapshot && isStorageQuotaM2Enabled {
						foundSnapUsageInstance = true
					}
				}
			}
			if !foundPvcUsageInstance {
				pvcQuotaUsageInstanceName := sc.Name + "-" + storagepolicyv1alpha3.NameSuffixForPVC
				usageCR, err = createStoragePolicyUsageCR(ctx, storageQuotaClient, pvcQuotaUsageInstanceName,
					namespace, storagePolicyId, sc.Name, ResourceKindPVC, ResourceAPIgroupPVC,
					PVCQuotaExtensionServiceName)
				if err != nil {
					log.Errorf("getOrCreateStoragePolicyUsageCR: Failed to create %v CR for %v kind. Err: %+v",
						cnsoperatorv1alpha1.CnsStoragePolicyUsageSingular, ResourceKindPVC, err)
					return nil, err
				}
				log.Infof("getOrCreateStoragePolicyUsageCR: Created %v in namespace %v for policy %v "+
					"storageclass %v resourceKind %v", cnsoperatorv1alpha1.CnsStoragePolicyUsageSingular,
					namespace, storagePolicyId, sc.Name, ResourceKindPVC)
			}
			if isStorageQuotaM2Enabled && !foundSnapUsageInstance {
				snapQuotaUsageInstanceName := sc.Name + "-" + storagepolicyv1alpha3.NameSuffixForSnapshot
				usageCR, err = createStoragePolicyUsageCR(ctx, storageQuotaClient, snapQuotaUsageInstanceName,
					namespace, storagePolicyId, sc.Name, ResourceKindSnapshot, ResourceAPIgroupSnapshot,
					SnapQuotaExtensionServiceName)
				if err != nil {
					log.Errorf("getOrCreateStoragePolicyUsageCR: Failed to create %v CR for %v kind. Err: %+v",
						cnsoperatorv1alpha1.CnsStoragePolicyUsageSingular, ResourceKindSnapshot, err)
					return nil, err
				}
				log.Infof("getOrCreateStoragePolicyUsageCR: Created %v in namespace %vfor policy %v "+
					"storageclass %v resourceKind %v", cnsoperatorv1alpha1.CnsStoragePolicyUsageSingular,
					namespace, storagePolicyId, sc.Name, ResourceKindSnapshot)
			}
		}
	}
	// Also create SPUs for the VolumeAttributesClasses backed by this storage policy.
	// This is only supported in Supervisor clusters with VM_PVC_STORAGE_POLICY_MUTABILITY FSS enabled.
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload &&
		IsVMPVCStoragePolicyMutabilityEnabled {
		err = createVACStoragePolicyUsageCRs(ctx, storageQuotaClient, k8sClient, config, namespace, storagePolicyId)
		if err != nil {
			log.Errorf("getOrCreateStoragePolicyUsageCR: Failed to create VAC-based SPUs. Err: %+v", err)
			return nil, err
		}
	}

	return usageCR, nil
}

// createVACStoragePolicyUsageCRs creates StoragePolicyUsage CRs for the VolumeAttributesClasses
// backed by storagePolicyId, which is the policy assigned to the namespace.
// Each VAC's own storage policy ID is read from its parameters and stored in the SPU.
func createVACStoragePolicyUsageCRs(ctx context.Context, quotaClient client.Client,
	k8sClient clientset.Interface, config *restclient.Config, namespace string,
	storagePolicyId string) error {
	log := logger.GetLogger(ctx)

	// Check if VAC API is available (requires K8s 1.34+)
	vacSupported, vacErr := vacAPIAvailable(config)
	if vacErr != nil {
		log.Warnf("createVACStoragePolicyUsageCRs: Could not discover VolumeAttributesClass API; "+
			"skipping VAC SPU creation. Err: %v", vacErr)
		return nil
	}
	if !vacSupported {
		log.Debugf("createVACStoragePolicyUsageCRs: VolumeAttributesClass API not available; skipping VAC SPU creation")
		return nil
	}

	vacList, err := k8sClient.StorageV1().VolumeAttributesClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Errorf("createVACStoragePolicyUsageCRs: Failed to list VolumeAttributesClasses. Err: %+v", err)
		return err
	}

	return createVACStoragePolicyUsageCRsFromList(ctx, quotaClient, vacList.Items, namespace, storagePolicyId)
}

// createVACStoragePolicyUsageCRsFromList is the inner loop used by createVACStoragePolicyUsageCRs
// and the full sync path. It operates on an already-resolved VAC list and a pre-built CNS operator
// client, making it straightforward to unit test.
//
// Each VAC is identified by its name (VolumeAttributesClassName). Only VACs backed by
// storagePolicyId get an SPU: storagePolicyId comes from the namespace's StoragePolicyQuota, so
// this mirrors the StorageClass path, which likewise only creates SPUs for storage policies
// assigned to the namespace. A VAC-based SPU whose policy has no StoragePolicyQuota in the
// namespace cannot be reconciled by the supervisor StoragePolicyUsage controller, which resolves
// the owning StoragePolicyQuota by (namespace, spec.storagePolicyId) and errors out when absent.
func createVACStoragePolicyUsageCRsFromList(ctx context.Context, quotaClient client.Client,
	vacItems []storagev1.VolumeAttributesClass, namespace string, storagePolicyId string) error {
	log := logger.GetLogger(ctx)

	// Get existing SPUs to check what already exists
	policyUsageList := &storagepolicyv1alpha3.StoragePolicyUsageList{}
	err := quotaClient.List(ctx, policyUsageList, &client.ListOptions{
		Namespace: namespace,
	})
	if err != nil {
		log.Errorf("createVACStoragePolicyUsageCRsFromList: Failed to list StoragePolicyUsage CRs in namespace %v. Err: %+v",
			namespace, err)
		return err
	}

	for _, vac := range vacItems {
		// The VAC's own parameters carry the storage policy ID. The VAC name is the unique key
		// that identifies the SPU.
		vacPolicyID := getStoragePolicyIDFromVAC(&vac)

		// Skip VACs that are not backed by the storage policy assigned to this namespace. This
		// also skips VACs with no storage policy ID in their parameters, for which the SPU would
		// be rejected anyway since spec.storagePolicyId is a required, non-empty field.
		if vacPolicyID != storagePolicyId {
			log.Debugf("createVACStoragePolicyUsageCRsFromList: Skipping VAC %v in namespace %v; its storage "+
				"policy %q does not match the namespace-assigned policy %q", vac.Name, namespace,
				vacPolicyID, storagePolicyId)
			continue
		}

		// Check if VAC-based SPUs already exist, keyed on VolumeAttributesClassName.
		foundPvcUsageInstance := false
		foundSnapUsageInstance := false
		for _, usage := range policyUsageList.Items {
			if usage.Spec.VolumeAttributesClassName == vac.Name {
				if usage.Spec.ResourceKind == ResourceKindPVC {
					foundPvcUsageInstance = true
				}
				if usage.Spec.ResourceKind == ResourceKindSnapshot {
					foundSnapUsageInstance = true
				}
			}
		}

		// Create PVC SPU for this VAC if it doesn't exist.
		// Name is prefixed with "vac-" to avoid collisions with StorageClass-based SPU names.
		if !foundPvcUsageInstance {
			pvcQuotaUsageInstanceName := "vac-" + vac.Name + "-" + storagepolicyv1alpha3.NameSuffixForPVC
			_, err = createVACStoragePolicyUsageCR(ctx, quotaClient, pvcQuotaUsageInstanceName,
				namespace, vacPolicyID, vac.Name, ResourceKindPVC, ResourceAPIgroupPVC,
				PVCQuotaExtensionServiceName)
			if err != nil {
				log.Errorf("createVACStoragePolicyUsageCRsFromList: Failed to create VAC-based PVC SPU for %v. Err: %+v",
					vac.Name, err)
				continue
			}
			log.Infof("createVACStoragePolicyUsageCRsFromList: Created VAC-based PVC SPU %v in namespace %v "+
				"for policy %v VAC %v", pvcQuotaUsageInstanceName, namespace, vacPolicyID, vac.Name)
		}

		// Create Snapshot SPU for this VAC if it doesn't exist.
		// Name is prefixed with "vac-" to avoid collisions with StorageClass-based SPU names.
		if !foundSnapUsageInstance {
			snapQuotaUsageInstanceName := "vac-" + vac.Name + "-" + storagepolicyv1alpha3.NameSuffixForSnapshot
			_, err = createVACStoragePolicyUsageCR(ctx, quotaClient, snapQuotaUsageInstanceName,
				namespace, vacPolicyID, vac.Name, ResourceKindSnapshot, ResourceAPIgroupSnapshot,
				SnapQuotaExtensionServiceName)
			if err != nil {
				log.Errorf("createVACStoragePolicyUsageCRsFromList: Failed to create VAC-based Snapshot SPU for %v. Err: %+v",
					vac.Name, err)
				continue
			}
			log.Infof("createVACStoragePolicyUsageCRsFromList: Created VAC-based Snapshot SPU %v in namespace %v "+
				"for policy %v VAC %v", snapQuotaUsageInstanceName, namespace, vacPolicyID, vac.Name)
		}
	}

	return nil
}

// getStoragePolicyIDFromVAC extracts storage policy ID from VolumeAttributesClass parameters
func getStoragePolicyIDFromVAC(vac *storagev1.VolumeAttributesClass) string {
	if vac.Parameters == nil {
		return ""
	}
	// Check for storage policy ID with case-insensitive comparison
	for key, value := range vac.Parameters {
		if strings.ToLower(key) == "storagepolicyid" {
			return value
		}
	}
	return ""
}

// createVACStoragePolicyUsageCR creates a VAC-based StoragePolicyUsage CR
func createVACStoragePolicyUsageCR(ctx context.Context, quotaClient client.Client, name, namespace,
	storagePolicyId, vacName, resourceKind, resourceApiGroup,
	extensionName string) (*storagepolicyv1alpha3.StoragePolicyUsage, error) {
	log := logger.GetLogger(ctx)
	newUsageInstance := storagepolicyv1alpha3.StoragePolicyUsage{
		TypeMeta: metav1.TypeMeta{
			Kind:       cnsoperatorv1alpha1.GroupName,
			APIVersion: cnsoperatorv1alpha1.Version,
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         namespace,
			Generation:        0,
			CreationTimestamp: metav1.Time{},
		},
		Spec: storagepolicyv1alpha3.StoragePolicyUsageSpec{
			StoragePolicyId:           storagePolicyId,
			StorageClassName:          "", // Empty for VAC-based SPUs per design
			VolumeAttributesClassName: vacName,
			VolumeClassName:           vacName, // Same as VAC name per v1alpha3 spec
			ResourceKind:              resourceKind,
			ResourceAPIgroup:          &resourceApiGroup,
			ResourceExtensionName:     extensionName,
		},
	}
	err := quotaClient.Create(ctx, &newUsageInstance, &client.CreateOptions{})
	if err != nil {
		log.Errorf("createVACStoragePolicyUsageCR: Failed to create VAC-based StoragePolicyUsage "+
			"for policyID %v VAC %v resourceKind %v. Err: %+v", storagePolicyId, vacName, resourceKind, err)
		return nil, err
	}
	log.Infof("createVACStoragePolicyUsageCR: Successfully created VAC-based StoragePolicyUsage "+
		"%q/%q for policyID %v VAC %v resourceKind %v.", name, namespace, storagePolicyId, vacName, resourceKind)
	return &newUsageInstance, nil
}

// vacAPIAvailable is a package-level function variable so unit tests can replace it with a stub
// that returns a fixed (supported, nil) result without hitting a real API server.
var vacAPIAvailable = volumeAttributesClassAPIAvailableFromConfig

// vacAPIAvailableCheck wraps GetKubeConfig + vacAPIAvailable as a context-based check.
// Unit tests replace this var with a stub that bypasses cluster connectivity.
var vacAPIAvailableCheck = func(ctx context.Context) (bool, error) {
	cfg, err := k8s.GetKubeConfig(ctx)
	if err != nil {
		return false, err
	}
	return vacAPIAvailable(cfg)
}

// TODO: re-evaluate whether we need to check VAC API after the check is added to the storage quota webhook

// volumeAttributesClassAPIAvailableFromConfig checks if VAC API is available from REST config
func volumeAttributesClassAPIAvailableFromConfig(cfg *restclient.Config) (bool, error) {
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return false, err
	}
	_, lists, err := dc.ServerGroupsAndResources()
	if lists == nil && err != nil {
		return false, err
	}
	gv := storagev1.SchemeGroupVersion.String()
	for _, list := range lists {
		if list.GroupVersion != gv {
			continue
		}
		for i := range list.APIResources {
			if list.APIResources[i].Name == common.VolumeAttributesClassResourceName {
				return true, nil
			}
		}
	}
	return false, nil
}

// deleteStoragePolicyUsageCR deletes StoragePolicyUsage CR for given storagePolicyId and namespace
func deleteStoragePolicyUsageCR(ctx context.Context, storagePolicyId string,
	namespace string, metadataSyncer *metadataSyncInformer) error {
	log := logger.GetLogger(ctx)
	// Get storage classes associated with storage policy id of StoragePolicyQuota CR added
	config, err := k8s.GetKubeConfig(ctx)
	if err != nil {
		log.Errorf("deleteStoragePolicyUsageCR: Failed to get KubeConfig. err: %v", err)
		return err
	}
	storageQuotaClient, err := k8s.NewClientForGroup(ctx, config, cnsoperatorv1alpha1.GroupName)
	if err != nil {
		log.Errorf("deleteStoragePolicyUsageCR: Failed to create CnsOperator client. Err: %+v", err)
		return err
	}
	policyUsageList := &storagepolicyv1alpha3.StoragePolicyUsageList{}
	err = storageQuotaClient.List(ctx, policyUsageList, &client.ListOptions{
		Namespace: namespace,
	})
	if err != nil {
		log.Errorf("deleteStoragePolicyUsageCR: Failed to list %v CRs associated in namespace %v. Err: %+v",
			cnsoperatorv1alpha1.CnsStoragePolicyUsageSingular, namespace, err)
		return err
	}
	isStorageQuotaM2Enabled := metadataSyncer.coCommonInterface.IsFSSEnabled(ctx, common.StorageQuotaM2)
	// For each storagepolicyusage matching with the storage policy id, delete the usage CR.
	for _, usage := range policyUsageList.Items {
		if usage.Spec.StoragePolicyId == storagePolicyId &&
			(usage.Spec.ResourceKind == ResourceKindPVC ||
				(isStorageQuotaM2Enabled && usage.Spec.ResourceKind == ResourceKindSnapshot)) {
			policyUsageCR := storagepolicyv1alpha3.StoragePolicyUsage{
				ObjectMeta: metav1.ObjectMeta{
					Name:      usage.Name,
					Namespace: namespace,
				},
			}
			err := storageQuotaClient.Delete(ctx, &policyUsageCR)
			if err != nil {
				if apierrors.IsNotFound(err) {
					log.Infof("deleteStoragePolicyUsageCR: StoragePolicyUsageCR instance %q/%q already "+
						"deleted. Returning success for the delete operation", namespace, usage.Name)
					continue
				}
				log.Errorf("deleteStoragePolicyUsageCR: Failed to delete StoragePolicyUsageCR for "+
					"policyID %v storageclass %v resourceKind %v. Err: %+v",
					storagePolicyId, usage.Spec.StorageClassName, ResourceAPIgroupPVC, err)
				continue
			}
			log.Infof("deleteStoragePolicyUsageCR: StoragePolicyUsageCR instance %q/%q successfully deleted.",
				namespace, usage.Name)
			continue
		}
		log.Infof("deleteStoragePolicyUsageCR: StoragePolicyUsageCR instance %q/%q does not have matching "+
			"storagepolicyid %v with quota object getting deleted or has invalid resourceKind %s associated."+
			"Ignoring this usage CR object.", namespace, usage.Name, storagePolicyId, usage.Spec.ResourceKind)
	}
	return nil
}

func createStoragePolicyUsageCRS(ctx context.Context, metadataSyncer *metadataSyncInformer) {
	log := logger.GetLogger(ctx)

	// Prepare map of storagepolicyID to storageclassnames.
	k8sconfig, err := k8s.GetKubeConfig(ctx)
	if err != nil {
		log.Errorf("createStoragePolicyUsageCRS: Failed to get KubeConfig. err: %v", err)
		return
	}
	k8sClient, err := clientset.NewForConfig(k8sconfig)
	if err != nil {
		log.Errorf("createStoragePolicyUsageCRS: Failed to create kubernetes client. Err: %+v", err)
		return
	}
	storageClassList, err := k8sClient.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Errorf("createStoragePolicyUsageCRS: Failed to list storageclasses. Err: %+v", err)
		return
	}
	scPolicyIdToNameMap := make(map[string][]string)
	for _, sc := range storageClassList.Items {
		policyID := common.GetStoragePolicyIDFromParams(sc.Parameters)
		scPolicyIdToNameMap[policyID] = append(scPolicyIdToNameMap[policyID], sc.Name)
	}

	// Prepare Config and NewClientForGroup for cnsOperatorClient
	restConfig, err := config.GetConfig()
	if err != nil {
		log.Errorf("createStoragePolicyUsageCRS: Failed to get Kubernetes k8sconfig. Err: %+v", err)
		return
	}
	cnsOperatorClient, err := k8s.NewClientForGroup(ctx, restConfig, cnsoperatorv1alpha1.GroupName)
	if err != nil {
		log.Errorf("createStoragePolicyUsageCRS: Failed to create CnsOperator client. Err: %+v", err)
		return
	}

	// List storagePolicyQuota in all namespaces.
	spqList := &storagepolicyv1alpha3.StoragePolicyQuotaList{}
	err = cnsOperatorClient.List(ctx, spqList)
	if err != nil {
		log.Errorf("createStoragePolicyUsageCRS: failed to list %q CR from all "+
			"supervisor namespaces. Error: %+v", cnsoperatorv1alpha1.CnsStoragePolicyQuotaSingular, err)
		return
	}
	isStorageQuotaM2Enabled := metadataSyncer.coCommonInterface.IsFSSEnabled(ctx, common.StorageQuotaM2)

	// Resolve VAC support and list all VolumeAttributesClasses once for the entire full-sync cycle.
	// VACs are cluster-scoped, so a single check and a single list cover all SPQ namespaces.
	// Doing this here avoids a redundant discovery + list call for every SPQ namespace in the loop below.
	var vacItems []storagev1.VolumeAttributesClass
	if metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload &&
		IsVMPVCStoragePolicyMutabilityEnabled {
		vacSupported, vacErr := vacAPIAvailableCheck(ctx)
		if vacErr != nil {
			log.Warnf("createStoragePolicyUsageCRS: Could not discover VolumeAttributesClass API; "+
				"skipping VAC SPU creation. Err: %v", vacErr)
		} else if !vacSupported {
			log.Debugf("createStoragePolicyUsageCRS: VolumeAttributesClass API not available; skipping VAC SPU creation")
		} else {
			vacList, listErr := k8sClient.StorageV1().VolumeAttributesClasses().List(ctx, metav1.ListOptions{})
			if listErr != nil {
				log.Errorf("createStoragePolicyUsageCRS: Failed to list VolumeAttributesClasses; "+
					"skipping VAC SPU creation. Err: %v", listErr)
			} else {
				vacItems = vacList.Items
			}
		}
	}

	for _, spq := range spqList.Items {
		// Make sure storagePolicyQuota instance is not getting deleted.
		if spq.DeletionTimestamp != nil {
			log.Infof("createStoragePolicyUsageCRS: Deletion timestamp set on StoragePolicyQuota %q in "+
				"namespace %q. Ignoring creation of StoragePolicyUsage for this instance.", spq.Name, spq.Namespace)
			continue
		}
		policyID := spq.Spec.StoragePolicyId
		// For each StoragePolicyQuota, verify if a StoragePolicyUsage CR exists. If not, create one.
		for _, scName := range scPolicyIdToNameMap[policyID] {
			// Create StoragePolicyUsage CR for PVC resource kind if not present already.
			storagePolicyUsageInstanceName := scName + "-" + storagepolicyv1alpha3.NameSuffixForPVC
			storagePolicyUsageCR := &storagepolicyv1alpha3.StoragePolicyUsage{}
			err = cnsOperatorClient.Get(ctx, k8stypes.NamespacedName{
				Namespace: spq.Namespace,
				Name:      storagePolicyUsageInstanceName},
				storagePolicyUsageCR)
			if err == nil {
				// Found storagePolicyUsageCR for PVC kind. Check for storagePolicyUsageCR for snapshot kind next.
				log.Debugf("createStoragePolicyUsageCRS: Found storagePolicyUsage CR %q for "+
					"StoragePolicyQuota %q in namespace %q", storagePolicyUsageInstanceName, spq.Name, spq.Namespace)
			} else {
				if apierrors.IsNotFound(err) {
					_, err = createStoragePolicyUsageCR(ctx, cnsOperatorClient, storagePolicyUsageInstanceName,
						spq.Namespace, policyID, scName, ResourceKindPVC, ResourceAPIgroupPVC,
						PVCQuotaExtensionServiceName)
					if err != nil {
						log.Errorf("createStoragePolicyUsageCRS: Failed to create %q CR with name %q in "+
							"namespace %q for %q kind. Err: %+v", cnsoperatorv1alpha1.CnsStoragePolicyUsageSingular,
							storagePolicyUsageInstanceName, spq.Namespace, ResourceKindPVC, err)
					} else {
						log.Infof("createStoragePolicyUsageCRS: Successfully created the storagePolicyUsage CR %q "+
							"in namespace %q", storagePolicyUsageInstanceName, spq.Namespace)
					}
				} else {
					log.Errorf("createStoragePolicyUsageCRS: Failed to fetch storagePolicyUsage CR %q for "+
						"StoragePolicyQuota %q in namespace %q. Error: %+v", storagePolicyUsageInstanceName, spq.Name,
						spq.Namespace, err)
				}
			}
			if isStorageQuotaM2Enabled {
				// Create StoragePolicyUsage CR for snapshot resource kind if not present already.
				storagePolicyUsageInstanceName = scName + "-" + storagepolicyv1alpha3.NameSuffixForSnapshot
				storagePolicyUsageCR = &storagepolicyv1alpha3.StoragePolicyUsage{}
				err = cnsOperatorClient.Get(ctx, k8stypes.NamespacedName{
					Namespace: spq.Namespace,
					Name:      storagePolicyUsageInstanceName},
					storagePolicyUsageCR)
				if err == nil {
					// Found storagePolicyUsageCR for snapshot kind. Move to the next SC.
					log.Debugf("createStoragePolicyUsageCRS: Found storagePolicyUsage CR %q for "+
						"StoragePolicyQuota %q in namespace %q", storagePolicyUsageInstanceName, spq.Name, spq.Namespace)
					continue
				} else {
					if apierrors.IsNotFound(err) {
						_, err = createStoragePolicyUsageCR(ctx, cnsOperatorClient, storagePolicyUsageInstanceName,
							spq.Namespace, policyID, scName, ResourceKindSnapshot, ResourceAPIgroupSnapshot,
							SnapQuotaExtensionServiceName)
						if err != nil {
							log.Errorf("createStoragePolicyUsageCRS: Failed to create %q CR with name %q in "+
								"namespace %q for %q kind. Err: %+v", cnsoperatorv1alpha1.CnsStoragePolicyUsageSingular,
								storagePolicyUsageInstanceName, spq.Namespace, ResourceKindSnapshot, err)
							continue
						}
						log.Infof("createStoragePolicyUsageCRS: Successfully created the storagePolicyUsage CR %q "+
							"in namespace %q", storagePolicyUsageInstanceName, spq.Namespace)
					} else {
						log.Errorf("createStoragePolicyUsageCRS: Failed to fetch storagePolicyUsage CR %q for "+
							"StoragePolicyQuota %q in namespace %q. Error: %+v", storagePolicyUsageInstanceName, spq.Name,
							spq.Namespace, err)
						continue
					}
				}
			}
		}

		// Create VAC-based SPUs for the VACs backed by this StoragePolicyQuota's policy, using the
		// VAC list resolved once before the loop.
		// vacItems is non-nil only when the FSS is enabled and the VAC API is available.
		if len(vacItems) > 0 {
			if err = createVACStoragePolicyUsageCRsFromList(ctx, cnsOperatorClient, vacItems,
				spq.Namespace, policyID); err != nil {
				log.Errorf("createStoragePolicyUsageCRS: Failed to create VAC-based SPUs in namespace %v. Err: %+v",
					spq.Namespace, err)
				// Continue processing other namespaces even if VAC SPU creation fails.
			}
		}
	}
}

// storagePolicyUsageCRSync patches StoragePolicyUsage CRs for k8s PVs in Bound state.
// This method also creates StoragePolicyUsage CRs when the CR is not found for PVCs in Pending state.
func storagePolicyUsageCRSync(ctx context.Context, metadataSyncer *metadataSyncInformer) {
	log := logger.GetLogger(ctx)
	log.Infof("storagePolicyUsageCRSync: Starting storage policy usage CR sync")
	// Prepare Config and NewClientForGroup for cnsOperatorClient
	restConfig, err := config.GetConfig()
	if err != nil {
		log.Errorf("storagePolicyUsageCRSync: Failed to get Kubernetes k8sconfig. Err: %+v", err)
		return
	}
	cnsOperatorClient, err := k8s.NewClientForGroup(ctx, restConfig, cnsoperatorv1alpha1.GroupName)
	if err != nil {
		log.Errorf("storagePolicyUsageCRSync: Failed to create CnsOperator client. Err: %+v", err)
		return
	}
	// Get K8s PVs in "Bound" State.
	k8sPVsInBoundState, err := getBoundPVs(ctx, metadataSyncer)
	if err != nil {
		log.Errorf("Failed to get PVs from kubernetes. Err: %+v", err)
		return
	}
	namespaceToK8sVolumesMap := make(map[string][]*v1.PersistentVolume)
	for _, pv := range k8sPVsInBoundState {
		namespaceToK8sVolumesMap[pv.Spec.ClaimRef.Namespace] =
			append(namespaceToK8sVolumesMap[pv.Spec.ClaimRef.Namespace], pv.DeepCopy())
	}
	// Get the list of all StoragePolicyUsage CRs from all supervisor namespaces.
	storagePolicyUsageList := &storagepolicyv1alpha3.StoragePolicyUsageList{}
	err = cnsOperatorClient.List(ctx, storagePolicyUsageList)
	if err != nil {
		log.Errorf("storagePolicyUsageCRSync: failed to list %s CR from all supervisor namespaces. Error: %+v",
			cnsoperatorv1alpha1.CnsStoragePolicyUsageSingular, err)
		return
	}
	volumeInfoCRList := volumeInfoService.ListAllVolumeInfos()
	cnsVolumeInfoMap := make(map[string]*cnsvolumeinfov1alpha1.CNSVolumeInfo)
	for _, volumeInfo := range volumeInfoCRList {
		cnsVolumeInfoObj := &cnsvolumeinfov1alpha1.CNSVolumeInfo{}
		err = runtime.DefaultUnstructuredConverter.FromUnstructured(volumeInfo.(*unstructured.Unstructured).Object,
			&cnsVolumeInfoObj)
		if err != nil {
			log.Errorf("storagePolicyUsageCRSync: Failed to parse CNSVolumeInfo object: %v. Error: %+v",
				cnsVolumeInfoObj, err)
			continue
		}
		cnsVolumeInfoMap[cnsVolumeInfoObj.Name] = cnsVolumeInfoObj.DeepCopy()
	}
	syncStoragePolicyUsageUsedValues(ctx, cnsOperatorClient, storagePolicyUsageList,
		namespaceToK8sVolumesMap, cnsVolumeInfoMap)
}

// syncStoragePolicyUsageUsedValues recomputes and patches the "Used" field for every
// StoragePolicyUsage CR in storagePolicyUsageList, from scratch, based on the given Bound-PV
// and CNSVolumeInfo state. It is extracted from storagePolicyUsageCRSync so the recompute logic
// can be unit-tested against a fake client without a live Kubernetes config.
//
// Every SPU is recomputed from scratch on every cycle - including SPUs whose
// namespace/VAC/StorageClass no longer has any matching Bound PV (e.g. the last volume under
// that SPU was deleted) - so that stale "Used" values left behind by other code paths (e.g.
// volume deletion decrementing the wrong SPU after a storage-policy migration) get reset to 0
// instead of being silently skipped. Map lookups below are safe when
// namespaceToK8sVolumesMap/cnsVolumeInfoMap have no entry for the key: a
// missing map key yields the zero value (nil slice/pointer, false for ok), and ranging over a
// nil slice is simply zero iterations.
func syncStoragePolicyUsageUsedValues(ctx context.Context, cnsOperatorClient client.Client,
	storagePolicyUsageList *storagepolicyv1alpha3.StoragePolicyUsageList,
	namespaceToK8sVolumesMap map[string][]*v1.PersistentVolume,
	cnsVolumeInfoMap map[string]*cnsvolumeinfov1alpha1.CNSVolumeInfo) {
	log := logger.GetLogger(ctx)

	// Snapshot Used has its own cache synchronization and validation. Enqueue it before the PVC
	// inventory guard below, so an incomplete PVC census does not suppress snapshot repair.
	if isStorageQuotaM2FSSEnabled {
		for i := range storagePolicyUsageList.Items {
			usage := &storagePolicyUsageList.Items[i]
			if isCSISnapshotSPU(usage) {
				enqueueSnapshotSPU(usage.Namespace + "/" + usage.Name)
			}
		}
	}

	// Guard against a transient CNSVolumeInfo informer cache that hasn't synced yet: if there
	// are Bound PVs anywhere but cnsVolumeInfoMap has no entries at all, that is far more likely
	// to be a not-yet-synced cache than a cluster with zero CNSVolumeInfo CRs, since every Bound
	// CSI PV is expected to have a corresponding CNSVolumeInfo CR. Recomputing in that state would
	// find no matches for any Bound PV and drive every PVC-kind SPU's Used to 0, which is unsafe
	// for quota enforcement - skip this cycle entirely and let the next one retry once the cache
	// has caught up.
	if len(cnsVolumeInfoMap) == 0 {
		for _, pvs := range namespaceToK8sVolumesMap {
			if len(pvs) > 0 {
				log.Errorf("syncStoragePolicyUsageUsedValues: Bound PVs exist but no CNSVolumeInfo CRs were " +
					"found; skipping this sync cycle to avoid resetting Used values based on a possibly " +
					"unsynced CNSVolumeInfo cache")
				return
			}
		}
	}

	for _, storagePolicyUsage := range storagePolicyUsageList.Items {
		totalUsedQty := resource.NewQuantity(int64(0), resource.BinarySI)
		updateSpu := false
		if storagePolicyUsage.Spec.ResourceKind == ResourceKindPVC {
			// For every storagePolicyUsage, fetch "Bound" PVs in that namespace from k8sVolumesToNamespaceMap
			for _, pv := range namespaceToK8sVolumesMap[storagePolicyUsage.Namespace] {
				// Verify the StorageClass, StoragePolicyId match with the storagePolicyUsage spec
				// using the cnsVolumeInfo CR for the volume
				volumeHandle := pv.Spec.CSI.VolumeHandle
				// For file volumes replace prefix "file:" with "file-", since CnsVolumeInfo CR
				// is created as "file-<uuid>". For example, see below.
				// cnsvolumeinfo name: file-e6a32a53-2783-42cd-a854-4df28582f04c
				// pv.Spec.volumeHandle: file:e6a32a53-2783-42cd-a854-4df28582f04c
				if strings.HasPrefix(pv.Spec.CSI.VolumeHandle, FileVolumePrefix) {
					volumeHandle = strings.Replace(pv.Spec.CSI.VolumeHandle, ":", "-", 1)
				}
				if cnsVolumeInfo, ok := cnsVolumeInfoMap[volumeHandle]; ok {
					// Check if this volume matches the SPU - either StorageClass-based or VAC-based
					var matches bool
					if storagePolicyUsage.Spec.StorageClassName != "" {
						// StorageClass-based SPU: match by StorageClassName, unless the volume's quota is
						// tracked under a VAC-based SPU, which may share the same storage policy ID.
						matches = cnsVolumeInfo.Spec.StorageClassName == storagePolicyUsage.Spec.StorageClassName &&
							deriveStoragePolicyUsageKeyForDeletion(cnsVolumeInfo.Spec.StorageClassName,
								cnsVolumeInfo.Spec.VolumeAttributeClassName) == cnsVolumeInfo.Spec.StorageClassName
					} else if storagePolicyUsage.Spec.VolumeAttributesClassName != "" {
						// VAC-based SPU: match by VolumeAttributeClassName
						matches = cnsVolumeInfo.Spec.VolumeAttributeClassName == storagePolicyUsage.Spec.VolumeAttributesClassName
					}

					if matches &&
						cnsVolumeInfo.Spec.StoragePolicyID == storagePolicyUsage.Spec.StoragePolicyId &&
						cnsVolumeInfo.Spec.Namespace == storagePolicyUsage.Namespace {
						// Compute the total used capacity for the volumes in the current namespace(iteration)
						totalUsedQty.Add(*cnsVolumeInfo.Spec.Capacity)
					} else {
						continue
					}
				}
			}
			updateSpu = true
		}
		if updateSpu {
			var (
				patched             bool
				conflicted          bool
				currentUsedCapacity resource.Quantity
			)
			spu := storagePolicyUsage.DeepCopy()
			attempts := 0
			err := UpdateStoragePolicyUsage(ctx, cnsOperatorClient, spu,
				func(patchedStoragePolicyUsage *storagepolicyv1alpha3.StoragePolicyUsage) bool {
					attempts++
					if attempts > 1 {
						// The CR was modified after totalUsedQty was computed from the listing, so the
						// total may be stale. Skip this SPU for the current cycle instead of overwriting the
						// concurrent change; the next full sync recomputes it.
						conflicted = true
						patched = false
						return false
					}
					if patchedStoragePolicyUsage.Status.ResourceTypeLevelQuotaUsage == nil {
						currentUsedCapacity = resource.Quantity{}
						patchedStoragePolicyUsage.Status = storagepolicyv1alpha3.StoragePolicyUsageStatus{
							ResourceTypeLevelQuotaUsage: &storagepolicyv1alpha3.QuotaUsageDetails{
								Used: totalUsedQty,
							},
						}
						patched = true
						return true
					}
					// Compare the expected total used capacity vs the actual used capacity value in storagePolicyUsage CR
					currentUsedCapacity = resource.Quantity{}
					if used := patchedStoragePolicyUsage.Status.ResourceTypeLevelQuotaUsage.Used; used != nil {
						currentUsedCapacity = *used
					}
					patched = currentUsedCapacity.Value() != totalUsedQty.Value()
					if !patched {
						return false
					}
					log.Infof("storagePolicyUsageCRSync: The used capacity field for StoragepolicyUsage CR: %s in namespace: %s "+
						"is not matching with the total capacity of all the k8s volumes in Bound state. Current: %s , "+
						"Expected: %s", patchedStoragePolicyUsage.Name, patchedStoragePolicyUsage.Namespace,
						currentUsedCapacity.String(), totalUsedQty.String())
					patchedStoragePolicyUsage.Status.ResourceTypeLevelQuotaUsage.Used = totalUsedQty
					return true
				})
			if err != nil {
				log.Errorf("storagePolicyUsageCRSync: Patching operation failed for StoragePolicyUsage CR: %s in "+
					"namespace: %s. err: %v. Continuing..", storagePolicyUsage.Name, storagePolicyUsage.Namespace, err)
				continue
			}
			if conflicted {
				log.Infof("storagePolicyUsageCRSync: StoragepolicyUsage CR: %s in namespace: %s was modified "+
					"concurrently, skipping the used field update in this cycle", storagePolicyUsage.Name,
					storagePolicyUsage.Namespace)
			} else if patched {
				log.Infof("storagePolicyUsageCRSync: Successfully updated the used field from %s to %s for StoragepolicyUsage "+
					"CR: %s in namespace: %s", currentUsedCapacity.String(),
					totalUsedQty.String(), storagePolicyUsage.Name, storagePolicyUsage.Namespace)
			} else {
				log.Infof("storagePolicyUsageCRSync: The used capacity field for StoragepolicyUsage CR: %s in namespace: %s "+
					"field is matching with the total capacity. Used: %s Skipping the Patch operation",
					storagePolicyUsage.Name, storagePolicyUsage.Namespace, currentUsedCapacity.String())
			}
		}
	}
}

// startSnapshotSPUReconciler starts the reconciler of the snapshot StoragePolicyUsage CRs. It uses the
// CnsVolumeInfo informer of the volumeInfoService, the same store which the full sync reads. Event handlers
// and the full sync only enqueue StoragePolicyUsage keys; the reconciler owns CSI updates to snapshot Used.
func startSnapshotSPUReconciler(ctx context.Context) error {
	log := logger.GetLogger(ctx)
	if volumeInfoService == nil {
		return logger.LogNewErrorf(log, "volumeInfoService is not initialized")
	}
	informer := volumeInfoService.Informer()
	spuClient, err := newSPUSnapshotClient(ctx)
	if err != nil {
		return logger.LogNewErrorf(log, "failed to create client for snapshot %s reconciler. Error: %v",
			storagepolicyv1alpha3.CRDSingular, err)
	}
	queue := workqueue.NewTypedRateLimitingQueueWithConfig(workqueue.DefaultTypedControllerRateLimiter[string](),
		workqueue.TypedRateLimitingQueueConfig[string]{Name: "snapshot-spu-used"})
	dviClient, err := newDeletedVolumeInfoClient(ctx,
		commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.SupportsSnapServiceLocalProtection))
	if err != nil {
		queue.ShutDown()
		return logger.LogNewErrorf(log, "failed to create CnsDeletedVolumeInfo client: %v", err)
	}
	spuSnapshotQueue = queue
	go func() {
		defer queue.ShutDown()
		// Install the CnsDeletedVolumeInfo CRD before constructing the reconciler. Install
		// retries must not block unrelated metadata syncer initialization.
		dviInformer, err := initializeDeletedVolumeInfo(ctx, dviClient,
			deletedVolumeInfoInstallRetryInterval, cnsvolumeinfo.InstallDeletedVolumeInfoCRD)
		if err != nil {
			log.Infof("Stopped initializing snapshot %s reconciler: %v", storagepolicyv1alpha3.CRDSingular, err)
			return
		}
		reconciler, err := newSPUSnapshotReconciler(spuClient, informer, queue, dviInformer)
		if err != nil {
			log.Errorf("failed to add event handler on informer for %q CR. Error: %v",
				cnsvolumeinfov1alpha1.CnsVolumeInfoSingular, err)
			utils.LogoutAllvCenterSessions(ctx)
			os.Exit(1)
		}
		log.Infof("Reconciler of snapshot %s CRs started with %d workers", storagepolicyv1alpha3.CRDSingular,
			spuSnapshotWorkers)
		reconciler.run(ctx, spuSnapshotWorkers)
	}()
	return nil
}

// handleVACChangeForVolumeInfo rebalances StoragePolicyUsage quotas after a
// successful storage-policy migration. A PVC's quota is tracked under one of:
//
//   - vac-<vacName>-pvc-usage  (when the PVC has a VolumeAttributesClass), or
//   - <storageClass>-pvc-usage (initial state - no VAC set)
//
// On a migration, the old SPU loses the PVC's capacity and the new SPU
// (always keyed by the new VAC with vac- prefix) gains it. StorageClassName itself is
// immutable on a PVC and is only used here to derive the OLD lookup key
// when this PVC has never had a VAC before.
//
// The migration watcher (storage_policy_migration_watcher.go) calls this
// helper directly after PATCHing CNSVolumeInfo.
//
// Snapshot StoragePolicyUsage CRs are not handled here: the snapshot reconciler enqueues both the
// old and the new snapshot SPU on a CNSVolumeInfo update and recomputes their Used values.
func handleVACChangeForVolumeInfo(ctx context.Context, cnsOperatorClient client.Client,
	oldCnsVolumeInfoObj, newCnsVolumeInfoObj cnsvolumeinfov1alpha1.CNSVolumeInfo) {

	oldKey := oldCnsVolumeInfoObj.Spec.VolumeAttributeClassName
	if oldKey == "" {
		// First-time migration: the PVC's quota currently sits on the
		// StorageClass-keyed SPU.
		oldKey = oldCnsVolumeInfoObj.Spec.StorageClassName
	} else {
		// Old key is a VAC name, add vac- prefix to avoid conflict with SC SPU names
		oldKey = "vac-" + oldKey
	}
	newKey := newCnsVolumeInfoObj.Spec.VolumeAttributeClassName
	if newKey == "" {
		// Defensive fallback: if for any reason the projected new VAC is
		// empty, keep the quota on the StorageClass SPU.
		newKey = newCnsVolumeInfoObj.Spec.StorageClassName
	} else {
		// New key is a VAC name, add vac- prefix to avoid conflict with SC SPU names
		newKey = "vac-" + newKey
	}

	if oldCnsVolumeInfoObj.Spec.Capacity != nil {
		updateStoragePolicyUsageQuota(ctx, cnsOperatorClient, oldKey,
			oldCnsVolumeInfoObj.Spec.Namespace, storagepolicyv1alpha3.NameSuffixForPVC,
			oldCnsVolumeInfoObj.Spec.Capacity, true)
	}
	if newCnsVolumeInfoObj.Spec.Capacity != nil {
		updateStoragePolicyUsageQuota(ctx, cnsOperatorClient, newKey,
			newCnsVolumeInfoObj.Spec.Namespace, storagepolicyv1alpha3.NameSuffixForPVC,
			newCnsVolumeInfoObj.Spec.Capacity, false)
	}
}

// updateStoragePolicyUsageQuota updates the quota usage for either StorageClass or VolumeAttributesClass.
// The key parameter can be either a StorageClass name or VolumeAttributesClass name.
func updateStoragePolicyUsageQuota(ctx context.Context, cnsOperatorClient client.Client,
	key, namespace, suffix string, capacity *resource.Quantity, decrease bool) {
	log := logger.GetLogger(ctx)

	if capacity == nil || capacity.Value() == 0 {
		return
	}

	spuName := key + "-" + suffix
	spu := &storagepolicyv1alpha3.StoragePolicyUsage{}
	err := cnsOperatorClient.Get(ctx, k8stypes.NamespacedName{
		Namespace: namespace,
		Name:      spuName,
	}, spu)

	if err != nil {
		log.Errorf("updateStoragePolicyUsageQuota: failed to fetch %s instance with name %q from namespace %q. Error: %+v",
			storagepolicyv1alpha3.CRDSingular, spuName, namespace, err)
		return
	}

	var updated bool
	err = UpdateStoragePolicyUsage(ctx, cnsOperatorClient, spu,
		func(patchedSpu *storagepolicyv1alpha3.StoragePolicyUsage) bool {
			used := storagePolicyUsageUsed(patchedSpu)
			if decrease {
				// Nothing to decrease when Used is absent.
				updated = used != nil
				if updated {
					used.Sub(*capacity)
				}
				return updated
			}
			// Set only Used, so any Reserved still pending on this SPU is preserved.
			if patchedSpu.Status.ResourceTypeLevelQuotaUsage == nil {
				patchedSpu.Status.ResourceTypeLevelQuotaUsage = &storagepolicyv1alpha3.QuotaUsageDetails{}
			}
			addToQuotaUsage(&patchedSpu.Status.ResourceTypeLevelQuotaUsage.Used, *capacity)
			updated = true
			return true
		})
	if err != nil {
		log.Errorf("updateStoragePolicyUsageQuota: failed to patch %q, err: %v", spuName, err)
	} else if updated {
		log.Infof("updateStoragePolicyUsageQuota: successfully patched %q, operation: %s, capacity: %s",
			spuName, map[bool]string{true: "decrease", false: "increase"}[decrease], capacity.String())
	}
}

// initMigrationWatchersOnStartup scans all existing PVCs for migration annotations
// and starts migration watchers for them. This ensures that migration watchers
// are properly recovered after syncer restart.
//
// This function should be called after informer caches are synced but before
// the main sync loop begins.
func initMigrationWatchersOnStartup(ctx context.Context, metadataSyncer *metadataSyncInformer) {
	log := logger.GetLogger(ctx)

	// Only proceed if the migration FSS is enabled. Use the flavor-resolved value instead of a
	// hardcoded FSS/capability name.
	if !IsVMPVCStoragePolicyMutabilityEnabled {
		log.Debugf("initMigrationWatchersOnStartup: VM_PVC_STORAGE_POLICY_MUTABILITY FSS not enabled, skipping")
		return
	}

	log.Infof("initMigrationWatchersOnStartup: Scanning existing PVCs for migration annotations")

	// Check if pvcLister is available
	if metadataSyncer.pvcLister == nil {
		log.Errorf("initMigrationWatchersOnStartup: PVC lister is not initialized")
		return
	}

	// List all PVCs across all namespaces
	pvcList, err := metadataSyncer.pvcLister.List(labels.Everything())
	if err != nil {
		log.Errorf("initMigrationWatchersOnStartup: Failed to list PVCs: %v", err)
		return
	}

	watchersStarted := 0
	for _, pvc := range pvcList {
		// Check if PVC has migration annotations
		kind := pvc.Annotations[common.AnnMigrationCRKind]
		name := pvc.Annotations[common.AnnMigrationCRName]

		if kind != "" && name != "" {
			log.Infof("initMigrationWatchersOnStartup: Found PVC %s/%s with migration annotations %s=%s, %s=%s",
				pvc.Namespace, pvc.Name, common.AnnMigrationCRKind, kind, common.AnnMigrationCRName, name)

			// Start migration watcher for this PVC (simulate update event with nil oldPvc)
			// This will internally validate the kind and start the watcher if appropriate
			handlePvcMigrationAnnotations(ctx, nil, pvc, metadataSyncer)
			watchersStarted++
		}
	}

	if watchersStarted > 0 {
		log.Infof("initMigrationWatchersOnStartup: Successfully started %d migration watchers", watchersStarted)
	} else {
		log.Infof("initMigrationWatchersOnStartup: No PVCs with migration annotations found")
	}
}
