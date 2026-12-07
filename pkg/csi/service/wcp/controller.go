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

package wcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/davecgh/go-spew/spew"
	"github.com/fsnotify/fsnotify"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/units"
	"github.com/vmware/govmomi/vim25/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/client/config"
	cbtconfigv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cbtconfig/v1alpha1"
	fvsapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/filevolume"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
	cnsvolume "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	csifault "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fault"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/prometheus"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/runtimeconfig"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/utils"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	commoncotypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo"
	cnsvolumeinfov1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeoperationrequest"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	cnsoperatorutil "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/util"
)

const (
	vsanDirect = "vsanD"
	vsanSna    = "vsan-sna"
	// allowedRetriesToPatchCNSVolumeInfo retry allowed for patching CNSVolumeInfo with snapshot details
	allowedRetriesToPatchCNSVolumeInfo = 5
)

var (
	// operationStore represents the client by which we can
	// interact with VolumeOperationRequest interface.
	operationStore cnsvolumeoperationrequest.VolumeOperationRequest
	// controllerCaps represents the capability of controller service.
	// MODIFY_VOLUME is added dynamically in ControllerGetCapabilities only when
	// the supports_VM_PVC_storage_policy_mutability supervisor capability is enabled.
	controllerCaps = []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME,
		csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
		csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS,
	}
	// volumeInfoService holds the pointer to VolumeInfo service instance
	// This will hold mapping for VolumeID to Storage policy info for PodVMOnStretchedSupervisor deployments
	volumeInfoService cnsvolumeinfo.VolumeInfoService
	// isPodVMOnStretchSupervisorFSSEnabled is true when PodVMOnStretchedSupervisor FSS is enabled.
	isPodVMOnStretchSupervisorFSSEnabled bool
	// IsMultipleClustersPerVsphereZoneFSSEnabled is true when supports_multiple_clusters_per_zone FSS is enabled.
	IsMultipleClustersPerVsphereZoneFSSEnabled bool
	// isVsanFileVolumeServiceFSSEnabled is true when supports_vsan_fileservice capability is enabled on the supervisor.
	isVsanFileVolumeServiceFSSEnabled bool
	// isCSIBackupAPIEnabled is true when supports_CSI_Backup_API FSS is enabled for CSI CBT support.
	isCSIBackupAPIEnabled bool
	// isVMPVCStoragePolicyMutabilityEnabled is true when the supports_VM_PVC_storage_policy_mutability
	// supervisor capability (paired with the VM_PVC_STORAGE_POLICY_MUTABILITY pvCSI FSS) is enabled.
	// When false, ControllerModifyVolume returns Unimplemented and MODIFY_VOLUME is not advertised
	// in ControllerGetCapabilities.
	isVMPVCStoragePolicyMutabilityEnabled bool
	// isPerNamespaceNetworkProvidersFSSEnabled is true when the supports_per_namespace_network_provider
	// capability is enabled on the supervisor; when true, FVS routing reads the namespace-scoped
	// NetworkSettings CR per CreateVolume call instead of consulting the cached global provider.
	isPerNamespaceNetworkProvidersFSSEnabled bool
	// cachedGlobalNetworkProvider holds the value of wcp-network-config.network_provider resolved
	// once during controller.Init when isPerNamespaceNetworkProvidersFSSEnabled is false. It is
	// only consulted on the FVS routing path for the reserved vsan-file-service-policy /
	// vsan-file-service-policy-latebinding storage classes; legacy non-FVS paths do not use this
	// value. Empty when the per-namespace capability is on (in which case the value is unused).
	cachedGlobalNetworkProvider string
	// isHostLocalStorageSupportEnabled is true when the supports_host_local_storage capability is
	// enabled on the supervisor. When false, CreateVolume requests carrying the hostLocalPolicy
	// parameter are rejected with Unimplemented.
	isHostLocalStorageSupportEnabled bool
)

var getCandidateDatastores = cnsvsphere.GetCandidateDatastoresInCluster

// modifyVolumePollInterval is how often ControllerModifyVolume polls CNSVolumeInfo
// for migration status updates. Each poll reads the local informer cache, not the
// API server, so a short interval is cheap. Keep it well below the Syncer's
// migration poll interval (5s): both start from the same PVC update, so an equal
// interval would just miss each Syncer write and wait a full extra cycle.
// Declared as a var so it can be adjusted in tests.
var modifyVolumePollInterval = 2 * time.Second

// Contains list of clusterComputeResourceMoIds on which supervisor cluster is deployed.
var clusterComputeResourceMoIds = make([]string, 0)

var (
	expectedStartingIndex             = 0
	cnsVolumeIDs                      = make([]string, 0)
	vmMoidToHostMoid, volumeIDToVMMap map[string]string
)

// volumeLock represents a lock for a specific volume with reference counting
type volumeLock struct {
	mutex    sync.Mutex
	refCount int
}

// snapshotLockManager manages per-volume locks for snapshot operations
type snapshotLockManager struct {
	locks    map[string]*volumeLock
	mapMutex sync.RWMutex
}

type controller struct {
	csi.UnimplementedControllerServer
	csi.UnimplementedSnapshotMetadataServer
	authMgr         common.AuthorizationService
	topologyMgr     commoncotypes.ControllerTopologyService
	k8sClient       kubernetes.Interface
	dynamicClient   dynamic.Interface
	cbtClient       ctrlclient.Client
	namespaceLister corelisters.NamespaceLister
	// podLister serves the consumer Pod lookup of host-local WaitForFirstConsumer provisioning
	// with PodVM v2 from a shared informer cache instead of a namespace-wide LIST per request.
	podLister        corelisters.PodLister
	fileVolumeClient ctrlclient.Client
	manager          *common.Manager
	snapshotLockMgr  *snapshotLockManager
}

// New creates a CNS controller.
func New() csitypes.CnsController {
	return &controller{}
}

// Init is initializing controller struct.
func (c *controller) Init(config *cnsconfig.Config, version string) error {
	ctx, log := logger.GetNewContextWithLogger()
	log.Infof("Initializing WCP CSI controller")
	var err error
	if !config.Global.InsecureFlag && config.Global.CAFile != cnsconfig.SupervisorCAFilePath {
		log.Warnf("Invalid CA file: %q is set in the vSphere Config Secret. "+
			"Setting correct CA file: %q", config.Global.CAFile, cnsconfig.SupervisorCAFilePath)
		config.Global.CAFile = cnsconfig.SupervisorCAFilePath
	}

	if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.TKGsHA) {
		clusterComputeResourceMoIds, _, err = common.GetClusterComputeResourceMoIds(ctx)
		if err != nil {
			log.Errorf("failed to get clusterComputeResourceMoIds. err: %v", err)
			return err
		}
		if len(clusterComputeResourceMoIds) > 0 {
			if config.Global.SupervisorID == "" {
				return logger.LogNewError(log, "supervisor-id is not set in the vsphere-config-secret")
			}
		} else {
			// This will cover the case when VC is upgraded to 8.0+ but any of the existing pre-8.0 supervisor clusters
			// are not upgraded along with it. Such supervisor clusters will not have a AZ CR in it.
			clusterComputeResourceMoIds = append(clusterComputeResourceMoIds, config.Global.ClusterID)
		}
	}

	// Get VirtualCenterManager instance and validate version.
	vcenterconfig, err := cnsvsphere.GetVirtualCenterConfig(ctx, config)
	if err != nil {
		log.Errorf("failed to get VirtualCenterConfig. err=%v", err)
		return err
	}
	vcenterconfig.ReloadVCConfigForNewClient = true
	vcManager := cnsvsphere.GetVirtualCenterManager(ctx)
	vcenter, err := vcManager.RegisterVirtualCenter(ctx, vcenterconfig)
	if err != nil {
		log.Errorf("failed to register VC with virtualCenterManager. err=%v", err)
		return err
	}

	if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.WCPMobilityNonDisruptiveImport) {
		go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx,
			cnstypes.CnsClusterFlavorWorkload, common.WCPMobilityNonDisruptiveImport, "", "")
	}
	isPodVMOnStretchSupervisorFSSEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
		common.PodVMOnStretchedSupervisor)
	idempotencyHandlingEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
		common.CSIVolumeManagerIdempotency)
	isCSITransactionSupportEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
		common.FCDTransactionSupport)
	IsMultipleClustersPerVsphereZoneFSSEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
		common.MultipleClustersPerVsphereZone)
	isVsanFileVolumeServiceFSSEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
		common.VsanFileVolumeService)
	if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.VsanFileVolumeService) {
		go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, cnstypes.CnsClusterFlavorWorkload,
			common.VsanFileVolumeService, "", "")
	}
	isPerNamespaceNetworkProvidersFSSEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
		common.SupportsPerNamespaceNetworkProviders)
	if !isPerNamespaceNetworkProvidersFSSEnabled {
		// Resolve the global wcp-network-config network provider once at startup so reserved-FVS
		// storage class requests don't pay a configmap read on every CreateVolume. The cache is
		// only consulted on the FVS routing path; legacy file/block paths are unaffected.
		// If the read fails we leave the cache empty and surface a clear error from
		// shouldProvisionVsanFileVolumeViaFVS so non-FVS paths keep working.
		if np, npErr := cnsoperatorutil.GetNetworkProvider(ctx); npErr != nil {
			log.Warnf("failed to read network provider from wcp-network-config: %v; reserved FVS storage "+
				"classes will be rejected until the controller is restarted with a readable wcp-network-config",
				npErr)
		} else {
			cachedGlobalNetworkProvider = np
			log.Infof("cached global network provider %q from wcp-network-config "+
				"(supports_per_namespace_network_provider capability disabled)", cachedGlobalNetworkProvider)
		}
		go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx,
			cnstypes.CnsClusterFlavorWorkload, common.SupportsPerNamespaceNetworkProviders, "", "")
	}
	if !IsMultipleClustersPerVsphereZoneFSSEnabled {
		go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, cnstypes.CnsClusterFlavorWorkload,
			common.MultipleClustersPerVsphereZone, "", "")
	} else {
		err := commonco.ContainerOrchestratorUtility.StartZonesInformer(ctx, nil, metav1.NamespaceAll)
		if err != nil {
			return logger.LogNewErrorf(log, "failed to start zone informer. Error: %v", err)
		}
	}
	if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
		common.SharedDiskFss) {
		go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, cnstypes.CnsClusterFlavorWorkload,
			common.SharedDiskFss, "", "")
	}
	isCSIBackupAPIEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.CSI_Backup_API)
	if !isCSIBackupAPIEnabled {
		go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, cnstypes.CnsClusterFlavorWorkload,
			common.CSI_Backup_API, "", "")
	}
	isVMPVCStoragePolicyMutabilityEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
		common.VMPVCStoragePolicyMutability)
	if !isVMPVCStoragePolicyMutabilityEnabled {
		go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, cnstypes.CnsClusterFlavorWorkload,
			common.VMPVCStoragePolicyMutability, "", "")
	}
	isHostLocalStorageSupportEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
		common.HostLocalStorageSupport)
	if !isHostLocalStorageSupportEnabled {
		go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, cnstypes.CnsClusterFlavorWorkload,
			common.HostLocalStorageSupport, "", "")
	}
	// PodVMV2Support selects, at startup, the VirtualNode host-ownership inventory used by
	// ListVolumes. Restart the controller when it flips to enabled. The watcher is keyed on the
	// latched startup value, not on a fresh capability read: a fresh read can already see the
	// capability enabled, which would skip the watcher and leave this process running with the
	// inventory it chose while the capability was still disabled.
	if !commonco.ContainerOrchestratorUtility.IsPodVMV2EnabledAtStartup(ctx) {
		go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, cnstypes.CnsClusterFlavorWorkload,
			common.PodVMV2Support, "", "")
	}
	if idempotencyHandlingEnabled {
		log.Info("CSI Volume manager idempotency handling feature flag is enabled.")
		operationStore, err = cnsvolumeoperationrequest.InitVolumeOperationRequestInterface(ctx,
			config.Global.CnsVolumeOperationRequestCleanupIntervalInMin,
			func() bool {
				return commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.BlockVolumeSnapshot)
			}, isPodVMOnStretchSupervisorFSSEnabled,
			isCSITransactionSupportEnabled)
		if err != nil {
			log.Errorf("failed to initialize VolumeOperationRequestInterface with error: %v", err)
			return err
		}
	}

	volumeManager, err := cnsvolume.GetManager(ctx, vcenter, operationStore,
		idempotencyHandlingEnabled, false,
		false, cnstypes.CnsClusterFlavorWorkload, config.Global.SupervisorID, config.Global.ClusterDistribution)
	if err != nil {
		return logger.LogNewErrorf(log, "failed to create an instance of volume manager. err=%v", err)
	}

	var cryptoClient crypto.Client

	if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.BYOKEncryption) {
		var err error
		if cryptoClient, err = crypto.NewClientWithDefaultConfig(ctx); err != nil {
			return logger.LogNewErrorf(log, "failed to create an instance of crypto client. err=%v", err)
		}
	}

	c.manager = &common.Manager{
		VcenterConfig:  vcenterconfig,
		CnsConfig:      config,
		VolumeManager:  volumeManager,
		VcenterManager: cnsvsphere.GetVirtualCenterManager(ctx),
		CryptoClient:   cryptoClient,
	}

	// Initialize snapshot lock manager
	c.snapshotLockMgr = &snapshotLockManager{
		locks: make(map[string]*volumeLock),
	}
	log.Info("Initialized snapshot lock manager for per-volume serialization")

	// Initialize Kubernetes client
	cfg, err := ctrlconfig.GetConfig()
	if err != nil {
		log.Errorf("failed to get Kubernetes config. err=%v", err)
		return err
	}
	c.k8sClient, err = kubernetes.NewForConfig(cfg)
	if err != nil {
		log.Errorf("failed to create Kubernetes client. err=%v", err)
		return err
	}
	log.Info("Initialized Kubernetes client")

	if isCSIBackupAPIEnabled {
		cbtScheme := runtime.NewScheme()
		if err = cbtconfigv1alpha1.AddToScheme(cbtScheme); err != nil {
			log.Errorf("failed to add CBTConfig API types to scheme. err=%v", err)
			return err
		}
		c.cbtClient, err = ctrlclient.New(cfg, ctrlclient.Options{Scheme: cbtScheme})
		if err != nil {
			log.Errorf("failed to create CBTConfig Kubernetes client. err=%v", err)
			return err
		}
		log.Info("Initialized CBTConfig Kubernetes client")
	}

	// Dynamic client is needed by FVS (FileVolume CR operations), the per-namespace network
	// provider path (NetworkSettings CR lookups for FVS routing) and, with HostLocalStorage +
	// PodVM v2, host-local WaitForFirstConsumer provisioning (PodVMPlacement GET).
	if isVsanFileVolumeServiceFSSEnabled || isPerNamespaceNetworkProvidersFSSEnabled ||
		isHostLocalStorageAndPodVMV2Enabled(ctx) {
		c.dynamicClient, err = dynamic.NewForConfig(cfg)
		if err != nil {
			log.Errorf("failed to create dynamic Kubernetes client. err=%v", err)
			return err
		}
		log.Info("Initialized dynamic Kubernetes client")
	}
	// FileVolume typed client and namespace informer are only used for FVS FileVolume CR
	// provisioning; they are not needed when only the per-namespace network provider
	// capability is enabled.
	if isVsanFileVolumeServiceFSSEnabled {
		fvsScheme := runtime.NewScheme()
		if err = fvsapis.AddToScheme(fvsScheme); err != nil {
			log.Errorf("failed to add FileVolume API types to scheme. err=%v", err)
			return err
		}
		c.fileVolumeClient, err = ctrlclient.New(cfg, ctrlclient.Options{Scheme: fvsScheme})
		if err != nil {
			log.Errorf("failed to create FileVolume Kubernetes client. err=%v", err)
			return err
		}
		log.Info("Initialized FileVolume Kubernetes client")

		im := k8s.NewInformer(ctx, c.k8sClient)
		im.InitNamespaceInformer()
		im.Listen()
		if nsSynced := im.NamespaceInformerSynced(); nsSynced != nil && !cache.WaitForCacheSync(ctx.Done(), nsSynced) {
			return logger.LogNewErrorf(log, "FVS namespace informer cache sync failed")
		}
		c.namespaceLister = im.GetNamespaceLister()
		log.Info("Namespace informer for FVS initialized")
	}

	if isHostLocalStorageAndPodVMV2Enabled(ctx) {
		im := k8s.NewInformer(ctx, c.k8sClient)
		im.InitPodInformer(ctx)
		// Listen waits for every registered informer, including the Pod informer, to sync and
		// returns nil if the wait is stopped first.
		if im.Listen() == nil {
			return logger.LogNewErrorf(log, "host-local placement Pod informer cache sync failed")
		}
		c.podLister = im.GetPodLister()
		log.Info("Pod informer for host-local placement initialized")
	}

	vc, err := common.GetVCenter(ctx, c.manager)
	if err != nil {
		log.Errorf("failed to get vcenter. err=%v", err)
		return err
	}

	// Check vCenter API Version against 6.7.3.
	err = common.CheckAPI(ctx, vc.Client.ServiceContent.About.ApiVersion, common.MinSupportedVCenterMajor,
		common.MinSupportedVCenterMinor, common.MinSupportedVCenterPatch)
	if err != nil {
		log.Errorf("checkAPI failed for vcenter API version: %s, err=%v", vc.Client.ServiceContent.About.ApiVersion, err)
		return err
	}

	go cnsvolume.ClearTaskInfoObjects()
	go cnsvolume.ClearInvalidTasksFromListView(false)
	cfgPath := cnsconfig.GetConfigPath(ctx)
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		log.Errorf("failed to create fsnotify watcher. err=%v", err)
		return err
	}

	log.Info("loading AuthorizationService")
	authMgr, err := common.GetAuthorizationService(ctx, vc)
	if err != nil {
		log.Errorf("failed to initialize authMgr. err=%v", err)
		return err
	}
	c.authMgr = authMgr
	// TODO: Invoke similar method for block volumes.
	go common.ComputeFSEnabledClustersToDsMap(authMgr.(*common.AuthManager), config.Global.CSIAuthCheckIntervalInMin)
	// Create dynamic informer for AvailabilityZone instance if FSS is enabled
	// and CR is present in environment.
	if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.TKGsHA) {
		// Initialize volume topology service.
		c.topologyMgr, err = commonco.ContainerOrchestratorUtility.InitTopologyServiceInController(ctx)
		if err != nil {
			log.Errorf("failed to initialize topology service. Error: %+v", err)
			return err
		}
	}
	if isPodVMOnStretchSupervisorFSSEnabled {
		log.Info("Loading CnsVolumeInfo Service to persist mapping for VolumeID to storage policy info")
		volumeInfoService, err = cnsvolumeinfo.InitVolumeInfoService(ctx)
		if err != nil {
			return logger.LogNewErrorf(log, "error initializing volumeInfoService. Error: %+v", err)
		}
		log.Infof("Successfully initialized VolumeInfoService")
	}

	cfgDirPath := filepath.Dir(cfgPath)
	log.Infof("Adding watch on path: %q", cfgDirPath)
	err = watcher.Add(cfgDirPath)
	if err != nil {
		log.Errorf("failed to watch on path: %q. err=%v", cfgDirPath, err)
		return err
	}
	caFileDirPath := filepath.Dir(cnsconfig.SupervisorCAFilePath)
	log.Infof("Adding watch on path: %q", caFileDirPath)
	err = watcher.Add(caFileDirPath)
	if err != nil {
		log.Errorf("failed to watch on path: %q. err=%v", caFileDirPath, err)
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
				expectedEvent :=
					strings.Contains(event.Name, cfgDirPath) && !strings.Contains(event.Name, caFileDirPath)
				if event.Op&fsnotify.Remove == fsnotify.Remove && expectedEvent {
					for {
						reloadConfigErr := c.ReloadConfiguration(false)
						if reloadConfigErr == nil {
							log.Infof("Successfully reloaded configuration from: %q", cfgPath)
							break
						}
						log.Errorf("failed to reload configuration. will retry again in 60 seconds. err: %+v", reloadConfigErr)
						time.Sleep(60 * time.Second)
					}
				}
				// Handling create event for reconnecting to VC when ca file is
				// rotated. In Supervisor cluster, ca file gets rotated at the path
				// /etc/vmware/wcp/tls/vmca.pem. WCP is handling ca file rotation by
				// creating a /etc/vmware/wcp/tls/vmca.pem.tmp file with new
				// contents, and then renaming the file back to
				// /etc/vmware/wcp/tls/vmca.pem. For such operations, fsnotify
				// handles the event as a CREATE event. The condition below also
				// ensures that the event is for the expected ca file path.
				// When the CA bundle is a ConfigMap volume, a rotation shows up as a Create of the
				// volume's ..data symlink instead (see runtimeconfig.IsCAFileRotation).
				runtimeconfig.HandleCAFileEvent(ctx, event, func() error { return c.ReloadConfiguration(true) })
			case err, ok := <-watcher.Errors:
				if !ok {
					log.Errorf("fsnotify error: %+v", err)
					return
				}
			}
			log.Debugf("fsnotify event processed")
		}
	}()

	// Reconnect when the vCenter credentials change, and reload when the vSAN file volume
	// settings change. Both are no-ops unless the runtime config FSS is on.
	err = runtimeconfig.StartReloading(ctx, config, c)
	if err != nil {
		log.Errorf("failed to watch the runtime configuration sources. err=%v", err)
		return err
	}

	// Go module to keep the metrics http server running all the time.
	go func() {
		prometheus.CsiInfo.WithLabelValues(version).Set(1)
		prometheus.RunMetricsServer(ctx, ":2112")
	}()
	return nil
}

// ReloadConfiguration reloads configuration from the secret, and update
// controller's config cache and VolumeManager's VC Config cache.
// The function takes a boolean reconnectToVCFromNewConfig as ainputs.
// If reconnectToVCFromNewConfig is set to true, the function re-establishes
// connection with VC, else based on the configuration data changed during
// reload, the function resets config, reloads VC connection when credentials
// are changed and returns appropriate error.
func (c *controller) ReloadConfiguration(reconnectToVCFromNewConfig bool) error {
	defer runtimeconfig.LockReload()()
	ctx, log := logger.GetNewContextWithLogger()
	log.Info("Reloading Configuration")
	cfg, err := cnsconfig.GetConfig(ctx)
	if err != nil {
		log.Errorf("failed to read config. Error: %+v", err)
		return err
	}

	if !cfg.Global.InsecureFlag && cfg.Global.CAFile != cnsconfig.SupervisorCAFilePath {
		log.Warnf("Invalid CA file: %q is set in the vSphere Config Secret. "+
			"Setting correct CA file: %q", cfg.Global.CAFile, cnsconfig.SupervisorCAFilePath)
		cfg.Global.CAFile = cnsconfig.SupervisorCAFilePath
	}
	newVCConfig, err := cnsvsphere.GetVirtualCenterConfig(ctx, cfg)
	if err != nil {
		log.Errorf("failed to get VirtualCenterConfig. err=%v", err)
		return err
	}
	if newVCConfig != nil {
		newVCConfig.ReloadVCConfigForNewClient = true
		reconnectToVC := c.manager.VcenterConfig.Host != newVCConfig.Host ||
			c.manager.VcenterConfig.Username != newVCConfig.Username ||
			c.manager.VcenterConfig.Password != newVCConfig.Password || reconnectToVCFromNewConfig
		if reconnectToVC {
			// Verify if new configuration has valid credentials by connecting to
			// vCenter. Proceed only if the connection succeeds, else return error.
			newVC := &cnsvsphere.VirtualCenter{Config: newVCConfig, ClientMutex: &sync.Mutex{}}
			if err = newVC.Connect(ctx); err != nil {
				return logger.LogNewErrorf(log, "failed to connect to VirtualCenter host: %q, Err: %+v",
					newVCConfig.Host, err)
			}
		}

		// If it's a VC host or VC credentials update, a new vCenter instance is created using the new config.
		// Otherwise the cached instance is reused and only its Config field is updated.
		log.Info("Obtaining vCenterInstance")
		vcenter, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, newVCConfig, reconnectToVC)
		if err != nil {
			return logger.LogNewErrorf(log, "failed to get VirtualCenter. err=%v", err)
		}
		vcenter.Config = newVCConfig
		idempotencyHandlingEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
			common.CSIVolumeManagerIdempotency)
		isCSITransactionSupportEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
			common.FCDTransactionSupport)
		if idempotencyHandlingEnabled {
			log.Info("CSI Volume manager idempotency handling feature flag is enabled.")
			operationStore, err = cnsvolumeoperationrequest.InitVolumeOperationRequestInterface(ctx,
				c.manager.CnsConfig.Global.CnsVolumeOperationRequestCleanupIntervalInMin,
				func() bool {
					return commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.BlockVolumeSnapshot)
				}, isPodVMOnStretchSupervisorFSSEnabled,
				isCSITransactionSupportEnabled)
			if err != nil {
				log.Errorf("failed to initialize VolumeOperationRequestInterface with error: %v", err)
				return err
			}
		}
		err = c.manager.VolumeManager.ResetManager(ctx, vcenter)
		if err != nil {
			return logger.LogNewErrorf(log, "failed to reset volume manager. err=%v", err)
		}
		oldHost := c.manager.VcenterConfig.Host
		c.manager.VcenterConfig = newVCConfig

		volumeManager, err := cnsvolume.GetManager(ctx, vcenter, operationStore,
			idempotencyHandlingEnabled, false,
			false, cnstypes.CnsClusterFlavorWorkload, cfg.Global.SupervisorID, cfg.Global.ClusterDistribution)
		if err != nil {
			return logger.LogNewErrorf(log, "failed to create an instance of volume manager. err=%v", err)
		}
		c.manager.VolumeManager = volumeManager
		if c.authMgr != nil {
			c.authMgr.ResetvCenterInstance(ctx, vcenter)
			log.Debugf("Updated vCenter in auth manager")
		}
		if oldHost != newVCConfig.Host {
			// The vCenter host changed and everything is switched over to the new host, unregister the
			// previous host so that it does not stay registered.
			if err = cnsvsphere.UnregisterVirtualCenterForHost(ctx, oldHost); err != nil {
				log.Warnf("failed to unregister previous vCenter %q. err=%v", oldHost, err)
			}
		}
	}
	if cfg != nil {
		c.manager.CnsConfig = cfg
		log.Debugf("Updated manager.CnsConfig")
	}
	log.Info("Successfully reloaded configuration")
	return nil
}

// acquireSnapshotLock acquires a lock for the given volume ID.
// It creates a new lock if one doesn't exist and increments the reference count.
// The caller must call releaseSnapshotLock when done.
func (c *controller) acquireSnapshotLock(ctx context.Context, volumeID string) {
	log := logger.GetLogger(ctx)
	c.snapshotLockMgr.mapMutex.Lock()
	defer c.snapshotLockMgr.mapMutex.Unlock()

	vLock, exists := c.snapshotLockMgr.locks[volumeID]
	if !exists {
		vLock = &volumeLock{}
		c.snapshotLockMgr.locks[volumeID] = vLock
		log.Debugf("Created new lock for volume %q", volumeID)
	}
	vLock.refCount++
	log.Debugf("Acquired lock for volume %q, refCount: %d", volumeID, vLock.refCount)

	// Unlock the map before acquiring the volume lock to avoid deadlock
	c.snapshotLockMgr.mapMutex.Unlock()
	vLock.mutex.Lock()
	c.snapshotLockMgr.mapMutex.Lock()
}

// releaseSnapshotLock releases the lock for the given volume ID.
// It decrements the reference count and removes the lock if count reaches zero.
func (c *controller) releaseSnapshotLock(ctx context.Context, volumeID string) {
	log := logger.GetLogger(ctx)
	c.snapshotLockMgr.mapMutex.Lock()
	defer c.snapshotLockMgr.mapMutex.Unlock()

	vLock, exists := c.snapshotLockMgr.locks[volumeID]
	if !exists {
		log.Warnf("Attempted to release non-existent lock for volume %q", volumeID)
		return
	}

	vLock.mutex.Unlock()
	vLock.refCount--
	log.Debugf("Released lock for volume %q, refCount: %d", volumeID, vLock.refCount)

	// Clean up the lock if reference count reaches zero
	if vLock.refCount == 0 {
		delete(c.snapshotLockMgr.locks, volumeID)
		log.Debugf("Cleaned up lock for volume %q", volumeID)
	}
}

// createBlockVolume creates a block volume based on the CreateVolumeRequest.
func (c *controller) createBlockVolume(ctx context.Context, req *csi.CreateVolumeRequest,
	isWorkloadDomainIsolationEnabled bool, clusterMoIds []string) (
	*csi.CreateVolumeResponse, string, error) {
	log := logger.GetLogger(ctx)
	var (
		storagePolicyID      string
		affineToHost         string
		storagePool          string
		selectedDatastoreURL string
		storageTopologyType  string
		pvcName              string
		pvcNamespace         string
		topologyRequirement  *csi.TopologyRequirement
		// accessibleNodes will be used to populate volumeAccessTopology.
		accessibleNodes           []string
		sharedDatastores          []*cnsvsphere.DatastoreInfo
		vSphereClusterMorefs      []string
		vsanDirectDatastores      []*cnsvsphere.DatastoreInfo
		hostnameLabelPresent      bool
		zoneLabelPresent          bool
		err                       error
		isLinkedCloneRequest      bool
		linkedCloneSupportEnabled bool
		isHostLocalRequest        bool
		// hostLocalTopology is the raw cns.vmware.com/host-local-topology parameter: the paired
		// physical host/zone alternatives forwarded by the provisioner for a host-local class.
		hostLocalTopology string
		// snapshotSourceHostMoRef is the ESX host that exclusively mounts the datastore of the
		// snapshot's source volume, when restoring from a host-local volume. The restore is a disk
		// copy that only that host can run, so the candidate host set is narrowed to it below.
		// With HostLocalStorage + PodVM v2 it is also set for a linked clone, which CNS places on
		// the source datastore.
		snapshotSourceHostMoRef *types.ManagedObjectReference
	)
	linkedCloneSupportEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.LinkedCloneSupport)
	// Support case insensitive parameters.
	for paramName := range req.Parameters {
		param := strings.ToLower(paramName)
		switch param {
		case common.AttributeStoragePolicyID:
			storagePolicyID = req.Parameters[paramName]
		case common.AttributeStoragePool:
			storagePool = req.Parameters[paramName]
		case common.AttributeStorageTopologyType:
			// This case will never be reached if StorageTopologyType
			// is not present in the list of parameters.
			// TKGS-HA: validate storageTopologyType.
			storageTopologyType = req.Parameters[paramName]
			val := strings.ToLower(storageTopologyType)
			if val != "zonal" {
				if val == "hostlocal" {
					log.Debugf("StorageTopologyType HostLocal is accepted.")
				} else {
					return nil, csifault.CSIInvalidArgumentFault, logger.LogNewErrorCodef(log, codes.InvalidArgument,
						"invalid value found for StorageClass parameter `storagetopologytype`: %q.",
						storageTopologyType)
				}
			}
		case common.AttributePvcName:
			pvcName = req.Parameters[paramName]
		case common.AttributePvcNamespace:
			pvcNamespace = req.Parameters[paramName]
		case common.AttributeIsLinkedCloneKey:
			isLinkedCloneRequest, err = strconv.ParseBool(req.Parameters[paramName])
			if err != nil {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to determine if it is a linked clone request. Error: %+v", err)
			}
			if isLinkedCloneRequest && !linkedCloneSupportEnabled {
				return nil, csifault.CSIUnimplementedFault, logger.LogNewErrorCodef(log, codes.Unimplemented,
					"linked clone volumes are not supported. Request: %+v", logger.RedactCSIRequest(req))
			}
		case common.AttributeHostLocalPolicy:
			isHostLocalRequest = strings.EqualFold(req.Parameters[paramName], "true")
		case common.AttributeHostLocalTopology:
			hostLocalTopology = req.Parameters[paramName]
		}
	}

	// A retry of a linked clone request, for a PVC that fell back to a full clone, still asks for a linked clone. The
	// full clone may already exist, and the idempotency feature then returns it for this request: treated as a
	// linked clone, it would get the linked clone attribute and CnsVolumeInfo. So repeat the full clone request that
	// the fallback made, which does not ask for a linked clone. This does not depend on the feature state that gates the
	// fallback: a PVC that fell back before it was switched off still holds a full clone.
	if isLinkedCloneRequest {
		fellBack, err := c.isLinkedCloneFallbackRecorded(ctx, pvcName, pvcNamespace)
		if err != nil {
			return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to determine if PVC %s/%s fell back to a full clone. Error: %+v", pvcNamespace, pvcName, err)
		}
		if fellBack {
			log.Infof("PVC %s/%s fell back to a full clone, creating volume %q as a full clone",
				pvcNamespace, pvcName, req.Name)
			return c.createBlockVolume(ctx, fullCloneRequest(req), isWorkloadDomainIsolationEnabled, clusterMoIds)
		}
	}

	// Host-local provisioning requires the supports_host_local_storage capability to be enabled
	// on the supervisor. If the request is marked host-local but the capability is off, reject it.
	if isHostLocalRequest && !isHostLocalStorageSupportEnabled {
		return nil, csifault.CSIUnimplementedFault, logger.LogNewErrorCodef(log, codes.Unimplemented,
			"host-local storage policy volume provisioning is not supported: "+
				"supports_host_local_storage capability is not enabled. Request: %+v",
			logger.RedactCSIRequest(req))
	}

	// The HostLocalStorage + PodVM v2 host-local contract applies only when both features are
	// enabled. With HostLocalStorage alone, host-local provisioning keeps its existing behavior:
	// candidates from the requested kubernetes.io/hostname values and zone + hostname topology.
	isHostLocalPodVMV2Request := isHostLocalRequest && isHostLocalStorageAndPodVMV2Enabled(ctx)
	var hostLocalAlternatives []map[string]string
	if hostLocalTopology != "" {
		if !isHostLocalPodVMV2Request {
			return nil, csifault.CSIInvalidArgumentFault, logger.LogNewErrorCodef(log, codes.InvalidArgument,
				"parameter %q requires a host-local storage policy with both the %s and %s capabilities enabled",
				common.AttributeHostLocalTopology, common.HostLocalStorageSupport, common.PodVMV2Support)
		}
		hostLocalAlternatives, err = parseHostLocalTopology(ctx, hostLocalTopology)
		if err != nil {
			return nil, csifault.CSIInvalidArgumentFault, err
		}
	}

	// If VM_PVC_STORAGE_POLICY_MUTABILITY is enabled and mutable_parameters contains a
	// storagePolicyID (sourced from the VolumeAttributesClass), use it in place of the
	// StorageClass storagePolicyID. Per the CSI spec, mutable_parameters take precedence
	// over parameters.
	// The quota of such a volume is tracked under the VAC-keyed StoragePolicyUsage, so the VAC name
	// (not part of the CSI request) is read from the PVC.
	vacName := ""
	if isVMPVCStoragePolicyMutabilityEnabled {
		if mutableStoragePolicyID := getStoragePolicyIDFromMutableParameters(
			req.GetMutableParameters()); mutableStoragePolicyID != "" {
			storagePolicyID = mutableStoragePolicyID
			vacName, err = getPVCVolumeAttributesClassName(ctx, c.k8sClient, pvcNamespace, pvcName)
			if err != nil {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to get VolumeAttributesClass of PVC %s/%s. Error: %+v", pvcNamespace, pvcName, err)
			}
			// The PVC's VAC may have changed since the request's mutable_parameters were resolved. Make sure
			// the quota owner is the VAC whose policy the volume is created under; otherwise let the caller
			// retry with up-to-date mutable_parameters.
			if vacName == "" {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Aborted,
					"PVC %s/%s has no VolumeAttributesClass for the requested mutable policy; retry CreateVolume",
					pvcNamespace, pvcName)
			}
			vac, err := c.k8sClient.StorageV1().VolumeAttributesClasses().Get(ctx, vacName, metav1.GetOptions{})
			if err != nil {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to get VolumeAttributesClass %q. Error: %+v", vacName, err)
			}
			if getStoragePolicyIDFromMutableParameters(vac.Parameters) != mutableStoragePolicyID {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Aborted,
					"VolumeAttributesClass %q of PVC %s/%s does not match requested storage policy %q; "+
						"retry CreateVolume", vacName, pvcNamespace, pvcName, mutableStoragePolicyID)
			}
		}
	}
	log.Infof("createBlockVolume: using StoragePolicyID %q for volume %s", storagePolicyID, req.Name)

	// Get VC instance.
	vc, err := common.GetVCenter(ctx, c.manager)
	// TODO: Need to extract fault from err returned by GetVirtualCenter.
	// Currently, just return "csi.fault.Internal".
	if err != nil {
		return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
			"failed to get vCenter from Manager. Error: %v", err)
	}

	// Fetch the accessibility requirements from the request.
	topologyRequirement = req.GetAccessibilityRequirements()
	filterSuspendedDatastores := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.CnsMgrSuspendCreateVolume)
	isTKGSHAEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.TKGsHA)
	isFCDTransactionSupportEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.FCDTransactionSupport)

	if isHostLocalPodVMV2Request && !isTKGSHAEnabled {
		// Candidates are resolved per zone and the result is zone-only topology, both of which
		// need the topology-aware Supervisor.
		return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.FailedPrecondition,
			"host-local volume provisioning with %s requires the %s feature", common.PodVMV2Support, common.TKGsHA)
	}

	topoSegToDatastoresMap := make(map[string][]*cnsvsphere.DatastoreInfo)
	if isTKGSHAEnabled {
		// topologyMgr can be nil if the AZ CR was not registered
		// at the time of controller init. Handling that case in CreateVolume calls.
		if c.topologyMgr == nil {
			return nil, csifault.CSIInternalFault, logger.LogNewErrorCode(log, codes.Internal,
				"topology manager not initialized because the AvailabilityZone CRs were not registered "+
					"when the CSI controller started")
		}

		// TKGS-HA feature is enabled
		// Identify the topology keys in Accessibility requirements and infer the environment type based on these keys.

		// If both zone and hostname labels are present in the request -
		// it's host local volume provisioning on a stretched supervisor.

		// If only zone label is present in the request -
		// it's non-host local volume provisioning on a stretched supervisor.

		// If only hostname label is present in the request -
		// it's host local volume provisioning on a non-stretched supervisor.

		// If neither zone nor hostname label is present in the request -
		// In VC 8.x, it's non-host local volume provisioning on a non-stretched supervisor.
		// In 9.x, it is not a supported use case. We require all supervisor clusters to use zone
		// keys as topology requirement during volume provisioning.
		hostnameLabelPresent, zoneLabelPresent = checkTopologyKeysFromAccessibilityReqs(topologyRequirement)
		// HostLocalStorage + PodVM v2: a host-local request can carry zone-only normal topology,
		// with physical host constraints in cns.vmware.com/host-local-topology, so every
		// host-local request takes this branch. HostLocalStorage alone: only a request with both
		// zone and hostname takes it.
		if isHostLocalPodVMV2Request || (zoneLabelPresent && hostnameLabelPresent) {
			log.Infof("Host Local volume provisioning with requirement: %+v", topologyRequirement)
			// CNS rejects a CnsVolumeCreateSpec that sets both `hosts` and `activeClusters`
			// ("createSpecs.hosts and createSpecs.activeClusters cannot both be set"). For a
			// host-local request the candidate hosts (built below) are supplied instead of
			// clusters, so vSphereClusterMorefs is intentionally left empty here.
			linkedCloneDatastores, err := c.getDatastoresForHostLocalLinkedClone(ctx, req,
				linkedCloneSupportEnabled, isLinkedCloneRequest)
			if err != nil {
				return nil, csifault.CSIInternalFault, err
			}
			if linkedCloneDatastores != nil {
				sharedDatastores = linkedCloneDatastores
				if isHostLocalPodVMV2Request {
					// CNS places a linked clone on its source datastore and is given no hosts. Narrow
					// the candidates to the host that mounts that datastore, so a request whose
					// topology or placement excludes that host fails before the clone is created
					// rather than in the result check, which would have to delete it.
					snapshotSourceHostMoRef, err = getHostExclusiveDatastoreHost(ctx, linkedCloneDatastores[0],
						req.GetVolumeContentSource().GetSnapshot().GetSnapshotId())
					if err != nil {
						return nil, csifault.CSIInternalFault, err
					}
				}
			} else {
				snapshotSourceHostMoRef, err = c.getSnapshotSourceHostToPinPlacement(ctx, req)
				if err != nil {
					if status.Code(err) == codes.InvalidArgument {
						return nil, csifault.CSIInvalidArgumentFault, err
					}
					return nil, csifault.CSIInternalFault, err
				}
			}
		} else if zoneLabelPresent {
			if !isWorkloadDomainIsolationEnabled {
				if storageTopologyType == "" {
					return nil, csifault.CSIInvalidArgumentFault, logger.LogNewErrorCode(log, codes.InvalidArgument,
						"StorageTopologyType is unset while topology label is present")
				}
			}
			// Initiate TKGs HA workflow when the topology requirement contains zone labels only.
			log.Infof("Topology aware environment detected with requirement: %+v", topologyRequirement)
			if !IsMultipleClustersPerVsphereZoneFSSEnabled {
				log.Debugf("Calling GetSharedDatastoresInTopology: storageTopologyType: %s, "+
					"topologyRequirement %+v, topoSegToDatastoresMap %+v",
					storageTopologyType, topologyRequirement, topoSegToDatastoresMap)

				sharedDatastores, err = c.topologyMgr.GetSharedDatastoresInTopology(ctx,
					commoncotypes.WCPTopologyFetchDSParams{
						TopologyRequirement:    topologyRequirement,
						Vc:                     vc,
						TopoSegToDatastoresMap: topoSegToDatastoresMap})
				if err != nil {
					return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
						"failed to find shared datastores for given topology requirement. Error: %v", err)
				}

				log.Debugf("After calling GetSharedDatastoresInTopology: storageTopologyType: %s, "+
					"topologyRequirement %+v, topoSegToDatastoresMap %+v",
					storageTopologyType, topologyRequirement, topoSegToDatastoresMap)

				// if volume is created from snapshot, get the datastore accessible topology from the snapshot
				if req.GetVolumeContentSource() != nil {
					snapshotID := ""
					if req.GetVolumeContentSource().GetSnapshot() != nil {
						snapshotID = req.GetVolumeContentSource().GetSnapshot().GetSnapshotId()
					}
					log.Infof("Volume %s is created from snapshot %s, get the datastore accessible topology from the snapshot",
						req.Name, snapshotID)

					datastoreAccessibleTopology, err := c.getDatastoreAccessibleTopologyForSnapshot(ctx,
						req.GetVolumeContentSource().GetSnapshot().GetSnapshotId(), storageTopologyType,
						topologyRequirement, topoSegToDatastoresMap)
					if err != nil {
						return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
							"failed to get datastore accessible topology. Error: %v", err)
					}
					topologyRequirement = &csi.TopologyRequirement{
						Preferred: datastoreAccessibleTopology,
						Requisite: datastoreAccessibleTopology,
					}
					log.Infof("Replaced with topologyRequirement %+v for creating volume %s from snapshot %s",
						topologyRequirement, req.Name, snapshotID)

					log.Debugf("Calling GetSharedDatastoresInTopology again for create volume from snapshot: "+
						"snapshotID: %s, storageTopologyType: %s, topologyRequirement %+v, topoSegToDatastoresMap %+v",
						snapshotID, storageTopologyType, topologyRequirement, topoSegToDatastoresMap)

					sharedDatastores, err = c.topologyMgr.GetSharedDatastoresInTopology(ctx,
						commoncotypes.WCPTopologyFetchDSParams{
							TopologyRequirement:    topologyRequirement,
							Vc:                     vc,
							TopoSegToDatastoresMap: topoSegToDatastoresMap})
					if err != nil {
						return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
							"failed to find shared datastores for given topology requirement. Error: %v", err)
					}
				}
			} else {
				log.Infof("MultipleClustersPerVsphereZone capability is enabled. finding " +
					"candidate clusters for volume provisioning.")
				zones, err := GetZonesFromAccessibilityRequirements(ctx, req.AccessibilityRequirements)
				if err != nil {
					return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
						"failed to find zones for AccessibilityRequirements: %v, err: %v", req.AccessibilityRequirements, err)
				}
				if req.GetVolumeContentSource() != nil {
					snapshotID := req.GetVolumeContentSource().GetSnapshot().GetSnapshotId()
					if linkedCloneSupportEnabled && isLinkedCloneRequest {
						datastoreInfo, err := c.getDatastoreForLinkedCloneRequest(ctx, snapshotID)
						if err != nil {
							return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
								"failed to retrieve datastore for linked clone request (snapshot: %q): %v", snapshotID, err)
						}
						// This branch is only reached when the request is not host-local: host-local
						// requests carry hostname labels and take the branches above.
						//
						// Gated on the supports_host_local_storage capability: without it no volume can
						// live on a host-exclusive datastore, so skip the check entirely and keep the
						// existing behaviour - this also avoids the extra property-collector call on
						// supervisors without the capability.
						if isHostLocalStorageSupportEnabled {
							hostExclusive, err := isHostExclusiveDatastore(ctx, datastoreInfo)
							if err != nil {
								return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
									"failed to determine host mounts of datastore %q for linked clone request "+
										"(snapshot: %q): %v", datastoreInfo.Info.Url, snapshotID, err)
							}
							if hostExclusive {
								// A linked clone is always created on the source volume's datastore. That
								// datastore is exclusive to a single ESX host, so the clone is only usable
								// under a host-local storage policy, which pins PV node affinity to that
								// host. A shared policy is never compatible with a host-exclusive datastore,
								// so reject here with the real reason rather than letting
								// isDataStoreCompatible fail later with a node-accessibility message.
								return nil, csifault.CSIInvalidArgumentFault, logger.LogNewErrorCodef(log,
									codes.InvalidArgument,
									"linked clone of snapshot %q cannot be provisioned with storage policy %q: "+
										"the source volume resides on host-exclusive datastore %q, so the linked "+
										"clone requires a host-local storage policy",
									snapshotID, storagePolicyID, datastoreInfo.Info.Url)
							}
						}
						sharedDatastores = []*cnsvsphere.DatastoreInfo{datastoreInfo}
						log.Infof("datastores: %v for linked clone request: (snapshot: %q)", sharedDatastores, snapshotID)
					} else {
						sourceHost, err := c.getSnapshotSourceHostToPinPlacement(ctx, req)
						if err != nil {
							if status.Code(err) == codes.InvalidArgument {
								return nil, csifault.CSIInvalidArgumentFault, err
							}
							return nil, csifault.CSIInternalFault, err
						}
						if sourceHost != nil {
							// The source volume is on a host-exclusive datastore (host-local storage
							// policy). The restore copy can only run on that host, so the destination
							// must be a datastore it mounts. Supplying activeClusters instead lets CNS
							// pick any policy-compatible datastore in the cluster, and vpxd then fails
							// the copy with "No common host found between source and target datastores".
							// PBM narrows this union down to the datastores that satisfy the requested
							// (non host-local) storage policy.
							sharedDatastores, err = getDatastoresAccessibleToHost(ctx, vc, *sourceHost)
							if err != nil {
								return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
									"failed to find datastores accessible to host %q owning the source volume "+
										"of snapshot %q: %v", sourceHost.Value, snapshotID, err)
							}
							log.Infof("datastores: %v accessible to host %q owning the source volume of "+
								"snapshot: %q", sharedDatastores, sourceHost.Value, snapshotID)
						} else {
							vSphereClusterMorefs, err = c.getAccessibleClustersForSnapshot(
								ctx, snapshotID, pvcNamespace, zones)
							if err != nil {
								return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
									"failed to find active clusters for the namespace: %q, err :%v", pvcNamespace, err)
							}
							log.Infof("vSphere clusters: %v for the namespace %q accessible to snapshot: %q",
								vSphereClusterMorefs, pvcNamespace, snapshotID)
						}
					}
				} else {
					vSphereClusterMorefs, err = commonco.ContainerOrchestratorUtility.
						GetActiveClustersForNamespaceInRequestedZones(ctx, pvcNamespace, zones)
					if err != nil {
						return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
							"failed to find active clusters for the namespace: %q, err :%v", pvcNamespace, err)
					}
					log.Infof("Active vSphere clusters: %v for the namespace: %q", vSphereClusterMorefs, pvcNamespace)
				}
			}
		} else if hostnameLabelPresent {
			log.Infof("Host Local volume provisioning with requirement: %+v", topologyRequirement)
			linkedCloneDatastores, err := c.getDatastoresForHostLocalLinkedClone(ctx, req,
				linkedCloneSupportEnabled, isLinkedCloneRequest)
			if err != nil {
				return nil, csifault.CSIInternalFault, err
			}
			if linkedCloneDatastores != nil {
				sharedDatastores = linkedCloneDatastores
			} else {
				snapshotSourceHostMoRef, err = c.getSnapshotSourceHostToPinPlacement(ctx, req)
				if err != nil {
					if status.Code(err) == codes.InvalidArgument {
						return nil, csifault.CSIInvalidArgumentFault, err
					}
					return nil, csifault.CSIInternalFault, err
				}
			}
		} else {
			// No topology labels present in the topologyRequirement
			if isWorkloadDomainIsolationEnabled {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCode(log, codes.Internal,
					"volume provisioning request has no zone or hostname key in the preferred topologies "+
						"of the topologyRequirement")
			}
			if len(clusterMoIds) > 1 {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.FailedPrecondition,
					"stretched supervisor cluster does not support creating volumes "+
						"without zone keys in the topologyRequirement")
			}
			sharedDatastores, vsanDirectDatastores, err = getCandidateDatastores(ctx, vc,
				clusterMoIds[0], true)
			if err != nil {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
					"failed finding candidate datastores to place volume. Error: %v", err)
			}
		}
	} else {
		// TKGS-HA feature is disabled
		sharedDatastores, vsanDirectDatastores, err = getCandidateDatastores(ctx, vc,
			c.manager.CnsConfig.Global.ClusterID, true)
		if err != nil {
			return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
				"failed finding candidate datastores to place volume. Error: %v", err)
		}
	}
	candidateDatastores := append(sharedDatastores, vsanDirectDatastores...)
	if storagePool != "" {
		if !isValidAccessibilityRequirement(topologyRequirement) {
			return nil, csifault.CSIInvalidArgumentFault, logger.LogNewErrorCodef(log, codes.InvalidArgument,
				"invalid accessibility requirements for StoragePool %s: the request must contain "+
					"preferred topologies", storagePool)
		}
		spAccessibleNodes, storagePoolType, err := getStoragePoolInfo(ctx, storagePool)
		if err != nil {
			return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
				"error in specified StoragePool %s. Error: %+v", storagePool, err)
		}

		overlappingNodes, err := getOverlappingNodes(spAccessibleNodes, topologyRequirement)
		if err != nil || len(overlappingNodes) == 0 {
			return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
				"getOverlappingNodes failed: %v", err)
		}
		accessibleNodes = append(accessibleNodes, overlappingNodes...)
		log.Infof("Storage pool Accessible nodes for volume topology: %+v", accessibleNodes)

		if storagePoolType == vsanDirect {
			selectedDatastoreURL, err = getDatastoreURLFromStoragePool(ctx, storagePool)
			if err != nil {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
					"error in specified StoragePool %s. Error: %+v", storagePool, err)
			}
			log.Infof("Will select datastore %s as per the provided storage pool %s", selectedDatastoreURL, storagePool)
		} else if storagePoolType == vsanSna {
			// Query API server to get ESX Host Moid from the hostLocalNodeName.
			if len(accessibleNodes) != 1 {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
					"expected exactly one accessible node for StoragePool %s, found %d: %v",
					storagePool, len(accessibleNodes), accessibleNodes)
			}

			selectedDatastoreURL, err = getDatastoreURLFromStoragePool(ctx, storagePool)
			if err != nil {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
					"error in specified StoragePool %s. Error: %+v", storagePool, err)
			}
			log.Infof("Will select datastore %s as per the provided storage pool %s", selectedDatastoreURL, storagePool)

			hostMoid, err := getHostMOID(ctx, accessibleNodes[0])
			if err != nil {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to get ESX Host Moid from API server. Error: %+v", err)
			}

			affineToHost = hostMoid
			log.Debugf("Setting the affineToHost value as %s", affineToHost)
		}

		datastore, err := cnsvsphere.GetDatastoreInfoByURL(ctx, vc, clusterMoIds, selectedDatastoreURL)
		if err != nil {
			return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to find the datastore from the selected datastore URL %s. Error: %v", selectedDatastoreURL, err)
		}
		candidateDatastores = []*cnsvsphere.DatastoreInfo{datastore}
	}

	// Volume Size - Default is 10 GiB.
	volSizeBytes := int64(common.DefaultGbDiskSize * common.GbInBytes)
	if req.GetCapacityRange() != nil && req.GetCapacityRange().RequiredBytes != 0 {
		volSizeBytes = int64(req.GetCapacityRange().GetRequiredBytes())
	}
	volSizeMB := int64(common.RoundUpSize(volSizeBytes, common.MbInBytes))
	isBlockVolumeSnapshotEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.BlockVolumeSnapshot)
	// Check if requested volume size and source snapshot size matches
	volumeSource := req.GetVolumeContentSource()
	var contentSourceSnapshotID string
	if isBlockVolumeSnapshotEnabled && volumeSource != nil {
		sourceSnapshot := volumeSource.GetSnapshot()
		if sourceSnapshot == nil {
			return nil, csifault.CSIInvalidArgumentFault,
				logger.LogNewErrorCode(log, codes.InvalidArgument,
					"unsupported VolumeContentSource type: only a VolumeSnapshot source is supported")
		}
		contentSourceSnapshotID = sourceSnapshot.GetSnapshotId()
		// Retrieving the original source CNS volume-id from the snapshot-id
		cnsVolumeID, _, err := common.ParseCSISnapshotID(contentSourceSnapshotID)
		if err != nil {
			return nil, csifault.CSIInvalidArgumentFault,
				logger.LogNewErrorCodef(log, codes.InvalidArgument,
					"invalid VolumeContentSource in the CreateVolume request: %v", err)
		}
		// The requested volume size when creating a volume from snapshot should be the same as the
		// snapshot size, since CNS does not support querying the exact snapshot size, we approximate
		// it to the original source volume size, the check ensures that sufficient space is allocated
		// for the restore.
		// Query capacity in MB for block volume snapshot
		volumeIds := []cnstypes.CnsVolumeId{{Id: cnsVolumeID}}
		cnsVolumeDetailsMap, err := utils.QueryVolumeDetailsUtil(ctx, c.manager.VolumeManager, volumeIds)
		if err != nil {
			log.Errorf("failed to retrieve the volume: %s details. err: %+v", cnsVolumeID, err)
			return nil, csifault.CSIInternalFault, err
		}
		if _, ok := cnsVolumeDetailsMap[cnsVolumeID]; !ok {
			return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
				"CNS query did not return the source volume %s of snapshot %s", cnsVolumeID, contentSourceSnapshotID)
		}
		snapshotSizeInMB := cnsVolumeDetailsMap[cnsVolumeID].SizeInMB
		snapshotSizeInBytes := snapshotSizeInMB * common.MbInBytes
		if volSizeBytes != snapshotSizeInBytes {
			return nil, csifault.CSIInvalidArgumentFault, logger.LogNewErrorCodef(log, codes.InvalidArgument,
				"requested volume size %d bytes must be the same as the source snapshot size %d bytes",
				volSizeBytes, snapshotSizeInBytes)
		}
	}

	var cryptoKeyID *common.CryptoKeyID
	isByokEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.BYOKEncryption)
	if isByokEnabled {
		if encClass, err := c.manager.CryptoClient.GetEncryptionClassForPVC(
			ctx,
			pvcName,
			pvcNamespace); err != nil {

			return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to get encryption class for PVC. Error: %+v", err)
		} else if encClass != nil {
			cryptoKeyID = &common.CryptoKeyID{
				KeyID:       encClass.Spec.KeyID,
				KeyProvider: encClass.Spec.KeyProvider,
			}
		}
	}

	// For host-local storage policy requests, resolve the candidate hosts from the hostnames
	// present in the accessibility requirement and supply them to CNS. CNS selects the final host.
	// hostMoIDToTopology captures the zone + hostname of each candidate host from the same request,
	// so the accessible topology of the CNS-selected host can be resolved without a vCenter call.
	//
	// With HostLocalStorage + PodVM v2, candidates are instead resolved from physical host
	// constraints against the vCenter host inventory owned by dedicated Nodes or VirtualNodes, and
	// hostMoIDToTopology records each candidate's zone and owning Node.
	var hostMoRefs []types.ManagedObjectReference
	var hostMoIDToTopology map[string]map[string]string
	if isHostLocalRequest {
		var hostLocalHosts map[string]map[string]string
		if isHostLocalPodVMV2Request {
			hostLocalHosts, err = c.hostLocalInventory(ctx, vc, pvcNamespace, topologyRequirement)
			if err == nil {
				hostMoRefs, hostMoIDToTopology, err = hostLocalCandidates(ctx, topologyRequirement,
					hostLocalAlternatives, hostLocalHosts)
			}
		} else {
			hostMoRefs, hostMoIDToTopology, err = getHostMoRefsForHostLocalVolume(ctx, topologyRequirement,
				commonco.ContainerOrchestratorUtility.GetNodeNameToHostMoIDMap(ctx))
		}
		if err != nil {
			log.Errorf("failed to resolve candidate hosts for host-local volume %q. Error: %+v", req.Name, err)
			if isHostLocalPodVMV2Request && status.Code(err) == codes.InvalidArgument {
				return nil, csifault.CSIInvalidArgumentFault, err
			}
			return nil, csifault.CSIInternalFault, err
		}
		if snapshotSourceHostMoRef != nil {
			// Restoring from a host-exclusive datastore: only the host that mounts it can run the
			// copy, so replace the candidate set with that single host. Leaving the full set would
			// let CNS place the restored volume on a host that cannot see the source datastore,
			// which vpxd rejects with "No common host found between source and target datastores".
			hostMoRefs, err = narrowToSnapshotSourceHost(ctx, hostMoRefs, *snapshotSourceHostMoRef)
			if err != nil {
				return nil, csifault.CSIInvalidArgumentFault, err
			}
			log.Infof("Pinned host-local volume %q to host %q owning the snapshot's source volume",
				req.Name, snapshotSourceHostMoRef.Value)
		}
		if isHostLocalPodVMV2Request {
			// A VirtualNode identifies a cluster, so a WaitForFirstConsumer claim needs the
			// scheduler's committed host; a bound claim keeps its PV's host pin.
			hostMoRefs, err = constrainToPodPlacement(ctx, c.k8sClient, c.podLister, c.readPodVMPlacement,
				vc.Client.ServiceContent.About.InstanceUuid, pvcNamespace, pvcName, hostMoRefs, hostLocalHosts)
			if err != nil {
				placementStatus, ok := status.FromError(err)
				code := codes.FailedPrecondition
				if ok {
					code = placementStatus.Code()
				}
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, code,
					"failed to resolve host-local placement of volume %q: %s", req.Name, placementStatus.Message())
			}
		}
	}

	// Every placement mechanism CNS accepts is empty: no candidate hosts, no candidate
	// datastores and no active clusters. CNS will reject this with an opaque
	// "A specified parameter was not correct: createSpecs.datastores", which gives no hint
	// about which precondition actually failed, so record the request shape here to make the
	// subsequent failure attributable.
	//
	// This is deliberately a log and not an early return. Each mechanism is legitimately
	// empty on its own in several supported combinations - a host-local request supplies
	// hosts and intentionally no clusters (CNS rejects a spec carrying both), and a restore
	// pinned to the snapshot's source host supplies datastores and no clusters - so only the
	// total absence of all three is suspect. Even that is judged from the combinations that
	// exist today; failing the request here would turn any future placement mechanism into a
	// spurious rejection, so CNS stays the authority on whether the spec is valid.
	if len(hostMoRefs) == 0 && len(candidateDatastores) == 0 && len(vSphereClusterMorefs) == 0 {
		log.Errorf("no candidate host, datastore or vSphere cluster resolved to place volume %q "+
			"in namespace %q (snapshot: %q, accessibility requirement: %+v); the create is "+
			"expected to fail in CNS",
			req.Name, pvcNamespace, contentSourceSnapshotID, req.AccessibilityRequirements)
	}

	// Create CreateVolumeSpec and populate values.
	var createVolumeSpec = common.CreateVolumeSpec{
		CapacityMB:              volSizeMB,
		Name:                    req.Name,
		StoragePolicyID:         storagePolicyID,
		ScParams:                &common.StorageClassParams{},
		AffineToHost:            affineToHost,
		VolumeType:              common.BlockVolumeType,
		VsanDatastoreURL:        selectedDatastoreURL,
		ContentSourceSnapshotID: contentSourceSnapshotID,
		CryptoKeyID:             cryptoKeyID,
		IsLinkedCloneRequest:    isLinkedCloneRequest,
		Hosts:                   hostMoRefs,
	}

	volFromSnapshotOnTargetDs := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
		common.VolFromSnapshotOnTargetDs)
	createVolumeOpts := common.CreateBlockVolumeOptions{
		FilterSuspendedDatastores:      filterSuspendedDatastores,
		UseSupervisorId:                isTKGSHAEnabled,
		IsByokEnabled:                  isByokEnabled,
		IsCSITransactionSupportEnabled: isFCDTransactionSupportEnabled,
		VolFromSnapshotOnTargetDs:      volFromSnapshotOnTargetDs,
	}

	var (
		volumeInfo *cnsvolume.CnsVolumeInfo
		faultType  string
	)
	if isPodVMOnStretchSupervisorFSSEnabled {
		volumeInfo, faultType, err = common.CreateBlockVolumeUtil(ctx, cnstypes.CnsClusterFlavorWorkload,
			c.manager, &createVolumeSpec, candidateDatastores, vSphereClusterMorefs, createVolumeOpts,
			&cnsvolume.CreateVolumeExtraParams{
				VolSizeBytes:                            volSizeBytes,
				StorageClassName:                        req.Parameters[common.AttributeStorageClassName],
				VolumeAttributesClassName:               vacName,
				Namespace:                               req.Parameters[common.AttributePvcNamespace],
				IsPodVMOnStretchSupervisorFSSEnabled:    isPodVMOnStretchSupervisorFSSEnabled,
				IsMultipleClustersPerVsphereZoneEnabled: IsMultipleClustersPerVsphereZoneFSSEnabled,
			})
		if err != nil {
			if cnsvolume.IsNotSupportedFaultType(ctx, faultType) {
				log.Warnf("NotSupported fault is detected: retrying CreateVolume without VolumeID in spec.")
				// Disable CSI transaction support for retry
				createVolumeOpts.IsCSITransactionSupportEnabled = false
				volumeInfo, faultType, err = common.CreateBlockVolumeUtil(ctx, cnstypes.CnsClusterFlavorWorkload,
					c.manager, &createVolumeSpec, candidateDatastores, vSphereClusterMorefs, createVolumeOpts,
					&cnsvolume.CreateVolumeExtraParams{
						VolSizeBytes:                            volSizeBytes,
						StorageClassName:                        req.Parameters[common.AttributeStorageClassName],
						VolumeAttributesClassName:               vacName,
						Namespace:                               req.Parameters[common.AttributePvcNamespace],
						IsPodVMOnStretchSupervisorFSSEnabled:    isPodVMOnStretchSupervisorFSSEnabled,
						IsMultipleClustersPerVsphereZoneEnabled: IsMultipleClustersPerVsphereZoneFSSEnabled,
					})
			}
		}
	} else {
		volumeInfo, faultType, err = common.CreateBlockVolumeUtil(ctx, cnstypes.CnsClusterFlavorWorkload,
			c.manager, &createVolumeSpec, candidateDatastores, []string{}, createVolumeOpts, nil)
	}
	if err != nil {
		if isLinkedCloneRequest && cnsvolume.IsCnsLinkedCloneNotSupportedFault(ctx, faultType) {
			// The fallback is behind a feature state, which is off by default. Fail the request when it is off, as it did
			// before the fallback existed. Switching it off only stops new fallbacks: the check for a PVC that already
			// fell back, above, does not depend on it.
			if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.LinkedCloneFullCloneFallback) {
				log.Warnf("linked clone is not supported for volume %q, and the %q feature state is off, so no full "+
					"clone is created instead. Reason: %v", req.Name, common.LinkedCloneFullCloneFallback, err)
				return nil, faultType, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to create volume. Error: %+v", err)
			}
			// CNS cannot create this volume as a linked clone: for example the storage policy uses encryption or a
			// VMFS "Reserve space" or "Fully initialized" allocation, or no host supports linked clones. Whoever asks
			// for a linked clone cannot know beforehand whether it is supported, so create a full clone of the
			// snapshot instead of failing the request.
			//
			// Record the decision on the PVC before the full clone is created: the retries of this request, which still
			// ask for a linked clone, must create the full clone again and not treat it as a linked clone. If it cannot
			// be recorded, fail the request: nothing was created yet, so the retry tries the linked clone again.
			//
			// Repeat the request without the linked clone parameter: this chooses the datastores and hosts for a full
			// clone, and the volume is not recorded as a linked clone. That request is not a linked clone request, so
			// it cannot fall back again. If the full clone fails too, its error is returned.
			log.Warnf("linked clone is not supported for volume %q, creating a full clone instead. Reason: %v",
				req.Name, err)
			if recordErr := c.recordLinkedCloneFallback(ctx, pvcName, pvcNamespace); recordErr != nil {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
					"linked clone is not supported for volume %q, and the fallback to a full clone could not be "+
						"recorded on PVC %s/%s. Error: %+v", req.Name, pvcNamespace, pvcName, recordErr)
			}
			return c.createBlockVolume(ctx, fullCloneRequest(req), isWorkloadDomainIsolationEnabled, clusterMoIds)
		}
		return nil, faultType, logger.LogNewErrorCodef(log, codes.Internal,
			"failed to create volume %q: %+v", req.Name, err)
	}

	// CreateVolume response.
	attributes := make(map[string]string)
	attributes[common.AttributeDiskType] = common.DiskTypeBlockVolume

	if isLinkedCloneRequest {
		// Add a linked clone attribute to PV to be able to determine the volume is a LinkedClone even if the PVC
		// is deleted.
		// Add volumesnapshot-namespace/volumesnapshot-name in the PV volume attributes which will be
		// used during volume deletion
		// Example: output of PV:
		//   csi:
		//    driver: csi.vsphere.vmware.com
		//    fsType: ext4
		//    volumeAttributes:
		//      linked-clone-source-uid: x6096ff7-d531-4265-a520-5154aed53sj8
		//      storage.kubernetes.io/csiProvisionerIdentity: 1751094937636-5379-csi.vsphere.vmware.com
		//      type: vSphere CNS Block Volume
		//    volumeHandle: d5096ff7-d531-4265-a520-5154aed538c3
		volumeSnapshotUID, err := commonco.ContainerOrchestratorUtility.GetLinkedCloneVolumeSnapshotSourceUUID(ctx,
			pvcName, pvcNamespace)
		if err != nil {
			// Only a NotFound error is terminal: the PVC is already gone from etcd, so
			// csi-provisioner will never retry this claim and no PV will ever be created for the
			// volume above. Nothing downstream can reclaim it (full sync only labels such volumes
			// pv_missing), and it would stay a live linked clone that blocks deletion of its source
			// snapshot, so delete it here.
			//
			// For any other error the PVC may still exist and the request is retryable. Leave the
			// volume and the CnsVolumeOperationRequest in place so the idempotency feature retries
			// with the same volume, per the convention used elsewhere in this function.
			if errors.Is(err, common.ErrNotFound) {
				log.Errorf("linked clone PVC %s/%s no longer exists; cleaning up volume %q. Error: %+v",
					pvcNamespace, pvcName, volumeInfo.VolumeID.Id, err)
				deleteOpReqError := operationStore.DeleteRequestDetails(ctx, req.Name)
				if deleteOpReqError != nil {
					log.Warnf("failed to cleanup CnsVolumeOperationRequest instance before erroring "+
						"out. Error received: %+v", deleteOpReqError)
				} else {
					if _, deleteVolumeError := common.DeleteVolumeUtil(ctx, c.manager.VolumeManager,
						volumeInfo.VolumeID.Id, true); deleteVolumeError != nil {
						log.Warnf("failed to delete volume: %q while cleaning up after CreateVolume failure. "+
							"Error: %+v", volumeInfo.VolumeID.Id, deleteVolumeError)
					}
				}
			}
			msg := fmt.Sprintf("failed to get the source VolumeSnapshot UID for linked clone PVC %s/%s: %v",
				pvcNamespace, pvcName, err)
			return nil, csifault.CSIInternalFault, logger.LogNewErrorCode(log, codes.Internal, msg)
		}
		attributes[common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID] = volumeSnapshotUID
	}

	resp := &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      volumeInfo.VolumeID.Id,
			CapacityBytes: int64(units.FileSize(volSizeMB * common.MbInBytes)),
			VolumeContext: attributes,
		},
	}

	// Calculate accessible topology for the provisioned volume in case of topology aware environment.
	if isTKGSHAEnabled {
		if isHostLocalRequest {
			selectedHost := volumeInfo.Host
			if (selectedHost == nil || selectedHost.Value == "") && (isHostLocalPodVMV2Request || !isLinkedCloneRequest) {
				// A successful create replayed from the operation store may only have a volume ID.
				// If placement cannot be read, preserve the volume and operation record for the next retry.
				selectedHost, err = c.recoverHostLocalVolumeHost(ctx, vc, volumeInfo)
				if err != nil {
					return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
						"failed to recover the backing host for host-local volume %q: %v", volumeInfo.VolumeID.Id, err)
				}
			}
			var (
				segments    map[string]string
				backingHost string
			)
			if isHostLocalPodVMV2Request {
				// HostLocalStorage + PodVM v2: zone-only topology.
				segments, backingHost, err = hostLocalVolumeResult(ctx, hostMoRefs, hostMoIDToTopology,
					selectedHost, volumeInfo.VolumeID.Id)
			} else {
				// HostLocalStorage alone: build the PV node affinity (zone + hostname) from the
				// host that CNS selected, reported in the placement result. Publishing both keys
				// pins pods to the specific host the volume was provisioned on.
				segments, err = resolveHostLocalAccessibleTopologySegments(ctx, isLinkedCloneRequest,
					hostMoRefs, hostMoIDToTopology, selectedHost, volumeInfo.VolumeID.Id)
			}
			if err != nil {
				// The provisioned volume is unusable without correct host affinity, so clean it up.
				log.Errorf("Encountered error building host-local topology after creating volume. Cleaning up...")
				deleteOpReqError := operationStore.DeleteRequestDetails(ctx, req.Name)
				if deleteOpReqError != nil {
					log.Warnf("failed to cleanup CnsVolumeOperationRequest instance before erroring "+
						"out. Error received: %+v", deleteOpReqError)
				} else {
					if _, deleteVolumeError := common.DeleteVolumeUtil(ctx, c.manager.VolumeManager,
						volumeInfo.VolumeID.Id, true); deleteVolumeError != nil {
						log.Warnf("failed to delete volume: %q while cleaning up after CreateVolume failure. "+
							"Error: %+v", volumeInfo.VolumeID.Id, deleteVolumeError)
					}
				}
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to build accessible topology for host-local volume %q. Error: %+v",
					volumeInfo.VolumeID.Id, err)
			}
			if backingHost != "" {
				resp.Volume.VolumeContext[common.AnnESXiHostMoID] = backingHost
			}
			resp.Volume.AccessibleTopology = []*csi.Topology{{Segments: segments}}
		} else if hostnameLabelPresent {
			// Configure the volumeTopology in the response so that the external
			// provisioner will properly sets up the nodeAffinity for this volume.
			resp.Volume.AccessibleTopology = topologyRequirement.GetPreferred()
		} else if zoneLabelPresent {
			if IsMultipleClustersPerVsphereZoneFSSEnabled && len(volumeInfo.Clusters) > 0 {
				// Calculate Volume Accessible Topology from Clusters returned in CreateVolume Response
				azClusterMap := c.topologyMgr.GetAZClustersMap(ctx)
				resp.Volume.AccessibleTopology = GetAccessibleTopologies(volumeInfo.Clusters, azClusterMap)
			} else {
				selectedDatastore := volumeInfo.DatastoreURL
				// CreateBlockVolumeUtil with idempotency enabled does not return datastore
				// information when it uses the cached information from CR. In such cases,
				// querying the volume to retrieve the datastore URL.
				if selectedDatastore == "" {
					queryFilter := cnstypes.CnsQueryFilter{
						VolumeIds: []cnstypes.CnsVolumeId{
							{
								Id: volumeInfo.VolumeID.Id,
							},
						},
					}
					querySelection := cnstypes.CnsQuerySelection{
						Names: []string{string(cnstypes.QuerySelectionNameTypeDataStoreUrl)},
					}
					queryResult, err := utils.QueryVolumeUtil(ctx, c.manager.VolumeManager, queryFilter, &querySelection)
					if err != nil || queryResult == nil || len(queryResult.Volumes) != 1 {
						return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
							"failed to find the datastore on which volume %q is provisioned. Error: %+v",
							volumeInfo.VolumeID.Id, err)
					}
					selectedDatastore = queryResult.Volumes[0].DatastoreUrl
				}

				// Calculate accessible topology for the provisioned volume.
				datastoreAccessibleTopology, err := c.topologyMgr.GetTopologyInfoFromNodes(ctx,
					commoncotypes.WCPRetrieveTopologyInfoParams{
						DatastoreURL:           selectedDatastore,
						StorageTopologyType:    storageTopologyType,
						TopologyRequirement:    topologyRequirement,
						Vc:                     vc,
						TopoSegToDatastoresMap: topoSegToDatastoresMap})
				if err != nil {
					// If the error is of InvalidTopologyProvisioningError type, it means we cannot
					// recover from this error with a retry, so cleanup the volume created above.
					if _, ok := err.(*common.InvalidTopologyProvisioningError); ok {
						log.Errorf("Encountered error after creating volume. Cleaning up...")
						// Delete the CnsVolumeOperationRequest created for CreateVolume call above.
						deleteOpReqError := operationStore.DeleteRequestDetails(ctx, req.Name)
						if deleteOpReqError != nil {
							log.Warnf("failed to cleanup CnsVolumeOperationRequest instance before erroring "+
								"out. Error received: %+v", deleteOpReqError)
						} else {
							// As the CnsVolumeOperationRequest for this CreateVolume call is deleted
							// successfully, we can go ahead and delete the volume created above.
							_, deleteVolumeError := common.DeleteVolumeUtil(ctx, c.manager.VolumeManager,
								volumeInfo.VolumeID.Id, true)
							if deleteVolumeError != nil {
								// This is a best effort deletion. We do not propagate the delete volume error to K8s.
								// NOTE: This might leave behind an orphan volume.
								log.Warnf("failed to delete volume: %q while cleaning up after CreateVolume failure. "+
									"Error: %+v", volumeInfo.VolumeID.Id, deleteVolumeError)
							}
						}
						return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
							"encountered an error while fetching accessible topologies for volume %q. Error: %+v",
							volumeInfo.VolumeID.Id, err)
					}
					// If error is not of InvalidTopologyProvisioningError type, do not delete volume created as idempotency
					// feature will ensure we retry with the same volume.
					return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
						"failed to find accessible topologies for volume %q. Error: %+v",
						volumeInfo.VolumeID.Id, err)
				}

				// Add topology segments to the CreateVolumeResponse.
				for _, topoSegments := range datastoreAccessibleTopology {
					volumeTopology := &csi.Topology{
						Segments: topoSegments,
					}
					resp.Volume.AccessibleTopology = append(resp.Volume.AccessibleTopology, volumeTopology)
				}
			}
		}
	} else {
		// Configure the volumeTopology in the response so that the external
		// provisioner will properly set up the nodeAffinity for this volume.
		if isValidAccessibilityRequirement(topologyRequirement) {
			for _, hostName := range accessibleNodes {
				volumeTopology := &csi.Topology{
					Segments: map[string]string{
						v1.LabelHostname: hostName,
					},
				}
				resp.Volume.AccessibleTopology = append(resp.Volume.AccessibleTopology, volumeTopology)
			}
		}
	}
	log.Debugf("Volume Accessible Topology: %+v", resp.Volume.AccessibleTopology)
	// Set the Snapshot VolumeContentSource in the CreateVolumeResponse
	if contentSourceSnapshotID != "" {
		resp.Volume.ContentSource = &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{
					SnapshotId: contentSourceSnapshotID,
				},
			},
		}
	}
	if isPodVMOnStretchSupervisorFSSEnabled {
		if pvcNamespace, ok := req.Parameters[common.AttributePvcNamespace]; ok {
			if scName, ok := req.Parameters[common.AttributeStorageClassName]; ok {
				// Create CNSVolumeInfo CR for the volume ID.
				capacity := resource.NewQuantity(volSizeBytes, resource.BinarySI)
				// Record the quota owner persisted in the CnsVolumeOperationRequest, which "used" was charged to.
				// It differs from this attempt's if the PVC's VAC changed while a previous attempt's CNS task
				// was in flight; the volume is then created by that task, under that owner's policy.
				cviPolicyID, cviVACName := storagePolicyID, vacName
				if isVMPVCStoragePolicyMutabilityEnabled {
					cviPolicyID, cviVACName = getPersistedQuotaOwner(ctx, operationStore, req.Name, storagePolicyID,
						vacName)
				}
				err = volumeInfoService.CreateVolumeInfoWithPolicyInfo(ctx, volumeInfo.VolumeID.Id, pvcNamespace,
					cviPolicyID, scName, cviVACName, vc.Config.Host.String(), capacity, isLinkedCloneRequest)
				if err != nil {
					return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
						"failed to store volumeID %q pvcNamespace %q StoragePolicyID %q StorageClassName %q "+
							"and vCenter %q in a CnsVolumeInfo CR. Error: %+v",
						volumeInfo.VolumeID.Id, pvcNamespace, cviPolicyID, scName, vc.Config.Host, err)
				}
			} else {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to create CnsVolumeInfo CR for volumeID %q due to missing storage class name "+
						"in the CreateVolume request parameters", volumeInfo.VolumeID.Id)
			}
		} else {
			return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to create CnsVolumeInfo CR for volumeID %q due to missing pvc namespace "+
					"in the CreateVolume request parameters", volumeInfo.VolumeID.Id)
		}
	}

	if isCSIBackupAPIEnabled {
		// Enable CBT on a best-effort basis after volume creation.
		// If any error occurs during CBT enablement, it may be deferred to attachment or
		// periodic reconciler in syncer.
		if isSharedRawBlockRequest(ctx, req.GetVolumeCapabilities()) {
			log.Infof("Skipping CBT enablement for shared disk volume %s: CBT is not supported for shared disks",
				volumeInfo.VolumeID.Id)
		} else if pvcNamespace, ok := req.Parameters[common.AttributePvcNamespace]; ok && pvcNamespace != "" {
			// Volumes are created with CBT off by default; only enable when the
			// namespace has CBT active. active is true only when configured.
			active, _, err := common.CBTStateForNamespace(ctx, c.cbtClient, pvcNamespace)
			if err != nil {
				log.Warnf("failed to get CBTConfig for namespace %s: %+v", pvcNamespace, err)
			} else if active {
				volumeID := volumeInfo.VolumeID.Id
				if err := common.SetVolumeCbtFlagsUtil(ctx, c.manager.VolumeManager, volumeID); err != nil {
					log.Warnf("failed to set CBT %t for volume %s: %v", active, volumeID, err)
				} else {
					log.Infof("Successfully set CBT %t for volume %s", active, volumeID)
				}
			}
		} else {
			log.Warnf("failed to get PVC namespace from request parameters for volume %s", volumeInfo.VolumeID.Id)
		}
	}

	return resp, "", nil
}

func (c *controller) getDatastoreAccessibleTopologyForSnapshot(ctx context.Context, contentSourceSnapshotID string,
	storageTopologyType string, topologyRequirement *csi.TopologyRequirement,
	topoSegToDatastoresMap map[string][]*cnsvsphere.DatastoreInfo) ([]*csi.Topology, error) {
	log := logger.GetLogger(ctx)

	log.Debugf("getDatastoreAccessibleTopologyForSnapshot: contentSourceSnapshotID: %s, storageTopologyType: %s, "+
		"topologyRequirement %+v, topoSegToDatastoresMap %+v",
		contentSourceSnapshotID, storageTopologyType, topologyRequirement, topoSegToDatastoresMap)

	vc, err := c.manager.VcenterManager.GetVirtualCenter(ctx, c.manager.VcenterConfig.Host)
	if err != nil {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"failed to get vCenter. Error: %+v", err)
	}

	if c.topologyMgr == nil {
		return nil, logger.LogNewErrorCode(log, codes.Internal,
			"topology manager not initialized: the TKGsHA capability is disabled, or the AvailabilityZone "+
				"CRs were not registered when the CSI controller started")
	}

	// Query the datastore of snapshot. By design, snapshot is always located at the same datastore
	// as the source volume
	querySelection := cnstypes.CnsQuerySelection{
		Names: []string{string(cnstypes.QuerySelectionNameTypeDataStoreUrl)},
	}

	// Parse contentSourceSnapshotID into CNS VolumeID and CNS SnapshotID using "+" as the delimiter
	cnsVolumeID, _, err := common.ParseCSISnapshotID(contentSourceSnapshotID)
	if err != nil {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"failed to parse snapshot id. Error: %+v", err)
	}
	cnsVolumeInfo, err := common.QueryVolumeByID(ctx, c.manager.VolumeManager, cnsVolumeID, &querySelection)
	if err != nil {
		return nil, logger.LogNewErrorf(log,
			"failed to query datastore for the volume %s with error %+v",
			cnsVolumeID, err)
	}

	selectedDatastore := cnsVolumeInfo.DatastoreUrl
	log.Debugf("getDatastoreAccessibleTopologyForSnapshot: selectedDatastore: %s", selectedDatastore)

	if selectedDatastore == "" {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"failed to get datastore for volume %q. Error: %+v",
			cnsVolumeID, err)
	}

	// Calculate accessible topology for the provisioned volume.
	datastoreAccessibleTopologySegments, err := c.topologyMgr.GetTopologyInfoFromNodes(ctx,
		commoncotypes.WCPRetrieveTopologyInfoParams{
			DatastoreURL:           selectedDatastore,
			StorageTopologyType:    storageTopologyType,
			TopologyRequirement:    topologyRequirement,
			Vc:                     vc,
			TopoSegToDatastoresMap: topoSegToDatastoresMap})
	if err != nil {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"failed to find accessible topologies for volume %q. Error: %+v",
			cnsVolumeID, err)
	}

	// Convert []map[string]string to []*csi.Topology
	var datastoreAccessibleTopology []*csi.Topology
	for _, topoSegments := range datastoreAccessibleTopologySegments {
		volumeTopology := &csi.Topology{
			Segments: topoSegments,
		}
		datastoreAccessibleTopology = append(datastoreAccessibleTopology, volumeTopology)
	}
	log.Infof("getDatastoreAccessibleTopologyForSnapshot: returning topology %+v", datastoreAccessibleTopology)
	return datastoreAccessibleTopology, nil
}

// getAccessibleClustersForSnapshot returns a list of vSphere Cluster MoRefs where the snapshot is accessible.
//
// The function performs the following steps:
// 1. Retrieves the vCenter instance.
// 2. Parses the CSI snapshot ID to extract the source CNS volume ID.
// 3. Queries the CNS volume to determine the datastore URL where the snapshot (volume) resides.
// 4. Finds active clusters in the specified namespace and zones.
// 5. For each active cluster, queries accessible datastores.
// 6. Determines which clusters have access to the snapshot's datastore and returns those clusters.
//
// Callers must not use this for a snapshot whose source volume is on a host-exclusive datastore:
// that datastore is never in the all-hosts intersection GetCandidateDatastoresInCluster reports, so
// no cluster matches. See getHostExclusiveSnapshotSourceHost for how those restores are placed.
func (c *controller) getAccessibleClustersForSnapshot(
	ctx context.Context,
	contentSourceSnapshotID string,
	namespace string,
	zones []string) ([]string, error) {

	log := logger.GetLogger(ctx)
	var accessibleClusters []string

	// Step 1: Get vCenter instance
	vc, err := c.manager.VcenterManager.GetVirtualCenter(ctx, c.manager.VcenterConfig.Host)
	if err != nil {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"getAccessibleClustersForSnapshot: failed to get vCenter. Error: %+v", err)
	}

	// Step 2: Parse CSI Snapshot ID into CNS Volume ID
	cnsVolumeID, _, err := common.ParseCSISnapshotID(contentSourceSnapshotID)
	if err != nil {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"getAccessibleClustersForSnapshot: failed to parse snapshot ID %q. Error: %+v",
			contentSourceSnapshotID, err)
	}

	// Step 3: Query the CNS volume to get the datastore URL
	querySelection := cnstypes.CnsQuerySelection{
		Names: []string{string(cnstypes.QuerySelectionNameTypeDataStoreUrl)},
	}
	volumeInfo, err := common.QueryVolumeByID(ctx, c.manager.VolumeManager, cnsVolumeID, &querySelection)
	if err != nil {
		return nil, logger.LogNewErrorf(log,
			"getAccessibleClustersForSnapshot: failed to query volume %q. Error: %+v",
			cnsVolumeID, err)
	}

	datastoreURL := volumeInfo.DatastoreUrl
	if datastoreURL == "" {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"getAccessibleClustersForSnapshot: empty datastore URL for volume %q", cnsVolumeID)
	}
	log.Debugf("getAccessibleClustersForSnapshot: snapshot volume %q is on datastore %s", cnsVolumeID, datastoreURL)

	// Step 4: Get active clusters for the namespace in the requested zones
	activeClusterMoRefs, err := commonco.ContainerOrchestratorUtility.
		GetActiveClustersForNamespaceInRequestedZones(ctx, namespace, zones)
	if err != nil {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"getAccessibleClustersForSnapshot: failed to get active clusters in namespace %q for zones %v. Error: %+v",
			namespace, zones, err)
	}
	log.Debugf("getAccessibleClustersForSnapshot: found %d active clusters for namespace %q in zones %v",
		len(activeClusterMoRefs), namespace, zones)

	// Step 5: Check datastore accessibility across clusters

	// TODO: Improve this code using cache backed by property collector, instead of making
	// explicit call to vCenter to get candidate datastores from cluster
	for _, clusterMoRef := range activeClusterMoRefs {
		candidateDatastores, _, err := getCandidateDatastores(ctx, vc, clusterMoRef, false)
		if err != nil {
			return nil, logger.LogNewErrorCodef(log, codes.Internal,
				"getAccessibleClustersForSnapshot: failed to get candidate datastores for cluster %q. Error: %+v",
				clusterMoRef, err)
		}
		for _, ds := range candidateDatastores {
			if ds.Info.Url == datastoreURL {
				log.Debugf("getAccessibleClustersForSnapshot: snapshot datastore %s is accessible by cluster %s",
					datastoreURL, clusterMoRef)
				accessibleClusters = append(accessibleClusters, clusterMoRef)
				break // No need to check more datastores for this cluster
			}
		}
	}
	log.Infof("getAccessibleClustersForSnapshot: snapshot %q is accessible in clusters: %v",
		contentSourceSnapshotID, accessibleClusters)
	return accessibleClusters, nil
}

// getSnapshotSourceHostToPinPlacement returns the ESX host a host-local restore must be pinned to,
// or nil when no pinning is needed.
//
// It returns nil unless the request restores from a snapshot whose source volume sits on a
// host-exclusive datastore, and only consults vCenter when the supports_host_local_storage
// capability is enabled - without it no volume can live on such a datastore, so ordinary
// provisioning keeps its existing behaviour and makes no extra calls.
//
// Callers must not use this for a linked clone: those are placed on the source volume's datastore
// directly and CNS rejects `hosts` on a linked clone create spec.
func (c *controller) getSnapshotSourceHostToPinPlacement(ctx context.Context,
	req *csi.CreateVolumeRequest) (*types.ManagedObjectReference, error) {
	if req.GetVolumeContentSource() == nil || !isHostLocalStorageSupportEnabled {
		return nil, nil
	}
	log := logger.GetLogger(ctx)
	snapshotSource := req.GetVolumeContentSource().GetSnapshot()
	if snapshotSource == nil || snapshotSource.GetSnapshotId() == "" {
		return nil, logger.LogNewErrorCode(log, codes.InvalidArgument,
			"restore request must specify a snapshot as VolumeContentSource")
	}
	return c.getHostExclusiveSnapshotSourceHost(ctx, snapshotSource.GetSnapshotId())
}

// getHostExclusiveSnapshotSourceHost returns the ESX host that exclusively mounts the datastore of
// the snapshot's source volume, or nil when more than one host mounts it (an ordinary shared
// datastore, where placement needs no host constraint).
//
// A restore is a disk copy and vCenter can only run it on a host that mounts both the source and
// the destination datastore. When the source datastore is host-exclusive - the backing of a
// host-local storage policy - that host is the only one that can serve the restore, so callers must
// constrain placement to it. Otherwise vpxd fails the copy with "No common host found between
// source and target datastores".
func (c *controller) getHostExclusiveSnapshotSourceHost(ctx context.Context,
	contentSourceSnapshotID string) (*types.ManagedObjectReference, error) {
	log := logger.GetLogger(ctx)

	datastoreInfo, err := c.getDatastoreForLinkedCloneRequest(ctx, contentSourceSnapshotID)
	if err != nil {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"failed to find the datastore of the source volume of snapshot %q: %v",
			contentSourceSnapshotID, err)
	}
	return getHostExclusiveDatastoreHost(ctx, datastoreInfo, contentSourceSnapshotID)
}

// getHostExclusiveDatastoreHost returns the ESX host that exclusively mounts the datastore of the
// snapshot's source volume, or nil when more than one host mounts it.
func getHostExclusiveDatastoreHost(ctx context.Context, datastoreInfo *cnsvsphere.DatastoreInfo,
	contentSourceSnapshotID string) (*types.ManagedObjectReference, error) {
	log := logger.GetLogger(ctx)
	hostMounts, err := datastoreHostMounts(ctx, datastoreInfo)
	if err != nil {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"failed to retrieve host mounts for datastore %q of snapshot %q: %v",
			datastoreInfo.Info.Url, contentSourceSnapshotID, err)
	}
	if len(hostMounts) == 0 {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"datastore %q of snapshot %q has no host mounts", datastoreInfo.Info.Url,
			contentSourceSnapshotID)
	}
	if len(hostMounts) > 1 {
		log.Debugf("getHostExclusiveDatastoreHost: datastore %q of snapshot %q is mounted by %d "+
			"hosts, placement needs no host constraint", datastoreInfo.Info.Url, contentSourceSnapshotID,
			len(hostMounts))
		return nil, nil
	}
	sourceHost := hostMounts[0].Key
	log.Infof("getHostExclusiveDatastoreHost: datastore %q of snapshot %q is exclusive to host %q",
		datastoreInfo.Info.Url, contentSourceSnapshotID, sourceHost.Value)
	return &sourceHost, nil
}

// getDatastoreForLinkedCloneRequest returns the DatastoreInfo object corresponding to
// the datastore on which the snapshot's source volume resides.
//
// It performs the following:
// 1. Retrieves the vCenter instance.
// 2. Parses the CSI snapshot ID to extract the CNS volume ID.
// 3. Queries CNS to get the datastore URL where the volume is located.
// 4. Searches across datacenters for a matching DatastoreInfo based on that URL.
func (c *controller) getDatastoreForLinkedCloneRequest(
	ctx context.Context,
	contentSourceSnapshotID string) (*cnsvsphere.DatastoreInfo, error) {

	log := logger.GetLogger(ctx)

	// Step 1: Get vCenter instance
	vc, err := c.manager.VcenterManager.GetVirtualCenter(ctx, c.manager.VcenterConfig.Host)
	if err != nil {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"getDatastoreForLinkedCloneRequest: failed to get vCenter. Error: %+v", err)
	}

	// Step 2: Parse CSI Snapshot ID into CNS Volume ID
	cnsVolumeID, _, err := common.ParseCSISnapshotID(contentSourceSnapshotID)
	if err != nil {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"getDatastoreForLinkedCloneRequest: failed to parse snapshot ID %q. Error: %+v",
			contentSourceSnapshotID, err)
	}

	return c.getDatastoreForVolume(ctx, vc, cnsVolumeID, "")
}

// getDatastoreForVolume resolves the datastore backing a volume, querying CNS if the URL is unknown.
func (c *controller) getDatastoreForVolume(ctx context.Context, vc *cnsvsphere.VirtualCenter,
	volumeID, datastoreURL string) (*cnsvsphere.DatastoreInfo, error) {
	log := logger.GetLogger(ctx)
	if datastoreURL == "" {
		querySelection := cnstypes.CnsQuerySelection{
			Names: []string{string(cnstypes.QuerySelectionNameTypeDataStoreUrl)},
		}
		volume, err := common.QueryVolumeByID(ctx, c.manager.VolumeManager, volumeID, &querySelection)
		if err != nil {
			return nil, fmt.Errorf("failed to query volume %q: %w", volumeID, err)
		}
		datastoreURL = volume.DatastoreUrl
	}
	if datastoreURL == "" {
		return nil, fmt.Errorf("empty datastore URL for volume %q", volumeID)
	}

	log.Debugf("volume %q is located on datastore %q", volumeID, datastoreURL)

	datacenters, err := vc.GetDatacenters(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to retrieve datacenters: %w", err)
	}

	for _, dc := range datacenters {
		dsURLToInfoMap, err := dc.GetAllDatastores(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to get datastores for datacenter %q: %w",
				dc.InventoryPath, err)
		}
		if dsInfo, exists := dsURLToInfoMap[datastoreURL]; exists {
			log.Debugf("found matching datastore %q in datacenter %q",
				datastoreURL, dc.InventoryPath)
			return dsInfo, nil
		}
	}

	return nil, fmt.Errorf("datastore with URL %q not found in any datacenter", datastoreURL)
}

// getDatastoresForHostLocalLinkedClone resolves the datastore(s) to supply in the
// CnsVolumeCreateSpec for a host-local linked-clone request. CNS only accepts `datastores` (not
// `hosts`) when creating a linked clone. For a host-local volume, this is the datastore exclusive
// to the single ESX host that owns the source volume - not a datastore shared across hosts, despite
// the name of the `sharedDatastores` variable it feeds into at the call site, which is only reused
// here as plumbing to reach CreateBlockVolumeUtil's Datastores-based code path.
//
// Returns nil if the request is not a linked-clone-from-snapshot request.
func (c *controller) getDatastoresForHostLocalLinkedClone(ctx context.Context, req *csi.CreateVolumeRequest,
	linkedCloneSupportEnabled, isLinkedCloneRequest bool) ([]*cnsvsphere.DatastoreInfo, error) {
	if req.GetVolumeContentSource() == nil || !linkedCloneSupportEnabled || !isLinkedCloneRequest {
		return nil, nil
	}
	log := logger.GetLogger(ctx)
	snapshotSource := req.GetVolumeContentSource().GetSnapshot()
	if snapshotSource == nil || snapshotSource.GetSnapshotId() == "" {
		return nil, logger.LogNewErrorCode(log, codes.InvalidArgument,
			"linked clone request must specify a snapshot as VolumeContentSource")
	}
	snapshotID := snapshotSource.GetSnapshotId()
	datastoreInfo, err := c.getDatastoreForLinkedCloneRequest(ctx, snapshotID)
	if err != nil {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"failed to retrieve datastore for linked clone request (snapshot: %q): %v", snapshotID, err)
	}
	return []*cnsvsphere.DatastoreInfo{datastoreInfo}, nil
}

// createFileVolume creates a file volume based on the CreateVolumeRequest.
func (c *controller) createFileVolume(ctx context.Context, req *csi.CreateVolumeRequest,
	isWorkloadDomainIsolationEnabled bool) (
	*csi.CreateVolumeResponse, string, error) {
	log := logger.GetLogger(ctx)
	var (
		storagePolicyID           string
		storageTopologyType       string
		topologyRequirement       *csi.TopologyRequirement
		candidateDatastores       []*cnsvsphere.DatastoreInfo
		vSphereClusterMorefs      []string
		hostnameLabelPresent      bool
		zoneLabelPresent          bool
		err                       error
		volumeInfo                *cnsvolume.CnsVolumeInfo
		faultType                 string
		isLinkedCloneRequest      bool
		linkedCloneSupportEnabled bool
	)

	linkedCloneSupportEnabled = commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.LinkedCloneSupport)
	topologyRequirement = req.AccessibilityRequirements
	// Volume Size - Default is 10 GiB.
	volSizeBytes := int64(common.DefaultGbDiskSize * common.GbInBytes)
	if req.GetCapacityRange() != nil && req.GetCapacityRange().RequiredBytes != 0 {
		volSizeBytes = int64(req.GetCapacityRange().GetRequiredBytes())
	}
	volSizeMB := int64(common.RoundUpSize(volSizeBytes, common.MbInBytes))

	for paramName := range req.Parameters {
		param := strings.ToLower(paramName)
		if param == common.AttributeStoragePolicyID {
			storagePolicyID = req.Parameters[paramName]
		}
		if param == common.AttributeIsLinkedClone {
			isLinkedCloneRequest, err = strconv.ParseBool(req.Parameters[paramName])
			if err != nil {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to determine if it is a linked clone request. Error: %+v", err)
			}
			if isLinkedCloneRequest && !linkedCloneSupportEnabled {
				return nil, csifault.CSIUnimplementedFault, logger.LogNewErrorCodef(log, codes.Unimplemented,
					"linked clone volumes are not supported. Request: %+v", logger.RedactCSIRequest(req))
			}
		}
	}

	// VolumeAttributesClass is not yet supported for file volumes. Reject any request that
	// carries mutable_parameters (which the external-provisioner populates from the VAC).
	if isVMPVCStoragePolicyMutabilityEnabled && len(req.GetMutableParameters()) > 0 {
		return nil, csifault.CSIInvalidArgumentFault, logger.LogNewErrorCode(log,
			codes.Unimplemented, "VolumeAttributesClass is not supported for file volumes")
	}
	log.Infof("createFileVolume: using StoragePolicyID %q for volume %s", storagePolicyID, req.Name)

	var createVolumeSpec = common.CreateVolumeSpec{
		CapacityMB:      volSizeMB,
		Name:            req.Name,
		StoragePolicyID: storagePolicyID,
		ScParams:        &common.StorageClassParams{},
		VolumeType:      common.FileVolumeType,
	}

	filterSuspendedDatastores := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.CnsMgrSuspendCreateVolume)
	isTKGSHAEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.TKGsHA)
	topoSegToDatastoresMap := make(map[string][]*cnsvsphere.DatastoreInfo)

	vc, err := c.manager.VcenterManager.GetVirtualCenter(ctx, c.manager.VcenterConfig.Host)
	if err != nil {
		return nil, faultType, logger.LogNewErrorCodef(log, codes.Internal,
			"failed to get vCenter. Error: %+v", err)
	}

	// If FSS Workload_Domain_Isolation_Supported is enabled, find the shared datastores associated with
	// topology requirements provided in the request if any and pass those to CNS for further processing.
	if isWorkloadDomainIsolationEnabled {
		// Check if topology requirements are specified in the request and accordingly filter the vSAN datastores
		// to be sent to CNS for volume provisioning.
		hostnameLabelPresent, zoneLabelPresent = checkTopologyKeysFromAccessibilityReqs(req.GetAccessibilityRequirements())
		if zoneLabelPresent && hostnameLabelPresent {
			// zone and host labels are present in the topologyRequirement meaning
			// it's host local volume provisioning on a stretched/multi-zone supervisor cluster.
			// Fail the request since we do not support this configuration.

			return nil, csifault.CSIUnimplementedFault, logger.LogNewErrorCodef(log, codes.Unimplemented,
				"topology requirements with both zone and hostname labels are not supported for file volumes")
		} else if zoneLabelPresent {
			// zone labels present in the topologyRequirement meaning
			// it's non-host/zonal volume provisioning on a stretched/multi-zone supervisor cluster.
			// Continue volume provisioning with candidate vSAN datastores accessible to provided topology

			// topologyMgr can be nil if the AZ CR was not registered
			// at the time of controller init. Handling that case in CreateVolume calls.
			if c.topologyMgr == nil {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCode(log, codes.Internal,
					"topology manager not initialized because the AvailabilityZone CRs were not registered "+
						"when the CSI controller started")
			}
			if IsMultipleClustersPerVsphereZoneFSSEnabled {
				log.Infof("MultipleClustersPerVsphereZone capability is enabled. Skipping to find candidate " +
					"datastores for volume provisioning.")
				pvcNamespace := req.Parameters[common.AttributePvcNamespace]
				zones, err := GetZonesFromAccessibilityRequirements(ctx, req.AccessibilityRequirements)
				if err != nil {
					return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
						"failed to find zones for AccessibilityRequirements: %v, err: %v", req.AccessibilityRequirements, err)
				}

				vSphereClusterMorefs, err = commonco.ContainerOrchestratorUtility.
					GetActiveClustersForNamespaceInRequestedZones(ctx, pvcNamespace, zones)
				if err != nil {
					return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
						"failed to find active clusters for the namespace: %q, err :%v", pvcNamespace, err)
				}
				log.Infof("Active vSphere clusters: %v for the namespace: %q", vSphereClusterMorefs, pvcNamespace)
			} else {
				// Initiate TKGs HA workflow when the topology requirement contains zone labels only.
				log.Infof("Topology aware environment detected with requirement: %+v", topologyRequirement)
				sharedDatastores, err := c.topologyMgr.GetSharedDatastoresInTopology(ctx,
					commoncotypes.WCPTopologyFetchDSParams{
						TopologyRequirement:    topologyRequirement,
						Vc:                     vc,
						TopoSegToDatastoresMap: topoSegToDatastoresMap})
				if err != nil {
					return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
						"failed to find shared datastores for given topology requirement. Error: %v", err)
				}
				// Fetch all vSAN datastores in vCenter
				datacenters, err := vc.ListDatacenters(ctx)
				if err != nil {
					log.Errorf("failed to find datacenters from vCenter: %q, Error: %+v", vc.Config.Host, err)
					return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
						"failed to find datacenters from vCenter %s: %v", vc.Config.Host, err)
				}
				// Get all vSAN datastores from VC.
				vsanDsURLToInfoMap, err := vc.GetVsanDatastores(ctx, datacenters)
				if err != nil {
					log.Errorf("failed to get vSAN datastores for vCenter %q, error %+v", vc.Config.Host, err)
					return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
						"failed to get vSAN datastores from vCenter %s: %v", vc.Config.Host, err)
				}
				// Return empty map if no vSAN datastores are found.
				if len(vsanDsURLToInfoMap) == 0 {
					log.Infof("No vSAN datastores found for vCenter %q", vc.Config.Host)
					return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
						"no vSAN datastores found in vCenter %s to create the file volume",
						vc.Config.Host)
				}
				// Filter vSAN datastores from shared datastores for given topology requirements
				for _, sharedDSInfo := range sharedDatastores {
					for _, vSANDSInfo := range vsanDsURLToInfoMap {
						if sharedDSInfo.Info.Url == vSANDSInfo.Info.Url {
							log.Debugf("Adding datastore %q to filtered datastores", vSANDSInfo.Info.Url)
							candidateDatastores = append(candidateDatastores, vSANDSInfo)
						}
					}
				}
			}
		} else if hostnameLabelPresent {
			// host label present but zone labels not present in the topologyRequirement meaning
			// it's host local volume provisioning on a non-stretched/single-zone supervisor cluster.
			// Fail the request since we do not support this configuration.

			return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Unimplemented,
				"topology requirements with hostname labels are not supported for file volumes")
		} else {
			// no label present in the topologyRequirement meaning
			// it's non-host local volume provisioning on a non-stretched/single-zone supervisor cluster.
			// Fail the request since we expect topology requirements to be provided always when
			// FSS Workload_Domain_Isolation_Supported is enabled.

			return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.FailedPrecondition,
				"volume provisioning request has no zone or hostname key in the preferred topologies "+
					"of the topologyRequirement for the file volume")
		}
	} else {
		// Workload domain isolation feature is disabled, continue volume provisioning with original logic

		// Ignore TopologyRequirement for file volume provisioning.
		if req.GetAccessibilityRequirements() != nil {
			log.Info("Ignoring TopologyRequirement for file volume")
		}

		fsEnabledClusterToDsMap := c.authMgr.GetFsEnabledClusterToDsMap(ctx)
		// targetvSANFileShareClusters is set in CSI secret when file volume feature
		// is enabled on WCP. So we get datastores with privileges to create file
		// volumes for each specified vSAN cluster, and use those datastores to
		// create file volumes.
		for _, targetvSANcluster := range c.manager.VcenterConfig.TargetvSANFileShareClusters {
			if datastores, ok := fsEnabledClusterToDsMap[targetvSANcluster]; ok {
				for _, dsInfo := range datastores {
					log.Debugf("Adding datastore %q to filtered datastores", dsInfo.Info.Url)
					candidateDatastores = append(candidateDatastores, dsInfo)
				}
			}
		}
		if len(candidateDatastores) == 0 {
			// when len(sharedDatastores)==0, it means vsan file service is not enabled on any vsan cluster specfified
			// by VcenterConfig.TargetvSANFileShareClusters
			return nil, csifault.CSIVSanFileServiceDisabledFault, logger.LogNewErrorCode(log, codes.FailedPrecondition,
				"no datastores found to create file volume, vsan file service may be disabled")
		}
	}

	if isPodVMOnStretchSupervisorFSSEnabled {
		volumeInfo, faultType, err = common.CreateFileVolumeUtil(ctx, cnstypes.CnsClusterFlavorWorkload, vc,
			c.manager.VolumeManager, c.manager.CnsConfig, &createVolumeSpec, candidateDatastores, vSphereClusterMorefs,
			filterSuspendedDatastores, isTKGSHAEnabled, &cnsvolume.CreateVolumeExtraParams{
				VolSizeBytes:                            volSizeBytes,
				StorageClassName:                        req.Parameters[common.AttributeStorageClassName],
				Namespace:                               req.Parameters[common.AttributePvcNamespace],
				IsPodVMOnStretchSupervisorFSSEnabled:    isPodVMOnStretchSupervisorFSSEnabled,
				IsMultipleClustersPerVsphereZoneEnabled: IsMultipleClustersPerVsphereZoneFSSEnabled,
			})
	} else {
		volumeInfo, faultType, err = common.CreateFileVolumeUtil(ctx, cnstypes.CnsClusterFlavorWorkload, vc,
			c.manager.VolumeManager, c.manager.CnsConfig, &createVolumeSpec, candidateDatastores, []string{},
			filterSuspendedDatastores, isTKGSHAEnabled, nil)
	}
	if err != nil {
		return nil, faultType, logger.LogNewErrorCodef(log, codes.Internal,
			"failed to create file volume %q: %+v", req.Name, err)
	}

	if volumeInfo == nil {
		return nil, faultType, logger.LogNewErrorCodef(log, codes.Internal,
			"the volume creation returned no volume information for the file volume request %q", req.Name)
	}

	attributes := make(map[string]string)
	attributes[common.AttributeDiskType] = common.DiskTypeFileVolume

	// Return NFSv3 and NFSv4.1 export paths in volume context attributes.
	// CSI provisioner will add these export paths as PVC annotations.
	// Make a QueryVolume call to fetch file share export paths.
	querySelection := cnstypes.CnsQuerySelection{
		Names: []string{
			string(cnstypes.QuerySelectionNameTypeBackingObjectDetails),
		},
	}
	volume, err := common.QueryVolumeByID(ctx, c.manager.VolumeManager,
		volumeInfo.VolumeID.Id, &querySelection)
	if err != nil {
		log.Errorf("error while performing QueryVolume on volume %s, error: %+v",
			volumeInfo.VolumeID.Id, err)
	}
	vSANFileBackingDetails := volume.BackingObjectDetails.(*cnstypes.CnsVsanFileShareBackingDetails)
	for _, kv := range vSANFileBackingDetails.AccessPoints {
		if kv.Key == common.Nfsv3AccessPointKey {
			attributes[common.Nfsv3ExportPathAnnotationKey] = kv.Value
		} else if kv.Key == common.Nfsv4AccessPointKey {
			attributes[common.Nfsv4ExportPathAnnotationKey] = kv.Value
		}
	}
	log.Debugf("Access point details for volume: %s, namespace: %s are %+v", req.Name,
		req.Parameters[common.AttributePvcNamespace], attributes)

	resp := &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      volumeInfo.VolumeID.Id,
			CapacityBytes: int64(units.FileSize(volSizeMB * common.MbInBytes)),
			VolumeContext: attributes,
		},
	}

	// Calculate accessible topology for the provisioned volume in case of topology aware environment.
	if isWorkloadDomainIsolationEnabled {
		if zoneLabelPresent {
			if IsMultipleClustersPerVsphereZoneFSSEnabled && len(volumeInfo.Clusters) > 0 {
				// Calculate Volume Accessible Topology from Clusters returned in CreateVolume Response
				azClusterMap := c.topologyMgr.GetAZClustersMap(ctx)
				resp.Volume.AccessibleTopology = GetAccessibleTopologies(volumeInfo.Clusters, azClusterMap)
			} else {
				// Note: with Workload domain isolation feature enabled, volumeInfo will always
				// 			return URL of the datastore that volume is allocated on.
				selectedDatastore := volumeInfo.DatastoreURL
				// Calculate accessible topology for the provisioned volume.
				datastoreAccessibleTopology, err := c.topologyMgr.GetTopologyInfoFromNodes(ctx,
					commoncotypes.WCPRetrieveTopologyInfoParams{
						DatastoreURL:           selectedDatastore,
						StorageTopologyType:    storageTopologyType,
						TopologyRequirement:    topologyRequirement,
						Vc:                     vc,
						TopoSegToDatastoresMap: topoSegToDatastoresMap})
				if err != nil {
					// If the error is of InvalidTopologyProvisioningError type, it means we cannot
					// recover from this error with a retry, so cleanup the volume created above.
					if _, ok := err.(*common.InvalidTopologyProvisioningError); ok {
						log.Errorf("Encountered error after creating volume. Cleaning up...")
						// Delete the CnsVolumeOperationRequest created for CreateVolume call above.
						deleteOpReqError := operationStore.DeleteRequestDetails(ctx, req.Name)
						if deleteOpReqError != nil {
							log.Warnf("failed to cleanup CnsVolumeOperationRequest instance before erroring "+
								"out. Error received: %+v", deleteOpReqError)
						} else {
							// As the CnsVolumeOperationRequest for this CreateVolume call is deleted
							// successfully, we can go ahead and delete the volume created above.
							_, deleteVolumeError := common.DeleteVolumeUtil(ctx, c.manager.VolumeManager,
								volumeInfo.VolumeID.Id, true)
							if deleteVolumeError != nil {
								// This is a best effort deletion. We do not propagate the delete volume error to K8s.
								// NOTE: This might leave behind an orphan volume.
								log.Warnf("failed to delete volume: %q while cleaning up after CreateVolume failure. "+
									"Error: %+v", volumeInfo.VolumeID.Id, deleteVolumeError)
							}
						}
						return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
							"encountered an error while fetching accessible topologies for volume %q. Error: %+v",
							volumeInfo.VolumeID.Id, err)
					}
					// If error is not of InvalidTopologyProvisioningError type, do not delete volume created as idempotency
					// feature will ensure we retry with the same volume.
					return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
						"failed to find accessible topologies for volume %q. Error: %+v",
						volumeInfo.VolumeID.Id, err)
				}

				// Add topology segments to the CreateVolumeResponse.
				for _, topoSegments := range datastoreAccessibleTopology {
					volumeTopology := &csi.Topology{
						Segments: topoSegments,
					}
					resp.Volume.AccessibleTopology = append(resp.Volume.AccessibleTopology, volumeTopology)
				}
			}
		}
	}

	return resp, "", nil
}

// CreateVolume is creating CNS Volume using volume request specified
// in CreateVolumeRequest.
func (c *controller) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (
	*csi.CreateVolumeResponse, error) {

	start := time.Now()
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)

	volumeType := prometheus.PrometheusUnknownVolumeType
	createVolumeInternal := func() (
		*csi.CreateVolumeResponse, string, error) {
		log.Infof("CreateVolume: called with args %+v", logger.RedactCSIRequest(req))
		isWorkloadDomainIsolationEnabled := commonco.ContainerOrchestratorUtility.
			IsFSSEnabled(ctx, common.WorkloadDomainIsolation)
		// TODO: If the err is returned by invoking CNS API, then faultType should be
		// populated by the underlying layer.
		// If the request failed due to validate the request, "csi.fault.InvalidArgument" will be return.
		// If thr reqeust failed due to object not found, "csi.fault.NotFound" will be return.
		// For all other cases, the faultType will be set to "csi.fault.Internal" for now.
		// Later we may need to define different csi faults.

		var clusterMoIds = make([]string, 0)
		if isWorkloadDomainIsolationEnabled {
			for _, clusters := range c.topologyMgr.GetAZClustersMap(ctx) {
				clusterMoIds = append(clusterMoIds, clusters...)
			}
		} else {
			clusterMoIds = clusterComputeResourceMoIds
		}

		isBlockRequest := !isFileVolumeRequestInWcp(ctx, req.GetVolumeCapabilities())
		if isBlockRequest {
			volumeType = prometheus.PrometheusBlockVolumeType
		} else {
			volumeType = prometheus.PrometheusFileVolumeType
		}
		// Validate create request.
		err := validateWCPCreateVolumeRequest(ctx, req, isBlockRequest)
		if err != nil {
			msg := fmt.Sprintf("Validation for CreateVolume Request: %+v has failed. Error: %+v",
				logger.RedactCSIRequest(req), err)
			log.Error(msg)
			return nil, csifault.CSIInvalidArgumentFault, err
		}

		if !isBlockRequest {
			if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.FileVolume) {
				return nil, csifault.CSIUnimplementedFault, logger.LogNewErrorCode(log, codes.Unimplemented,
					"file volume feature is disabled on the cluster")
			}
			scName := req.Parameters[common.AttributeStorageClassName]
			pvcNamespace := req.Parameters[common.AttributePvcNamespace]
			useFVS, err := shouldProvisionVsanFileVolumeViaFVS(ctx, c.dynamicClient, pvcNamespace, scName)
			if err != nil {
				return nil, csifault.CSIInvalidArgumentFault, err
			}
			if useFVS {
				return c.createFileVolumeViaFVS(ctx, req)
			}
			if isVsanFileServicePolicyStorageClass(scName) {
				return nil, csifault.CSIInvalidArgumentFault, logger.LogNewErrorCodef(log, codes.InvalidArgument,
					"invalid file volume provisioning request: reserved StorageClass %q requires FileVolumeService",
					scName)
			}
			// Block file volume provisioning if FSS Workload_Domain_Isolation_Supported is enabled but
			// 'fileVolumeActivated' field is set to false in vSphere config secret.
			if isWorkloadDomainIsolationEnabled &&
				!c.manager.VcenterConfig.FileVolumeActivated {
				return nil, csifault.CSIUnimplementedFault, logger.LogNewErrorCode(log, codes.Unimplemented,
					"file services are disabled on supervisor cluster")
			}
			// Block file volume provisioning on stretched supervisor cluster unless
			// FSS Workload_Domain_Isolation_Supported is enabled, where we allow file volume provisioning
			// with multiple vSphere clusters.
			if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.TKGsHA) {
				if len(clusterMoIds) > 1 &&
					!isWorkloadDomainIsolationEnabled {
					return nil, csifault.CSIUnimplementedFault, logger.LogNewErrorCode(log, codes.Unimplemented,
						"file volume provisioning is not supported on a stretched supervisor cluster")
				}
			}
			return c.createFileVolume(ctx, req, isWorkloadDomainIsolationEnabled)
		}
		return c.createBlockVolume(ctx, req, isWorkloadDomainIsolationEnabled, clusterMoIds)
	}
	resp, faultType, err := createVolumeInternal()
	log.Debugf("createVolumeInternal: returns fault %q", faultType)

	if err != nil {
		if csifault.IsNonStorageFault(faultType) {
			faultType = csifault.AddCsiNonStoragePrefix(ctx, faultType)
		}
		log.Errorf("Operation failed, reporting failure status to Prometheus."+
			" Operation Type: %q, Volume Type: %q, Fault Type: %q",
			prometheus.PrometheusCreateVolumeOpType, volumeType, faultType)
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusCreateVolumeOpType,
			prometheus.PrometheusFailStatus, faultType).Observe(time.Since(start).Seconds())
	} else {
		log.Infof("Volume created successfully. Volume Handle: %q, PV Name: %q", resp.Volume.VolumeId, req.Name)
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusCreateVolumeOpType,
			prometheus.PrometheusPassStatus, faultType).Observe(time.Since(start).Seconds())
	}
	return resp, err
}

// DeleteVolume is deleting CNS Volume specified in DeleteVolumeRequest.
func (c *controller) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (
	*csi.DeleteVolumeResponse, error) {

	start := time.Now()
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	volumeType := prometheus.PrometheusUnknownVolumeType
	cnsVolumeType := common.UnknownVolumeType

	deleteVolumeInternal := func() (*csi.DeleteVolumeResponse, string, error) {
		log.Infof("DeleteVolume: called with args: %+v", logger.RedactCSIRequest(req))
		// TODO: If the err is returned by invoking CNS API, then faultType should be
		// populated by the underlying layer.
		// For all other cases, the faultType will be set to "csi.fault.Internal" for now.
		// Later we may need to define different csi faults.
		err := validateWCPDeleteVolumeRequest(ctx, req)
		if err != nil {
			msg := fmt.Sprintf("Validation for DeleteVolume Request: %+v has failed. Error: %+v",
				logger.RedactCSIRequest(req), err)
			log.Error(msg)
			return nil, csifault.CSIInvalidArgumentFault, err
		}
		if cnsVolumeType == common.UnknownVolumeType {
			cnsVolumeType = common.GetCnsVolumeType(ctx, req.VolumeId)
			volumeType = convertCnsVolumeType(ctx, cnsVolumeType)
		}
		// FVS-backed file volumes carry the "fv:<instance-namespace>:<filevolume-name>" id and are
		// reclaimed by deleting the FileVolume CR; the FVS controllers handle the underlying vDFS
		// volume cleanup via finalizer. Skip the legacy CNS DeleteVolume path for these handles.
		// shouldDeleteFileVolumeViaFVS gates this branch on the supports_vsan_fileservice
		// capability (VsanFileVolumeService FSS), mirroring shouldProvisionVsanFileVolumeViaFVS on
		// the CreateVolume path.
		if shouldDeleteFileVolumeViaFVS(req.VolumeId) {
			return c.deleteFileVolumeViaFVS(ctx, req.VolumeId)
		}
		// Check if the volume contains CNS snapshots only for block volumes.
		if cnsVolumeType == common.BlockVolumeType &&
			commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.BlockVolumeSnapshot) {
			snapshots, _, err := common.QueryVolumeSnapshotsByVolumeID(ctx, c.manager.VolumeManager, req.VolumeId,
				common.QuerySnapshotLimit)
			if err != nil {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to retrieve snapshots for volume: %s. Error: %+v", req.VolumeId, err)
			}
			if len(snapshots) == 0 {
				log.Infof("no CNS snapshots found for volume: %s, the volume can be safely deleted",
					req.VolumeId)
			} else {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.FailedPrecondition,
					"volume: %s with existing snapshots %v cannot be deleted, "+
						"please delete snapshots before deleting the volume", req.VolumeId, snapshots)
			}
		}
		faultType, err := common.DeleteVolumeUtil(ctx, c.manager.VolumeManager, req.VolumeId, true)
		if err != nil {
			log.Debugf("DeleteVolumeUtil returns fault %s:", faultType)
			return nil, faultType, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to delete volume: %q. Error: %+v", req.VolumeId, err)
		}
		return &csi.DeleteVolumeResponse{}, "", nil
	}
	resp, faultType, err := deleteVolumeInternal()
	log.Debugf("deleteVolumeInternal: returns fault %q for volume %q", faultType, req.VolumeId)

	if err != nil {
		if csifault.IsNonStorageFault(faultType) {
			faultType = csifault.AddCsiNonStoragePrefix(ctx, faultType)
		}
		log.Errorf("Operation failed, reporting failure status to Prometheus."+
			" Operation Type: %q, Volume Type: %q, Fault Type: %q",
			prometheus.PrometheusDeleteVolumeOpType, volumeType, faultType)
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusDeleteVolumeOpType,
			prometheus.PrometheusFailStatus, faultType).Observe(time.Since(start).Seconds())
	} else {
		log.Infof("Volume %q deleted successfully.", req.VolumeId)
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusDeleteVolumeOpType,
			prometheus.PrometheusPassStatus, faultType).Observe(time.Since(start).Seconds())
	}
	return resp, err
}

func convertCnsVolumeType(ctx context.Context, cnsVolumeType string) string {
	volumeType := prometheus.PrometheusUnknownVolumeType
	if cnsVolumeType == common.BlockVolumeType {
		volumeType = prometheus.PrometheusBlockVolumeType
	} else if cnsVolumeType == common.FileVolumeType {
		volumeType = prometheus.PrometheusFileVolumeType
	}
	return volumeType
}

// ControllerPublishVolume attaches a volume to the Node VM.
// Volume id and node name is retrieved from ControllerPublishVolumeRequest.
func (c *controller) ControllerPublishVolume(ctx context.Context, req *csi.ControllerPublishVolumeRequest) (
	*csi.ControllerPublishVolumeResponse, error) {
	start := time.Now()
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	volumeType := prometheus.PrometheusUnknownVolumeType

	controllerPublishVolumeInternal := func() (
		*csi.ControllerPublishVolumeResponse, string, error) {
		log.Infof("ControllerPublishVolume: called with args %+v", logger.RedactCSIRequest(req))
		// TODO: If the err is returned by invoking CNS API, then faultType should be
		// populated by the underlying layer.
		// If the request failed due to validate the request, "csi.fault.InvalidArgument" will be return.
		// If thr reqeust failed due to object not found, "csi.fault.NotFound" will be return.
		// For all other cases, the faultType will be set to "csi.fault.Internal" for now.
		// Later we may need to define different csi faults.
		err := validateWCPControllerPublishVolumeRequest(ctx, req)
		if err != nil {
			msg := fmt.Sprintf("Validation for PublishVolume Request: %+v has failed. Error: %v",
				logger.RedactCSIRequest(req), err)
			log.Errorf(msg)
			return nil, csifault.CSIInvalidArgumentFault, err
		}

		// Cannot be nil as it is already verified in validateWCPControllerPublishVolumeRequest.
		if isSharedRawBlockRequest(ctx, []*csi.VolumeCapability{req.GetVolumeCapability()}) {
			// Shared Disk feature is not supported for PodVMs.
			err := fmt.Errorf("shared disks are not supported for PodVMs. Invalid request %+v",
				logger.RedactCSIRequest(req))
			log.Errorf("failed to verify if volume is a shared disk. Err: %+v", err)
			return nil, csifault.CSIInvalidArgumentFault, err
		}

		volumeType = prometheus.PrometheusBlockVolumeType
		volumeAttachment, err := commonco.ContainerOrchestratorUtility.GetVolumeAttachment(ctx, req.VolumeId, req.NodeId)
		if err != nil {
			return nil, csifault.CSINotFoundFault, logger.LogNewErrorCodef(log, codes.NotFound,
				"failed to retrieve volumeAttachment for volumeID: %s on node: %s. Error: %+v",
				req.VolumeId, req.NodeId, err)
		}

		if volumeAttachment != nil && volumeAttachment.Status.Attached {
			// Name the VolumeAttachment rather than formatting the whole object. The external-attacher
			// saves this message in the VolumeAttachment's status.attachError, and the API server
			// rejects a message that embeds the object, which hides the reason from users.
			return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
				"volumeAttachment %q already has the attached status as true. "+
					"Assuming this attach request is a duplicate caused by a force sync from the CSI attacher; "+
					"the existing attachment is left unchanged",
				volumeAttachment.Name)
		}

		isBlockRequest := !isFileVolumeRequestInWcp(ctx, []*csi.VolumeCapability{req.GetVolumeCapability()})
		if isCSIBackupAPIEnabled && isBlockRequest {
			_, pvcNamespace, ok := commonco.ContainerOrchestratorUtility.GetPVCNameFromCSIVolumeID(req.VolumeId)
			// Best-effort: sync CBT state before attach. Any failure is deferred
			// to the periodic reconciler in the syncer.
			if ok && pvcNamespace != "" {
				common.SyncVolumeCBTState(ctx, c.cbtClient, pvcNamespace, c.manager.VolumeManager, req.VolumeId)
			} else {
				log.Warnf("failed to get PVC namespace from request parameters for volume %s", req.VolumeId)
			}
		}

		vmuuid, err := getPodVMUUID(ctx, req.VolumeId, req.NodeId)
		if err != nil {
			if e, ok := status.FromError(err); ok {
				switch e.Code() {
				case codes.NotFound:
					return nil, csifault.CSIVmUuidNotFoundFault, logger.LogNewErrorCodef(log, codes.Internal,
						"failed to find the pod vmuuid annotation "+
							"when processing attach for volumeID: %s on node: %s. Error: %+v",
						req.VolumeId, req.NodeId, err)
				}
			}
			return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to get the pod vmuuid annotation "+
					"when processing attach for volumeID: %s on node: %s. Error: %+v",
				req.VolumeId, req.NodeId, err)
		}

		vcdcMap, err := getDatacenterFromConfig(c.manager.CnsConfig)
		if err != nil {
			return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to get datacenter from config with error: %+v", err)
		}
		var vCenterHost, dcMorefValue string
		for key, value := range vcdcMap {
			vCenterHost = key
			dcMorefValue = value
		}
		vc, err := c.manager.VcenterManager.GetVirtualCenter(ctx, commontypes.NewFQDN(vCenterHost))
		if err != nil {
			return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
				"cannot get virtual center %s from virtualcentermanager while attaching disk with error %+v",
				vCenterHost, err)
		}

		// Connect to VC.
		err = vc.Connect(ctx)
		if err != nil {
			return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to connect to vCenter %s while attaching disk: %v", vCenterHost, err)
		}

		podVM, err := getVMByInstanceUUIDInDatacenter(ctx, vc, dcMorefValue, vmuuid)
		if err != nil {
			return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to get the PodVM Moref from the PodVM UUID: %s in datacenter: %s with err: %+v",
				vmuuid, dcMorefValue, err)
		}

		// Attach the volume to the node.
		// faultType is returned from manager.AttachVolume.
		diskUUID, faultType, err := common.AttachVolumeUtil(ctx, c.manager.VolumeManager, podVM,
			req.VolumeId, true)
		if err != nil {
			log.Infof("Volume attachment failed. Checking if it can be fake attached")
			var capabilities []*csi.VolumeCapability
			capabilities = append(capabilities, req.VolumeCapability)
			if !isFileVolumeRequestInWcp(ctx, capabilities) { // Block volume.
				allowed, err := commonco.ContainerOrchestratorUtility.IsFakeAttachAllowed(ctx,
					req.VolumeId, c.manager.VolumeManager)
				if err != nil {
					return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
						"failed to determine if volume: %s can be fake attached. Error: %+v", req.VolumeId, err)
				}

				if allowed {
					// Mark the volume as fake attached before returning response.
					err := commonco.ContainerOrchestratorUtility.MarkFakeAttached(ctx, req.VolumeId)
					if err != nil {
						return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
							"failed to mark volume: %s as fake attached. Error: %+v", req.VolumeId, err)
					}

					publishInfo := make(map[string]string)
					publishInfo[common.AttributeDiskType] = common.DiskTypeBlockVolume
					publishInfo[common.AttributeFakeAttached] = "true"

					resp := &csi.ControllerPublishVolumeResponse{
						PublishContext: publishInfo,
					}
					log.Infof("Volume %s has been fake attached", req.VolumeId)
					return resp, "", nil
				}
			}

			log.Infof("Volume %s is not eligible to be fake attached", req.VolumeId)
			log.Debugf("AttachVolumeUtil returns fault %s:", faultType)
			return nil, faultType, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to attach volume with volumeID: %s. Error: %+v", req.VolumeId, err)
		}

		publishInfo := make(map[string]string)
		publishInfo[common.AttributeDiskType] = common.DiskTypeBlockVolume
		publishInfo[common.AttributeFirstClassDiskUUID] = common.FormatDiskUUID(diskUUID)
		publishInfo[common.AttributeVmUUID] = vmuuid
		resp := &csi.ControllerPublishVolumeResponse{
			PublishContext: publishInfo,
		}

		return resp, "", nil
	}
	resp, faultType, err := controllerPublishVolumeInternal()
	log.Debugf("controllerPublishVolumeInternal: returns fault %q for volume %q", faultType, req.VolumeId)

	if err != nil {
		if csifault.IsNonStorageFault(faultType) {
			faultType = csifault.AddCsiNonStoragePrefix(ctx, faultType)
		}
		log.Errorf("Operation failed, reporting failure status to Prometheus."+
			" Operation Type: %q, Volume Type: %q, Fault Type: %q",
			prometheus.PrometheusAttachVolumeOpType, volumeType, faultType)
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusAttachVolumeOpType,
			prometheus.PrometheusFailStatus, faultType).Observe(time.Since(start).Seconds())
	} else {
		log.Infof("Volume %q attached successfully.", req.VolumeId)
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusAttachVolumeOpType,
			prometheus.PrometheusPassStatus, faultType).Observe(time.Since(start).Seconds())
	}
	return resp, err
}

// ControllerUnpublishVolume detaches a volume from the Node VM.
// Volume id and node name is retrieved from ControllerUnpublishVolumeRequest.
func (c *controller) ControllerUnpublishVolume(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) (
	*csi.ControllerUnpublishVolumeResponse, error) {
	start := time.Now()
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	volumeType := prometheus.PrometheusUnknownVolumeType
	controllerUnpublishVolumeInternal := func() (
		*csi.ControllerUnpublishVolumeResponse, string, error) {
		log.Infof("ControllerUnpublishVolume: called with args %+v", logger.RedactCSIRequest(req))
		// TODO: If the err is returned by invoking CNS API, then faultType should be
		// populated by the underlying layer.
		// If the request failed due to validate the request, "csi.fault.InvalidArgument" will be return.
		// If thr reqeust failed due to object not found, "csi.fault.NotFound" will be return.
		// For all other cases, the faultType will be set to "csi.fault.Internal" for now.
		// Later we may need to define different csi faults.
		err := validateWCPControllerUnpublishVolumeRequest(ctx, req)
		if err != nil {
			msg := fmt.Sprintf("Validation for UnpublishVolume Request: %+v has failed. Error: %v",
				logger.RedactCSIRequest(req), err)
			log.Error(msg)
			return nil, csifault.CSIInvalidArgumentFault, err
		}
		volumeType = prometheus.PrometheusBlockVolumeType

		csiDetachEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
			common.CSIDetachOnSupervisor)

		if csiDetachEnabled {
			var isVADeleted bool
			var vmuuid string
			volumeAttachment, err := commonco.ContainerOrchestratorUtility.GetVolumeAttachment(ctx, req.VolumeId, req.NodeId)
			if err != nil {
				if apierrors.IsNotFound(err) {
					log.Infof("VolumeAttachments object not found for volume %q & node %q. "+
						"Thus, assuming the volume is detached.", req.VolumeId, req.NodeId)
					isVADeleted = true
				} else {
					log.Errorf("failed to retrieve volumeAttachment from API server Err: %v", err)
					return nil, csifault.CSIInternalFault, err
				}
			}
			if !isVADeleted {
				log.Debugf("controllerUnpublishVolumeInternal: VA : %v", spew.Sdump(volumeAttachment))
				for k, v := range volumeAttachment.Status.AttachmentMetadata {
					if k == common.AttributeVmUUID {
						log.Debugf("controllerUnpublishVolumeInternal: vmuuid value: %q", v)
						vmuuid = v
						break
					}
				}
				vcdcMap, err := getDatacenterFromConfig(c.manager.CnsConfig)
				if err != nil {
					return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
						"failed to get datacenter from config with error: %+v", err)
				}
				var vCenterHost, dcMorefValue string
				for key, value := range vcdcMap {
					vCenterHost = key
					dcMorefValue = value
				}
				vc, err := c.manager.VcenterManager.GetVirtualCenter(ctx, commontypes.NewFQDN(vCenterHost))
				if err != nil {
					return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
						"cannot get virtual center %s from virtualcentermanager while detaching disk with error %+v",
						vCenterHost, err)
				}
				// Connect to VC.
				err = vc.Connect(ctx)
				if err != nil {
					return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
						"failed to connect to vCenter %s while detaching disk: %v", vCenterHost, err)
				}
				podVM, err := getVMByInstanceUUIDInDatacenter(ctx, vc, dcMorefValue, vmuuid)
				if err != nil {
					if err != cnsvsphere.ErrVMNotFound {
						return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
							"failed to get the PodVM Moref from the PodVM UUID: %s in datacenter: %s with err: %+v",
							vmuuid, dcMorefValue, err)
					}
					log.Infof("virtual machine not found for vmUUID %q. "+
						"Thus, assuming the volume is detached.", vmuuid)
				}

				if podVM != nil {
					faultType, err := common.DetachVolumeUtil(ctx, c.manager.VolumeManager, podVM, req.VolumeId)
					if err != nil {
						return nil, faultType, logger.LogNewErrorCodef(log, codes.Internal,
							"failed to detach disk: %+q from node: %q err %+v", req.VolumeId, req.NodeId, err)
					}
				}
			}

			// Check if the volume was fake attached and unmark it as not fake
			// attached.
			if err := commonco.ContainerOrchestratorUtility.ClearFakeAttached(ctx, req.VolumeId); err != nil {
				msg := fmt.Sprintf("Failed to unmark volume as not fake attached. Error: %v", err)
				log.Error(msg)
				return nil, csifault.CSIInternalFault, err
			}
			return &csi.ControllerUnpublishVolumeResponse{}, "", nil
		} else {
			var isVADeleted bool
			volumeAttachment, err := commonco.ContainerOrchestratorUtility.GetVolumeAttachment(ctx, req.VolumeId, req.NodeId)
			if err != nil {
				if apierrors.IsNotFound(err) {
					log.Infof("VolumeAttachments object not found for volume %q & node %q. "+
						"Thus, assuming the volume is detached.", req.VolumeId, req.NodeId)
					isVADeleted = true
				} else {
					log.Errorf("failed to retrieve volumeAttachment from API server Err: %v", err)
					return nil, csifault.CSIInternalFault, err
				}
			}
			if !isVADeleted {
				log.Debugf("controllerUnpublishVolumeInternal: VA : %v", spew.Sdump(volumeAttachment))
				for k, v := range volumeAttachment.Status.AttachmentMetadata {
					if k == common.AttributeVmUUID {
						log.Debugf("controllerUnpublishVolumeInternal: vmuuid value: %q", v)
						vcdcMap, err := getDatacenterFromConfig(c.manager.CnsConfig)
						if err != nil {
							return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
								"failed to get datacenter from config with error: %+v", err)
						}
						var vCenterHost, dcMorefValue string
						for key, value := range vcdcMap {
							vCenterHost = key
							dcMorefValue = value
						}
						vc, err := c.manager.VcenterManager.GetVirtualCenter(ctx, commontypes.NewFQDN(vCenterHost))
						if err != nil {
							return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
								"cannot get virtual center %s from virtualcentermanager while detaching disk with error %+v",
								vCenterHost, err)
						}
						// Connect to VC.
						err = vc.Connect(ctx)
						if err != nil {
							return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
								"failed to connect to vCenter %s while detaching disk: %v", vCenterHost, err)
						}
						isStillAttached := false
						timeout := 4 * time.Minute
						pollTime := time.Duration(5) * time.Second
						var podVM *cnsvsphere.VirtualMachine
						err = wait.PollUntilContextTimeout(ctx, pollTime, timeout, true,
							func(ctx context.Context) (bool, error) {
								podVM, err = getVMByInstanceUUIDInDatacenter(ctx, vc, dcMorefValue, v)
								if err != nil {
									if err == cnsvsphere.ErrVMNotFound {
										log.Infof("virtual machine not found for vmUUID %q. "+
											"Thus, assuming the volume is detached.", v)
										return true, err
									}
									if err == cnsvsphere.ErrInvalidVC {
										log.Errorf("failed to get the PodVM Moref from the PodVM UUID: %s in datacenter: "+
											"%s with err: %+v", v, dcMorefValue, err)
										return false, err
									}
									log.Errorf("failed to get the PodVM Moref from the PodVM UUID: %s in datacenter: "+
										"%s with err: %+v. Will Retry after 5 seconds", v, dcMorefValue, err)
									return false, nil
								}
								diskUUID, err := cnsvolume.IsDiskAttached(ctx, podVM, req.VolumeId, true)
								if err != nil {
									log.Infof("retrying the IsDiskAttached check again for volumeId %q. Err: %+v", req.VolumeId, err)
									return false, nil
								}
								if diskUUID != "" {
									log.Infof("diskUUID: %q is still attached to podVM %q with moId %q. Retrying in 5 seconds.",
										diskUUID, podVM.Reference().String(), podVM.Reference().Value)
									isStillAttached = true
									return false, nil
								}
								return true, nil
							})
						if err != nil {
							if err == cnsvsphere.ErrVMNotFound {
								// If VirtualMachine is not found, return success assuming volume is already detached
								break
							}
							if err == cnsvsphere.ErrInvalidVC {
								return nil, csifault.CSIInternalFault, fmt.Errorf(
									"failed to get the PodVM Moref from the PodVM UUID: %s in datacenter: "+
										"%s with err: %+v", v, dcMorefValue, err)
							}
							if isStillAttached {
								// Since the disk is still attached, we need to check if the volumeId in contention is attached
								// to the Pod on a different node. We can get the node name information for the volumeID
								// from GetNodesForVolumes method. If the nodeName is same, it signifies that the Pod is in the
								// process of getting deleted. If the nodeName is different, it signifies that the Pod got
								// rescheduled onto another node and hence we can break out of the isDiskAttached loop
								volumeId := []string{req.VolumeId}
								nodesForVolume := commonco.ContainerOrchestratorUtility.GetNodesForVolumes(ctx, volumeId)
								if len(nodesForVolume) == 0 {
									log.Errorf("error while fetching the node names for volumeId %q", req.VolumeId)
									return nil, csifault.CSIInternalFault, err
								}
								nodeNames := nodesForVolume[req.VolumeId]
								if len(nodeNames) == 1 && nodeNames[0] == req.NodeId {
									log.Errorf("volume %q is still attached to node %q and podVM %q", req.VolumeId,
										req.NodeId, podVM.Reference().String())
									podvmpowerstate, powerstateErr := podVM.PowerState(ctx)
									if powerstateErr != nil {
										log.Errorf("failed to check the power state of pod vm: %q, error: %v",
											podVM.Reference(), powerstateErr)
										return nil, csifault.CSIInternalFault, fmt.Errorf("volume %q is still attached to "+
											"node %q and podVM %q; the detach cannot proceed because the power state of the "+
											"Pod VM could not be checked: %v",
											req.VolumeId, req.NodeId, podVM.Reference().String(), powerstateErr)
									}
									log.Infof("power state of pod vm: %q is %q", podVM.Reference(), podvmpowerstate)
									if podvmpowerstate == types.VirtualMachinePowerStatePoweredOff {
										log.Debugf("attempting to detach volume %q from "+
											"powered off Pod VM %q", req.VolumeId, podVM.Reference().String())
										detachFault, detachErr := c.manager.VolumeManager.DetachVolume(ctx, podVM, req.VolumeId)
										if detachErr == nil {
											log.Infof("successfully detached volume %q from Pod VM %q", req.VolumeId, podVM.Reference().String())
											return &csi.ControllerUnpublishVolumeResponse{}, "", nil
										} else {
											log.Errorf("failed to detach volume %q from Pod VM %q", req.VolumeId, podVM.Reference().String())
											return nil, detachFault, detachErr
										}
									}
									return nil, csifault.CSIDiskNotDetachedFault, err
								}
								log.Infof("Found another VolumeAttachment for volumeId %q. Assuming that the pod using the "+
									"volume is scheduled on different node. Returning success for ControllerUnPublishVolume for "+
									"volumeId: %q and VA: %q", req.VolumeId, req.VolumeId, volumeAttachment.Name)
								break
							}
							return nil, csifault.CSIInternalFault, err
						}
					}
				}
			}
			// Check if the volume was fake attached and unmark it as not fake
			// attached.
			if err := commonco.ContainerOrchestratorUtility.ClearFakeAttached(ctx, req.VolumeId); err != nil {
				msg := fmt.Sprintf("Failed to unmark volume as not fake attached. Error: %v", err)
				log.Error(msg)
				return nil, csifault.CSIInternalFault, err
			}
			return &csi.ControllerUnpublishVolumeResponse{}, "", nil
		}
	}
	resp, faultType, err := controllerUnpublishVolumeInternal()
	log.Debugf("controllerUnpublishVolumeInternal: returns fault %q for volume %q", faultType, req.VolumeId)

	if err != nil {
		if csifault.IsNonStorageFault(faultType) {
			faultType = csifault.AddCsiNonStoragePrefix(ctx, faultType)
		}
		log.Errorf("Operation failed, reporting failure status to Prometheus."+
			" Operation Type: %q, Volume Type: %q, Fault Type: %q",
			prometheus.PrometheusDetachVolumeOpType, volumeType, faultType)
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusDetachVolumeOpType,
			prometheus.PrometheusFailStatus, faultType).Observe(time.Since(start).Seconds())
	} else {
		log.Infof("Volume %q detached successfully.", req.VolumeId)
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusDetachVolumeOpType,
			prometheus.PrometheusPassStatus, faultType).Observe(time.Since(start).Seconds())
	}
	return resp, err
}

// ValidateVolumeCapabilities returns the capabilities of the volume.
func (c *controller) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (
	*csi.ValidateVolumeCapabilitiesResponse, error) {
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	log.Infof("ControllerGetCapabilities: called with args %+v", logger.RedactCSIRequest(req))
	volCaps := req.GetVolumeCapabilities()
	var confirmed *csi.ValidateVolumeCapabilitiesResponse_Confirmed
	if err := isValidVolumeCapabilitiesInWcp(ctx, volCaps); err == nil {
		confirmed = &csi.ValidateVolumeCapabilitiesResponse_Confirmed{VolumeCapabilities: volCaps}
	}
	return &csi.ValidateVolumeCapabilitiesResponse{
		Confirmed: confirmed,
	}, nil
}

// ListVolumes returns the mapping of the volumes and corresponding published nodes.
func (c *controller) ListVolumes(ctx context.Context, req *csi.ListVolumesRequest) (
	*csi.ListVolumesResponse, error) {
	start := time.Now()
	volumeType := prometheus.PrometheusBlockVolumeType
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	var err error
	// ListVolumes FSS is disabled so, return nil and an unimplemented error
	if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.ListVolumes) {
		return nil, status.Error(codes.Unimplemented,
			"ListVolumes is not supported because the "+common.ListVolumes+" capability is disabled")
	}
	controllerListVolumeInternal := func() (*csi.ListVolumesResponse, string, error) {
		// Get volume ID to VMMap and vmMoidToHostMoid map
		isWorkloadDomainIsolationEnabled := commonco.ContainerOrchestratorUtility.
			IsFSSEnabled(ctx, common.WorkloadDomainIsolation)

		var clusterMoIds = make([]string, 0)
		if isWorkloadDomainIsolationEnabled {
			for _, clusters := range c.topologyMgr.GetAZClustersMap(ctx) {
				clusterMoIds = append(clusterMoIds, clusters...)
			}
		} else {
			clusterMoIds = clusterComputeResourceMoIds
		}

		log.Debugf("ListVolumes called with args %+v, expectedStartingIndex %v", logger.RedactCSIRequest(req),
			expectedStartingIndex)
		k8sVolumeIDs := commonco.ContainerOrchestratorUtility.GetAllVolumes()

		startingIdx := 0
		if req.StartingToken != "" {
			startingIdx, err = strconv.Atoi(req.StartingToken)
			if err != nil {
				log.Errorf("Unable to convert startingToken from string to int err=%v", err)
				return nil, csifault.CSIInvalidArgumentFault, status.Errorf(codes.InvalidArgument,
					"startingToken %q is not a valid integer: %v. Ensure the ListVolumes request uses the "+
						"unmodified starting_token value returned by a previous ListVolumes response.",
					req.StartingToken, err)
			}
		}

		// If the startingIdx is zero or not equal to the expectedStartingIndex, then
		// it means the listVolume request is a new one and not part of a previous
		// request, so fetch the volumes from CNS again
		if startingIdx == 0 || startingIdx != expectedStartingIndex {
			querySelection := cnstypes.CnsQuerySelection{
				Names: []string{
					string(cnstypes.QuerySelectionNameTypeVolumeType),
				},
			}
			cnsQueryVolumes, err := utils.QueryAllVolumesForCluster(ctx, c.manager.VolumeManager,
				c.manager.CnsConfig.Global.SupervisorID, querySelection)
			if err != nil {
				log.Errorf("Error while querying volumes from CNS %v", err)
				return nil, csifault.CSIInternalFault, status.Errorf(codes.Internal,
					"Error while querying volumes from CNS: %v. Check vCenter connectivity and "+
						"credentials in the CSI config secret, and verify the CNS service is reachable.", err)
			}

			cnsVolumeIDs = nil
			for _, cnsVolume := range cnsQueryVolumes.Volumes {
				cnsVolumeIDs = append(cnsVolumeIDs, cnsVolume.VolumeId.Id)
			}

			vmMoidToHostMoid, volumeIDToVMMap, err = c.GetVolumeToHostMapping(ctx, clusterMoIds)
			if err != nil {
				log.Errorf("failed to get VM MoID to Host MoID map, err:%v", err)
				return nil, csifault.CSIInternalFault, status.Errorf(codes.Internal,
					"failed to get VM MoID to Host MoID map: %v. Verify vCenter connectivity and that "+
						"the ClusterComputeResource MoIDs in the config are correct.", err)
			}
		}

		// If the difference between the volumes reported by Kubernetes and CNS
		// is greater than the listVolumeThreshold, it might mean that the CNS
		// cache is stale. So, fail the request and return an error
		listVolumeThreshold := c.manager.VcenterConfig.ListVolumeThreshold
		if len(k8sVolumeIDs)-len(cnsVolumeIDs) > listVolumeThreshold {
			log.Errorf("Kubernetes and CNS volumes completely out of sync and exceeds the threshold: %d-%d=%d",
				len(k8sVolumeIDs), len(cnsVolumeIDs), listVolumeThreshold)
			return nil, csifault.CSIInternalFault, status.Errorf(codes.FailedPrecondition,
				"Kubernetes and CNS volumes are out of sync: Kubernetes reports %d volumes and CNS reports %d, "+
					"which exceeds the ListVolume threshold of %d",
				len(k8sVolumeIDs), len(cnsVolumeIDs), listVolumeThreshold)
		}

		queryLimit := c.manager.VcenterConfig.QueryLimit
		if req.MaxEntries != 0 {
			queryLimit = int(req.MaxEntries)
		}

		if queryLimit > len(cnsVolumeIDs) {
			queryLimit = len(cnsVolumeIDs)
		}

		endingIdx := queryLimit + startingIdx
		if endingIdx > len(cnsVolumeIDs) {
			endingIdx = len(cnsVolumeIDs)
		}
		log.Debugf("ListVolumes: cnsVolumeIDs %+v, startingIdx %v, queryLimit %v", cnsVolumeIDs, startingIdx, queryLimit)
		volumeIDs := make([]string, 0)
		for i := startingIdx; i < endingIdx; i++ {
			volumeIDs = append(volumeIDs, cnsVolumeIDs[i])
		}

		response, err := getVolumeIDToVMMap(ctx, volumeIDs, vmMoidToHostMoid, volumeIDToVMMap)
		if err != nil {
			log.Errorf("Error while generating ListVolume response, err:%v", err)
			return nil, csifault.CSIInternalFault, status.Errorf(codes.Internal,
				"Error while generating ListVolume response: %v. Retry after vCenter connectivity is "+
					"restored; if the error persists, check CNS query logs for the affected volume IDs.", err)
		}

		// Correctly set response nextToken value for the paginated response
		if len(cnsVolumeIDs) > endingIdx {
			expectedStartingIndex = endingIdx
			response.NextToken = strconv.Itoa(endingIdx)
		} else {
			// All entries have been returned, so reset expectedStartingIndex and the nextToken
			expectedStartingIndex = 0
			response.NextToken = ""
		}
		log.Debugf("ListVolumes: Response entries %+v", response)
		return response, "", nil
	}
	resp, faultType, err := controllerListVolumeInternal()
	if err != nil {
		if csifault.IsNonStorageFault(faultType) {
			faultType = csifault.AddCsiNonStoragePrefix(ctx, faultType)
		}
		log.Errorf("Operation failed, reporting failure status to Prometheus."+
			" Operation Type: %q, Volume Type: %q, Fault Type: %q",
			prometheus.PrometheusListVolumeOpType, volumeType, faultType)
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusListVolumeOpType,
			prometheus.PrometheusFailStatus, faultType).Observe(time.Since(start).Seconds())
	} else {
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusListVolumeOpType,
			prometheus.PrometheusPassStatus, faultType).Observe(time.Since(start).Seconds())
	}
	return resp, err
}

func (c *controller) GetCapacity(ctx context.Context, req *csi.GetCapacityRequest) (
	*csi.GetCapacityResponse, error) {
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	log.Infof("GetCapacity: called with args %+v", logger.RedactCSIRequest(req))
	return nil, status.Error(codes.Unimplemented,
		"GetCapacity is not supported by the vSphere CSI driver on Supervisor")
}

func (c *controller) ControllerGetCapabilities(ctx context.Context, req *csi.ControllerGetCapabilitiesRequest) (
	*csi.ControllerGetCapabilitiesResponse, error) {

	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	log.Infof("ControllerGetCapabilities: called with args %+v", logger.RedactCSIRequest(req))
	var caps []*csi.ControllerServiceCapability
	if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.ListVolumes) {
		controllerCaps = append(controllerCaps, csi.ControllerServiceCapability_RPC_LIST_VOLUMES,
			csi.ControllerServiceCapability_RPC_LIST_VOLUMES_PUBLISHED_NODES)
	}
	// MODIFY_VOLUME is only advertised when the supports_VM_PVC_storage_policy_mutability
	// supervisor capability is enabled. This way csi-resizer will not call
	// ControllerModifyVolume against drivers that do not yet support it.
	if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.VMPVCStoragePolicyMutability) {
		controllerCaps = append(controllerCaps, csi.ControllerServiceCapability_RPC_MODIFY_VOLUME)
	}

	for _, cap := range controllerCaps {
		c := &csi.ControllerServiceCapability{
			Type: &csi.ControllerServiceCapability_Rpc{
				Rpc: &csi.ControllerServiceCapability_RPC{
					Type: cap,
				},
			},
		}
		caps = append(caps, c)
	}
	return &csi.ControllerGetCapabilitiesResponse{Capabilities: caps}, nil
}

func (c *controller) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (
	*csi.CreateSnapshotResponse, error) {

	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	log.Infof("WCP CreateSnapshot: called with args %+v", logger.RedactCSIRequest(req))
	isBlockVolumeSnapshotWCPEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.BlockVolumeSnapshot)
	if !isBlockVolumeSnapshotWCPEnabled {
		return nil, logger.LogNewErrorCode(log, codes.Unimplemented,
			"CreateSnapshot is not supported because the "+common.BlockVolumeSnapshot+" capability is not enabled")
	}
	volumeType := prometheus.PrometheusUnknownVolumeType
	createSnapshotInternal := func() (*csi.CreateSnapshotResponse, error) {
		// Validate CreateSnapshotRequest
		if err := validateWCPCreateSnapshotRequest(ctx, req); err != nil {
			return nil, logger.LogNewErrorCodef(log, codes.Internal,
				"validation for CreateSnapshot Request: %+v has failed. Error: %v",
				logger.RedactCSIRequest(req), err)
		}
		volumeID := req.GetSourceVolumeId()
		volumeType = prometheus.PrometheusBlockVolumeType
		// Query capacity in MB for block volume snapshot
		volumeIds := []cnstypes.CnsVolumeId{{Id: volumeID}}
		cnsVolumeDetailsMap, err := utils.QueryVolumeDetailsUtil(ctx, c.manager.VolumeManager, volumeIds)
		if err != nil {
			return nil, err
		}
		if _, ok := cnsVolumeDetailsMap[volumeID]; !ok {
			return nil, logger.LogNewErrorCodef(log, codes.Internal,
				"cns query volume did not return the volume: %s", volumeID)
		}
		snapshotSizeInMB := cnsVolumeDetailsMap[volumeID].SizeInMB

		if cnsVolumeDetailsMap[volumeID].VolumeType != common.BlockVolumeType {
			return nil, logger.LogNewErrorCodef(log, codes.FailedPrecondition,
				"queried volume doesn't have the expected volume type. Expected VolumeType: %v. "+
					"Queried VolumeType: %v", volumeType, cnsVolumeDetailsMap[volumeID].VolumeType)
		}

		// Extract namespace from request parameters
		volumeSnapshotNamespace := req.Parameters[common.VolumeSnapshotNamespaceKey]
		if volumeSnapshotNamespace == "" {
			return nil, logger.LogNewErrorCodef(log, codes.Internal,
				"volumesnapshot namespace is not set in the request parameters")
		}

		// Get snapshot limit from namespace ConfigMap
		snapshotLimit, err := getSnapshotLimitForNamespace(ctx, c.k8sClient, volumeSnapshotNamespace)
		if err != nil {
			return nil, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to get snapshot limit for namespace %q: %v", volumeSnapshotNamespace, err)
		}
		log.Infof("Snapshot limit for namespace %q is set to %d", volumeSnapshotNamespace, snapshotLimit)

		// Acquire lock for this volume to serialize snapshot operations
		c.acquireSnapshotLock(ctx, volumeID)
		defer c.releaseSnapshotLock(ctx, volumeID)

		// Query existing snapshots for this volume
		snapshotList, _, err := common.QueryVolumeSnapshotsByVolumeID(ctx, c.manager.VolumeManager, volumeID,
			common.QuerySnapshotLimit)
		if err != nil {
			return nil, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to query snapshots for volume %q: %v", volumeID, err)
		}

		// Check if the limit is exceeded
		currentSnapshotCount := len(snapshotList)
		if currentSnapshotCount >= snapshotLimit {
			return nil, logger.LogNewErrorCodef(log, codes.FailedPrecondition,
				"the number of snapshots (%d) on the source volume %s has reached or exceeded "+
					"the configured maximum (%d) for namespace %s",
				currentSnapshotCount, volumeID, snapshotLimit, volumeSnapshotNamespace)
		}
		log.Infof("Current snapshot count for volume %q is %d, within limit of %d",
			volumeID, currentSnapshotCount, snapshotLimit)

		// the returned snapshotID below is a combination of CNS VolumeID and CNS SnapshotID concatenated by the "+"
		// sign. That is, a string of "<UUID>+<UUID>". Because, all other CNS snapshot APIs still require both
		// VolumeID and SnapshotID as the input, while corresponding snapshot APIs in upstream CSI require SnapshotID.
		// So, we need to bridge the gap in vSphere CSI driver and return a combined SnapshotID to CSI Snapshotter.
		var snapshotID string
		var cnsSnapshotInfo *cnsvolume.CnsSnapshotInfo
		var cnsVolumeInfo *cnsvolumeinfov1alpha1.CNSVolumeInfo
		isStorageQuotaM2FSSEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
			common.StorageQuotaM2)
		isFCDTransactionSupportEnabled := commonco.ContainerOrchestratorUtility.
			IsFSSEnabled(ctx, common.FCDTransactionSupport)
		if isStorageQuotaM2FSSEnabled {
			cnsVolumeInfo, err = volumeInfoService.GetVolumeInfoForVolumeID(ctx, volumeID)
			if err != nil {
				return nil, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to retrieve cnsVolumeInfo for volume: %s Error: %+v", volumeID, err)
			}
			// Reserve the snapshot against the VAC-keyed StoragePolicyUsage once the volume has one.
			vacName := ""
			if isVMPVCStoragePolicyMutabilityEnabled {
				vacName = cnsVolumeInfo.Spec.VolumeAttributeClassName
			}
			snapshotID, cnsSnapshotInfo, err = common.CreateSnapshotUtil(ctx, c.manager.VolumeManager,
				volumeID, req.Name, &cnsvolume.CreateSnapshotExtraParams{
					StorageClassName:               cnsVolumeInfo.Spec.StorageClassName,
					VolumeAttributesClassName:      vacName,
					StoragePolicyID:                cnsVolumeInfo.Spec.StoragePolicyID,
					Namespace:                      cnsVolumeInfo.Spec.Namespace,
					Capacity:                       cnsVolumeInfo.Spec.Capacity,
					IsStorageQuotaM2FSSEnabled:     isStorageQuotaM2FSSEnabled,
					IsCSITransactionSupportEnabled: isFCDTransactionSupportEnabled,
				})
			if err != nil {
				return nil, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to create snapshot on volume %q with error: %v", volumeID, err)
			}
			// cnsVolumeInfo was read before the snapshot was created, so its resourceVersion guards the write.
			err = c.updateCNSVolumeInfoSnapshotDetails(ctx, volumeID, cnsVolumeInfo, cnsSnapshotInfo)
			if err != nil {
				return nil, err
			}
			log.Infof("successfully updated aggregated snapshot capacity for volume %q and snapshot %q",
				volumeID, snapshotID)
		} else {
			snapshotID, cnsSnapshotInfo, err = common.CreateSnapshotUtil(ctx, c.manager.VolumeManager,
				volumeID, req.Name, nil)
			if err != nil {
				return nil, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to create snapshot on volume %q with error: %v", volumeID, err)
			}
		}
		snapshotCreateTimeInProto := timestamppb.New(cnsSnapshotInfo.SnapshotLatestOperationCompleteTime)
		createSnapshotResponse := &csi.CreateSnapshotResponse{
			Snapshot: &csi.Snapshot{
				SizeBytes:      snapshotSizeInMB * common.MbInBytes,
				SnapshotId:     snapshotID,
				SourceVolumeId: volumeID,
				CreationTime:   snapshotCreateTimeInProto,
				ReadyToUse:     true,
			},
		}

		log.Infof("CreateSnapshot succeeded for snapshot %s "+
			"on volume %s size %d Time proto %+v Timestamp %+v Response: %+v",
			snapshotID, volumeID, snapshotSizeInMB*common.MbInBytes, snapshotCreateTimeInProto,
			cnsSnapshotInfo.SnapshotLatestOperationCompleteTime, createSnapshotResponse)

		volumeSnapshotName := req.Parameters[common.VolumeSnapshotNameKey]
		annotations := map[string]string{common.VolumeSnapshotInfoKey: snapshotID}
		if cnsSnapshotInfo.ChangedBlockTrackingId != "" {
			annotations[common.VolumeSnapshotChangeIDKey] = cnsSnapshotInfo.ChangedBlockTrackingId
		}
		log.Infof("Attempting to annotate volumesnapshot %s/%s with annotations %v",
			volumeSnapshotNamespace, volumeSnapshotName, annotations)
		annotated, err := commonco.ContainerOrchestratorUtility.AnnotateVolumeSnapshot(ctx, volumeSnapshotName,
			volumeSnapshotNamespace, annotations)
		if err != nil || !annotated {
			log.Warnf("The snapshot: %s was created successfully, but failed to annotate volumesnapshot %s/%s"+
				"with annotation %s:%s. Error: %v", snapshotID, volumeSnapshotNamespace,
				volumeSnapshotName, common.VolumeSnapshotInfoKey, snapshotID, err)
		}
		return createSnapshotResponse, nil
	}

	start := time.Now()
	resp, err := createSnapshotInternal()
	if err != nil {
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusCreateSnapshotOpType,
			prometheus.PrometheusFailStatus, "NotComputed").Observe(time.Since(start).Seconds())
	} else {
		log.Infof("Snapshot for volume %q created successfully.", req.GetSourceVolumeId())
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusCreateSnapshotOpType,
			prometheus.PrometheusPassStatus, "").Observe(time.Since(start).Seconds())
	}
	return resp, err
}

func (c *controller) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (
	*csi.DeleteSnapshotResponse, error) {

	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	log.Infof("DeleteSnapshot: called with args %+v", logger.RedactCSIRequest(req))
	volumeType := prometheus.PrometheusBlockVolumeType
	start := time.Now()
	isBlockVolumeSnapshotWCPEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.BlockVolumeSnapshot)
	if !isBlockVolumeSnapshotWCPEnabled {
		return nil, logger.LogNewErrorCode(log, codes.Unimplemented,
			"DeleteSnapshot is not supported because the "+common.BlockVolumeSnapshot+" capability is not enabled")
	}
	deleteSnapshotInternal := func() (*csi.DeleteSnapshotResponse, error) {
		csiSnapshotID := req.GetSnapshotId()
		isStorageQuotaM2FSSEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
			common.StorageQuotaM2)
		if isStorageQuotaM2FSSEnabled {
			volumeID, _, err := common.ParseCSISnapshotID(csiSnapshotID)
			if err != nil {
				return nil, err
			}
			cnsVolumeInfo, err := volumeInfoService.GetVolumeInfoForVolumeID(ctx, volumeID)
			if err != nil {
				return nil, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to retrieve cnsVolumeInfo for volume: %s Error: %+v", volumeID, err)
			}
			vacName := ""
			if isVMPVCStoragePolicyMutabilityEnabled {
				vacName = cnsVolumeInfo.Spec.VolumeAttributeClassName
			}
			cnsSnapshotInfo, err := common.DeleteSnapshotUtil(ctx, c.manager.VolumeManager, csiSnapshotID,
				&cnsvolume.DeletesnapshotExtraParams{
					StorageClassName:           cnsVolumeInfo.Spec.StorageClassName,
					VolumeAttributesClassName:  vacName,
					StoragePolicyID:            cnsVolumeInfo.Spec.StoragePolicyID,
					Capacity:                   resource.NewQuantity(0, resource.BinarySI),
					Namespace:                  cnsVolumeInfo.Spec.Namespace,
					IsStorageQuotaM2FSSEnabled: isStorageQuotaM2FSSEnabled,
				})
			if err != nil {
				return nil, logger.LogNewErrorCodef(log, codes.Internal,
					"Failed to delete WCP snapshot %q. Error: %+v",
					csiSnapshotID, err)
			}
			// cnsVolumeInfo was read before the snapshot was deleted, so its resourceVersion guards the write.
			err = c.updateCNSVolumeInfoSnapshotDetails(ctx, volumeID, cnsVolumeInfo, cnsSnapshotInfo)
			if err != nil {
				return nil, err
			}
		} else {
			_, err := common.DeleteSnapshotUtil(ctx, c.manager.VolumeManager, csiSnapshotID, nil)
			if err != nil {
				return nil, logger.LogNewErrorCodef(log, codes.Internal,
					"Failed to delete WCP snapshot %q. Error: %+v",
					csiSnapshotID, err)
			}
		}

		log.Infof("DeleteSnapshot: successfully deleted snapshot %q", csiSnapshotID)
		return &csi.DeleteSnapshotResponse{}, nil
	}
	resp, err := deleteSnapshotInternal()
	if err != nil {
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusDeleteSnapshotOpType,
			prometheus.PrometheusFailStatus, "NotComputed").Observe(time.Since(start).Seconds())
	} else {
		log.Infof("Snapshot %q deleted successfully.", req.SnapshotId)
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusDeleteSnapshotOpType,
			prometheus.PrometheusPassStatus, "").Observe(time.Since(start).Seconds())
	}

	return resp, err
}

func (c *controller) ListSnapshots(ctx context.Context, req *csi.ListSnapshotsRequest) (
	*csi.ListSnapshotsResponse, error) {
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	volumeType := prometheus.PrometheusBlockVolumeType
	log.Infof("ListSnapshots: called with args %+v", logger.RedactCSIRequest(req))
	isBlockVolumeSnapshotWCPEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.BlockVolumeSnapshot)
	if !isBlockVolumeSnapshotWCPEnabled {
		return nil, logger.LogNewErrorCode(log, codes.Unimplemented,
			"ListSnapshots is not supported because the "+common.BlockVolumeSnapshot+" capability is not enabled")
	}
	listSnapshotsInternal := func() (*csi.ListSnapshotsResponse, error) {
		err := validateWCPListSnapshotRequest(ctx, req)
		if err != nil {
			return nil, err
		}
		maxEntries := common.QuerySnapshotLimit
		if req.MaxEntries != 0 {
			maxEntries = int64(req.MaxEntries)
		}
		snapshots, nextToken, err := common.ListSnapshotsUtil(ctx, c.manager.VolumeManager, req.SourceVolumeId,
			req.SnapshotId, req.StartingToken, maxEntries)
		if err != nil {
			return nil, logger.LogNewErrorCodef(log, codes.Internal, "failed to retrieve the snapshots, err: %+v", err)
		}
		var entries []*csi.ListSnapshotsResponse_Entry
		for _, snapshot := range snapshots {
			entry := &csi.ListSnapshotsResponse_Entry{
				Snapshot: snapshot,
			}
			entries = append(entries, entry)
		}
		resp := &csi.ListSnapshotsResponse{
			Entries:   entries,
			NextToken: nextToken,
		}
		log.Infof("ListSnapshot served %d results, token for next set: %s", len(entries), nextToken)
		return resp, nil
	}
	start := time.Now()
	resp, err := listSnapshotsInternal()
	if err != nil {
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusListSnapshotsOpType,
			prometheus.PrometheusFailStatus, "NotComputed").Observe(time.Since(start).Seconds())
	} else {
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusListSnapshotsOpType,
			prometheus.PrometheusPassStatus, "").Observe(time.Since(start).Seconds())
	}
	return resp, err
}

// ControllerExpandVolume expands a volume.
func (c *controller) ControllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (
	*csi.ControllerExpandVolumeResponse, error) {
	start := time.Now()
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	volumeType := prometheus.PrometheusUnknownVolumeType
	cnsVolumeType := common.UnknownVolumeType
	controllerExpandVolumeInternal := func() (
		*csi.ControllerExpandVolumeResponse, string, error) {
		var err error
		log.Infof("ControllerExpandVolume: called with args %+v", logger.RedactCSIRequest(req))
		// TODO: If the err is returned by invoking CNS API, then faultType should be
		// populated by the underlying layer.
		// If the request failed due to validate the request, "csi.fault.InvalidArgument" will be return.
		// If thr reqeust failed due to object not found, "csi.fault.NotFound" will be return.
		// For all other cases, the faultType will be set to "csi.fault.Internal" for now.
		// Later we may need to define different csi faults.
		// Check if the volume contains CNS snapshots only for block volumes.
		if cnsVolumeType == common.UnknownVolumeType {
			cnsVolumeType = common.GetCnsVolumeType(ctx, req.VolumeId)
			volumeType = convertCnsVolumeType(ctx, cnsVolumeType)
		}
		if cnsVolumeType == common.BlockVolumeType &&
			commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.BlockVolumeSnapshot) {
			snapshots, _, err := common.QueryVolumeSnapshotsByVolumeID(ctx, c.manager.VolumeManager, req.VolumeId,
				common.QuerySnapshotLimit)
			if err != nil {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to retrieve snapshots for volume: %s. Error: %+v", req.VolumeId, err)
			}
			if len(snapshots) == 0 {
				log.Infof("no CNS snapshots found for volume: %s, the volume can be safely expanded",
					req.VolumeId)
			} else {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.FailedPrecondition,
					"volume %s has %d existing snapshots (%s) and cannot be expanded. "+
						"Delete the snapshots before expanding the volume.",
					req.VolumeId, len(snapshots), summarizeSnapshotIDs(snapshots))
			}

		}
		// FVS-backed file volumes carry the "fv:<instance-namespace>:<filevolume-name>" id
		// (not considered for migrated volumes yet) and are resized by patching spec.size on the
		// FileVolume CR; the FVS controllers reconcile the underlying vDFS volume and bump
		// status.lastAppliedSize when the new size has landed. Skip the legacy CNS ExpandVolume
		// path (and its block-volume validation) for these handles.
		// shouldExpandFileVolumeViaFVS gates this branch on the supports_vsan_fileservice capability
		// (VsanFileVolumeService FSS), mirroring shouldDeleteFileVolumeViaFVS on DeleteVolume.
		if shouldExpandFileVolumeViaFVS(req.VolumeId) {
			return c.expandFileVolumeViaFVS(ctx, req)
		}
		isOnlineExpansionEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.OnlineVolumeExtend)
		err = validateWCPControllerExpandVolumeRequest(ctx, req, c.manager, isOnlineExpansionEnabled)
		if err != nil {
			log.Errorf("validation for ExpandVolume Request: %+v has failed. Error: %v",
				logger.RedactCSIRequest(req), err)
			return nil, csifault.CSIInvalidArgumentFault, err
		}
		volumeType = prometheus.PrometheusBlockVolumeType
		volumeID := req.GetVolumeId()
		volSizeBytes := int64(req.GetCapacityRange().GetRequiredBytes())
		volSizeMB := int64(common.RoundUpSize(volSizeBytes, common.MbInBytes))
		var (
			faultType     string
			cnsVolumeInfo *cnsvolumeinfov1alpha1.CNSVolumeInfo
		)
		if isPodVMOnStretchSupervisorFSSEnabled {
			cnsVolumeInfo, err = volumeInfoService.GetVolumeInfoForVolumeID(ctx, volumeID)
			if err != nil {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to retrieve cnsVolumeInfo for volume: %s Error: %+v", req.VolumeId, err)
			}
			// Once a volume's storage policy has been changed via a VolumeAttributesClass, its quota
			// is tracked under the VAC-keyed StoragePolicyUsage, so the expansion delta must be charged
			// there rather than to the (immutable) StorageClass-keyed one.
			vacName := ""
			if isVMPVCStoragePolicyMutabilityEnabled {
				vacName = cnsVolumeInfo.Spec.VolumeAttributeClassName
			}
			faultType, err = common.ExpandVolumeUtil(ctx, c.manager.VcenterManager,
				c.manager.VcenterConfig.Host, c.manager.VolumeManager, volumeID, volSizeMB,
				&cnsvolume.ExpandVolumeExtraParams{
					StorageClassName:                     cnsVolumeInfo.Spec.StorageClassName,
					VolumeAttributesClassName:            vacName,
					StoragePolicyID:                      cnsVolumeInfo.Spec.StoragePolicyID,
					Namespace:                            cnsVolumeInfo.Spec.Namespace,
					Capacity:                             cnsVolumeInfo.Spec.Capacity,
					IsPodVMOnStretchSupervisorFSSEnabled: isPodVMOnStretchSupervisorFSSEnabled,
				})
		} else {
			faultType, err = common.ExpandVolumeUtil(ctx, c.manager.VcenterManager,
				c.manager.VcenterConfig.Host, c.manager.VolumeManager, volumeID, volSizeMB, nil)
		}
		if err != nil {
			return nil, faultType, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to expand volume: %+q to size: %d err %+v", volumeID, volSizeMB, err)
		}

		// Always set nodeExpansionRequired to true, even if requested size is
		// equal to current size. Volume expansion may succeed on CNS but
		// external-resizer may fail to update API server. Requests are requeued
		// in this case. Setting nodeExpandsionRequired to false marks PVC
		// resize as finished which prevents kubelet from expanding the filesystem.
		// Ref: https://github.com/kubernetes-csi/external-resizer/blob/master/pkg/controller/controller.go#L335
		nodeExpansionRequired := true
		// Set NodeExpansionRequired to false for raw block volumes.
		if _, ok := req.GetVolumeCapability().GetAccessType().(*csi.VolumeCapability_Block); ok {
			nodeExpansionRequired = false
		}
		if isPodVMOnStretchSupervisorFSSEnabled {
			// Increase capacity in CNSVolumeInfo instance.
			patch := map[string]interface{}{
				"spec": map[string]interface{}{
					"capacity": volSizeBytes,
				},
			}
			patchBytes, err := json.Marshal(patch)
			if err != nil {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to create patch for CNSVolumeInfo instance. Error: %+v", err)
			}
			err = volumeInfoService.PatchVolumeInfo(ctx, volumeID, patchBytes, allowedRetriesToPatchCNSVolumeInfo)
			if err != nil {
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to patch CNSVolumeInfo instance to increase capacity from %q to %d."+
						" Error: %+v", cnsVolumeInfo.Spec.Capacity.String(), volSizeMB, err)
			}
		}

		resp := &csi.ControllerExpandVolumeResponse{
			CapacityBytes:         int64(units.FileSize(volSizeMB * common.MbInBytes)),
			NodeExpansionRequired: nodeExpansionRequired,
		}
		return resp, "", nil
	}
	resp, faultType, err := controllerExpandVolumeInternal()
	log.Debugf("controllerExpandVolumeInternal: returns fault %q for volume %q", faultType, req.VolumeId)

	if err != nil {
		if csifault.IsNonStorageFault(faultType) {
			faultType = csifault.AddCsiNonStoragePrefix(ctx, faultType)
		}
		log.Errorf("Operation failed, reporting failure status to Prometheus."+
			" Operation Type: %q, Volume Type: %q, Fault Type: %q",
			prometheus.PrometheusExpandVolumeOpType, volumeType, faultType)
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusExpandVolumeOpType,
			prometheus.PrometheusFailStatus, faultType).Observe(time.Since(start).Seconds())
	} else {
		log.Infof("Volume %q expanded successfully.", req.VolumeId)
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusExpandVolumeOpType,
			prometheus.PrometheusPassStatus, faultType).Observe(time.Since(start).Seconds())
	}
	return resp, err
}

func (c *controller) ControllerGetVolume(ctx context.Context, req *csi.ControllerGetVolumeRequest) (
	*csi.ControllerGetVolumeResponse, error) {
	return nil, status.Error(codes.Unimplemented,
		"ControllerGetVolume is not supported by the vSphere CSI driver on Supervisor")
}

// checkMigrationTerminalConditions classifies MigrationConditions into a terminal outcome
// for the modify to targetPolicyID. A condition is only acted on when the Syncer recorded
// it for the same target (Status.MigrationTargetStoragePolicyID); otherwise it is left over
// from a previous modify (e.g. before a retarget or rollback) and is ignored.
// Returns:
//
//	(response, gRPC error, true)  when a terminal condition for targetPolicyID has been observed
//	(nil, nil, false)             when no terminal condition for targetPolicyID is set yet
func checkMigrationTerminalConditions(
	ctx context.Context, volumeID, targetPolicyID string, cvi *cnsvolumeinfov1alpha1.CNSVolumeInfo,
) (*csi.ControllerModifyVolumeResponse, error, bool) {
	log := logger.GetLogger(ctx)
	if cvi.Status.MigrationTargetStoragePolicyID != targetPolicyID {
		log.Debugf("Volume %q MigrationConditions are for storage policy %q, not the requested %q; "+
			"waiting for the Syncer", volumeID, cvi.Status.MigrationTargetStoragePolicyID, targetPolicyID)
		return nil, nil, false
	}
	// The syncer always replaces MigrationConditions with a single-element slice
	// (JSON Merge Patch replaces arrays atomically), so at most one condition is
	// present at a time. FindStatusCondition is a keyed lookup by type, so slice
	// order and length do not affect correctness. The check order below
	// (Complete → Infeasible) reflects intentional precedence.
	conds := cvi.Status.MigrationConditions
	if c := apimeta.FindStatusCondition(conds, cnsvolumeinfov1alpha1.MigrationConditionComplete); c != nil &&
		c.Status == metav1.ConditionTrue {
		log.Infof("Volume %q migration to storage policy %q successfully completed by Mobility Controller",
			volumeID, targetPolicyID)
		return &csi.ControllerModifyVolumeResponse{}, nil, true
	}
	if c := apimeta.FindStatusCondition(conds, cnsvolumeinfov1alpha1.MigrationConditionInfeasible); c != nil &&
		c.Status == metav1.ConditionTrue {
		// Returning codes.InvalidArgument so csi-resizer marks the PVC Infeasible
		// and the user can roll back to the original VAC.
		detail := ""
		if c.Message != "" {
			detail = ": " + c.Message
		}
		return nil, status.Errorf(codes.InvalidArgument,
			"Mobility Controller found migration to storage policy %s infeasible for volume %s%s. "+
				"Set the PVC to a different VolumeAttributesClass",
			targetPolicyID, volumeID, detail), true
	}
	return nil, nil, false
}

// getStoragePolicyIDFromMutableParameters returns the storagePolicyID entry of the
// request's mutable_parameters (sourced from the VolumeAttributesClass), matching the
// key case-insensitively. Returns "" if absent.
func getStoragePolicyIDFromMutableParameters(mutableParameters map[string]string) string {
	for paramName, value := range mutableParameters {
		if strings.ToLower(paramName) == common.AttributeStoragePolicyID {
			return value
		}
	}
	return ""
}

// checkModifyTargetSuperseded returns a FailedPrecondition error when the
// requested target storage policy has been superseded by a newer VAC on the
// PVC, and nil otherwise.
//
// After a non-final error (DeadlineExceeded), csi-resizer keeps retrying the
// target recorded in status.modifyVolumeStatus even if the PVC spec VAC has
// since changed (e.g. a StoragePolicyChange deleted and recreated with a new
// policy). The Syncer then records conditions only for the new policy, so a
// request for the old one would never reach a terminal state. FailedPrecondition
// is a final error that keeps the PVC InProgress, so csi-resizer drops the old
// target and retries with the PVC's current VAC.
//
// The PVC is checked only when CNSVolumeInfo tracks another policy. A rollback
// to an empty VAC is not treated as superseded, since csi-resizer keeps the
// previous target in that case regardless of the error returned. Lookup
// failures are treated as not superseded, keeping the existing wait behavior.
func (c *controller) checkModifyTargetSuperseded(ctx context.Context, volumeID, targetPolicyID string,
	cvi *cnsvolumeinfov1alpha1.CNSVolumeInfo) error {
	log := logger.GetLogger(ctx)
	if cvi.Status.MigrationTargetStoragePolicyID == targetPolicyID {
		return nil
	}
	pvcName, pvcNamespace, ok := commonco.ContainerOrchestratorUtility.GetPVCNameFromCSIVolumeID(volumeID)
	if !ok {
		return nil
	}
	pvc, err := commonco.ContainerOrchestratorUtility.GetPvcObjectByName(ctx, pvcName, pvcNamespace)
	if err != nil {
		return nil
	}
	modifyStatus := pvc.Status.ModifyVolumeStatus
	if pvc.Spec.VolumeAttributesClassName == nil || *pvc.Spec.VolumeAttributesClassName == "" ||
		modifyStatus == nil || modifyStatus.Status != v1.PersistentVolumeClaimModifyVolumeInProgress ||
		modifyStatus.TargetVolumeAttributesClassName == *pvc.Spec.VolumeAttributesClassName {
		return nil
	}
	specVACName := *pvc.Spec.VolumeAttributesClassName
	vac, err := c.k8sClient.StorageV1().VolumeAttributesClasses().Get(ctx, specVACName, metav1.GetOptions{})
	if err != nil {
		log.Debugf("failed to get VolumeAttributesClass %q of PVC %s/%s: %v", specVACName,
			pvcNamespace, pvcName, err)
		return nil
	}
	if getStoragePolicyIDFromMutableParameters(vac.Parameters) == targetPolicyID {
		return nil
	}
	return logger.LogNewErrorCodef(log, codes.FailedPrecondition,
		"requested storage policy %q for volume %s is superseded: PVC %s/%s now requests "+
			"VolumeAttributesClass %q; csi-resizer should retry with it", targetPolicyID, volumeID,
		pvcNamespace, pvcName, specVACName)
}

// ControllerModifyVolume implements the CSI ControllerModifyVolume RPC for the
// Supervisor (WCP) flavor. It polls the volume's CNSVolumeInfo CR for the
// terminal state of MigrationConditions written by the CSI Syncer (which in
// turn observes the Mobility Operator's VirtualMachineInfraMigration /
// VolumeMigration CR). The driver itself does NOT decide whether migration is
// needed and does NOT mutate CNSVolumeInfo; the Mobility Operator drives the
// actual policy change and the Syncer is the sole writer of MigrationConditions
// and the destination storage-policy fields on CNSVolumeInfo.
//
// gRPC error codes returned:
//   - codes.Unimplemented        - the supports_VM_PVC_storage_policy_mutability
//     capability is not enabled on the supervisor.
//   - codes.InvalidArgument      - basic request validation failure (including a
//     missing storagePolicyID mutable parameter), or
//     the Mobility Operator reported Infeasible
//     via MigrationConditions. csi-resizer marks
//     the PVC Infeasible, allowing the user to roll
//     back by patching spec.VAC; the slow-retry
//     queue still keeps trying in case the failure
//     was transient.
//   - codes.DeadlineExceeded     - the gRPC context deadline expired while the
//     migration is still in flight. csi-resizer's
//     per-RPC --timeout is typically much shorter
//     than a real Storage vMotion, so timeouts are
//     expected during normal long-running
//     migrations. DeadlineExceeded is non-final, so
//     the resizer keeps the PVC InProgress and
//     fast-retries via the uncertain cache; the
//     next poll observes the eventual Complete and
//     finishes cleanly.
//   - codes.FailedPrecondition   - the requested policy was superseded by a
//     newer VAC on the PVC. Final but not
//     Infeasible; csi-resizer drops the old target
//     and retries with the PVC's current VAC.
//   - codes.Internal             - unexpected K8s API failure (e.g., persistent
//     failure to GET CNSVolumeInfo). Final but not
//     Infeasible; resizer slow-retries with PVC
//     kept InProgress.
func (c *controller) ControllerModifyVolume(ctx context.Context, req *csi.ControllerModifyVolumeRequest) (
	*csi.ControllerModifyVolumeResponse, error) {

	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	log.Infof("ControllerModifyVolume: called with args %+v", logger.RedactCSIRequest(req))

	if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.VMPVCStoragePolicyMutability) {
		return nil, logger.LogNewErrorCode(log, codes.Unimplemented,
			"ControllerModifyVolume is not supported: supports_VM_PVC_storage_policy_mutability capability is not enabled")
	}

	volumeID := req.GetVolumeId()
	if volumeID == "" {
		return nil, logger.LogNewErrorCode(log, codes.InvalidArgument, "Volume ID must be provided")
	}

	if req.GetMutableParameters() == nil {
		return nil, logger.LogNewErrorCodef(log, codes.InvalidArgument,
			"MutableParameters must be provided and contain %q",
			common.AttributeStoragePolicyID)
	}
	targetPolicyID := getStoragePolicyIDFromMutableParameters(req.GetMutableParameters())
	if targetPolicyID == "" {
		return nil, logger.LogNewErrorCodef(log, codes.InvalidArgument,
			"MutableParameters must contain %q", common.AttributeStoragePolicyID)
	}

	if volumeInfoService == nil {
		return nil, logger.LogNewErrorCode(log, codes.Internal, "volumeInfoService is not initialized")
	}

	// Fast path: if a terminal state is already recorded by the Syncer, return it
	// without entering the poll loop.
	cvi, err := volumeInfoService.GetVolumeInfoForVolumeID(ctx, volumeID)
	if err != nil {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"failed to get CNSVolumeInfo for volume %s: %v", volumeID, err)
	}
	if resp, terminalErr, done := checkMigrationTerminalConditions(ctx, volumeID, targetPolicyID, cvi); done {
		return resp, terminalErr
	}
	if err := c.checkModifyTargetSuperseded(ctx, volumeID, targetPolicyID, cvi); err != nil {
		return nil, err
	}

	ticker := time.NewTicker(modifyVolumePollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			// gRPC context deadline (csi-resizer per-RPC --timeout) typically
			// fires long before a real Storage vMotion completes. Returning
			// DeadlineExceeded keeps the PVC in InProgress on the resizer side
			// and triggers a fast retry that rejoins the in-flight migration.
			return nil, logger.LogNewErrorCodef(log, codes.DeadlineExceeded,
				"context cancelled or deadline exceeded while waiting for the storage policy migration of volume %s "+
					"to complete. The request will be retried", volumeID)
		case <-ticker.C:
			cvi, err = volumeInfoService.GetVolumeInfoForVolumeID(ctx, volumeID)
			if err != nil {
				log.Errorf("failed to poll CNSVolumeInfo for volume %s: %v", volumeID, err)
				continue
			}
			if resp, terminalErr, done := checkMigrationTerminalConditions(ctx, volumeID, targetPolicyID, cvi); done {
				return resp, terminalErr
			}
			if err := c.checkModifyTargetSuperseded(ctx, volumeID, targetPolicyID, cvi); err != nil {
				return nil, err
			}
		}
	}
}

// updateCNSVolumeInfoSnapshotDetails records the aggregated snapshot capacity measured by a snapshot
// operation on volumeID. preRead is the CnsVolumeInfo read before the operation started; the write is
// conditioned on its resourceVersion and re-measured from CNS if the CnsVolumeInfo changed since.
func (c *controller) updateCNSVolumeInfoSnapshotDetails(ctx context.Context, volumeID string,
	preRead *cnsvolumeinfov1alpha1.CNSVolumeInfo, snapshotInfo *cnsvolume.CnsSnapshotInfo) error {
	log := logger.GetLogger(ctx)
	if snapshotInfo != nil && !preRead.Spec.SnapshotLatestOperationCompleteTime.Time.Before(
		snapshotInfo.SnapshotLatestOperationCompleteTime) {
		// Task completion times cannot order writes, so this is logged and never used to skip the write.
		log.Infof("CnsVolumeInfo for volume %q records snapshot time %v, not before the task completion time "+
			"%v; writing anyway as the resourceVersion decides", volumeID,
			preRead.Spec.SnapshotLatestOperationCompleteTime.Time, snapshotInfo.SnapshotLatestOperationCompleteTime)
	}
	err := volumeInfoService.UpdateVolumeInfoSnapshotDetails(ctx, volumeID, preRead.ResourceVersion, snapshotInfo,
		c.manager.VolumeManager)
	if err != nil {
		return logger.LogNewErrorCodef(log, codes.Internal,
			"failed to update CnsVolumeInfo snapshot details for volume %q. Error: %+v", volumeID, err)
	}
	return nil
}

// maxSnapshotIDsInMessage is the maximum number of snapshot IDs listed in an error message.
const maxSnapshotIDsInMessage = 5

// summarizeSnapshotIDs returns a comma-separated list of the IDs of the given snapshots,
// limited to the first maxSnapshotIDsInMessage entries followed by "and N more" if truncated.
func summarizeSnapshotIDs(snapshots []*csi.Snapshot) string {
	ids := make([]string, 0, maxSnapshotIDsInMessage)
	for i, snapshot := range snapshots {
		if i >= maxSnapshotIDsInMessage {
			break
		}
		ids = append(ids, snapshot.GetSnapshotId())
	}
	summary := strings.Join(ids, ", ")
	if len(snapshots) > maxSnapshotIDsInMessage {
		summary += fmt.Sprintf(", and %d more", len(snapshots)-maxSnapshotIDsInMessage)
	}
	return summary
}
