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

package wcpguest

import (
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/davecgh/go-spew/spew"
	"github.com/fsnotify/fsnotify"
	snapshotmetadataapi "github.com/kubernetes-csi/external-snapshot-metadata/pkg/api"
	snapshotterClientSet "github.com/kubernetes-csi/external-snapshotter/client/v8/clientset/versioned"
	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	cnsoperatorv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	cnsfileaccessconfigv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsfileaccessconfig/v1alpha1"
	commonconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	csifault "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fault"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/prometheus"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/utils"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

var (
	// modifyVolumeTimeoutInMin is the default timeout for waiting for supervisor PVC modify volume completion.
	// Declared as a var so it can be adjusted in tests.
	modifyVolumeTimeoutInMin = defaultModifyVolumeTimeoutInMin

	// attachStillRequestedCheckInterval is how often ControllerPublishVolume
	// re-checks that the attach is still requested while waiting for the volume
	// to be attached. Declared as a var so it can be shortened in tests.
	attachStillRequestedCheckInterval = 15 * time.Second

	// removeStaleVolumeTimeout bounds how long we retry removing a volume entry
	// from VirtualMachine.Spec.Volumes once the attach is known to be stale.
	// Declared as a var so it can be shortened in tests.
	removeStaleVolumeTimeout = 30 * time.Second

	// listVolumesListTimeout bounds each LIST issued while the pagination lock is held.
	// Without a deadline, a hung API server would block every subsequent ListVolumes call
	// behind it. Declared as a var so it can be shortened in tests.
	listVolumesListTimeout = 30 * time.Second

	// removeStaleVolumeGracePeriod is how long the stale-volume cleanup's
	// context outlives removeStaleVolumeTimeout, leaving room for the final
	// attempt at the deadline to complete.
	removeStaleVolumeGracePeriod = 5 * time.Second

	// vmPatchRetryBackoff bounds the delay between retries when patching a
	// VirtualMachine's Spec.Volumes fails, typically because it lost a race
	// with another concurrent Attach/Detach on the same node (an
	// optimistic-concurrency conflict). Any patch error is retried with it.
	// Without this, a burst of Attach/Detach calls landing on the same node
	// retries in a tight loop with no delay, which just re-collides.
	//
	// wait.Backoff applies Jitter on top of Cap (it jitters the delay it is
	// about to return, after growth has already been clamped to Cap), so the
	// delay actually returned can be up to Cap*(1+Jitter). Cap is set below
	// its intended 5s ceiling to leave room for that, so the jittered delay
	// this produces tops out at 5s.
	vmPatchRetryBackoff = wait.Backoff{
		Duration: 100 * time.Millisecond,
		Factor:   2.0,
		Jitter:   0.5,
		Cap:      (5 * time.Second) * 2 / 3, // 5s / (1+Jitter)
		Steps:    math.MaxInt32,
	}

	// controllerCaps represents the capability of controller service
	controllerCaps = []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME,
		csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
		csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS,
		csi.ControllerServiceCapability_RPC_GET_CAPACITY,
	}
)

const (
	// supervisorCBTConfigDir is the directory where the Secret carrying the
	// Supervisor Snapshot Metadata Service connection details (address,
	// audience, caCert) is mounted into the guest pvCSI controller pod.
	supervisorCBTConfigDir = "/etc/cloud/supervisor-cbt-config"

	// supervisorCBTConfigKey is the Secret data key (and therefore the file
	// name kubelet projects under supervisorCBTConfigDir) holding the
	// YAML-encoded connection details.
	supervisorCBTConfigKey = "config"
)

// supervisorCBTConfigPath is the full path of the Secret-backed file read by
// getSnapshotMetadataClient.
var supervisorCBTConfigPath = filepath.Join(supervisorCBTConfigDir, supervisorCBTConfigKey)

// supervisorCBTConfig is the schema of the YAML blob stored under
// supervisorCBTConfigKey in the Supervisor CBT config Secret.
type supervisorCBTConfig struct {
	// sigs.k8s.io/yaml converts YAML to JSON and unmarshals via encoding/json, which keys
	// off json tags (falling back to case-insensitive field-name matching only when a tag
	// is absent). The json tags below make that explicit rather than relying on the fallback.
	Address  string `json:"address" yaml:"address"`
	Audience string `json:"audience" yaml:"audience"`
	CACert   string `json:"caCert" yaml:"caCert"`
}

// dialSnapshotMetadata builds the gRPC client connection to the Supervisor
// Snapshot Metadata Service. It is intentionally a package-level function
// variable so unit tests can override it to dial an in-process mock with
// non-TLS credentials.
//
// The production binary always reaches the real grpc.NewClient with the
// transport credentials built from the SnapshotMetadataService CR's
// spec.caCert and the per-RPC bearer token; tests replace this variable in
// their setup and restore it via t.Cleanup.
var dialSnapshotMetadata = func(
	address string,
	transportCreds credentials.TransportCredentials,
	perRPC credentials.PerRPCCredentials,
) (*grpc.ClientConn, error) {
	return grpc.NewClient(address,
		grpc.WithTransportCredentials(transportCreds),
		grpc.WithPerRPCCredentials(perRPC),
	)
}

// tokenAuth implements credentials.PerRPCCredentials
type tokenAuth struct {
	token string
}

func (t tokenAuth) GetRequestMetadata(ctx context.Context, in ...string) (map[string]string, error) {
	return map[string]string{
		"authorization": "Bearer " + t.token,
	}, nil
}

func (tokenAuth) RequireTransportSecurity() bool {
	return false
}

type controller struct {
	csi.UnimplementedControllerServer
	csi.UnimplementedSnapshotMetadataServer
	supervisorClient            clientset.Interface
	guestClient                 clientset.Interface
	supervisorSnapshotterClient snapshotterClientSet.Interface
	vmOperatorClient            client.Client
	cnsOperatorClient           client.Client
	// supervisorRuntimeClient is a controller-runtime client for the supervisor cluster used for
	// patch operations on supervisor PVCs. Lazily created from restClientConfig on first use;
	// may be injected directly in unit tests via ctrlclientfake.
	supervisorRuntimeClient    client.Client
	restClientConfig           *rest.Config
	vmWatcher                  *cache.ListWatch
	supervisorNamespace        string
	tanzukubernetesClusterUID  string
	tanzukubernetesClusterName string
	guestClusterDist           string
	topologyEnabled            bool
	// listVolumesMu serializes ListVolumes end to end.
	listVolumesMu sync.Mutex
	// listVolumesCache is the current pagination sequence's cache, or nil between sequences.
	listVolumesCache *listVolumesCache
	// listVolumesGeneration is bumped once per rebuild, so successive caches never share a
	// token namespace. Guarded by listVolumesMu, same as the cache itself.
	listVolumesGeneration int64
}

// New creates a CNS controller
func New() csitypes.CnsController {
	return &controller{}
}

// Init is initializing controller struct
func (c *controller) Init(config *commonconfig.Config, version string) error {
	ctx, log := logger.GetNewContextWithLogger()
	log.Infof("Initializing WCPGC CSI controller")
	var err error
	// connect to the CSI controller in supervisor cluster
	c.supervisorNamespace, err = commonconfig.GetSupervisorNamespace(ctx)
	if err != nil {
		return err
	}
	c.tanzukubernetesClusterUID = config.GC.TanzuKubernetesClusterUID
	c.tanzukubernetesClusterName = config.GC.TanzuKubernetesClusterName
	c.guestClusterDist = config.GC.ClusterDistribution
	c.topologyEnabled = config.GC.TopologyEnabled
	c.restClientConfig = k8s.GetRestClientConfigForSupervisor(ctx, config.GC.Endpoint, config.GC.Port)
	c.supervisorClient, err = k8s.NewSupervisorClient(ctx, c.restClientConfig)
	if err != nil {
		log.Errorf("failed to create supervisorClient. Error: %+v", err)
		return err
	}
	c.guestClient, err = k8s.NewClient(ctx)
	if err != nil {
		log.Errorf("failed to create guestClient. Error: %+v", err)
		return err
	}
	c.supervisorSnapshotterClient, err = k8s.NewSupervisorSnapshotClient(ctx, c.restClientConfig)
	if err != nil {
		log.Errorf("failed to create supervisorSnapshotterClient. Error: %+v", err)
		return err
	}

	c.vmOperatorClient, err = k8s.NewClientForGroup(ctx, c.restClientConfig, vmoperatortypes.GroupName)
	if err != nil {
		log.Errorf("failed to create vmOperatorClient. Error: %+v", err)
		return err
	}

	c.cnsOperatorClient, err = k8s.NewClientForGroup(ctx, c.restClientConfig, cnsoperatorv1alpha1.GroupName)
	if err != nil {
		log.Errorf("failed to create cnsOperatorClient. Error: %+v", err)
		return err
	}
	c.vmWatcher, err = k8s.NewVirtualMachineWatcher(ctx, c.restClientConfig, c.supervisorNamespace)
	if err != nil {
		log.Errorf("failed to create vmWatcher. Error: %+v", err)
		return err
	}

	// If workload-domain-isolation FSS is not enabled on guest cluster, then check the capabilities CR in
	// supervisor cluster every 2 mins to check if there is a change in Workload_Domain_Isolation_Supported
	// capability value from false to true. If so, restart the CSI controller container on guest.
	// NOTE: We can add other capabilities here when similar functionality is required. For
	// workload-isolation-domain feature we are restarting the container when capability changes dynamically from
	// false to true, but for other features instead of restarting CSI container, if possible we can implement
	// some init() function which can initialize required things when capability value changes from false to true.
	isWorkloadDomainIsolationSupported := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
		common.WorkloadDomainIsolationFSS)
	linkedClonePVCSIFSS := commonco.ContainerOrchestratorUtility.IsPVCSIFSSEnabled(ctx, common.LinkedCloneSupportFSS)
	linkedCloneCapability := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.LinkedCloneSupportFSS)
	if !isWorkloadDomainIsolationSupported {
		go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, cnstypes.CnsClusterFlavorGuest,
			common.WorkloadDomainIsolation, config.GC.Port, config.GC.Endpoint)
	}
	// Start the late enablement watcher only if the PVCSI internal FSS is enabled, but the current supervisor
	// capability is disabled.
	if linkedClonePVCSIFSS && !linkedCloneCapability {
		go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, cnstypes.CnsClusterFlavorGuest,
			common.LinkedCloneSupport, config.GC.Port, config.GC.Endpoint)
	}
	vsanFileVolumeServicePVCSIFSS := commonco.ContainerOrchestratorUtility.IsPVCSIFSSEnabled(
		ctx, common.VsanFileVolumeServiceSupportFSS)
	vsanFileServiceEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(
		ctx, common.VsanFileVolumeServiceSupportFSS)
	if vsanFileVolumeServicePVCSIFSS && !vsanFileServiceEnabled {
		go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, cnstypes.CnsClusterFlavorGuest,
			common.VsanFileVolumeService, config.GC.Port, config.GC.Endpoint)
	}
	IsVsanFileVolumeServiceEnabled = vsanFileVolumeServicePVCSIFSS && vsanFileServiceEnabled
	// The HostLocalStorage + PodVM v2 check reads cached Supervisor capabilities. Restart when a
	// capability it still needs is enabled, so a guest upgraded before its Supervisor picks it up.
	for _, capability := range commonco.HostLocalStorageAndPodVMV2CapabilitiesToWatchInGuest(ctx,
		commonco.ContainerOrchestratorUtility) {
		go commonco.ContainerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, cnstypes.CnsClusterFlavorGuest,
			capability, config.GC.Port, config.GC.Endpoint)
	}
	if isWorkloadDomainIsolationSupported {
		err := commonco.ContainerOrchestratorUtility.StartZonesInformer(ctx, c.restClientConfig, c.supervisorNamespace)
		if err != nil {
			return logger.LogNewErrorf(log, "failed to listen on zones CR. Error: %v", err)
		}
	}

	pvcsiConfigPath := commonconfig.GetConfigPath(ctx)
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
					for {
						reloadConfigErr := c.ReloadConfiguration()
						if reloadConfigErr == nil {
							log.Infof("Successfully reloaded configuration from: %q", pvcsiConfigPath)
							break
						}
						log.Errorf("failed to reload configuration. will retry again in 5 seconds. err: %+v", reloadConfigErr)
						time.Sleep(5 * time.Second)
					}
				}
			case err, ok := <-watcher.Errors:
				if !ok {
					return
				}
				log.Errorf("fsnotify error: %+v", err)
			}
			log.Debugf("fsnotify event processed")
		}
	}()
	cfgDirPath := filepath.Dir(pvcsiConfigPath)
	log.Infof("Adding watch on path: %q", cfgDirPath)
	err = watcher.Add(cfgDirPath)
	if err != nil {
		log.Errorf("failed to watch on path: %q. err=%v", cfgDirPath, err)
		return err
	}
	log.Infof("Adding watch on path: %q", commonconfig.DefaultpvCSIProviderPath)
	err = watcher.Add(commonconfig.DefaultpvCSIProviderPath)
	if err != nil {
		log.Errorf("failed to watch on path: %q. err=%v", commonconfig.DefaultpvCSIProviderPath, err)
		return err
	}
	// Go module to keep the metrics http server running all the time.
	go func() {
		prometheus.CsiInfo.WithLabelValues(version).Set(1)
		prometheus.RunMetricsServer(ctx, ":2112")
	}()
	return nil
}

// ReloadConfiguration reloads configuration from the secret, and reset restClientConfig, supervisorClient
// and re-create vmOperatorClient using new config
func (c *controller) ReloadConfiguration() error {
	ctx, log := logger.GetNewContextWithLogger()
	log.Info("Reloading Configuration")
	cfg, err := commonconfig.GetConfig(ctx)
	if err != nil {
		log.Errorf("failed to read config. Error: %+v", err)
		return err
	}
	if cfg != nil {
		c.restClientConfig = k8s.GetRestClientConfigForSupervisor(ctx, cfg.GC.Endpoint, cfg.GC.Port)
		c.supervisorClient, err = k8s.NewSupervisorClient(ctx, c.restClientConfig)
		if err != nil {
			log.Errorf("failed to create supervisorClient. Error: %+v", err)
			return err
		}
		c.guestClient, err = k8s.NewClient(ctx)
		if err != nil {
			log.Errorf("failed to create guestClient. Error: %+v", err)
			return err
		}
		c.supervisorSnapshotterClient, err = k8s.NewSupervisorSnapshotClient(ctx, c.restClientConfig)
		if err != nil {
			log.Errorf("failed to create supervisorSnapshotterClient. Error: %+v", err)
			return err
		}
		log.Infof("successfully re-created supervisorClient using updated configuration")
		c.vmOperatorClient, err = k8s.NewClientForGroup(ctx, c.restClientConfig, vmoperatortypes.GroupName)
		if err != nil {
			log.Errorf("failed to create vmOperatorClient. Error: %+v", err)
			return err
		}
		c.vmWatcher, err = k8s.NewVirtualMachineWatcher(ctx, c.restClientConfig, c.supervisorNamespace)
		if err != nil {
			log.Errorf("failed to create vmWatcher. Error: %+v", err)
			return err
		}
		log.Infof("successfully re-created vmOperatorClient using updated configuration")
		c.cnsOperatorClient, err = k8s.NewClientForGroup(ctx, c.restClientConfig, cnsoperatorv1alpha1.GroupName)
		if err != nil {
			log.Errorf("failed to create cnsOperatorClient. Error: %+v", err)
			return err
		}
	}
	return nil
}

// refreshFVSAnnotations propagates the File Volume Service annotations of a guest PVC to a Supervisor PVC that
// an earlier CreateVolume call created. The syncer ignores a PVC until it is Bound, so without this, correcting
// an annotation that keeps the volume from being provisioned would have no effect. Failures are only logged: the
// next CreateVolume call, or the syncer once the PVC is Bound, tries again.
func (c *controller) refreshFVSAnnotations(ctx context.Context, pvcNamespace, pvcName, pvcUID,
	supervisorPVCName string) {
	log := logger.GetLogger(ctx)
	guestPVC, err := c.guestClient.CoreV1().PersistentVolumeClaims(pvcNamespace).Get(ctx, pvcName,
		metav1.GetOptions{})
	if err != nil {
		log.Warnf("failed to get guest PVC %s/%s to propagate its File Volume Service annotations: %v",
			pvcNamespace, pvcName, err)
		return
	}
	// A different UID means the PVC was recreated and belongs to another volume.
	if string(guestPVC.UID) != pvcUID || !common.IsFVSPersistentVolumeClaim(guestPVC) {
		return
	}
	if err := common.PropagateFVSAnnotationsToPVC(ctx, c.supervisorClient, c.supervisorNamespace, supervisorPVCName,
		func(context.Context) (*corev1.PersistentVolumeClaim, error) { return guestPVC, nil }); err != nil {
		log.Warnf("PVC %s/%s: %v", pvcNamespace, pvcName, err)
	}
}

// CreateVolume is creating CNS Volume using volume request specified
// in CreateVolumeRequest
func (c *controller) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (
	*csi.CreateVolumeResponse, error) {

	start := time.Now()
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	volumeType := prometheus.PrometheusUnknownVolumeType
	createVolumeInternal := func() (
		*csi.CreateVolumeResponse, string, error) {

		var (
			pvcName              string
			pvcNamespace         string
			isLinkedCloneRequest bool
		)
		log.Infof("CreateVolume: called with args %+v", logger.RedactCSIRequest(req))
		// TODO: If the err is returned by invoking CNS API, then faultType should be
		// populated by the underlying layer.
		// If the request failed due to validate the request, "csi.fault.InvalidArgument" will be return.
		// If thr reqeust failed due to object not found, "csi.fault.NotFound" will be return.
		// For all other cases, the faultType will be set to "csi.fault.Internal" for now.
		// Later we may need to define different csi faults.
		// A "server" StorageClass parameter selects the vendored nfsdriver backend
		// (pkg/csi/service/wcpguest/nfsdriver): the volume is created entirely within this
		// guest cluster, with no Supervisor PVC and no Supervisor interaction at all. This
		// check must run before validateGuestClusterCreateVolumeRequest, which whitelists
		// StorageClass parameters for the normal Supervisor-proxy path and would otherwise
		// reject "server"/"share" as unrecognized. The vendored nfsdriver validates its own
		// parameters internally.
		if hasNFSServerParam(req.GetParameters()) {
			volumeType = prometheus.PrometheusFileVolumeType
			return c.createGuestNFSVolume(ctx, req)
		}
		err := validateGuestClusterCreateVolumeRequest(ctx, req)
		if err != nil {
			log.Errorf("validation for CreateVolume Request: %+v has failed. Error: %+v",
				logger.RedactCSIRequest(req), err)
			return nil, csifault.CSIInvalidArgumentFault, err
		}
		// A guest NFS snapshot or volume exists only in this guest cluster, so it cannot seed a
		// Supervisor-backed volume: the Supervisor PVC created below would reference a
		// VolumeSnapshot that can never exist and stay Pending. Only an NFS StorageClass, handled
		// above, can restore or clone it.
		if srcID := guestNFSContentSourceID(req.GetVolumeContentSource()); srcID != "" {
			return nil, csifault.CSIInvalidArgumentFault, logger.LogNewErrorCodef(log, codes.InvalidArgument,
				"volume content source %q is a guest NFS snapshot or volume; it can only be restored or "+
					"cloned with a StorageClass that sets the \"server\" parameter", srcID)
		}
		// Only guest NFS volumes can be cloned. CLONE_VOLUME is advertised for them, so the
		// external-provisioner passes a PVC data source through to this path too; without this check
		// it would be ignored below unless the block volume snapshot feature is on, and the
		// provisioner would delete the empty volume created in place of the clone and try again.
		if src := req.GetVolumeContentSource().GetVolume(); src != nil {
			return nil, csifault.CSIInvalidArgumentFault, logger.LogNewErrorCodef(log, codes.InvalidArgument,
				"cannot clone volume %q: cloning is supported only for guest NFS volumes, whose StorageClass "+
					"sets the \"server\" parameter", src.GetVolumeId())
		}
		isFileVolumeRequest := common.IsFileVolumeRequest(ctx, req.GetVolumeCapabilities())
		if isFileVolumeRequest {
			volumeType = prometheus.PrometheusFileVolumeType
		} else {
			volumeType = prometheus.PrometheusBlockVolumeType
		}
		// isHostLocalStorageSupportFSSEnabled ANDs the pvCSI-side host-local-storage-support FSS
		// with the Supervisor's supports_host_local_storage capability, via
		// common.WCPFeatureStateAssociatedWithPVCSI. Used both when building the requested-topology
		// annotation below and when building the accessible-topology response after the Supervisor
		// PVC is bound.
		isHostLocalStorageSupportFSSEnabled := commonco.ContainerOrchestratorUtility.IsPVCSIFSSEnabled(ctx,
			common.HostLocalStorageSupportFSS)
		// isHostLocalStorageAndPodVMV2Enabled selects the HostLocalStorage + PodVM v2 request
		// behavior. It is true only when all four switches are enabled: the host-local-storage-support
		// and podvm-v2-support PVCSI FSSs and the supports_host_local_storage and supports_podvm_v2
		// Supervisor capabilities. When false, host-local requests keep the HostLocalStorage
		// behavior gated by isHostLocalStorageSupportFSSEnabled.
		isHostLocalStorageAndPodVMV2Enabled := commonco.IsHostLocalStorageAndPodVMV2EnabledInGuest(ctx,
			commonco.ContainerOrchestratorUtility)

		// Get PVC name and disk size for the supervisor cluster
		// We use default prefix 'pvc-' for pvc created in the guest cluster, it is mandatory.
		supervisorPVCName := c.tanzukubernetesClusterUID + "-" + req.Name[4:]
		var volumeSnapshotName string

		// Volume Size - Default is 10 GiB
		volSizeBytes := int64(common.DefaultGbDiskSize * common.GbInBytes)
		if req.GetCapacityRange() != nil && req.GetCapacityRange().RequiredBytes != 0 {
			volSizeBytes = int64(req.GetCapacityRange().GetRequiredBytes())
		}
		volSizeMB := int64(common.RoundUpSize(volSizeBytes, common.MbInBytes))
		volumeSource := req.GetVolumeContentSource()
		if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.BlockVolumeSnapshot) &&
			volumeSource != nil {
			sourceSnapshot := volumeSource.GetSnapshot()
			if sourceSnapshot == nil {
				return nil, csifault.CSIInvalidArgumentFault,
					logger.LogNewErrorCode(log, codes.InvalidArgument, "unsupported VolumeContentSource type")
			}
			volumeSnapshotName = sourceSnapshot.GetSnapshotId()
		}

		// Get supervisorStorageClass and accessMode
		var supervisorStorageClass string
		for param := range req.Parameters {
			paramName := strings.ToLower(param)
			if paramName == common.AttributeSupervisorStorageClass {
				supervisorStorageClass = req.Parameters[param]
			}
			if paramName == common.AttributePvcName {
				pvcName = req.Parameters[param]
			}
			if paramName == common.AttributePvcNamespace {
				pvcNamespace = req.Parameters[param]
			}
		}

		// If the VM_PVC_STORAGE_POLICY_MUTABILITY FSS is enabled, read the supervisor
		// VolumeAttributesClass name from mutable_parameters. Per the CSI spec, mutable_parameters
		// take precedence over parameters and are sourced from the VolumeAttributesClass (not
		// the StorageClass), so they are separate from the supervisorStorageClass above.
		var supervisorVACName string
		if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.VMPVCStoragePolicyMutabilityFSS) {
			for param := range req.GetMutableParameters() {
				if strings.ToLower(param) == common.AttributeSupervisorVolumeAttributesClass {
					supervisorVACName = req.GetMutableParameters()[param]
				}
			}
			if supervisorVACName != "" {
				if isFileVolumeRequest {
					return nil, csifault.CSIInvalidArgumentFault, logger.LogNewErrorCode(log,
						codes.Unimplemented, "VolumeAttributesClass is not supported for file volumes")
				}
				log.Infof("CreateVolume: VolumeAttributesClass %q specified in mutable_parameters for supervisor PVC %s",
					supervisorVACName, supervisorPVCName)
			}
		}

		if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.LinkedCloneSupportFSS) {
			// Check if this is a LinkedClone request
			isLinkedCloneRequest, err = commonco.ContainerOrchestratorUtility.IsLinkedCloneRequest(ctx, pvcName, pvcNamespace)
			if err != nil {
				msg := fmt.Sprintf("failed to check if pvc with name: %s on namespace: %s in guest is a linked clone "+
					"request. Error: %+v", pvcName, pvcNamespace, err)
				return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
			}

			if isFileVolumeRequest && isLinkedCloneRequest {
				msg := "cannot create a linked clone volume for a file volume"
				return nil, csifault.CSIInternalFault, status.Error(codes.FailedPrecondition, msg)
			}

			if isLinkedCloneRequest {
				// fallback to the mutating webhook to add the linked clone label
				err = commonco.ContainerOrchestratorUtility.PreLinkedCloneCreateAction(ctx, pvcName, pvcNamespace)
				if err != nil {
					msg := fmt.Sprintf("failed to add linked clone label on pvc %s/%s in guest. Error: %+v",
						pvcNamespace, pvcName, err)
					return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
				}
			}
		}
		// The bound supervisor volume name is not known yet; it is added below
		// once the supervisor PVC is bound (see ImprovedVolumeVisibility patch).
		guestPvcAnnot := common.BuildGuestPvcAnnotation(c.tanzukubernetesClusterUID,
			c.tanzukubernetesClusterName, pvcName, pvcNamespace, "")

		accessMode := req.GetVolumeCapabilities()[0].GetAccessMode().GetMode()
		pvc, err := c.supervisorClient.CoreV1().PersistentVolumeClaims(c.supervisorNamespace).Get(
			ctx, supervisorPVCName, metav1.GetOptions{})

		if err != nil {
			if errors.IsNotFound(err) {
				diskSize := strconv.FormatInt(volSizeMB, 10) + "Mi"
				labels := make(map[string]string)
				annotations := make(map[string]string)
				key := fmt.Sprintf("%s/%s", c.tanzukubernetesClusterName, c.guestClusterDist)
				labels[key] = c.tanzukubernetesClusterUID

				// FVS DevOps zone override: when a guest PVC for the new vSAN File Service has
				// csi.vsphere.volume-requested-topology set by DevOps, propagate it to the
				// supervisor PVC and override req.AccessibilityRequirements.Preferred. If the
				// annotation is absent/empty, fvsTopologyOverridden stays false and the existing
				// TKGsHA topology block below runs unchanged, honoring
				// req.AccessibilityRequirements.Preferred as today. Gated on
				// IsVsanFileVolumeServiceEnabled FSS so behavior is unchanged when FSS is off.
				// Limited to file volumes whose storage class is an FVS SC; block volumes and
				// legacy file volumes are unaffected.
				fvsTopologyOverridden := false
				if IsVsanFileVolumeServiceEnabled && isFileVolumeRequest && !isLinkedCloneRequest {
					if pvcName == "" || pvcNamespace == "" {
						msg := fmt.Sprintf("CreateVolume request for supervisor PVC %s is missing the guest PVC "+
							"name/namespace parameters, so the FVS topology override cannot be evaluated",
							supervisorPVCName)
						log.Error(msg)
						return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
					}
					guestPVC, err := c.guestClient.CoreV1().PersistentVolumeClaims(pvcNamespace).Get(
						ctx, pvcName, metav1.GetOptions{})
					if err != nil {
						msg := fmt.Sprintf("failed to get guest PVC %s/%s for FVS topology override: %v",
							pvcNamespace, pvcName, err)
						log.Error(msg)
						return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
					}
					if common.IsFVSPersistentVolumeClaim(guestPVC) {
						// The Supervisor copies these on to the FileVolume CR. The syncer propagates
						// later changes.
						annotations, _, _ = common.SyncFVSAnnotations(guestPVC.Annotations, annotations)
						if v, ok := guestPVC.Annotations[common.AnnGuestClusterRequestedTopology]; ok &&
							strings.TrimSpace(v) != "" {
							normalized, err := validateGuestClusterRequestedTopologyAnnotation(v)
							if err != nil {
								msg := fmt.Sprintf("invalid %s annotation on guest PVC %s/%s: %v",
									common.AnnGuestClusterRequestedTopology, pvcNamespace, pvcName, err)
								log.Error(msg)
								return nil, csifault.CSIInvalidArgumentFault,
									status.Error(codes.InvalidArgument, msg)
							}
							annotations[common.AnnGuestClusterRequestedTopology] = normalized
							fvsTopologyOverridden = true
							log.Infof("FVS: overriding requested topology for supervisor PVC %s "+
								"with DevOps annotation %q", supervisorPVCName, normalized)
						}
					}
				}

				if !fvsTopologyOverridden &&
					commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.TKGsHA) &&
					req.AccessibilityRequirements != nil &&
					c.topologyEnabled &&
					!isLinkedCloneRequest && // the cns-csi mutation webhook in supervisor will automatically set it.
					(commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.WorkloadDomainIsolationFSS) ||
						!isFileVolumeRequest) {
					// Drop any host requirement that is only satisfied by control plane nodes.
					// Workload pods are never scheduled onto control plane nodes, so a host
					// with no worker node present can never actually run the pod that needs
					// this volume; forwarding it to the Supervisor would pin the volume to a
					// host it can never be attached from. Filtering it out here means the
					// remaining (if any) worker-eligible host requirements are honored instead,
					// without requiring every control-plane host to also have a worker node.
					// Scoped to host-local storage (host-scoped topology) only: plain
					// zone-scoped topology requests are unaffected and behave as before.
					filteredPreferred := req.AccessibilityRequirements.Preferred
					if isHostLocalStorageSupportFSSEnabled {
						var err error
						filteredPreferred, err = filterOutControlPlaneOnlyTopologySegments(ctx, c.guestClient,
							req.AccessibilityRequirements.Preferred)
						if err != nil {
							msg := fmt.Sprintf("failed to filter control-plane-only topology segments for pvc "+
								"with name: %s on namespace: %s. Error: %+v",
								supervisorPVCName, c.supervisorNamespace, err)
							return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
						}
					}
					// Reject the request if it carries the VKS host-scoped topology key while the
					// host-local-storage-support FSS/capability is disabled. Silently dropping the
					// host key here would let the volume be provisioned without honoring the
					// topology constraint the guest scheduler required (e.g. a pod already bound to
					// a specific node via WaitForFirstConsumer), which is worse than failing fast.
					// Mirrors the equivalent rejection in pkg/csi/service/wcp/controller.go.
					translatedPreferred := make([]*csi.Topology, 0, len(filteredPreferred))
					for _, t := range filteredPreferred {
						if _, hasHostKey := t.Segments[common.GuestClusterTopologyLabelHost]; hasHostKey &&
							!isHostLocalStorageSupportFSSEnabled {
							msg := fmt.Sprintf("host-local storage policy volume provisioning is not supported "+
								"because the %s capability is disabled, but the requested topology contains the "+
								"key %s, so the host topology constraint cannot be honored",
								common.HostLocalStorageSupportFSS, common.GuestClusterTopologyLabelHost)
							return nil, csifault.CSIUnimplementedFault, status.Error(codes.Unimplemented, msg)
						}
						if isHostLocalStorageAndPodVMV2Enabled {
							// HostLocalStorage + PodVM v2: the host key carries the ESXi host MoID,
							// which the Supervisor resolves directly. Forward it unchanged.
							translatedPreferred = append(translatedPreferred, t)
							continue
						}
						// HostLocalStorage: the host key carries the Supervisor Node name, which the
						// Supervisor expects as kubernetes.io/hostname.
						translatedPreferred = append(translatedPreferred, &csi.Topology{
							Segments: translateTopologyHostKey(t.Segments, common.GuestClusterTopologyLabelHost,
								corev1.LabelHostname, true),
						})
					}
					// Generate volume topology requirement annotation.
					topologyAnnotation, err := generateGuestClusterRequestedTopologyJSON(translatedPreferred)
					if err != nil {
						msg := fmt.Sprintf("failed to generate accessibility topology for pvc with name: %s "+
							"on namespace: %s from supervisorCluster. Error: %+v",
							supervisorPVCName, c.supervisorNamespace, err)
						return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
					}
					annotations[common.AnnGuestClusterRequestedTopology] = topologyAnnotation
				}
				if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.ImprovedVolumeVisibility) {
					guestPvcAnnotJSON, err := json.Marshal(guestPvcAnnot)
					if err != nil {
						log.Errorf("failed to marshal guest cluster annotation: %+v", err)
					} else {
						annotations[common.AnnKeyGuestClusterPvc] = string(guestPvcAnnotJSON)
					}
				}

				// Add CnsVolumeFinalizer to Supervisor PVC only if the supervisor also removes it on
				// guest cluster deletion (see IsSVPVCSnapshotFinalizerAddEnabled).
				finalizers := []string{}
				if commonco.IsSVPVCSnapshotFinalizerAddEnabled(ctx, commonco.ContainerOrchestratorUtility) {
					finalizers = append(finalizers, cnsoperatortypes.CNSVolumeFinalizer)
				}

				if isLinkedCloneRequest && commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
					common.LinkedCloneSupportFSS) {
					labels[common.LinkedClonePVCLabel] = "true"
				}
				claim := getPersistentVolumeClaimSpecWithStorageClass(supervisorPVCName, c.supervisorNamespace,
					diskSize, supervisorStorageClass, getAccessMode(accessMode), annotations, labels, finalizers,
					volumeSnapshotName, isLinkedCloneRequest)
				if supervisorVACName != "" {
					claim.Spec.VolumeAttributesClassName = &supervisorVACName
				}
				log.Debugf("PVC claim spec is %+v", spew.Sdump(claim))
				pvc, err = c.supervisorClient.CoreV1().PersistentVolumeClaims(c.supervisorNamespace).Create(
					ctx, claim, metav1.CreateOptions{})
				if err != nil {
					msg := fmt.Sprintf("failed to create pvc with name: %s on namespace: %s in supervisorCluster. Error: %+v",
						supervisorPVCName, c.supervisorNamespace, err)
					log.Error(msg)
					if isStorageQuotaWebhookDenial(err) {
						quotaErr := storageQuotaDeniedError("Volume creation", "PVC "+pvcNamespace+"/"+pvcName,
							c.supervisorNamespace, supervisorStorageClass, diskSize, err)
						// Events are best effort, so also record the reason on the guest PVC.
						setGuestPVCProvisioningError(ctx, c.guestClient, pvcNamespace, pvcName,
							storageQuotaDeniedAnnotation(err))
						return nil, csifault.CSIInternalFault, quotaErr
					}
					return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
				}
			} else {
				msg := fmt.Sprintf("failed to get pvc with name: %s on namespace: %s from supervisorCluster. Error: %+v",
					supervisorPVCName, c.supervisorNamespace, err)
				log.Error(msg)
				return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
			}
		} else if IsVsanFileVolumeServiceEnabled && isFileVolumeRequest && !isLinkedCloneRequest {
			c.refreshFVSAnnotations(ctx, pvcNamespace, pvcName, req.Name[4:], supervisorPVCName)
		}
		isBound, boundPVC, err := isPVCInSupervisorClusterBound(ctx, c.supervisorClient,
			pvc, time.Duration(getProvisionTimeoutInMin(ctx))*time.Minute)
		if !isBound {
			unboundMsg := fmt.Sprintf("failed to wait for the supervisor PVC to become bound: %v", err)
			msg := unboundMsg + fmt.Sprintf(". Ask the vSphere administrator to check the events on the supervisor PVC "+
				"%s/%s", c.supervisorNamespace, pvc.Name)
			log.Error(msg)
			eventList, err := c.supervisorClient.CoreV1().Events(c.supervisorNamespace).List(ctx,
				metav1.ListOptions{
					FieldSelector:        "involvedObject.name=" + pvc.Name,
					ResourceVersion:      pvc.ResourceVersion,
					ResourceVersionMatch: metav1.ResourceVersionMatchNotOlderThan,
				})
			if err != nil {
				log.Errorf("Unable to fetch events for pvc %q/%q from supervisor cluster with err: %+v",
					c.supervisorNamespace, pvc.Name, err)
				return nil, csifault.CSIInternalFault, status.Errorf(codes.Internal,
					"%s. Additionally, could not read the supervisor PVC events: %v", unboundMsg, err)
			}

			var failureMessage string
			for _, svcPvcEvent := range eventList.Items {
				if svcPvcEvent.Type == corev1.EventTypeWarning {
					failureMessage = svcPvcEvent.Message
					break
				}
			}

			if failureMessage != "" {
				msg = fmt.Sprintf("%s. Last warning event on the supervisor PVC: %s", msg, failureMessage)
			}

			log.Errorf("Last observed events on the pvc %q/%q in supervisor cluster: %+v",
				c.supervisorNamespace, pvc.Name, spew.Sdump(eventList.Items))
			// Note: Set the return code to codes.DeadlineExceeded if PVC is still not bound
			// to indicate that the volume provisioning has timed out
			// so that external-provisioner will keep retrying and won't leave
			// orphan volumes behind.
			return nil, csifault.CSIInternalFault, status.Error(codes.DeadlineExceeded, msg)
		}
		attributes := make(map[string]string)
		if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.FileVolume) && isFileVolumeRequest {
			attributes[common.AttributeDiskType] = common.DiskTypeFileVolume
		} else {
			attributes[common.AttributeDiskType] = common.DiskTypeBlockVolume
		}

		if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.ImprovedVolumeVisibility) {
			guestPvcAnnot[common.GuestClusterAnnotKeyVolumeName] = boundPVC.Spec.VolumeName
			err := patchSupervisorPVCAnnotation(ctx, c.supervisorClient, guestPvcAnnot, supervisorPVCName, c.supervisorNamespace)
			if err != nil {
				log.Error("failed to patch supervisor PVC annotation: %v", err.Error())
			}
		}

		// When CNS cannot create the linked clone that the guest PVC asks for, the supervisor creates a full clone and
		// records that on the supervisor PVC, which keeps its linked clone annotation. The volume is then not a linked
		// clone, and its PV must not carry the linked clone attribute: it would block deleting the VolumeSnapshot that
		// the full clone was created from, for as long as the PV exists.
		//
		// Copy the record to the guest PVC, which also keeps its linked clone annotation: the guest webhooks that refuse
		// to expand a linked clone PVC, or to create a linked clone from a snapshot of one, read the guest PVC.
		//
		// If it cannot be copied, fail the request, but not with a final code: the supervisor PVC is bound, and
		// external-provisioner does not retry, nor delete the volume, after a final one, which would leave the supervisor
		// volume behind. If there is no PVC to copy it to, the PVC was deleted: carry on, the provisioner deletes the
		// volume when it cannot create the PV.
		//
		if isLinkedCloneRequest && common.IsLinkedCloneFallback(boundPVC) {
			log.Infof("CreateVolume: the supervisor created a full clone for the linked clone request of PVC %s/%s, "+
				"not adding the linked clone attribute to the volume", pvcNamespace, pvcName)
			recorded, err := common.UpdateGuestPVCLinkedCloneFallback(ctx, c.guestClient, pvcNamespace, pvcName,
				strings.TrimPrefix(req.Name, "pvc-"), "", true)
			if err != nil {
				msg := fmt.Sprintf("the supervisor created a full clone for the linked clone request of PVC %s/%s, "+
					"but this could not be recorded on the PVC. Error: %+v", pvcNamespace, pvcName, err)
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCode(log, codes.Unavailable, msg)
			}
			if !recorded {
				log.Warnf("CreateVolume: the linked clone fallback is not recorded on PVC %s/%s: it was deleted, or "+
					"replaced by another PVC", pvcNamespace, pvcName)
			}
			isLinkedCloneRequest = false
		}

		if isLinkedCloneRequest {
			// Add a linked clone attribute to PV to be able to determine the volume is a LinkedClone even if the PVC
			// is deleted.
			volumeSnapshotUID, err := commonco.ContainerOrchestratorUtility.
				GetLinkedCloneVolumeSnapshotSourceUUID(ctx, pvcName, pvcNamespace)
			if err != nil {
				msg := fmt.Sprintf("failed to get linked clone name: %s on namespace: %s source volumesnapshot. "+
					"Error: %+v", pvcName, pvcNamespace, err)
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCode(log, codes.Internal, msg)
			}
			attributes[common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID] = volumeSnapshotUID
		}

		resp := &csi.CreateVolumeResponse{
			Volume: &csi.Volume{
				VolumeId:      supervisorPVCName,
				CapacityBytes: int64(volSizeMB * common.MbInBytes),
				VolumeContext: attributes,
			},
		}

		// Set the Snapshot VolumeContentSource in the CreateVolumeResponse
		if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.BlockVolumeSnapshot) &&
			volumeSnapshotName != "" {
			resp.Volume.ContentSource = &csi.VolumeContentSource{
				Type: &csi.VolumeContentSource_Snapshot{
					Snapshot: &csi.VolumeContentSource_SnapshotSource{
						SnapshotId: volumeSnapshotName,
					},
				},
			}
		}

		// Calculate node affinity terms for topology aware provisioning.
		var accessibleTopologies []map[string]string
		if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.TKGsHA) &&
			req.AccessibilityRequirements != nil &&
			c.topologyEnabled &&
			(commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.WorkloadDomainIsolationFSS) ||
				!isFileVolumeRequest) {
			// Retrieve the latest version of the PVC
			pvc, err = c.supervisorClient.CoreV1().PersistentVolumeClaims(c.supervisorNamespace).Get(
				ctx, supervisorPVCName, metav1.GetOptions{})
			if err != nil {
				msg := fmt.Sprintf("failed to get pvc with name: %s on namespace: %s from supervisorCluster. "+
					"Error: %+v", supervisorPVCName, c.supervisorNamespace, err)
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCode(log, codes.Internal, msg)
			}
			// Generate accessible topologies for volume.
			accessibleTopologies, err = generateVolumeAccessibleTopologyFromPVCAnnotation(pvc)
			if err != nil {
				msg := fmt.Sprintf("failed to generate volume accessible topology for pvc with name: %s on "+
					"namespace: %s from supervisorCluster requirements with err: %+v",
					pvc.Name, c.supervisorNamespace, err)
				return nil, csifault.CSIInternalFault, logger.LogNewErrorCode(log, codes.Internal, msg)
			}
			log.Infof("Volume %q created is accessible from zones: %+v", supervisorPVCName,
				accessibleTopologies)

			// Add topology segments to the CreateVolumeResponse. The hostname key is always
			// translated back to the VKS host key when present, regardless of the current
			// host-local-storage-support FSS/capability state: by this point the volume's host
			// pinning in CNS (if any) is already a committed fact, so dropping the key here
			// (e.g. on an idempotent retry against an already-bound PVC, or if the
			// FSS/capability was toggled off after the volume was created) would misrepresent
			// it and could let Kubernetes schedule the pod where the volume can't attach.
			// A HostLocalStorage + PodVM v2 volume already carries the host MoID under the VKS
			// host key (see generateVolumeAccessibleTopologyFromPVCAnnotation), so the
			// translation leaves it unchanged.
			for _, topoSegments := range accessibleTopologies {
				volumeTopology := &csi.Topology{
					Segments: translateTopologyHostKey(topoSegments, corev1.LabelHostname,
						common.GuestClusterTopologyLabelHost, true),
				}
				resp.Volume.AccessibleTopology = append(resp.Volume.AccessibleTopology, volumeTopology)
			}
		}
		// Volume is created, remove the provisioning error recorded by an earlier attempt, if any.
		clearGuestPVCProvisioningError(ctx, c.guestClient, pvcNamespace, pvcName)
		return resp, "", nil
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
	log.Debugf("CreateVolume response: %+v", resp)
	return resp, err
}

// DeleteVolume is deleting CNS Volume specified in DeleteVolumeRequest
func (c *controller) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (
	*csi.DeleteVolumeResponse, error) {

	start := time.Now()
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	volumeType := prometheus.PrometheusUnknownVolumeType

	deleteVolumeInternal := func() (
		*csi.DeleteVolumeResponse, string, error) {
		log.Infof("DeleteVolume: called with args: %+v", logger.RedactCSIRequest(req))
		// TODO: If the err is returned by invoking CNS API, then faultType should be
		// populated by the underlying layer.
		// If the request failed due to validate the request, "csi.fault.InvalidArgument" will be return.
		// If thr reqeust failed due to object not found, "csi.fault.NotFound" will be return.
		// For all other cases, the faultType will be set to "csi.fault.Internal" for now.
		// Later we may need to define different csi faults.
		var err error
		err = validateGuestClusterDeleteVolumeRequest(ctx, req)
		if err != nil {
			msg := fmt.Sprintf("Validation for Delete Volume Request: %+v has failed. Error: %+v",
				logger.RedactCSIRequest(req), err)
			log.Error(msg)
			return nil, csifault.CSIInvalidArgumentFault, err
		}
		if IsGuestNFSVolumeID(req.VolumeId) {
			volumeType = prometheus.PrometheusFileVolumeType
			return c.deleteGuestNFSVolume(ctx, req)
		}
		// Retrieve Supervisor PVC
		svPVC, err := c.supervisorClient.CoreV1().PersistentVolumeClaims(c.supervisorNamespace).Get(
			ctx, req.VolumeId, metav1.GetOptions{})
		if err != nil {
			if errors.IsNotFound(err) {
				log.Debugf("PVC: %q not found in the Supervisor cluster. Assuming the volume is already deleted.",
					req.VolumeId)
				return &csi.DeleteVolumeResponse{}, "", nil
			}
			msg := fmt.Sprintf("failed to retrieve supervisor PVC %q in %q namespace. Error: %+v",
				req.VolumeId, c.supervisorNamespace, err)
			log.Error(msg)
			return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
		}
		volumeType = prometheus.PrometheusBlockVolumeType
		if isFileVolumeAccessMode(svPVC.Spec.AccessModes) {
			volumeType = prometheus.PrometheusFileVolumeType
		}
		// Always remove the CNS finalizer before deleting the Supervisor PVC, if present.
		// This is not gated by FSS: the finalizer may have been added earlier (older TKR, or before
		// an FSS change), and leaving it would block the delete.
		for i, finalizer := range svPVC.ObjectMeta.Finalizers {
			if finalizer == cnsoperatortypes.CNSVolumeFinalizer {
				log.Infof("Removing %q finalizer from PersistentVolumeClaim with name: %q on namespace: %q",
					cnsoperatortypes.CNSVolumeFinalizer, svPVC.Name, svPVC.Namespace)
				original := svPVC.DeepCopy()
				svPVC.ObjectMeta.Finalizers = slices.Delete(svPVC.ObjectMeta.Finalizers, i, i+1)

				// Create controller-runtime client for patching
				supervisorRuntimeClient, err := client.New(c.restClientConfig, client.Options{})
				if err != nil {
					msg := fmt.Sprintf("failed to create controller-runtime client for supervisor cluster. Error: %+v", err)
					log.Error(msg)
					return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
				}

				// Patch the instance after removing finalizer
				err = k8s.PatchObject(ctx, supervisorRuntimeClient, original, svPVC)
				if err != nil {
					msg := fmt.Sprintf("failed to patch supervisor PVC %q in %q namespace. Error: %+v",
						req.VolumeId, c.supervisorNamespace, err)
					log.Error(msg)
					return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
				}
				break
			}
		}

		// Delete Supervisor PVC
		err = c.supervisorClient.CoreV1().PersistentVolumeClaims(c.supervisorNamespace).Delete(
			ctx, req.VolumeId, *metav1.NewDeleteOptions(0))
		if err != nil {
			if errors.IsNotFound(err) {
				log.Debugf("PVC: %q not found in the Supervisor cluster. Assuming this volume to be deleted.",
					req.VolumeId)
				return &csi.DeleteVolumeResponse{}, "", nil
			}
			msg := fmt.Sprintf("DeleteVolume Request: %+v has failed. Error: %+v", logger.RedactCSIRequest(req), err)
			log.Error(msg)
			return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
		}

		// Wait for PVC to be deleted from supervisor cluster
		err = common.WaitForPVCDeleted(ctx, c.supervisorClient,
			req.VolumeId, c.supervisorNamespace,
			time.Duration(getProvisionTimeoutInMin(ctx))*time.Minute)
		if err != nil {
			msg := fmt.Sprintf("persistentVolumeClaim: %s on namespace: %s in supervisor cluster was not deleted. "+
				"Error: %+v", req.VolumeId, c.supervisorNamespace, err)
			log.Error(msg)
			return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
		}
		log.Infof("DeleteVolume: Volume deleted successfully. VolumeID: %q", req.VolumeId)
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

// ControllerPublishVolume attaches a volume to the Node VM.
// volume id and node name is retrieved from ControllerPublishVolumeRequest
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

		// Check whether the request is for a block or file volume
		isFileVolumeRequest := common.IsFileVolumeRequest(ctx, []*csi.VolumeCapability{req.GetVolumeCapability()})

		err := validateGuestClusterControllerPublishVolumeRequest(ctx, req)
		if err != nil {
			msg := fmt.Sprintf("ControllerPublishVolume request for volume %q and node %q is invalid: %v",
				req.VolumeId, req.NodeId, err)
			log.Error(msg)
			return nil, csifault.CSIInvalidArgumentFault, status.Error(codes.Internal, msg)
		}

		// A guest NFS volume (see createGuestNFSVolume) is not a Supervisor PVC: the node mounts
		// it directly, so nothing is attached and the Supervisor must not be consulted.
		if IsGuestNFSVolumeID(req.GetVolumeId()) {
			volumeType = prometheus.PrometheusFileVolumeType
			return publishGuestNFSVolume(ctx, req)
		}
		if err := unprefixedGuestNFSVolumeError(ctx, req.GetVolumeId(), req.GetVolumeContext()); err != nil {
			return nil, csifault.CSIInvalidArgumentFault, err
		}

		// File volumes support
		if isFileVolumeRequest {
			volumeType = prometheus.PrometheusFileVolumeType
			// Check the feature state for file volume support
			if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.FileVolume) {
				// Feature is disabled on the cluster
				return nil, csifault.CSIInternalFault,
					status.Error(codes.InvalidArgument,
						"File volume is not supported because the File Volume feature is disabled on this cluster. "+
							"Check the File Volume feature state in the CSI feature-states ConfigMap and enable it "+
							"if file volumes are required")
			}
			return controllerPublishForFileVolume(ctx, req, c)
		}
		volumeType = prometheus.PrometheusBlockVolumeType
		// Block volumes support
		return controllerPublishForBlockVolume(ctx, req, c)
	}

	resp, faultType, err := controllerPublishVolumeInternal()
	if err != nil {
		log.Debugf("controllerPublishVolumeInternal: returns fault %q for volume %q", faultType, req.VolumeId)
		if csifault.IsNonStorageFault(faultType) {
			faultType = csifault.AddCsiNonStoragePrefix(ctx, faultType)
		}
		log.Errorf("Operation failed, reporting failure status to Prometheus."+
			" Operation Type: %q, Volume Type: %q, Fault Type: %q",
			prometheus.PrometheusAttachVolumeOpType, volumeType, faultType)
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusAttachVolumeOpType,
			prometheus.PrometheusFailStatus, faultType).Observe(time.Since(start).Seconds())
	} else {
		log.Infof("Volume %q attached successfully to node %q", req.VolumeId, req.NodeId)
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusAttachVolumeOpType,
			prometheus.PrometheusPassStatus, faultType).Observe(time.Since(start).Seconds())
	}
	return resp, err
}

// waitBeforeVMPatchRetry pauses for the next exponential-backoff-with-jitter
// step before retrying a VirtualMachine patch that failed (typically an
// optimistic-concurrency conflict). The delay is clamped to the time left
// until deadline, so the caller still gets one final attempt at the deadline
// rather than giving up up to a full backoff step early. It returns false,
// without necessarily sleeping the full delay, if ctx is done or deadline has
// already passed; callers should treat that the same as a timeout.
func waitBeforeVMPatchRetry(ctx context.Context, backoff *wait.Backoff, deadline time.Time) bool {
	log := logger.GetLogger(ctx)
	delay := backoff.Step()
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return false
	}
	delay = min(delay, remaining)
	log.Debugf("backing off %v before retrying VirtualMachine patch", delay)
	select {
	case <-time.After(delay):
		return true
	case <-ctx.Done():
		return false
	}
}

// ctxErrorCode maps ctx's own error to the matching gRPC code, or returns
// fallback when ctx is still live.
func ctxErrorCode(ctx context.Context, fallback codes.Code) codes.Code {
	switch ctx.Err() {
	case context.Canceled:
		return codes.Canceled
	case context.DeadlineExceeded:
		return codes.DeadlineExceeded
	}
	return fallback
}

// vmPatchRetryStoppedError reports why controllerPublishForBlockVolume/
// controllerUnpublishForBlockVolume gave up on their VirtualMachine patch
// retry loop. waitBeforeVMPatchRetry collapses "ctx was canceled or hit its
// own deadline while backing off" and "our internal retry deadline was
// reached" into a single false return, so the caller must consult ctx.Err()
// here to tell them apart, the same way vmWatchClosedError (above) does:
// reporting a cancelled or caller-timed-out RPC with a "timed out after N
// minute(s)" message describing our own internal budget would be misleading.
func vmPatchRetryStoppedError(ctx context.Context, action, volumeID, vmName string) (string, error) {
	log := logger.GetLogger(ctx)
	code := ctxErrorCode(ctx, codes.DeadlineExceeded)
	var msg string
	switch ctx.Err() {
	case context.Canceled:
		msg = fmt.Sprintf("context was canceled while trying to %s volume %q to virtualmachine %q spec",
			action, volumeID, vmName)
	case context.DeadlineExceeded:
		msg = fmt.Sprintf("context deadline exceeded while trying to %s volume %q to virtualmachine %q spec",
			action, volumeID, vmName)
	default:
		msg = fmt.Sprintf("timed out after %d minute(s) trying to %s volume %q to virtualmachine %q spec",
			getAttacherTimeoutInMin(ctx), action, volumeID, vmName)
	}
	log.Error(msg)
	return csifault.CSIInternalFault, status.Error(code, msg)
}

// removeVolumeFromVMSpec removes volumeID from the VirtualMachine's
// Spec.Volumes if it is present, retrying until deadline on patch conflicts.
// It is a no-op (returns nil) when the VirtualMachine is gone or the volume is
// not in the spec, so it is safe to call speculatively.
//
// This is only called once the attach is known to be unwanted - the
// VolumeAttachment that requested it no longer exists. Removing the entry then
// mirrors what ControllerUnpublishVolume would have done, and is the only way
// to stop vm-operator from continuing to reconcile an attach that nothing in
// Kubernetes is left to detach.
func removeVolumeFromVMSpec(ctx context.Context, c *controller, vmKey types.NamespacedName,
	volumeID string, deadline time.Time) error {
	log := logger.GetLogger(ctx)
	backoff := vmPatchRetryBackoff
	for {
		virtualMachine, _, err := utils.GetVirtualMachine(ctx, vmKey, c.vmOperatorClient)
		if err != nil {
			if errors.IsNotFound(err) {
				log.Infof("VirtualMachine %q not found, nothing to remove for volume %q", vmKey.Name, volumeID)
				return nil
			}
			return err
		}
		oldVirtualMachine := virtualMachine.DeepCopy()
		found := false
		for index, volume := range virtualMachine.Spec.Volumes {
			if volume.Name == volumeID {
				virtualMachine.Spec.Volumes = append(virtualMachine.Spec.Volumes[:index],
					virtualMachine.Spec.Volumes[index+1:]...)
				found = true
				break
			}
		}
		if !found {
			log.Infof("Volume %q is not present in virtualmachine %q spec, nothing to remove",
				volumeID, vmKey.Name)
			return nil
		}
		err = utils.PatchVirtualMachine(ctx, c.vmOperatorClient, virtualMachine, oldVirtualMachine)
		if err == nil {
			log.Infof("Removed volume %q from virtualmachine %q spec", volumeID, vmKey.Name)
			return nil
		}
		log.Errorf("failed to remove volume %q from virtualmachine %q spec. Err: %v",
			volumeID, vmKey.Name, err)
		if !waitBeforeVMPatchRetry(ctx, &backoff, deadline) {
			// If ctx itself was canceled or hit its own deadline, that - not
			// the last patch conflict - is why we're giving up; report it so
			// callers/logs see the real reason rather than a stale conflict.
			if ctxErr := ctx.Err(); ctxErr != nil {
				return fmt.Errorf("gave up removing volume %q from virtualmachine %q spec: %w",
					volumeID, vmKey.Name, ctxErr)
			}
			return err
		}
	}
}

// controllerPublishForBlockVolume is a helper mthod for handling ControllerPublishVolume request for Block volumes
func controllerPublishForBlockVolume(ctx context.Context, req *csi.ControllerPublishVolumeRequest, c *controller) (
	*csi.ControllerPublishVolumeResponse, string, error) {
	log := logger.GetLogger(ctx)
	var isVolumePresentInSpec, isVolumeAttached bool
	var diskUUID string
	var err error

	virtualMachine := &vmoperatortypes.VirtualMachine{}
	vmKey := types.NamespacedName{
		Namespace: c.supervisorNamespace,
		Name:      req.NodeId,
	}

	timeoutSeconds := int64(getAttacherTimeoutInMin(ctx) * 60)
	timeout := time.Now().Add(time.Duration(timeoutSeconds) * time.Second)
	backoff := vmPatchRetryBackoff
	for {
		virtualMachine, _, err = utils.GetVirtualMachine(
			ctx, vmKey, c.vmOperatorClient)
		if err != nil {
			msg := fmt.Sprintf("failed to get VirtualMachines for the node: %q. Error: %+v", req.NodeId, err)
			log.Error(msg)
			return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
		}
		// Check if volume is already present in the virtualMachine.Spec.Volumes
		for _, volume := range virtualMachine.Spec.Volumes {
			if volume.PersistentVolumeClaim != nil && volume.Name == req.VolumeId {
				log.Infof("Volume %q is already present in the virtualMachine.Spec.Volumes", volume.Name)
				isVolumePresentInSpec = true
				break
			}
		}
		if isVolumePresentInSpec {
			break
		}
		// Create a patch for the VM prior to modifying it with the new volumes.
		oldVirtualMachine := virtualMachine.DeepCopy()
		// Volume is not present in the virtualMachine.Spec.Volumes, so adding
		// volume in the spec and patching virtualMachine instance.
		vmvolumes := vmoperatortypes.VirtualMachineVolume{
			Name: req.VolumeId,
			VirtualMachineVolumeSource: vmoperatortypes.VirtualMachineVolumeSource{
				PersistentVolumeClaim: &vmoperatortypes.PersistentVolumeClaimVolumeSource{
					PersistentVolumeClaimVolumeSource: corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: req.VolumeId,
					},
				},
			},
		}
		virtualMachine.Spec.Volumes = append(virtualMachine.Spec.Volumes, vmvolumes)
		// Adding the volume to VirtualMachine.Spec.Volumes records the attach as
		// desired state, which vm-operator keeps reconciling until it succeeds -
		// including after this RPC has given up and reported failure. Confirm the
		// attach is still requested before writing it, so that a request which
		// became stale while we were retrying cannot leave the volume attached
		// with no VolumeAttachment left to drive its detach.
		if !c.isAttachStillRequested(ctx, req.VolumeId, req.NodeId) {
			msg := fmt.Sprintf("attach of volume %q to node %q was abandoned and not added to the spec of "+
				"virtualmachine %q because it is no longer requested (the VolumeAttachment was deleted "+
				"while the request was in progress)", req.VolumeId, req.NodeId, virtualMachine.Name)
			log.Error(msg)
			return nil, csifault.CSIInternalFault, status.Error(codes.FailedPrecondition, msg)
		}
		// Issue a patch with the modified VM against the patch created above.
		if err := utils.PatchVirtualMachine(ctx, c.vmOperatorClient, virtualMachine, oldVirtualMachine); err == nil {
			break
		} else {
			log.Errorf("failed to update virtualmachine. Err: %v", err)
		}
		if !waitBeforeVMPatchRetry(ctx, &backoff, timeout) {
			faultType, err := vmPatchRetryStoppedError(ctx, "add", req.VolumeId, virtualMachine.Name)
			return nil, faultType, err
		}
		virtualMachine = &vmoperatortypes.VirtualMachine{}
	}

	for _, volume := range virtualMachine.Status.Volumes {
		if volume.Name == req.VolumeId && volume.Attached && volume.DiskUUID != "" {
			diskUUID = volume.DiskUUID
			isVolumeAttached = true
			log.Infof("Volume %q is already attached in the virtualMachine.Spec.Volumes. Disk UUID: %q",
				volume.Name, volume.DiskUUID)
			break
		}
	}
	// volume is not attached, so wait until volume is attached and DiskUuid is set
	if !isVolumeAttached {
		watchVirtualMachine, err := c.vmWatcher.WatchWithContext(ctx, metav1.ListOptions{
			FieldSelector:  fields.SelectorFromSet(fields.Set{"metadata.name": string(virtualMachine.Name)}).String(),
			TimeoutSeconds: &timeoutSeconds,
		})
		if err != nil {
			msg := fmt.Sprintf("failed to watch virtualMachine %q with Error: %v", virtualMachine.Name, err)
			log.Error(msg)
			return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
		}
		defer watchVirtualMachine.Stop()

		// The volume is already recorded in VirtualMachine.Spec.Volumes at this
		// point, so the pre-patch guard can no longer help: if the VolumeAttachment
		// disappears while we wait, nothing is left to issue ControllerUnpublishVolume
		// and vm-operator would keep reconciling the attach forever. Re-check
		// periodically and undo our own spec entry if the attach became stale.
		staleCheck := time.NewTicker(attachStillRequestedCheckInterval)
		defer staleCheck.Stop()

		// Watch all update events made on VirtualMachine instance until volume.DiskUuid is set
		for diskUUID == "" {
			// blocking wait for update event
			log.Debugf("waiting for update on virtualmachine: %q", virtualMachine.Name)
			var event watch.Event
			select {
			case <-staleCheck.C:
				if c.isAttachStillRequested(ctx, req.VolumeId, req.NodeId) {
					continue
				}
				msg := fmt.Sprintf("attach of volume %q to node %q is no longer requested while waiting for it "+
					"to be attached, removing it from virtualmachine %q spec",
					req.VolumeId, req.NodeId, virtualMachine.Name)
				log.Error(msg)
				// Run the cleanup on a context detached from the RPC's: if the
				// RPC was canceled, the stale volume must still be removed or
				// it stays attached with no VolumeAttachment to drive detach.
				// The context outlives the loop deadline by a grace period so the
				// final attempt waitBeforeVMPatchRetry allows at cleanupDeadline
				// does not run on an already-expired context.
				cleanupDeadline := time.Now().Add(removeStaleVolumeTimeout)
				cleanupCtx, cleanupCancel := context.WithDeadline(context.WithoutCancel(ctx),
					cleanupDeadline.Add(removeStaleVolumeGracePeriod))
				rmErr := removeVolumeFromVMSpec(cleanupCtx, c, vmKey, req.VolumeId, cleanupDeadline)
				cleanupCancel()
				if rmErr != nil {
					// If the RPC's ctx was canceled or hit its own deadline,
					// report that - not codes.Internal - so the sidecar sees a
					// cancelled or timed-out request rather than a server-side
					// failure.
					code := ctxErrorCode(ctx, codes.Internal)
					return nil, csifault.CSIInternalFault, status.Errorf(code,
						"%s. Failed to remove it, volume may stay attached: %v", msg, rmErr)
				}
				return nil, csifault.CSIInternalFault, status.Error(codes.FailedPrecondition, msg)
			case event = <-watchVirtualMachine.ResultChan():
			}
			if event.Type == watch.Error {
				faultType, err := vmWatchErrorEventError(ctx, "attach", virtualMachine.Name, event.Object)
				return nil, faultType, err
			}
			vm, ok := event.Object.(*vmoperatortypes.VirtualMachine)
			if !ok {
				faultType, err := vmWatchClosedError(ctx, "attach", virtualMachine.Name)
				return nil, faultType, err
			}
			if vm.Name != virtualMachine.Name {
				log.Debugf("Observed vm name: %q, expecting vm name: %q, volumeID: %q",
					vm.Name, virtualMachine.Name, req.VolumeId)
				continue
			}
			log.Debugf("observed update on virtualmachine: %q. checking if disk UUID is set for volume: %q ",
				virtualMachine.Name, req.VolumeId)
			for _, volume := range vm.Status.Volumes {
				if volume.Name == req.VolumeId {
					if volume.Attached && volume.DiskUUID != "" && volume.Error == "" {
						diskUUID = volume.DiskUUID
						log.Infof("observed disk UUID %q is set for the volume %q on virtualmachine %q",
							volume.DiskUUID, volume.Name, vm.Name)
					} else {
						if volume.Error != "" {
							msg := fmt.Sprintf("attaching volume %q to virtualmachine %q failed with error %q",
								volume.Name, vm.Name, volume.Error)
							log.Error(msg)
							return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
						}
					}
					break
				}
			}
			if diskUUID == "" {
				log.Debugf("disk UUID is not set for volume: %q ", req.VolumeId)
			}
		}
		log.Debugf("disk UUID %v is set for the volume: %q ", diskUUID, req.VolumeId)
	}

	// return PublishContext with diskUUID of the volume attached to node.
	publishInfo := make(map[string]string)
	publishInfo[common.AttributeDiskType] = common.DiskTypeBlockVolume
	publishInfo[common.AttributeFirstClassDiskUUID] = common.FormatDiskUUID(diskUUID)
	resp := &csi.ControllerPublishVolumeResponse{
		PublishContext: publishInfo,
	}
	log.Infof("ControllerPublishVolume: Volume attached successfully %q", req.VolumeId)
	return resp, "", nil
}

// controllerPublishForFileVolume is a helper mthod for handling ControllerPublishVolume request for File volumes
func controllerPublishForFileVolume(ctx context.Context, req *csi.ControllerPublishVolumeRequest, c *controller) (
	*csi.ControllerPublishVolumeResponse, string, error) {
	log := logger.GetLogger(ctx)
	if IsVsanFileVolumeServiceEnabled {
		svPVC, err := c.supervisorClient.CoreV1().PersistentVolumeClaims(c.supervisorNamespace).Get(
			ctx, req.VolumeId, metav1.GetOptions{})
		if err != nil {
			if errors.IsNotFound(err) {
				msg := fmt.Sprintf("supervisor PVC %q not found in namespace %q", req.VolumeId, c.supervisorNamespace)
				log.Error(msg)
				return nil, csifault.CSINotFoundFault, status.Error(codes.NotFound, msg)
			}
			msg := fmt.Sprintf("failed to retrieve supervisor PVC %q in namespace %q. Error: %+v",
				req.VolumeId, c.supervisorNamespace, err)
			log.Error(msg)
			return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
		}
		// FVS-backed supervisor volumes skip CnsFileAccessConfig: the NFS export is reachable
		// across the VPC without per-VM ACLs. The legacy guest file path would create that CR
		// for attach ACLs, which is unnecessary and incorrect for File Volume Service volumes.
		if common.IsFVSPersistentVolumeClaim(svPVC) {
			return ControllerPublishForFileVolumeServiceVolume(ctx, req, svPVC)
		}
	}
	// Build the CnsFileAccessConfig instance name and namespace
	cnsFileAccessConfigInstance := &cnsfileaccessconfigv1alpha1.CnsFileAccessConfig{}
	cnsFileAccessConfigInstanceName := req.NodeId + "-" + req.VolumeId
	cnsFileAccessConfigInstanceKey := types.NamespacedName{
		Namespace: c.supervisorNamespace,
		Name:      cnsFileAccessConfigInstanceName,
	}

	// Check whether the CnsFileAccessConfig instance exist in the supervisor cluster
	if err := c.cnsOperatorClient.Get(ctx, cnsFileAccessConfigInstanceKey, cnsFileAccessConfigInstance); err != nil {
		if !errors.IsNotFound(err) {
			// Get() on the CnsFileAccessConfig instance failed with different error
			msg := fmt.Sprintf("failed to get CnsFileAccessConfig instance: %q/%q. Error: %+v",
				c.supervisorNamespace, cnsFileAccessConfigInstance.Name, err)
			log.Error(msg)
			return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
		}
		// Create the CnsFileAccessConfig instance since it is not found
		cnsFileAccessConfigInstance = &cnsfileaccessconfigv1alpha1.CnsFileAccessConfig{
			ObjectMeta: metav1.ObjectMeta{
				Name:      cnsFileAccessConfigInstanceName,
				Namespace: c.supervisorNamespace},
			Spec: cnsfileaccessconfigv1alpha1.CnsFileAccessConfigSpec{
				VMName:  req.NodeId,
				PvcName: req.VolumeId,
			},
		}
		log.Debugf("Creating CnsFileAccessConfig instance: %+v", cnsFileAccessConfigInstance)
		log.Infof("Creating CnsFileAccessConfig instance with name: %q", cnsFileAccessConfigInstance.Name)
		if err := c.cnsOperatorClient.Create(ctx, cnsFileAccessConfigInstance); err != nil {
			msg := fmt.Sprintf("failed to create cnsFileAccessConfig: %q/%q. Error: %v",
				c.supervisorNamespace, cnsFileAccessConfigInstance.Name, err)
			log.Error(msg)
			return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
		}
	}
	log.Debugf("Found CnsFileAccessConfig: %q/%q", c.supervisorNamespace, cnsFileAccessConfigInstance.Name)
	if cnsFileAccessConfigInstance.DeletionTimestamp != nil {
		// When deletionTimestamp is set, CnsOperator is in the process of
		// removing access for this IP. When that operation is successful, the
		// instance will be deleted. In a subsequent retry, a new instance will
		// be created.
		msg := fmt.Sprintf("cnsFileAccessConfigInstance %q/%q is getting deleted. "+
			"A new instance will be created in the subsequent ControllerPublishVolume request",
			c.supervisorNamespace, cnsFileAccessConfigInstance.Name)
		log.Error(msg)
		return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
	}
	publishInfo := make(map[string]string)
	// Verify if the CnsFileAccessConfig instance has status with done set to true and error is empty
	if cnsFileAccessConfigInstance.Status.Done && cnsFileAccessConfigInstance.Status.Error == "" {
		for key, value := range cnsFileAccessConfigInstance.Status.AccessPoints {
			if key == common.Nfsv4AccessPointKey {
				publishInfo[common.Nfsv4AccessPoint] = value
				break
			}
		}
		publishInfo[common.AttributeDiskType] = common.DiskTypeFileVolume
		resp := &csi.ControllerPublishVolumeResponse{
			PublishContext: publishInfo,
		}
		log.Infof("ControllerPublishVolume: Volume %q attached successfully on the node: %q", req.VolumeId, req.NodeId)
		return resp, "", nil
	}
	cnsFileAccessConfigWatcher, err := k8s.NewCnsFileAccessConfigWatcher(ctx, c.restClientConfig, c.supervisorNamespace)
	if err != nil {
		msg := fmt.Sprintf("failed to create cnsFileAccessConfigWatcher. Error: %+v", err)
		log.Error(msg)
		return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
	}
	// Attacher timeout, default is set to 4 minutes
	timeoutSeconds := int64(getAttacherTimeoutInMin(ctx) * 60)
	// Adding watch on the CnsFileAccessConfig instance to register for updates
	watchCnsFileAccessConfig, err := cnsFileAccessConfigWatcher.WatchWithContext(ctx, metav1.ListOptions{
		FieldSelector:   fields.SelectorFromSet(fields.Set{"metadata.name": cnsFileAccessConfigInstance.Name}).String(),
		ResourceVersion: cnsFileAccessConfigInstance.ResourceVersion,
		TimeoutSeconds:  &timeoutSeconds,
	})
	if err != nil {
		msg := fmt.Sprintf("failed to watch cnsfileaccessconfig %q with Error: %v", cnsFileAccessConfigInstance.Name, err)
		log.Error(msg)
		return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
	}
	defer watchCnsFileAccessConfig.Stop()
	var cnsFileAccessConfigInstanceErr string
	// Watch all update events made on CnsFileAccessConfig instance until accessPoints is set
	for {
		log.Debugf("Waiting for update on cnsfileaccessconfigs: %q", cnsFileAccessConfigInstance.Name)
		event := <-watchCnsFileAccessConfig.ResultChan()
		cnsfileaccessconfig, ok := event.Object.(*cnsfileaccessconfigv1alpha1.CnsFileAccessConfig)
		if !ok {
			msg := fmt.Sprintf("failed or timed out waiting for CnsFileAccessConfig instance %q to become ready. "+
				"Last seen error on the instance: %q. Ask the vSphere administrator to check the "+
				"CnsFileAccessConfig status and the Supervisor CSI driver logs",
				cnsFileAccessConfigInstance.Name, cnsFileAccessConfigInstanceErr)
			log.Error(msg)
			return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
		}
		if cnsfileaccessconfig.Name != cnsFileAccessConfigInstanceName {
			log.Debugf("Observed cnsFileAccessConfig instance name: %q, expecting cnsFileAccessConfig instance name: %q",
				cnsfileaccessconfig.Name, cnsFileAccessConfigInstanceName)
			continue
		}
		// Check if SV PVC Name match with VolumeId from the request
		if cnsfileaccessconfig.Spec.PvcName != req.VolumeId {
			log.Debugf("Observed SV PVC Name: %q, expecting SV PVC Name: %q",
				cnsfileaccessconfig.Spec.PvcName, req.VolumeId)
			continue
		}
		// Check if VM name in the cnsfileaccessconfig instance match with NodeId from the request
		if cnsfileaccessconfig.Spec.VMName != req.NodeId {
			log.Debugf("Observed vm name: %q, expecting vm name: %q", cnsfileaccessconfig.Spec.VMName, req.NodeId)
			continue
		}
		log.Debugf("Observed an update on cnsfileaccessconfig: %+v", cnsfileaccessconfig)
		if cnsfileaccessconfig.Status.Done && cnsfileaccessconfig.Status.Error == "" &&
			cnsfileaccessconfig.DeletionTimestamp == nil {
			// Check if the updated instance has the AccessPoints
			for key, value := range cnsfileaccessconfig.Status.AccessPoints {
				if key == common.Nfsv4AccessPointKey {
					publishInfo[common.AttributeDiskType] = common.DiskTypeFileVolume
					publishInfo[common.Nfsv4AccessPoint] = value
					break
				}
			}
			if _, ok := publishInfo[common.Nfsv4AccessPoint]; ok {
				log.Debugf("Found Nfsv4AccessPoint in publishInfo. publishInfo=%+v", publishInfo)
				break
			}
		}
		cnsFileAccessConfigInstanceErr = cnsfileaccessconfig.Status.Error
	}
	resp := &csi.ControllerPublishVolumeResponse{
		PublishContext: publishInfo,
	}
	log.Infof("ControllerPublishVolume: Volume %q attached successfully on the node: %q", req.VolumeId, req.NodeId)
	return resp, "", nil
}

// ControllerUnpublishVolume detaches a volume from the Node VM.
// volume id and node name is retrieved from ControllerUnpublishVolumeRequest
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

		err := validateGuestClusterControllerUnpublishVolumeRequest(ctx, req)
		if err != nil {
			msg := fmt.Sprintf("Validation for UnpublishVolume Request: %+v has failed. Error: %v",
				logger.RedactCSIRequest(req), err)
			log.Error(msg)
			return nil, csifault.CSIInvalidArgumentFault, err
		}

		if IsGuestNFSVolumeID(req.GetVolumeId()) {
			volumeType = prometheus.PrometheusFileVolumeType
			return unpublishGuestNFSVolume(ctx, req)
		}

		attachment, err := c.getUnpublishAttachment(ctx, req)
		if err != nil {
			log.Error(err.Error())
			return nil, csifault.CSIInternalFault, status.Error(codes.Internal, err.Error())
		}
		log.Debugf("ControllerUnpublishVolume: volumeId=%q nodeId=%q attachmentKind=%v",
			req.VolumeId, req.NodeId, attachment.kind)
		volumeType = attachment.kind.volumeType()
		return c.unpublishAttachment(ctx, req, attachment)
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
		log.Infof("Volume %q detached successfully from node %q.", req.VolumeId, req.NodeId)
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, prometheus.PrometheusDetachVolumeOpType,
			prometheus.PrometheusPassStatus, faultType).Observe(time.Since(start).Seconds())
	}
	return resp, err
}

// `:detaching` suffix is added by VM Operator to the volume name in the VM status
// that is in the process of being detached.
// removeDetachingSuffixFromVolumeName removes the suffix from the volume name.
func removeDetachingSuffixFromVolumeName(volumeName string) string {
	return strings.TrimSuffix(volumeName, ":detaching")
}

// isFileVolumeAccessMode reports whether accessModes is a file volume's, the access-mode check
// shared by DeleteVolume and ControllerUnpublishVolume.
func isFileVolumeAccessMode(accessModes []corev1.PersistentVolumeAccessMode) bool {
	for _, mode := range accessModes {
		if mode == corev1.ReadWriteMany || mode == corev1.ReadOnlyMany {
			return true
		}
	}
	return false
}

// controllerUnpublishForBlockVolume is helper method to handle ControllerPublishVolume for Block volumes
func controllerUnpublishForBlockVolume(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest, c *controller) (
	*csi.ControllerUnpublishVolumeResponse, string, error) {
	log := logger.GetLogger(ctx)
	virtualMachine := &vmoperatortypes.VirtualMachine{}
	vmKey := types.NamespacedName{
		Namespace: c.supervisorNamespace,
		Name:      req.NodeId,
	}
	var err error
	timeoutSeconds := int64(getAttacherTimeoutInMin(ctx) * 60)
	timeout := time.Now().Add(time.Duration(timeoutSeconds) * time.Second)
	backoff := vmPatchRetryBackoff
	for {
		virtualMachine, _, err = utils.GetVirtualMachine(
			ctx, vmKey, c.vmOperatorClient)
		if err != nil {
			if errors.IsNotFound(err) {
				log.Infof("VirtualMachine %s/%s not found. Assuming volume %s was detached.",
					c.supervisorNamespace, req.NodeId, req.VolumeId)
				return &csi.ControllerUnpublishVolumeResponse{}, "", nil
			}
			msg := fmt.Sprintf("failed to get VirtualMachines for node: %q. Error: %+v", req.NodeId, err)
			log.Error(msg)
			return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
		}
		log.Debugf("Found VirtualMachine for node: %q.", req.NodeId)
		oldVirtualMachine := virtualMachine.DeepCopy()
		for index, volume := range virtualMachine.Spec.Volumes {
			if volume.Name == req.VolumeId {
				log.Debugf("Removing volume %q from VirtualMachine %q", volume.Name, virtualMachine.Name)
				virtualMachine.Spec.Volumes = append(virtualMachine.Spec.Volumes[:index],
					virtualMachine.Spec.Volumes[index+1:]...)
				err = utils.PatchVirtualMachine(ctx, c.vmOperatorClient, virtualMachine, oldVirtualMachine)
				break
			}
		}
		if err == nil {
			break
		} else {
			log.Errorf("failed to update virtualmachine. Err: %v", err)
		}
		if !waitBeforeVMPatchRetry(ctx, &backoff, timeout) {
			faultType, err := vmPatchRetryStoppedError(ctx, "remove", req.VolumeId, virtualMachine.Name)
			return nil, faultType, err
		}
		virtualMachine = &vmoperatortypes.VirtualMachine{}
	}
	isVolumePresentInVMStatus := false
	for _, volume := range virtualMachine.Status.Volumes {
		name := removeDetachingSuffixFromVolumeName(volume.Name)
		if name == req.VolumeId {
			isVolumePresentInVMStatus = true
		}
	}
	if !isVolumePresentInVMStatus {
		log.Infof("ControllerUnpublishVolume: Volume %q not found in VM %q status field. Assuming it's already detached",
			req.VolumeId, req.NodeId)
	} else {
		// Watch virtual machine object and wait for volume name to be removed from the status field.
		watchVirtualMachine, err := c.vmWatcher.WatchWithContext(ctx, metav1.ListOptions{
			FieldSelector:  fields.SelectorFromSet(fields.Set{"metadata.name": string(virtualMachine.Name)}).String(),
			TimeoutSeconds: &timeoutSeconds,
		})
		if err != nil {
			msg := fmt.Sprintf("failed to watch VirtualMachine %q with Error: %v", virtualMachine.Name, err)
			log.Error(msg)
			return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
		}
		if watchVirtualMachine == nil {
			msg := fmt.Sprintf("watchVirtualMachine for %q is nil", virtualMachine.Name)
			log.Error(msg)
			return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)

		}
		defer watchVirtualMachine.Stop()

		// Loop until the volume is removed from virtualmachine status
		isVolumeDetached := false
		for !isVolumeDetached {
			log.Debugf("Waiting for update on VirtualMachine: %q", virtualMachine.Name)
			// Block on update events
			event := <-watchVirtualMachine.ResultChan()
			if event.Type == watch.Error {
				faultType, err := vmWatchErrorEventError(ctx, "detach", virtualMachine.Name, event.Object)
				return nil, faultType, err
			}
			vm, ok := event.Object.(*vmoperatortypes.VirtualMachine)
			if !ok {
				faultType, err := vmWatchClosedError(ctx, "detach", virtualMachine.Name)
				return nil, faultType, err
			}
			if vm.Name != virtualMachine.Name {
				log.Debugf("Observed vm name: %q, expecting vm name: %q, volumeID: %q",
					vm.Name, virtualMachine.Name, req.VolumeId)
				continue
			}
			switch event.Type {
			case watch.Added, watch.Modified:
				isVolumeDetached = true
				for _, volume := range vm.Status.Volumes {
					name := removeDetachingSuffixFromVolumeName(volume.Name)
					if name == req.VolumeId {
						log.Debugf("Volume %q still exists in VirtualMachine %q status", volume.Name, virtualMachine.Name)
						isVolumeDetached = false
						if volume.Attached && volume.Error != "" {
							msg := fmt.Sprintf("failed to detach volume %q from VirtualMachine %q with Error: %v",
								volume.Name, virtualMachine.Name, volume.Error)
							log.Error(msg)
							return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
						}
						break
					}
				}
			case watch.Deleted:
				log.Infof("VirtualMachine %s/%s deleted. Assuming volume %s was detached.",
					c.supervisorNamespace, req.NodeId, req.VolumeId)
				isVolumeDetached = true
			}
		}
	}
	log.Infof("ControllerUnpublishVolume: Volume detached successfully %q", req.VolumeId)
	return &csi.ControllerUnpublishVolumeResponse{}, "", nil
}

// controllerUnpublishForFileVolume deletes the CnsFileAccessConfig CR found by getUnpublishAttachment and
// waits for it to be removed.
func controllerUnpublishForFileVolume(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest, c *controller,
	cnsFileAccessConfigInstance *cnsfileaccessconfigv1alpha1.CnsFileAccessConfig) (
	*csi.ControllerUnpublishVolumeResponse, string, error) {
	log := logger.GetLogger(ctx)

	cnsFileAccessConfigInstanceName := req.NodeId + "-" + req.VolumeId
	// Adding watch on the CnsFileAccessConfig instance to register for updates
	cnsFileAccessConfigWatcher, err := k8s.NewCnsFileAccessConfigWatcher(ctx, c.restClientConfig, c.supervisorNamespace)
	if err != nil {
		msg := fmt.Sprintf("failed to create cnsFileAccessConfigWatcher. Error: %+v", err)
		log.Error(msg)
		return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
	}
	// Attach/Detach timeout, default is set to 4 minutes
	timeoutSeconds := int64(getAttacherTimeoutInMin(ctx) * 60)
	watchCnsFileAccessConfig, err := cnsFileAccessConfigWatcher.WatchWithContext(ctx, metav1.ListOptions{
		FieldSelector:   fields.SelectorFromSet(fields.Set{"metadata.name": cnsFileAccessConfigInstanceName}).String(),
		ResourceVersion: cnsFileAccessConfigInstance.ResourceVersion,
		TimeoutSeconds:  &timeoutSeconds,
	})
	if err != nil {
		msg := fmt.Sprintf("failed to watch cnsFileAccessConfig instance %q/%q with Error: %v",
			c.supervisorNamespace, cnsFileAccessConfigInstanceName, err)
		log.Error(msg)
		return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
	}
	defer watchCnsFileAccessConfig.Stop()
	if err := c.cnsOperatorClient.Delete(ctx, &cnsfileaccessconfigv1alpha1.CnsFileAccessConfig{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cnsFileAccessConfigInstanceName,
			Namespace: c.supervisorNamespace,
		},
	}); err != nil {
		if errors.IsNotFound(err) {
			log.Infof("ControllerUnpublishVolume: CnsFileAccessConfig instance %q/%q already deleted. "+
				"Returning success for the detach operation", c.supervisorNamespace, cnsFileAccessConfigInstanceName)
			return &csi.ControllerUnpublishVolumeResponse{}, "", nil
		}
		msg := fmt.Sprintf("failed to delete CnsFileAccessConfig instance: %q/%q. Error: %+v",
			c.supervisorNamespace, cnsFileAccessConfigInstanceName, err)
		log.Error(msg)
		return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
	}
	var cnsFileAccessConfigInstanceErr string
	isCnsFileAccessConfigInstanceDeleted := false
	// Watch all update events made on CnsFileAccessConfig instance until Deleted
	// event or a timeout occurs on the cnsfileaccessconfig instance.
	for !isCnsFileAccessConfigInstanceDeleted {
		log.Debugf("waiting for update on cnsfileaccessconfigs: %q", cnsFileAccessConfigInstanceName)
		event := <-watchCnsFileAccessConfig.ResultChan()
		cnsfileaccessconfig, ok := event.Object.(*cnsfileaccessconfigv1alpha1.CnsFileAccessConfig)
		if !ok {
			msg := fmt.Sprintf("failed or timed out waiting for CnsFileAccessConfig instance %q/%q to be deleted. "+
				"Last seen error on the instance: %q", c.supervisorNamespace, cnsFileAccessConfigInstanceName,
				cnsFileAccessConfigInstanceErr)
			log.Error(msg)
			return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
		}
		if cnsfileaccessconfig.Name != cnsFileAccessConfigInstanceName {
			log.Debugf("Observed CnsFileAccessConfig instance name: %q, expecting CnsFileAccessConfig instance name: %q",
				cnsfileaccessconfig.Name, cnsFileAccessConfigInstanceName)
			continue
		}
		// Check if SV PVC Name ain the cnsfileaccessconfig instance match with VolumeId from the request
		if cnsfileaccessconfig.Spec.PvcName != req.VolumeId {
			log.Debugf("Observed SV PVC Name: %q, expecting SV PVC Name: %q",
				cnsfileaccessconfig.Spec.PvcName, req.VolumeId)
			continue
		}
		// Check if VM name in the cnsfileaccessconfig instance match with NodeId from the request
		if cnsfileaccessconfig.Spec.VMName != req.NodeId {
			log.Debugf("Observed vm name: %q, expecting vm name: %q", cnsfileaccessconfig.Spec.VMName, req.NodeId)
			continue
		}
		if event.Type == "DELETED" {
			isCnsFileAccessConfigInstanceDeleted = true
		}
		cnsFileAccessConfigInstanceErr = cnsfileaccessconfig.Status.Error
	}
	log.Infof("ControllerUnpublishVolume: Volume detached successfully %q", req.VolumeId)
	return &csi.ControllerUnpublishVolumeResponse{}, "", nil
}

// ControllerExpandVolume expands a volume.
// volume id and size is retrieved from ControllerExpandVolumeRequest
func (c *controller) ControllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (
	*csi.ControllerExpandVolumeResponse, error) {
	start := time.Now()
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	volumeType := prometheus.PrometheusUnknownVolumeType

	controllerExpandVolumeInternal := func() (
		*csi.ControllerExpandVolumeResponse, string, error) {
		log.Infof("ControllerExpandVolume: called with args %+v", logger.RedactCSIRequest(req))
		// TODO: If the err is returned by invoking CNS API, then faultType should be
		// populated by the underlying layer.
		// If the request failed due to validate the request, "csi.fault.InvalidArgument" will be return.
		// If thr reqeust failed due to object not found, "csi.fault.NotFound" will be return.
		// For all other cases, the faultType will be set to "csi.fault.Internal" for now.
		// Later we may need to define different csi faults.

		err := validateGuestClusterControllerExpandVolumeRequest(ctx, req)
		if err != nil {
			return nil, csifault.CSIInvalidArgumentFault, err
		}

		if IsGuestNFSVolumeID(req.GetVolumeId()) {
			volumeType = prometheus.PrometheusFileVolumeType
			return expandGuestNFSVolume(ctx, req)
		}

		volumeID := req.GetVolumeId()
		volSizeBytes := int64(req.GetCapacityRange().GetRequiredBytes())

		// Retrieve Supervisor PVC early so we can dispatch on volume type.
		svPVC, err := c.supervisorClient.CoreV1().PersistentVolumeClaims(c.supervisorNamespace).Get(
			ctx, volumeID, metav1.GetOptions{})
		if err != nil {
			msg := fmt.Sprintf("failed to retrieve supervisor PVC %q in %q namespace. Error: %+v",
				volumeID, c.supervisorNamespace, err)
			log.Error(msg)
			return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
		}

		// FVS-backed file volumes are expanded by patching the supervisor PVC and
		// waiting for status.capacity to converge; the FVS controller drives the
		// underlying NFS share resize. NodeExpansionRequired is false for NFS.
		// unlike wcp, here we are checking if the volume is FVS-backed by checking the storage class name.
		// This is safe because the reserved vsan-file-service-policy* storage classes can only back FVS
		// volumes: the Supervisor rejects them in CreateVolume unless it provisions through FVS, so a
		// legacy "file:<uuid>" volume never has a supervisor PVC with one of these classes.
		if IsVsanFileVolumeServiceEnabled && common.IsFVSPersistentVolumeClaim(svPVC) {
			volumeType = prometheus.PrometheusFileVolumeType
			return controllerExpandForFileVolume(ctx, req, svPVC, c)
		}

		// Legacy vSAN file service volumes follow the same flow: the supervisor
		// CSI driver expands the CNS file share when the supervisor PVC grows,
		// and status.capacity is updated once the resize completes.
		// Gated by the LegacyVsanFileShareExpansion FSS; without it file volumes are rejected as before.
		if common.IsFileVolumeRequest(ctx, []*csi.VolumeCapability{req.GetVolumeCapability()}) {
			if common.IsFVSPersistentVolumeClaim(svPVC) ||
				!commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.LegacyVsanFileShareExpansion) {
				return nil, csifault.CSIInvalidArgumentFault,
					logger.LogNewErrorCode(log, codes.Unimplemented,
						"volume expansion is only supported for block volume type")
			}
			// Multi-node raw block volumes are not NFS shares and remain unsupported.
			if _, ok := req.GetVolumeCapability().GetAccessType().(*csi.VolumeCapability_Block); ok {
				return nil, csifault.CSIInvalidArgumentFault,
					logger.LogNewErrorCode(log, codes.Unimplemented,
						"volume expansion is not supported for multi-node raw block volumes")
			}
			volumeType = prometheus.PrometheusFileVolumeType
			return controllerExpandForFileVolume(ctx, req, svPVC, c)
		}

		volumeType = prometheus.PrometheusBlockVolumeType

		if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.OnlineVolumeExtend) {
			vmList, err := utils.ListVirtualMachines(ctx, c.vmOperatorClient, c.supervisorNamespace)
			if err != nil {
				msg := fmt.Sprintf("failed to list virtualmachines with error: %+v", err)
				log.Error(msg)
				return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
			}

			for _, vmInstance := range vmList.Items {
				for _, vmVolume := range vmInstance.Status.Volumes {
					if vmVolume.Name == volumeID && vmVolume.Attached {
						msg := fmt.Sprintf("cannot expand volume %q while it is attached to a node: only offline "+
							"volume expansion is supported. Detach the volume by stopping the workload "+
							"that uses it, then retry", volumeID)
						log.Error(msg)
						return nil, csifault.CSIInvalidArgumentFault, status.Error(codes.FailedPrecondition, msg)
					}
				}
			}
		}

		waitForSvPvcCondition := true
		gcPvcRequestSize := resource.NewQuantity(volSizeBytes, resource.Format(resource.BinarySI))
		svPvcRequestSize := svPVC.Spec.Resources.Requests[corev1.ResourceName(corev1.ResourceStorage)]
		// Check if GC PVC request size is greater than SV PVC request size
		switch (gcPvcRequestSize).Cmp(svPvcRequestSize) {
		case 1:
			// Update requested storage in SV PVC spec
			original := svPVC.DeepCopy()
			svPvcClone := svPVC.DeepCopy()
			svPvcClone.Spec.Resources.Requests[corev1.ResourceName(corev1.ResourceStorage)] = *gcPvcRequestSize

			// Create controller-runtime client for patching
			supervisorRuntimeClient, err := client.New(c.restClientConfig, client.Options{})
			if err != nil {
				msg := fmt.Sprintf("failed to create controller-runtime client for supervisor cluster. Error: %+v", err)
				log.Error(msg)
				return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
			}

			// Make a patch call to SV API server
			log.Infof("Increasing the size of supervisor PVC %s in namespace %s to %s",
				volumeID, c.supervisorNamespace, gcPvcRequestSize.String())
			err = k8s.PatchObject(ctx, supervisorRuntimeClient, original, svPvcClone)
			if err != nil {
				msg := fmt.Sprintf("failed to patch supervisor PVC %q in %q namespace. Error: %+v",
					volumeID, c.supervisorNamespace, err)
				log.Error(msg)
				if isStorageQuotaWebhookDenial(err) {
					return nil, csifault.CSIInternalFault, c.expansionQuotaDenied(ctx, svPVC,
						gcPvcRequestSize.String(), err)
				}
				return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
			}
			svPVC = svPvcClone
		case 0:
			// GC PVC request size is equal to SV PVC request size
			log.Infof("Skipping resize call for supervisor PVC %s in namespace %s as it is already at the requested size",
				volumeID, c.supervisorNamespace)

			// SV PVC is already in FileSystemResizePending condition indicates
			// that SV PV has already been expanded to required size.
			if checkPVCCondition(ctx, svPVC, corev1.PersistentVolumeClaimFileSystemResizePending, gcPvcRequestSize) {
				waitForSvPvcCondition = false
			} else {
				// SV PVC is not in FileSystemResizePending condition and GC PVC request size is equal to SV PVC capacity
				// indicates that SV PVC is already at required size
				if (gcPvcRequestSize).Cmp(svPVC.Status.Capacity[corev1.ResourceName(corev1.ResourceStorage)]) == 0 {
					waitForSvPvcCondition = false
				}
			}
		default:
			// GC PVC request size is lesser than SV PVC request size
			msg := fmt.Sprintf("cannot shrink volume: the Supervisor PVC %s in namespace %s is already %s, "+
				"which is larger than the requested size of %s. Request a size greater than or equal to the "+
				"current size",
				volumeID, c.supervisorNamespace, svPvcRequestSize.String(), gcPvcRequestSize.String())
			log.Error(msg)
			return nil, csifault.CSIInternalFault, status.Error(codes.InvalidArgument, msg)
		}

		if waitForSvPvcCondition {
			// Wait for Supervisor PVC to change status to FilesystemResizePending
			err = checkForSupervisorPVCCondition(ctx, c.supervisorClient, svPVC,
				corev1.PersistentVolumeClaimFileSystemResizePending, gcPvcRequestSize,
				time.Duration(getResizeTimeoutInMin(ctx))*time.Minute)
			if err != nil {
				msg := fmt.Sprintf("failed to expand volume %s in namespace %s of supervisor cluster. Error: %+v",
					volumeID, c.supervisorNamespace, err)
				log.Error(msg)
				return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
			}
		}

		nodeExpansionRequired := true
		// Set NodeExpansionRequired to false for raw block volumes
		if _, ok := req.GetVolumeCapability().GetAccessType().(*csi.VolumeCapability_Block); ok {
			log.Infof("Node Expansion not supported for raw block volume ID %q in namespace %s of supervisor",
				volumeID, c.supervisorNamespace)
			nodeExpansionRequired = false
		}
		resp := &csi.ControllerExpandVolumeResponse{
			CapacityBytes:         volSizeBytes,
			NodeExpansionRequired: nodeExpansionRequired,
		}
		// Volume is expanded, remove the error recorded by an earlier attempt, if any.
		guestPVCNamespace, guestPVCName := guestPVCFromSupervisorPVC(svPVC)
		clearGuestPVCProvisioningError(ctx, c.guestClient, guestPVCNamespace, guestPVCName)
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

// ValidateVolumeCapabilities returns the capabilities of the volume.
func (c *controller) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (
	*csi.ValidateVolumeCapabilitiesResponse, error) {

	log := logger.GetLogger(ctx)
	log.Infof("ValidateVolumeCapabilities: called with args %+v", logger.RedactCSIRequest(req))
	if IsGuestNFSVolumeID(req.GetVolumeId()) {
		return validateGuestNFSVolumeCapabilities(ctx, req)
	}
	volCaps := req.GetVolumeCapabilities()
	var confirmed *csi.ValidateVolumeCapabilitiesResponse_Confirmed
	if err := common.IsValidVolumeCapabilities(ctx, volCaps); err == nil {
		confirmed = &csi.ValidateVolumeCapabilitiesResponse_Confirmed{VolumeCapabilities: volCaps}
	}
	return &csi.ValidateVolumeCapabilitiesResponse{
		Confirmed: confirmed,
	}, nil
}

func (c *controller) GetCapacity(ctx context.Context, req *csi.GetCapacityRequest) (
	*csi.GetCapacityResponse, error) {
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	log.Infof("GetCapacity: called with args %+v", logger.RedactCSIRequest(req))

	// Setting capacity to MaxInt64 for all topologies except for those which have been marked for deletion by VI Admin.
	totalcapacity := int64(math.MaxInt64)
	maxvolumesize := int64(math.MaxInt64)

	if c.topologyEnabled &&
		commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.WorkloadDomainIsolationFSS) {
		zonesMap := commonco.ContainerOrchestratorUtility.GetZonesForNamespace(c.supervisorNamespace)
		if req.AccessibleTopology != nil {
			if zonesMap == nil {
				return nil, logger.LogNewErrorCode(log, codes.Internal, "the guest cluster seems to be topology "+
					"aware but CSI controller could not find zone instances in supervisor cluster.")
			}

			segments := req.AccessibleTopology.GetSegments()
			if _, exists := zonesMap[segments["topology.kubernetes.io/zone"]]; !exists {
				totalcapacity = 0
				maxvolumesize = 0
				log.Infof("Zone %q is either marked for deletion or is not part of the namespace %q. "+
					"Setting capacity to 0.", segments["topology.kubernetes.io/zone"], c.supervisorNamespace)
			}
		} else {
			log.Debug("Not a topology aware guest cluster")
		}
	}

	return &csi.GetCapacityResponse{
		AvailableCapacity: totalcapacity,
		MaximumVolumeSize: &wrapperspb.Int64Value{Value: maxvolumesize},
	}, nil
}

func (c *controller) ControllerGetCapabilities(ctx context.Context, req *csi.ControllerGetCapabilitiesRequest) (
	*csi.ControllerGetCapabilitiesResponse, error) {

	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	log.Infof("ControllerGetCapabilities: called with args %+v", logger.RedactCSIRequest(req))
	var caps []*csi.ControllerServiceCapability

	// Create a local copy of controllerCaps and conditionally append MODIFY_VOLUME
	localControllerCaps := make([]csi.ControllerServiceCapability_RPC_Type, len(controllerCaps))
	copy(localControllerCaps, controllerCaps)

	// MODIFY_VOLUME is only advertised when the VM_PVC_STORAGE_POLICY_MUTABILITY
	// FSS is enabled (which also checks the supervisor capability). This way csi-resizer
	// will not call ControllerModifyVolume against drivers that do not yet support it.
	if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.VMPVCStoragePolicyMutabilityFSS) {
		localControllerCaps = append(localControllerCaps, csi.ControllerServiceCapability_RPC_MODIFY_VOLUME)
	}

	// Advertise both LIST_VOLUMES capabilities together, only when the FSS is on, so
	// external-attacher never calls an RPC we don't implement. The driver re-checks the
	// FSS on every call, but external-attacher reads these capabilities only once at
	// startup, so a change to the FSS reaches it only after the controller pod restarts.
	if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.ListVolumes) {
		localControllerCaps = append(localControllerCaps,
			csi.ControllerServiceCapability_RPC_LIST_VOLUMES,
			csi.ControllerServiceCapability_RPC_LIST_VOLUMES_PUBLISHED_NODES)
	}

	// CLONE_VOLUME is advertised only while the guest-nfs-volume FSS is on, because only guest NFS
	// volumes can be cloned: without it, external-provisioner itself refuses a PVC data source, as
	// it always has for clusters that do not use guest NFS. external-provisioner reads it once at
	// startup, so a change to the FSS reaches it only after the controller pod restarts.
	if isGuestNFSEnabled(ctx) {
		localControllerCaps = append(localControllerCaps, csi.ControllerServiceCapability_RPC_CLONE_VOLUME)
	}

	for _, cap := range localControllerCaps {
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
	start := time.Now()
	volumeType := prometheus.PrometheusBlockVolumeType
	log.Infof("CreateSnapshot: called with args %+v", logger.RedactCSIRequest(req))
	// Snapshots of a guest NFS volume are taken by the vendored driver on the NFS server, not on
	// the Supervisor, so they do not depend on the Supervisor's block volume snapshot feature.
	if IsGuestNFSVolumeID(req.GetSourceVolumeId()) {
		return createGuestNFSSnapshot(ctx, req)
	}
	isBlockVolumeSnapshotWCPEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
		common.BlockVolumeSnapshot)
	if !isBlockVolumeSnapshotWCPEnabled {
		return nil, logger.LogNewErrorCode(log, codes.Unimplemented, "createSnapshot")
	}
	createSnapshotInternal := func() (*csi.CreateSnapshotResponse, error) {
		// Search for supervisor PVC and ensure it exists
		supervisorPVCName := req.SourceVolumeId
		log.Infof("Checking if supervisor PVC %s/%s exists..", c.supervisorNamespace, supervisorPVCName)
		supervisorPVC, err := c.supervisorClient.CoreV1().PersistentVolumeClaims(c.supervisorNamespace).Get(
			ctx, supervisorPVCName, metav1.GetOptions{})
		if err != nil {
			if errors.IsNotFound(err) {
				log.Errorf("the supervisor PVC: %s/%s was not found while attempting to take snapshot",
					c.supervisorNamespace, supervisorPVCName)
			}
			return nil, err
		}
		// Get supervisor VolumeSnapshotClass.
		var supervisorVolumeSnapshotClass string
		for param := range req.Parameters {
			paramName := strings.ToLower(param)
			if paramName == common.AttributeSupervisorVolumeSnapshotClass {
				supervisorVolumeSnapshotClass = req.Parameters[param]
			}
		}
		// Generate the supervisor VolumeSnapshot name
		// Assuming snapshot prefix is "snapshot-"
		supervisorVolumeSnapshotName := c.tanzukubernetesClusterUID + "-" + req.Name[9:]
		log.Infof("Determined VolumeSnapshotClass: %s for the supervisor VolumeSnapshot: %s",
			supervisorVolumeSnapshotClass, supervisorVolumeSnapshotName)
		log.Infof("Looking for VolumeSnapshot %s in supervisor namespace: %s ..",
			supervisorVolumeSnapshotName, c.supervisorNamespace)
		volumeSnapshotName := req.Parameters[common.VolumeSnapshotNameKey]
		volumeSnapshotNamespace := req.Parameters[common.VolumeSnapshotNamespaceKey]
		_, err = c.supervisorSnapshotterClient.SnapshotV1().VolumeSnapshots(c.supervisorNamespace).Get(
			ctx, supervisorVolumeSnapshotName, metav1.GetOptions{})
		if err != nil {
			if errors.IsNotFound(err) {
				// New createSnapshot request on the guest
				// Add "csi.vsphere.guest-initiated-csi-snapshot" annotation on VolumeSnapshot CR in
				// the supervisor cluster to indicate that snapshot creation is initiated from Guest cluster
				annotation := make(map[string]string)
				annotation[common.SupervisorVolumeSnapshotAnnotationKey] = "true"
				if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.ImprovedVolumeVisibility) {
					// The guest-cluster VolumeSnapshotContent name is injected into the
					// CreateSnapshot parameters by the external-snapshotter sidecar running
					// in the guest cluster.
					guestSnapAnnot := common.BuildGuestSnapshotAnnotation(c.tanzukubernetesClusterName,
						volumeSnapshotName, volumeSnapshotNamespace,
						req.Parameters[common.VolumeSnapshotContentNameKey])

					guestSnapAnnotJSON, err := json.Marshal(guestSnapAnnot)
					if err != nil {
						log.Errorf("failed to marshal guest cluster snapshot annotation: %v", err)
					} else {
						annotation[common.AnnKeyGuestClusterSnapshot] = string(guestSnapAnnotJSON)
					}
				}
				labels := make(map[string]string)
				finalizers := []string{}
				// Add TKC label to Supervisor snapshot if SVPVCSnapshotProtectionFinalizer FSS is enabled.
				// Add CnsSnapshotFinalizer only if the supervisor also removes it on guest cluster
				// deletion (see IsSVPVCSnapshotFinalizerAddEnabled).
				if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx,
					common.SVPVCSnapshotProtectionFinalizer) {
					key := fmt.Sprintf("%s/%s", c.tanzukubernetesClusterName, c.guestClusterDist)
					labels[key] = c.tanzukubernetesClusterUID
					if commonco.IsSVPVCSnapshotFinalizerAddEnabled(ctx, commonco.ContainerOrchestratorUtility) {
						finalizers = append(finalizers, cnsoperatortypes.CNSSnapshotFinalizer)
					}
				}
				supVolumeSnapshot := constructVolumeSnapshotWithVolumeSnapshotClass(supervisorVolumeSnapshotName,
					c.supervisorNamespace, supervisorVolumeSnapshotClass, supervisorPVCName, annotation,
					labels, finalizers)
				log.Infof("Supervisosr VolumeSnapshot Spec: %+v", supVolumeSnapshot)
				_, err = c.supervisorSnapshotterClient.SnapshotV1().VolumeSnapshots(
					c.supervisorNamespace).Create(ctx, supVolumeSnapshot, metav1.CreateOptions{})
				if err != nil {
					msg := fmt.Sprintf("failed to create volumesnapshot with name: %s on namespace: %s "+
						"in supervisorCluster. Error: %+v", supervisorVolumeSnapshotName, c.supervisorNamespace, err)
					log.Error(msg)
					if isStorageQuotaWebhookDenial(err) {
						// VolumeSnapshot status.error in the guest cluster retains this message, so no
						// additional annotation is needed.
						sourceSize := supervisorPVC.Spec.Resources.Requests[corev1.ResourceStorage]
						return nil, storageQuotaDeniedError("Snapshot creation",
							"VolumeSnapshot "+volumeSnapshotNamespace+"/"+volumeSnapshotName, c.supervisorNamespace,
							ptr.Deref(supervisorPVC.Spec.StorageClassName, ""), sourceSize.String(), err)
					}
					return nil, status.Error(codes.Internal, msg)
				}
				log.Infof("Successfully created VolumeSnapshot %s/%s on the supervisor cluster",
					c.supervisorNamespace, supervisorVolumeSnapshotName)
			} else {
				msg := fmt.Sprintf("failed to get volumesnapshot with name: %s on "+
					"namespace: %s in supervisorCluster. Error: %+v",
					supervisorVolumeSnapshotName, c.supervisorNamespace, err)
				log.Error(msg)
				return nil, status.Error(codes.Internal, msg)
			}
		}
		// Wait for VolumeSnapshot to be ready to use
		isReady, vs, err := common.IsVolumeSnapshotReady(ctx, c.supervisorSnapshotterClient,
			supervisorVolumeSnapshotName, c.supervisorNamespace,
			time.Duration(getSnapshotTimeoutInMin(ctx))*time.Minute)
		if !isReady {
			msg := fmt.Sprintf("volumesnapshot: %s on namespace: %s in supervisor cluster was not Ready. "+
				"Error: %+v", supervisorVolumeSnapshotName, c.supervisorNamespace, err)
			log.Error(msg)
			// Note: Set the return code to codes.DeadlineExceeded if VolumeSnapshot is still not ready
			// to indicate that the snapshot creation has timed out
			// so that external-snapshotter will keep retrying and won't leave
			// orphan snapshots behind.
			return nil, status.Error(codes.DeadlineExceeded, msg)
		}
		// Extract the fcd-id + snapshot-id annotation from the supervisor volumesnapshot CR
		snapshotID := vs.Annotations[common.VolumeSnapshotInfoKey]

		// Mirror the change-id annotation from the Supervisor VolumeSnapshot to the guest cluster
		// VolumeSnapshot so the guest cluster exposes the same vSphere change-id and
		// backup tooling can consume it without needing Supervisor access.
		// TODO: Add logic to set the change-id annotation later once available if it is not present yet.
		guestAnnotations := map[string]string{common.VolumeSnapshotInfoKey: snapshotID}
		if changeID, ok := vs.Annotations[common.VolumeSnapshotChangeIDKey]; ok && changeID != "" {
			guestAnnotations[common.VolumeSnapshotChangeIDKey] = changeID
		} else {
			log.Infof("Supervisor VolumeSnapshot %s/%s does not yet have annotation %s; "+
				"guest VolumeSnapshot %s/%s will be annotated with change-id later once available",
				c.supervisorNamespace, supervisorVolumeSnapshotName, common.VolumeSnapshotChangeIDKey,
				volumeSnapshotNamespace, volumeSnapshotName)
		}

		log.Infof("Attempting to annotate Guest volumesnapshot %s/%s with %v",
			volumeSnapshotNamespace, volumeSnapshotName, guestAnnotations)
		annotated, err := commonco.ContainerOrchestratorUtility.AnnotateVolumeSnapshot(ctx, volumeSnapshotName,
			volumeSnapshotNamespace, guestAnnotations)
		if err != nil || !annotated {
			log.Warnf("The snapshot: %s was created successfully, but failed to annotate volumesnapshot %s/%s"+
				" with annotations %v. Error: %v", snapshotID, volumeSnapshotNamespace,
				volumeSnapshotName, guestAnnotations, err)
		}
		snapshotCreateTimeInProto := timestamppb.New(vs.Status.CreationTime.Time)
		snapshotSize := vs.Status.RestoreSize.Value()
		createSnapshotResponse := &csi.CreateSnapshotResponse{
			Snapshot: &csi.Snapshot{
				SizeBytes:      snapshotSize,
				SnapshotId:     supervisorVolumeSnapshotName,
				SourceVolumeId: req.SourceVolumeId,
				CreationTime:   snapshotCreateTimeInProto,
				ReadyToUse:     true,
			},
		}
		return createSnapshotResponse, nil
	}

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
	start := time.Now()
	volumeType := prometheus.PrometheusBlockVolumeType
	log.Infof("DeleteSnapshot: called with args %+v", logger.RedactCSIRequest(req))
	if IsGuestNFSVolumeID(req.GetSnapshotId()) {
		return deleteGuestNFSSnapshot(ctx, req)
	}
	isBlockVolumeSnapshotWCPEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.BlockVolumeSnapshot)
	if !isBlockVolumeSnapshotWCPEnabled {
		return nil, logger.LogNewErrorCode(log, codes.Unimplemented, "deleteSnapshot")
	}
	deleteSnapshotInternal := func() (*csi.DeleteSnapshotResponse, error) {
		csiSnapshotID := req.GetSnapshotId()
		// Retrieve the supervisor volumesnapshot
		supervisorVolumeSnapshotName := req.SnapshotId
		supervisorVolumeSnapshot, err := c.supervisorSnapshotterClient.SnapshotV1().
			VolumeSnapshots(c.supervisorNamespace).Get(ctx, supervisorVolumeSnapshotName, metav1.GetOptions{})
		if err != nil {
			if errors.IsNotFound(err) {
				log.Infof("The supervisor volumesnapshot %s/%s was not found in the supervisor cluster, "+
					"assuming successful delete", c.supervisorNamespace, supervisorVolumeSnapshotName)
			} else {
				msg := fmt.Sprintf("failed to retrieve the supervisor volumesnapshot %s/%s, Error: %+v",
					c.supervisorNamespace, supervisorVolumeSnapshotName, err)
				log.Error(msg)
				return nil, status.Error(codes.Internal, msg)
			}
		}
		// Always remove the CNS finalizer before deleting the Supervisor VolumeSnapshot, if present.
		// This is not gated by FSS: the finalizer may have been added earlier (older TKR, or before
		// an FSS change), and leaving it would block the delete.
		for i, finalizer := range supervisorVolumeSnapshot.ObjectMeta.Finalizers {
			if finalizer == cnsoperatortypes.CNSSnapshotFinalizer {
				log.Infof("Removing %q finalizer from VolumeSnapshot with name: %q on namespace: %q",
					cnsoperatortypes.CNSSnapshotFinalizer, supervisorVolumeSnapshotName, c.supervisorNamespace)
				supervisorVolumeSnapshot.ObjectMeta.Finalizers =
					slices.Delete(supervisorVolumeSnapshot.ObjectMeta.Finalizers, i, i+1)
				// Update the instance after removing finalizer
				_, err = c.supervisorSnapshotterClient.SnapshotV1().VolumeSnapshots(c.supervisorNamespace).
					Update(ctx, supervisorVolumeSnapshot, metav1.UpdateOptions{})
				if err != nil {
					msg := fmt.Sprintf("failed to update supervisor VolumeSnapshot %q in %q namespace. Error: %+v",
						supervisorVolumeSnapshotName, c.supervisorNamespace, err)
					log.Error(msg)
					return nil, status.Error(codes.Internal, msg)
				}
				break
			}
		}
		log.Infof("Found the supervisor volumesnapshot %s/%s on the supervisor cluster",
			supervisorVolumeSnapshot.Namespace, supervisorVolumeSnapshot.Name)
		err = c.supervisorSnapshotterClient.SnapshotV1().VolumeSnapshots(c.supervisorNamespace).Delete(
			ctx, supervisorVolumeSnapshotName, *metav1.NewDeleteOptions(0))
		if err != nil {
			if errors.IsNotFound(err) {
				log.Infof("The supervisor volumesnapshot %s/%s was not found in the supervisor cluster "+
					"while deleting it, assuming successful delete",
					c.supervisorNamespace, supervisorVolumeSnapshotName)
				return &csi.DeleteSnapshotResponse{}, nil
			}
			msg := fmt.Sprintf("failed to delete the supervisor volumesnapshot %s/%s, Error: %+v",
				c.supervisorNamespace, supervisorVolumeSnapshotName, err)
			log.Error(msg)
			return nil, status.Error(codes.Internal, msg)
		}

		// Wait for VolumeSnapshot to be deleted from supervisor cluster
		err = common.WaitForVolumeSnapshotDeleted(ctx, c.supervisorSnapshotterClient,
			supervisorVolumeSnapshotName, c.supervisorNamespace,
			time.Duration(getSnapshotTimeoutInMin(ctx))*time.Minute)
		if err != nil {
			msg := fmt.Sprintf("volumeSnapshot: %s on namespace: %s in supervisor cluster was not deleted. "+
				"Error: %+v", supervisorVolumeSnapshotName, c.supervisorNamespace, err)
			log.Error(msg)
			return nil, status.Error(codes.Internal, msg)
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
	start := time.Now()
	volumeType := prometheus.PrometheusBlockVolumeType
	log.Infof("ListSnapshots: called with args %+v", logger.RedactCSIRequest(req))
	if IsGuestNFSVolumeID(req.GetSnapshotId()) || IsGuestNFSVolumeID(req.GetSourceVolumeId()) {
		return listGuestNFSSnapshots(ctx, req)
	}
	isBlockVolumeSnapshotEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.BlockVolumeSnapshot)
	if !isBlockVolumeSnapshotEnabled {
		return nil, logger.LogNewErrorCode(log, codes.Unimplemented, "listSnapshot")
	}
	listSnapshotsInternal := func() (*csi.ListSnapshotsResponse, error) {
		log.Infof("ListSnapshots: called with args %+v", logger.RedactCSIRequest(req))
		maxEntries := common.QuerySnapshotLimit
		if req.MaxEntries != 0 {
			log.Warnf("Specifying MaxEntries in ListSnapshotRequest is not supported,"+
				" will return %d entries", maxEntries)
			// TODO: Support specifying max entries when result pagination is supported.
			// maxEntries = int64(req.MaxEntries)
		}
		log.Infof("Setting the max entries to %d", maxEntries)
		// Within the Guest:
		// snapshotID: supervisor volumesnapshot name
		// volumeID: supervisor PVC name
		snapshotID := req.SnapshotId
		volumeID := req.SourceVolumeId
		var entries []*csi.ListSnapshotsResponse_Entry
		if snapshotID != "" {
			vs, err := c.supervisorSnapshotterClient.SnapshotV1().VolumeSnapshots(c.supervisorNamespace).Get(
				ctx, snapshotID, metav1.GetOptions{})
			if err != nil {
				msg := fmt.Sprintf("failed to get volumesnapshot with name: %s on namespace: %s from "+
					"Supervisor Cluster. Error: %+v", snapshotID, c.supervisorNamespace, err)
				log.Error(msg)
				return nil, status.Error(codes.Internal, msg)
			}
			entry := constructListSnapshotEntry(*vs)
			entries = append(entries, entry)
		} else if volumeID != "" {
			// Retrieve all the snapshots for the specific volume
			vsList, err := c.supervisorSnapshotterClient.SnapshotV1().VolumeSnapshots(c.supervisorNamespace).
				List(ctx, metav1.ListOptions{})
			if err != nil {
				return nil, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to retrieve all the volumesnapshot objects from supervisor cluster %s", c.supervisorNamespace)
			}
			for _, vs := range vsList.Items {
				supPVCName := *vs.Spec.Source.PersistentVolumeClaimName
				if supPVCName == volumeID {
					entry := constructListSnapshotEntry(vs)
					entries = append(entries, entry)
				}
			}
		} else {
			vsList, err := c.supervisorSnapshotterClient.SnapshotV1().VolumeSnapshots(c.supervisorNamespace).
				List(ctx, metav1.ListOptions{})
			if err != nil {
				return nil, logger.LogNewErrorCodef(log, codes.Internal,
					"failed to retrieve all the volumesnapshot objects from supervisor cluster %s", c.supervisorNamespace)
			}
			for _, vs := range vsList.Items {
				entry := constructListSnapshotEntry(vs)
				entries = append(entries, entry)
			}
		}
		resp := &csi.ListSnapshotsResponse{
			Entries: entries,
		}
		return resp, nil
	}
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

func (c *controller) ControllerGetVolume(ctx context.Context, req *csi.ControllerGetVolumeRequest) (
	*csi.ControllerGetVolumeResponse, error) {
	return nil, status.Error(codes.Unimplemented,
		"ControllerGetVolume is not supported by the vSphere CSI guest controller")
}

func (c *controller) ControllerModifyVolume(ctx context.Context, req *csi.ControllerModifyVolumeRequest) (
	*csi.ControllerModifyVolumeResponse, error) {

	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	log.Infof("ControllerModifyVolume: called with args %+v", logger.RedactCSIRequest(req))

	// FSS gate: check if VM_PVC_STORAGE_POLICY_MUTABILITY FSS is enabled
	if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.VMPVCStoragePolicyMutabilityFSS) {
		return nil, logger.LogNewErrorCode(log, codes.Unimplemented,
			"ControllerModifyVolume is not supported: VM_PVC_STORAGE_POLICY_MUTABILITY FSS is not enabled")
	}

	// Validate volumeID
	volumeID := req.GetVolumeId()
	if volumeID == "" {
		return nil, logger.LogNewErrorCode(log, codes.InvalidArgument, "Volume ID must be provided")
	}
	// A guest NFS volume has no Supervisor PVC whose VolumeAttributesClass could be changed.
	// InvalidArgument lets external-resizer mark the modification infeasible instead of retrying.
	if IsGuestNFSVolumeID(volumeID) {
		return nil, logger.LogNewErrorCodef(log, codes.InvalidArgument,
			"ControllerModifyVolume is not supported for guest NFS volume %q", volumeID)
	}

	// Resolve the target supervisor VAC from mutable_parameters, which csi-resizer sources from the
	// parameters of the target guest VolumeAttributesClass. This matches how CreateVolume resolves it.
	var targetVAC string
	for param := range req.GetMutableParameters() {
		if strings.ToLower(param) == common.AttributeSupervisorVolumeAttributesClass {
			targetVAC = req.GetMutableParameters()[param]
		}
	}
	if targetVAC == "" {
		return nil, logger.LogNewErrorCodef(log, codes.InvalidArgument,
			"no VolumeAttributesClass specified: mutable_parameters must contain %q",
			common.AttributeSupervisorVolumeAttributesClass)
	}
	log.Infof("Resolved target VAC %q for volume %q from mutable_parameters", targetVAC, volumeID)

	// Get the supervisor PVC
	svPVC, err := c.supervisorClient.CoreV1().PersistentVolumeClaims(c.supervisorNamespace).Get(
		ctx, volumeID, metav1.GetOptions{})
	if err != nil {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"failed to get supervisor PVC %s in namespace %s: %v", volumeID, c.supervisorNamespace, err)
	}

	// Idempotency check: if already at target VAC and no modify operation in progress, return success
	if svPVC.Status.CurrentVolumeAttributesClassName != nil &&
		*svPVC.Status.CurrentVolumeAttributesClassName == targetVAC &&
		svPVC.Status.ModifyVolumeStatus == nil {
		log.Infof("Volume %s already has target VAC %q, returning success", volumeID, targetVAC)
		return &csi.ControllerModifyVolumeResponse{}, nil
	}

	// Idempotency: a ModifyVolume to our target VAC is already in progress — skip patching and wait
	if svPVC.Status.ModifyVolumeStatus != nil &&
		svPVC.Status.ModifyVolumeStatus.TargetVolumeAttributesClassName == targetVAC {
		log.Infof("Supervisor PVC %s already has a ModifyVolume in progress for VAC %q, waiting for completion",
			volumeID, targetVAC)
		timeout := time.Duration(getModifyVolumeTimeoutInMin(ctx)) * time.Minute
		if err = c.waitForSupervisorPVCModifyVolume(ctx, volumeID, targetVAC, timeout); err != nil {
			return nil, err
		}
		log.Infof("Volume %s successfully modified to VAC %q", volumeID, targetVAC)
		return &csi.ControllerModifyVolumeResponse{}, nil
	}

	// Patch the supervisor PVC to set the target VAC
	original := svPVC.DeepCopy()
	clone := svPVC.DeepCopy()
	clone.Spec.VolumeAttributesClassName = &targetVAC

	// Get or create supervisor runtime client for patching
	supervisorRuntimeClient := c.supervisorRuntimeClient
	if supervisorRuntimeClient == nil {
		rc, rcErr := client.New(c.restClientConfig, client.Options{})
		if rcErr != nil {
			return nil, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to create controller-runtime client for supervisor cluster: %v", rcErr)
		}
		supervisorRuntimeClient = rc
	}

	log.Infof("Patching supervisor PVC %s in namespace %s to set VAC to %q",
		volumeID, c.supervisorNamespace, targetVAC)
	err = k8s.PatchObject(ctx, supervisorRuntimeClient, original, clone)
	if err != nil {
		if errors.IsForbidden(err) {
			// Forbidden means there is insufficient quota in the target storage policy.
			// Returning InvalidArgument causes csi-resizer to mark ModifyVolumeStatus.status = Infeasible,
			// so the user can see the failure and retry with a different policy.
			return nil, logger.LogNewErrorCodef(log, codes.InvalidArgument,
				"storage quota webhook denied VAC change for volume %s: %v", volumeID, err)
		}
		// For other API failures (e.g. network errors, API server unavailable), returning Internal
		// causes csi-resizer to keep retrying — the patch should eventually succeed after Kubernetes retries.
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"failed to patch supervisor PVC %s: %v", volumeID, err)
	}

	// Wait for completion
	timeout := time.Duration(getModifyVolumeTimeoutInMin(ctx)) * time.Minute
	err = c.waitForSupervisorPVCModifyVolume(ctx, volumeID, targetVAC, timeout)
	if err != nil {
		// Error already has the appropriate gRPC code from waitForSupervisorPVCModifyVolume
		return nil, err
	}

	log.Infof("Volume %s successfully modified to VAC %q", volumeID, targetVAC)
	return &csi.ControllerModifyVolumeResponse{}, nil
}

// unpublishAttachmentKind says which artifacts ControllerUnpublishVolume has to tear down.
type unpublishAttachmentKind int

const (
	// blockAttachment: only the VirtualMachine spec volume exists.
	blockAttachment unpublishAttachmentKind = iota
	// fvsFileAttachment: the Supervisor PVC is FVS-backed; no CnsFileAccessConfig and no VM volume.
	fvsFileAttachment
	// cnsFileAccessAttachment: a CnsFileAccessConfig CR exists for this node/volume pair. A VM spec
	// volume can exist too (e.g. an RWO volume also attached as block), so both are torn down.
	cnsFileAccessAttachment
)

func (k unpublishAttachmentKind) volumeType() string {
	if k == blockAttachment {
		return prometheus.PrometheusBlockVolumeType
	}
	return prometheus.PrometheusFileVolumeType
}

type unpublishAttachment struct {
	kind unpublishAttachmentKind
	// cnsFileAccessConfig is set only for cnsFileAccessAttachment.
	cnsFileAccessConfig *cnsfileaccessconfigv1alpha1.CnsFileAccessConfig
	// fileOnly is set for cnsFileAccessAttachment when the Supervisor PVC was read and is a file volume
	// (RWX/ROX), so the volume cannot also be in the VM spec and block teardown is skipped.
	fileOnly bool
}

// getUnpublishAttachment classifies the (req.NodeId, req.VolumeId) attachment: FVS-backed Supervisor PVC,
// CnsFileAccessConfig CR exists for this node/volume pair, or neither (block).
func (c *controller) getUnpublishAttachment(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) (
	unpublishAttachment, error) {
	log := logger.GetLogger(ctx)
	// The Supervisor PVC is read lazily, at most once. A missing PVC is tolerated (pvc is nil) so an orphaned
	// CnsFileAccessConfig CR is still found.
	var svPVC *corev1.PersistentVolumeClaim
	svPVCFetched := false
	getSupervisorPVC := func() (*corev1.PersistentVolumeClaim, error) {
		if svPVCFetched {
			return svPVC, nil
		}
		pvc, err := c.supervisorClient.CoreV1().PersistentVolumeClaims(c.supervisorNamespace).Get(
			ctx, req.VolumeId, metav1.GetOptions{})
		if err != nil && !errors.IsNotFound(err) {
			return nil, fmt.Errorf("failed to retrieve supervisor PVC %q in %q namespace: %v",
				req.VolumeId, c.supervisorNamespace, err)
		}
		if err == nil {
			svPVC = pvc
		}
		svPVCFetched = true
		return svPVC, nil
	}

	if IsVsanFileVolumeServiceEnabled {
		pvc, err := getSupervisorPVC()
		if err != nil {
			return unpublishAttachment{}, err
		}
		if pvc != nil && common.IsFVSPersistentVolumeClaim(pvc) {
			return unpublishAttachment{kind: fvsFileAttachment}, nil
		}
	}

	cnsFileAccessConfigInstanceName := req.NodeId + "-" + req.VolumeId
	instance := &cnsfileaccessconfigv1alpha1.CnsFileAccessConfig{}
	err := c.cnsOperatorClient.Get(ctx, types.NamespacedName{
		Namespace: c.supervisorNamespace,
		Name:      cnsFileAccessConfigInstanceName,
	}, instance)
	switch {
	case err == nil:
		attachment := unpublishAttachment{kind: cnsFileAccessAttachment, cnsFileAccessConfig: instance}
		// A Supervisor PVC that is RWX/ROX cannot also be a block attachment in the VM spec, so block
		// teardown can be skipped. If the PVC is missing, RWO, or cannot be read, keep block teardown: a
		// block FCD registered as a static RWX PV on the guest has a CR and is also in the VM spec.
		pvc, pvcErr := getSupervisorPVC()
		if pvcErr != nil {
			log.Warnf("ControllerUnpublishVolume: %v; running block teardown as well", pvcErr)
		} else if pvc != nil && isFileVolumeAccessMode(pvc.Spec.AccessModes) {
			attachment.fileOnly = true
		}
		return attachment, nil
	case errors.IsNotFound(err), meta.IsNoMatchError(err):
		// NoMatch: the CnsFileAccessConfig CRD is not installed (block-only Supervisor), so no CR can exist.
		return unpublishAttachment{kind: blockAttachment}, nil
	case errors.IsForbidden(err):
		// Older Supervisors may not grant access to cnsfileaccessconfigs. Do not fail block detach for it.
		log.Warnf("ControllerUnpublishVolume: not permitted to get CnsFileAccessConfig %q/%q, "+
			"treating volume %q as a block attachment. Error: %v",
			c.supervisorNamespace, cnsFileAccessConfigInstanceName, req.VolumeId, err)
		return unpublishAttachment{kind: blockAttachment}, nil
	default:
		return unpublishAttachment{}, fmt.Errorf("failed to get CnsFileAccessConfig instance %q/%q: %v",
			c.supervisorNamespace, cnsFileAccessConfigInstanceName, err)
	}
}

// unpublishAttachment tears down the artifacts for the given attachment kind.
func (c *controller) unpublishAttachment(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest,
	attachment unpublishAttachment) (*csi.ControllerUnpublishVolumeResponse, string, error) {
	log := logger.GetLogger(ctx)
	switch attachment.kind {
	case fvsFileAttachment:
		// Same rationale as FVS publish: no CnsFileAccessConfig was created and the volume was never added
		// to the VM spec, so there is nothing else to tear down.
		return ControllerUnpublishForFileVolumeServiceVolume(ctx, req)
	case cnsFileAccessAttachment:
		// Not gated on the FileVolume FSS: the CR's pvc-protection finalizer must always be released.
		if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.FileVolume) {
			log.Warnf("ControllerUnpublishVolume: FileVolume FSS is disabled but volumeId=%q was published as "+
				"a file volume on node %q; cleaning up its CnsFileAccessConfig anyway so the pvc-protection "+
				"finalizer is released", req.VolumeId, req.NodeId)
		}
		resp, faultType, err := controllerUnpublishForFileVolume(ctx, req, c, attachment.cnsFileAccessConfig)
		if err != nil {
			return resp, faultType, err
		}
		if attachment.fileOnly {
			// Supervisor PVC is RWX/ROX, so the volume was never added to the VM spec.
			return resp, faultType, nil
		}
		// Otherwise the Supervisor PVC is RWO, missing or unreadable. A CR can exist for a block FCD registered
		// as a static RWX PV on the guest, which is also in the VM spec, so block teardown must run too.
	}
	return controllerUnpublishForBlockVolume(ctx, req, c)
}

// waitForSupervisorPVCModifyVolume watches the supervisor PVC until modify volume completion or failure.
// Returns nil on success, or a gRPC-coded error for different failure scenarios.
func (c *controller) waitForSupervisorPVCModifyVolume(
	ctx context.Context, pvcName, targetVAC string, timeout time.Duration,
) error {
	log := logger.GetLogger(ctx)

	// Enforce the overall timeout via context; Watch TimeoutSeconds alone truncates
	// sub-second values to 0, which disables the API-server timeout.
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Round up to at least 1s so the Watch request also carries an API-server deadline.
	timeoutSeconds := int64(timeout.Seconds())
	if timeoutSeconds < 1 {
		timeoutSeconds = 1
	}

	log.Infof("Waiting up to %d seconds for supervisor PVC %s in namespace %s to complete modify volume to VAC %q",
		timeoutSeconds, pvcName, c.supervisorNamespace, targetVAC)

	watchPVC, err := c.supervisorClient.CoreV1().PersistentVolumeClaims(c.supervisorNamespace).Watch(
		ctx,
		metav1.ListOptions{
			FieldSelector:  fields.OneTermEqualSelector("metadata.name", pvcName).String(),
			TimeoutSeconds: &timeoutSeconds,
			Watch:          true,
		})
	if err != nil {
		log.Errorf("Failed to watch supervisor PVC %s in namespace %s: %v", pvcName, c.supervisorNamespace, err)
		return status.Errorf(codes.Internal, "failed to watch supervisor PVC %s: %v", pvcName, err)
	}
	defer watchPVC.Stop()

	for {
		select {
		case <-ctx.Done():
			if ctx.Err() == context.DeadlineExceeded {
				log.Infof("Timeout waiting for supervisor PVC %s modify volume completion", pvcName)
				return status.Errorf(codes.DeadlineExceeded,
					"timed out waiting for the Supervisor to complete the modify operation for volume %s. "+
						"Ask the vSphere administrator to check the Supervisor PVC ModifyVolumeStatus and events",
					pvcName)
			}
			log.Infof("Context cancelled while waiting for supervisor PVC %s modify volume completion", pvcName)
			return status.Errorf(codes.DeadlineExceeded,
				"context cancelled while waiting for volume %s modify volume completion", pvcName)
		case event, ok := <-watchPVC.ResultChan():
			if !ok {
				log.Infof("Watch channel closed for supervisor PVC %s, timeout reached", pvcName)
				return status.Errorf(codes.DeadlineExceeded,
					"timed out waiting for the Supervisor to complete the modify operation for volume %s. "+
						"Ask the vSphere administrator to check the Supervisor PVC ModifyVolumeStatus and events",
					pvcName)
			}

			pvc, ok := event.Object.(*corev1.PersistentVolumeClaim)
			if !ok {
				continue
			}

			// ModifyVolumeStatus == nil alone is not sufficient: it is also the initial PVC state
			// before any modify begins. Only treat it as success if CurrentVolumeAttributesClassName
			// has actually been updated to our targetVAC.
			if pvc.Status.ModifyVolumeStatus == nil {
				if pvc.Status.CurrentVolumeAttributesClassName != nil && *pvc.Status.CurrentVolumeAttributesClassName == targetVAC {
					log.Infof("Supervisor PVC %s successfully completed modify volume to VAC %q", pvcName, targetVAC)
					return nil
				}
			} else {
				// Check for infeasible status
				if pvc.Status.ModifyVolumeStatus.Status == corev1.PersistentVolumeClaimModifyVolumeInfeasible &&
					pvc.Status.ModifyVolumeStatus.TargetVolumeAttributesClassName == targetVAC {
					log.Errorf("Supervisor PVC %s modify volume marked as infeasible for VAC %q", pvcName, targetVAC)
					// Supervisor PVC is Infeasible — the supervisor CSI driver rejected the policy change
					// (e.g. Mobility Operator pre-check or migration failed). Returning InvalidArgument
					// causes csi-resizer to mark guest PVC ModifyVolumeStatus.status = Infeasible,
					// so the user can retry with a different policy.
					return status.Errorf(codes.InvalidArgument,
						"modify volume operation for volume %s was marked infeasible by the Supervisor for "+
							"VolumeAttributesClass %q. Ask the vSphere administrator to check the Supervisor PVC events for "+
							"the reason, then retry "+
							"with a different VolumeAttributesClass", pvcName, targetVAC)
				}
			}
			// Neither condition matched (e.g. modify is still InProgress, or this event reflects a
			// different VAC). Continue the loop and wait for the next watch event. The context
			// timeout ensures we eventually exit if no terminal event arrives.
		}
	}
}

// getSnapshotMetadataClient returns a gRPC client connected to the
// Supervisor's Snapshot Metadata Service.
//
// Authentication reuses the bootstrap pvcsi-provider token as-is (loaded into
// c.restClientConfig.BearerToken from the pvcsi-provider-creds Secret by
// k8s.GetRestClientConfigForSupervisor) — the Supervisor mints this token
// already bound to this CSI driver's own audience (cfg.Audience), so no
// per-call TokenRequest is needed. The token is also handed back to callers
// so they can populate the per-request `security_token` field — the SMS
// proto requires the same token in both the gRPC bearer header and the
// request body.
func (c *controller) getSnapshotMetadataClient(
	ctx context.Context) (snapshotmetadataapi.SnapshotMetadataClient, *grpc.ClientConn, string, error) {
	log := logger.GetLogger(ctx)

	data, err := os.ReadFile(supervisorCBTConfigPath)
	if err != nil {
		return nil, nil, "", fmt.Errorf("failed to read Supervisor CBT config from %q: %w", supervisorCBTConfigPath, err)
	}
	cfg := &supervisorCBTConfig{}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, nil, "", fmt.Errorf("failed to parse Supervisor CBT config: %w", err)
	}

	if cfg.Address == "" {
		return nil, nil, "", fmt.Errorf("address is empty in Supervisor CBT config")
	}

	if cfg.Audience == "" {
		return nil, nil, "", fmt.Errorf("audience is empty in Supervisor CBT config")
	}

	if cfg.CACert == "" {
		return nil, nil, "", fmt.Errorf("caCert is empty in Supervisor CBT config")
	}
	certPool := x509.NewCertPool()
	caBytes := []byte(cfg.CACert)
	if !certPool.AppendCertsFromPEM(caBytes) {
		// caCert mirrors the SnapshotMetadataService CR's OpenAPI "byte" encoding
		// (base64-of-PEM); accept PEM or base64-of-PEM.
		decoded, decErr := base64.StdEncoding.DecodeString(strings.TrimSpace(cfg.CACert))
		if decErr != nil || !certPool.AppendCertsFromPEM(decoded) {
			if decErr != nil {
				return nil, nil, "", fmt.Errorf("failed to append caCert to pool: %w", decErr)
			}
			return nil, nil, "", fmt.Errorf("failed to append caCert to pool after base64 decode")
		}
	}
	transportCreds := credentials.NewClientTLSFromCert(certPool, "")

	// Read c.restClientConfig exactly once: ReloadConfiguration can replace it (including with
	// nil, on failure) concurrently from the fsnotify watcher goroutine, so checking and then
	// re-reading the field separately would be a TOCTOU race that could panic on a nil pointer.
	restClientConfig := c.restClientConfig
	if restClientConfig == nil || restClientConfig.BearerToken == "" {
		return nil, nil, "", fmt.Errorf("bootstrap Supervisor token is not available")
	}
	token := restClientConfig.BearerToken

	log.Infof("Dialing SnapshotMetadataService at %s (audience=%s)", cfg.Address, cfg.Audience)
	conn, err := dialSnapshotMetadata(cfg.Address, transportCreds, tokenAuth{token: token})
	if err != nil {
		return nil, nil, "", fmt.Errorf("failed to connect to Snapshot Metadata Service at %s: %w", cfg.Address, err)
	}

	return snapshotmetadataapi.NewSnapshotMetadataClient(conn), conn, token, nil
}

// findSupervisorSnapshotByHandle resolves a CSI snapshot handle to the corresponding Supervisor
// VolumeSnapshot namespace and name.
//
// In the paravirtual model, the CSI snapshot_id that pvCSI reports for a guest snapshot is
// identical to the name of the Supervisor VolumeSnapshot that backs it, and that Supervisor
// VolumeSnapshot always lives in the pvCSI supervisor namespace (c.supervisorNamespace). The
// external-snapshot-metadata proto requires (namespace, snapshot_name) identifiers, so we
// translate the CSI handle into those here before forwarding the request.
func (c *controller) findSupervisorSnapshotByHandle(
	ctx context.Context, snapshotHandle string) (string, string, error) {
	log := logger.GetLogger(ctx)
	if snapshotHandle == "" {
		return "", "", fmt.Errorf("snapshot handle is empty")
	}
	if c.supervisorSnapshotterClient == nil {
		return "", "", fmt.Errorf("supervisor snapshotter client is not initialized")
	}
	if c.supervisorNamespace == "" {
		return "", "", fmt.Errorf("supervisor namespace is not configured")
	}

	vs, err := c.supervisorSnapshotterClient.SnapshotV1().VolumeSnapshots(c.supervisorNamespace).Get(
		ctx, snapshotHandle, metav1.GetOptions{})
	if err != nil {
		return "", "", fmt.Errorf("failed to get supervisor VolumeSnapshot %s/%s: %v",
			c.supervisorNamespace, snapshotHandle, err)
	}
	log.Infof("Resolved CSI snapshot handle %s to supervisor VolumeSnapshot %s/%s",
		snapshotHandle, vs.Namespace, vs.Name)
	return vs.Namespace, vs.Name, nil
}

// volumeKind picks which pass may publish nodes for a volume - block, legacy file, and
// FVS file each use a different mechanism.
type volumeKind int

const (
	// volumeKindBlock is published via VirtualMachine.Status.Volumes (the block pass).
	volumeKindBlock volumeKind = iota
	// volumeKindLegacyFile: published via a per-(PVC,VM) CnsFileAccessConfig record.
	volumeKindLegacyFile
	// volumeKindFVSFile: no per-VM ACL/record exists; echoes the guest VolumeAttachment's
	// node instead - not real detection.
	volumeKindFVSFile
	// volumeKindGuestNFS: a guest-local NFS volume (see nfsvolume.go). It has no Supervisor
	// object of any kind and ControllerPublishVolume is a no-op for it, so, as for FVS, its
	// published nodes are echoed from the guest VolumeAttachment - not real detection.
	volumeKindGuestNFS
)

// ownedVolume represents a single entry in the ownership set, built by scanning guest
// PersistentVolumes. Only volume handles that make it into this set are eligible to appear in
// the response. kind starts out as volumeKindGuestNFS (from the volume handle), volumeKindBlock
// or volumeKindLegacyFile from the ownership pass (VolumeMode/access mode alone distinguishes
// block from file), and a legacy file volume is refined to volumeKindFVSFile by the
// classification pass, which needs the supervisor PVC's storage class.
type ownedVolume struct {
	kind          volumeKind
	capacityBytes int64
	// nodes accumulates published node names found by the pass applicable to this volume's
	// kind, deduplicated and sorted at flatten time.
	nodes []string
	// bound records whether the owning PersistentVolume was in the Bound phase, used to
	// break ties when more than one guest PV claims the same volume handle.
	bound bool
	// pvName is the owning guest PersistentVolume's Name, which VolumeAttachment.Spec.Source
	// .PersistentVolumeName references. It is not the same string as the map key (the CNS
	// volume handle) and must be used to match VolumeAttachments, not the handle.
	pvName string
}

// listVolumesCache is built once and served page by page for one pagination sequence.
// Guarded by controller.listVolumesMu. A rebuild always creates a brand new cache and swaps it
// in for controller.listVolumesCache; it never edits the old cache's data in place. That's
// because a response we already sent back may still be holding onto (i.e. sharing the same
// underlying array as) that old cache's PublishedNodeIds slice, even after we've released the
// lock. Editing the old cache in place could corrupt data a caller is still reading.
type listVolumesCache struct {
	// generation is embedded in every token so a token minted against a superseded cache
	// can't collide with a coincidentally equal index in the current one.
	generation int64
	entries    []*csi.ListVolumesResponse_Entry
	// issued holds every starting index ever handed out as a NextToken for this cache, plus 0
	// (the implicit start). A starting_token whose index is in this set is accepted and
	// replayed, so a client that never got a response can retry it instead of being rejected
	// as ABORTED. Any other index - even one lying between two issued ones - was never handed
	// out and would skip or duplicate entries, so it is rejected. The set only grows, and
	// entries is immutable, so replaying any issued index is always safe.
	issued map[int]struct{}
}

// ListVolumes implements the CSI ListVolumes RPC for the guest (pvCSI) flavor, covering block
// volumes, legacy file volumes, vSAN File Service (FVS) file volumes and guest NFS volumes. It
// queries neither CNS nor vCenter for this RPC, reading instead the same Kubernetes objects the
// attach path already trusts. FVS file volumes and guest NFS volumes get no genuine detection
// value: no per-node backend record exists for them, so their published nodes are echoed
// straight from the guest VolumeAttachment.
func (c *controller) ListVolumes(ctx context.Context, req *csi.ListVolumesRequest) (
	*csi.ListVolumesResponse, error) {

	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	log.Infof("ListVolumes: called with args %+v", req)

	if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.ListVolumes) {
		return nil, status.Error(codes.Unimplemented,
			"ListVolumes is not supported because the list-volumes capability is not enabled on this cluster")
	}

	start := time.Now()
	volumeType := prometheus.PrometheusBlockVolumeType
	resp, faultType, err := c.listVolumesInternal(ctx, req)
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

// listVolumesInternal holds the pagination lock for the whole check, build and page
// sequence, so exactly one caller is ever inside it at a time.
func (c *controller) listVolumesInternal(ctx context.Context, req *csi.ListVolumesRequest) (
	*csi.ListVolumesResponse, string, error) {
	log := logger.GetLogger(ctx)

	if req.MaxEntries < 0 {
		return nil, csifault.CSIInvalidArgumentFault, status.Error(codes.InvalidArgument,
			"MaxEntries must not be negative")
	}

	c.listVolumesMu.Lock()
	defer c.listVolumesMu.Unlock()

	startIdx, aborted := parseListVolumesToken(req.StartingToken, c.listVolumesCache)
	if aborted {
		currentGen := int64(-1)
		if c.listVolumesCache != nil {
			currentGen = c.listVolumesCache.generation
		}
		log.Warnf("ListVolumes: starting token does not continue any in-progress listing "+
			"(current cache generation %d), discarding cache and returning ABORTED", currentGen)
		c.listVolumesCache = nil
		return nil, csifault.CSIInternalFault, status.Error(codes.Aborted,
			"starting_token does not continue the current listing; restart with an empty starting_token")
	}

	if req.StartingToken == "" {
		cache, faultType, err := c.buildListVolumesCache(ctx)
		if err != nil {
			return nil, faultType, err
		}
		c.listVolumesCache = cache
		startIdx = 0
	}

	cache := c.listVolumesCache
	entries := cache.entries
	end := len(entries)
	if req.MaxEntries > 0 && int(req.MaxEntries) < end-startIdx {
		end = startIdx + int(req.MaxEntries)
	}

	page := entries[startIdx:end]
	resp := &csi.ListVolumesResponse{Entries: page}
	// Only an index actually returned as a NextToken is recorded. The final page returns no
	// token, so len(entries) is never recorded. Recording happens after the page is built, so a
	// retry of this or any earlier token in the sequence replays the same page instead of being
	// ABORTED.
	if end < len(entries) {
		resp.NextToken = listVolumesToken(cache.generation, end)
		cache.issued[end] = struct{}{}
	}
	return resp, "", nil
}

// parseListVolumesToken implements the token state machine. An empty token starts a new
// sequence. Any other value must have an index that was previously issued as a NextToken (or
// 0, the implicit start) against the current cache generation, or the listing is aborted; it
// never rebuilds and pages from an index of its own choosing, since that would silently skip
// or duplicate entries. Accepting any previously issued index - not just the very latest one -
// lets a client whose response was lost in transit retry the same token and get the same page
// again, rather than losing the whole in-progress listing.
func parseListVolumesToken(token string, cache *listVolumesCache) (idx int, aborted bool) {
	if token == "" {
		return 0, false
	}
	gen, idx, err := splitListVolumesToken(token)
	if err != nil || idx < 0 {
		return 0, true
	}
	if cache == nil || cache.generation != gen {
		return 0, true
	}
	if _, ok := cache.issued[idx]; !ok {
		return 0, true
	}
	return idx, false
}

func listVolumesToken(generation int64, idx int) string {
	return fmt.Sprintf("%d:%d", generation, idx)
}

func splitListVolumesToken(token string) (generation int64, idx int, err error) {
	parts := strings.SplitN(token, ":", 2)
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("malformed starting_token %q", token)
	}
	gen, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return 0, 0, err
	}
	i, err := strconv.Atoi(parts[1])
	if err != nil {
		return 0, 0, err
	}
	return gen, i, nil
}

// buildListVolumesCache runs the ownership, classification, block and file passes and returns
// a freshly allocated cache. Never mutates any previous cache.
func (c *controller) buildListVolumesCache(ctx context.Context) (*listVolumesCache, string, error) {
	log := logger.GetLogger(ctx)

	owned, faultType, err := c.listOwnedVolumes(ctx)
	if err != nil {
		return nil, faultType, err
	}

	// Each file pass below lists a whole namespace, so it only runs when this cluster owns a
	// volume of the kind it serves. A block-only listing then does no extra work and never
	// fails because of an API it has no use for.
	fvsCount := 0
	if countVolumesOfKind(owned, volumeKindLegacyFile) > 0 {
		fvsCount, faultType, err = c.classifyFileVolumes(ctx, owned)
		if err != nil {
			return nil, faultType, err
		}
	}
	blockCount := countVolumesOfKind(owned, volumeKindBlock)
	legacyFileCount := countVolumesOfKind(owned, volumeKindLegacyFile)
	guestNFSCount := countVolumesOfKind(owned, volumeKindGuestNFS)

	vmCount, faultType, err := c.addPublishedNodesFromVMs(ctx, owned)
	if err != nil {
		return nil, faultType, err
	}

	// A healthy cluster that owns block volumes necessarily has nodes, so an empty
	// VirtualMachine list here would be reported as an empty response, which reads to
	// external-attacher as everything being detached and would force-sync every owned
	// volume. Fail instead. File volumes never appear in VirtualMachine.Status.Volumes at
	// all, so their presence says nothing about whether VMs should exist - only owned
	// block volumes count towards this guard.
	if vmCount == 0 && blockCount > 0 {
		return nil, csifault.CSIInternalFault, status.Error(codes.FailedPrecondition,
			"no VirtualMachine objects found in the Supervisor namespace while this cluster owns "+
				"provisioned block volumes; refusing to report an empty listing")
	}

	if legacyFileCount > 0 {
		if err := c.addPublishedNodesForLegacyFileVolumes(ctx, owned); err != nil {
			return nil, csifault.CSIInternalFault, err
		}
	}

	// fvsCount is always 0 when the FSS is off, since classifyFileVolumes never reclassifies
	// anything to volumeKindFVSFile in that case, so this also covers the FSS gate. Guest NFS
	// volumes are listed whether or not the guest-nfs-volume FSS is on: like the rest of the
	// serving path, ListVolumes must keep reporting volumes that already exist, or
	// external-attacher would mark their VolumeAttachments detached.
	if fvsCount > 0 || guestNFSCount > 0 {
		if err := c.addPublishedNodesFromVolumeAttachments(ctx, owned); err != nil {
			return nil, csifault.CSIInternalFault, err
		}
	}

	entries, pairCount := flattenListVolumesEntries(owned)

	// Unlike vanilla and wcp, there's no guard here against a drop in published-pair count:
	// those flavors compare a rebuild against a threshold from the same pass and self-heal on
	// the next call. Here, both lists are either read to completion or the whole rebuild fails,
	// so a successful rebuild is never partial. Adding a guard would only ever latch onto a
	// real drop (e.g. a scale-down) and never recover.

	c.listVolumesGeneration++
	log.Infof("ListVolumes: rebuilt cache generation %d: owned=%d (block=%d fvsFile=%d guestNFS=%d) vms=%d "+
		"entries=%d publishedPairs=%d", c.listVolumesGeneration, len(owned), blockCount, fvsCount, guestNFSCount,
		vmCount, len(entries), pairCount)

	return &listVolumesCache{
		generation: c.listVolumesGeneration,
		entries:    entries,
		issued:     map[int]struct{}{0: {}},
	}, "", nil
}

// countVolumesOfKind returns how many owned volumes currently have the given kind.
func countVolumesOfKind(owned map[string]*ownedVolume, kind volumeKind) int {
	n := 0
	for _, ov := range owned {
		if ov.kind == kind {
			n++
		}
	}
	return n
}

// listOwnedVolumes scans guest PersistentVolumes to build the ownership set, seeding one entry
// per owned handle with its capacity and provisional kind. A file volume is tentatively marked
// volumeKindLegacyFile here; classifyFileVolumes reclassifies it to volumeKindFVSFile once the
// supervisor PVC's storage class is known, since VolumeMode/access mode alone cannot tell
// legacy and FVS file volumes apart. Since nothing outside this set can ever enter the
// response, a foreign cluster's volumes are excluded automatically, without needing to know
// which VMs belong to which cluster.
func (c *controller) listOwnedVolumes(ctx context.Context) (
	owned map[string]*ownedVolume, faultType string, err error) {
	log := logger.GetLogger(ctx)
	listCtx, cancel := context.WithTimeout(ctx, listVolumesListTimeout)
	defer cancel()

	owned = make(map[string]*ownedVolume)
	continueToken := ""
	for {
		pvList, err := c.guestClient.CoreV1().PersistentVolumes().List(listCtx, metav1.ListOptions{
			Limit:    500,
			Continue: continueToken,
		})
		if err != nil {
			msg := fmt.Sprintf("failed to list guest PersistentVolumes: %v", err)
			log.Error(msg)
			return nil, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
		}
		for i := range pvList.Items {
			pv := &pvList.Items[i]
			if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != csitypes.Name || pv.Spec.CSI.VolumeHandle == "" {
				continue
			}
			// Defensive: pvCSI rejects raw block with RWX/ROX at CreateVolume
			// (IsValidVolumeCapabilities), but a statically provisioned PV could still carry
			// that combination; treat any Block-mode PV as a block volume.
			isBlockVolumeMode := pv.Spec.VolumeMode != nil && *pv.Spec.VolumeMode == corev1.PersistentVolumeBlock
			handle := pv.Spec.CSI.VolumeHandle
			kind := volumeKindBlock
			switch {
			case IsGuestNFSVolumeID(handle):
				// Never in VirtualMachine.Status.Volumes nor backed by a CnsFileAccessConfig,
				// whatever its access mode.
				kind = volumeKindGuestNFS
			case !isBlockVolumeMode && isFileVolumeAccessMode(pv.Spec.AccessModes):
				kind = volumeKindLegacyFile
			}
			if existing, exists := owned[handle]; exists {
				if existing.bound || pv.Status.Phase != corev1.VolumeBound {
					log.Warnf("ListVolumes: volume handle %q owned by more than one guest "+
						"PersistentVolume; keeping the entry already recorded (Bound=%t) over "+
						"this one (Bound=%t)", handle, existing.bound, pv.Status.Phase == corev1.VolumeBound)
					continue
				}
				log.Warnf("ListVolumes: volume handle %q owned by more than one guest "+
					"PersistentVolume; replacing a non-Bound entry with this Bound one", handle)
			}
			capacity := pv.Spec.Capacity[corev1.ResourceStorage]
			owned[handle] = &ownedVolume{
				kind:          kind,
				capacityBytes: capacity.Value(),
				bound:         pv.Status.Phase == corev1.VolumeBound,
				pvName:        pv.Name,
			}
		}
		// This is the Kubernetes List API's own chunking token: the API server sets it
		// whenever more pages remain and leaves it empty on the last page. It's unrelated to
		// this file's own CSI-level StartingToken/NextToken pagination, which wraps the
		// fully-built cache below, not this inner PV listing loop.
		continueToken = pvList.Continue
		if continueToken == "" {
			break
		}
	}
	return owned, "", nil
}

// addPublishedNodesFromVMs lists Supervisor VirtualMachines and, for each Status.Volumes
// entry satisfying Attached && DiskUUID != "" (the same predicate ControllerPublishVolume
// waits on), adds the VM name to that volume's node set. Returns the VM count, used by the
// empty-list guard in buildListVolumesCache.
func (c *controller) addPublishedNodesFromVMs(ctx context.Context, owned map[string]*ownedVolume) (
	int, string, error) {
	log := logger.GetLogger(ctx)
	listCtx, cancel := context.WithTimeout(ctx, listVolumesListTimeout)
	defer cancel()

	vmList, err := utils.ListVirtualMachines(listCtx, c.vmOperatorClient, c.supervisorNamespace)
	if err != nil {
		msg := fmt.Sprintf("failed to list Supervisor VirtualMachines in namespace %q: %v",
			c.supervisorNamespace, err)
		log.Error(msg)
		return 0, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
	}

	seenNotOwned := 0
	for i := range vmList.Items {
		vm := &vmList.Items[i]
		for _, vs := range vm.Status.Volumes {
			if !(vs.Attached && vs.DiskUUID != "") {
				continue
			}
			// vm-operator appends ":detaching" to the volume name while a detach is in
			// flight. Strip it and report the volume as published rather than skipping it,
			// since reporting it unpublished would race a fresh attach against the detach
			// already underway.
			name := removeDetachingSuffixFromVolumeName(vs.Name)
			ov, ok := owned[name]
			if !ok {
				seenNotOwned++
				continue
			}
			if ov.kind != volumeKindBlock {
				// File and guest NFS volumes are never represented in
				// VirtualMachine.Status.Volumes; a handle collision here would mean such a
				// volume's handle coincides with an unrelated block disk entry.
				log.Warnf("ListVolumes: volume handle %q appears in VirtualMachine.Status.Volumes "+
					"but is not classified as a block volume; ignoring this entry", name)
				continue
			}
			ov.nodes = appendUniqueNode(ov.nodes, vm.Name)
		}
	}
	if seenNotOwned > 0 {
		log.Infof("ListVolumes: saw %d attached volume(s) on Supervisor VirtualMachines that this "+
			"cluster does not own (foreign cluster or InstanceVolumeClaim volumes); excluded", seenNotOwned)
	}
	return len(vmList.Items), "", nil
}

// classifyFileVolumes lists supervisor PersistentVolumeClaims and reclassifies each owned file
// volume (tentatively volumeKindLegacyFile from listOwnedVolumes) to volumeKindFVSFile when its
// supervisor PVC's storage class is one of the vSAN File Service marker policies, using the
// same check the guest controller already uses to route publish/unpublish
// (common.IsFVSPersistentVolumeClaim). Returns the number of volumes reclassified as FVS, for
// the summary log line in buildListVolumesCache. Block volumes and volumes with no supervisor
// PVC of the same name are left untouched.
// Gated on IsVsanFileVolumeServiceEnabled, like every other FVS check in this file.
func (c *controller) classifyFileVolumes(ctx context.Context, owned map[string]*ownedVolume) (
	fvsCount int, faultType string, err error) {
	if !IsVsanFileVolumeServiceEnabled {
		return 0, "", nil
	}
	log := logger.GetLogger(ctx)
	listCtx, cancel := context.WithTimeout(ctx, listVolumesListTimeout)
	defer cancel()

	continueToken := ""
	for {
		pvcList, err := c.supervisorClient.CoreV1().PersistentVolumeClaims(c.supervisorNamespace).List(
			listCtx, metav1.ListOptions{
				Limit:    500,
				Continue: continueToken,
			})
		if err != nil {
			msg := fmt.Sprintf("failed to list supervisor PersistentVolumeClaims in namespace %q: %v",
				c.supervisorNamespace, err)
			log.Error(msg)
			return 0, csifault.CSIInternalFault, status.Error(codes.Internal, msg)
		}
		for i := range pvcList.Items {
			pvc := &pvcList.Items[i]
			ov, ok := owned[pvc.Name]
			if !ok || ov.kind != volumeKindLegacyFile {
				continue
			}
			if common.IsFVSPersistentVolumeClaim(pvc) {
				ov.kind = volumeKindFVSFile
				fvsCount++
			}
		}
		continueToken = pvcList.Continue
		if continueToken == "" {
			break
		}
	}
	return fvsCount, "", nil
}

// addPublishedNodesForLegacyFileVolumes lists supervisor CnsFileAccessConfig objects and, for
// each with Status.Done, no Status.Error and no deletion timestamp, adds Spec.VMName to the
// node set of Spec.PvcName if that handle is owned and classified as a legacy file volume. This
// is a genuine, independent per-node record, unlike the FVS echo path below.
func (c *controller) addPublishedNodesForLegacyFileVolumes(ctx context.Context, owned map[string]*ownedVolume) error {
	log := logger.GetLogger(ctx)
	listCtx, cancel := context.WithTimeout(ctx, listVolumesListTimeout)
	defer cancel()

	cfgList := &cnsfileaccessconfigv1alpha1.CnsFileAccessConfigList{}
	if err := c.cnsOperatorClient.List(listCtx, cfgList, client.InNamespace(c.supervisorNamespace)); err != nil {
		msg := fmt.Sprintf("failed to list CnsFileAccessConfig objects in namespace %q: %v",
			c.supervisorNamespace, err)
		log.Error(msg)
		return status.Error(codes.Internal, msg)
	}

	seenNotOwned := 0
	for i := range cfgList.Items {
		cfg := &cfgList.Items[i]
		if !cfg.Status.Done || cfg.Status.Error != "" || cfg.DeletionTimestamp != nil {
			continue
		}
		ov, ok := owned[cfg.Spec.PvcName]
		if !ok || ov.kind != volumeKindLegacyFile {
			seenNotOwned++
			continue
		}
		ov.nodes = appendUniqueNode(ov.nodes, cfg.Spec.VMName)
	}
	if seenNotOwned > 0 {
		log.Infof("ListVolumes: saw %d CnsFileAccessConfig object(s) that this cluster does not own as a "+
			"legacy file volume (foreign cluster or reclassified as FVS); excluded", seenNotOwned)
	}
	return nil
}

// addPublishedNodesFromVolumeAttachments lists guest VolumeAttachment objects and, for each owned
// FVS file volume or guest NFS volume, copies the node name straight from the matching
// VolumeAttachment. Neither kind has a per-node backend record - an FVS export is reachable
// VPC-wide without a per-VM ACL, and a guest NFS volume is mounted straight from its server with
// a no-op ControllerPublishVolume - so this is a deliberate echo, not an independent check,
// logged distinctly so it isn't mistaken for real detection coverage.
//
// VolumeAttachment.Spec.Source.PersistentVolumeName is the guest PersistentVolume's Name, not
// the CNS volume handle owned is keyed by, so matching requires a PV-name index over the owned
// FVS volumes rather than a direct lookup into owned.
//
// A list failure here is propagated, not swallowed: an empty result would look identical to
// "genuinely detached" once flattened, and external-attacher would patch a healthy
// VolumeAttachment to Attached=false on that basis.
//
// Uses the guest's own VolumeAttachments directly rather than GetNodesForVolumes, which isn't
// wired up for the guest flavor today.
func (c *controller) addPublishedNodesFromVolumeAttachments(ctx context.Context,
	owned map[string]*ownedVolume) error {
	log := logger.GetLogger(ctx)
	listCtx, cancel := context.WithTimeout(ctx, listVolumesListTimeout)
	defer cancel()

	vaList, err := c.guestClient.StorageV1().VolumeAttachments().List(listCtx, metav1.ListOptions{})
	if err != nil {
		msg := fmt.Sprintf("failed to list guest VolumeAttachments for the FVS/guest NFS echo path: %v", err)
		log.Error(msg)
		return status.Error(codes.Internal, msg)
	}

	echoedByPVName := make(map[string]*ownedVolume, len(owned))
	for _, ov := range owned {
		if (ov.kind == volumeKindFVSFile || ov.kind == volumeKindGuestNFS) && ov.pvName != "" {
			echoedByPVName[ov.pvName] = ov
		}
	}

	echoed := 0
	for i := range vaList.Items {
		va := &vaList.Items[i]
		if va.Spec.Attacher != csitypes.Name || va.Spec.Source.PersistentVolumeName == nil {
			continue
		}
		// Require Status.Attached, not just the object's existence: a VolumeAttachment is
		// created before the attach completes, so treating its mere presence as published
		// would echo an attach that is still in flight. This is the same condition
		// vanilla/wcp's VolumeAttachment informer gates on before adding a volume to their
		// own node map.
		if !va.Status.Attached {
			continue
		}
		ov, ok := echoedByPVName[*va.Spec.Source.PersistentVolumeName]
		if !ok {
			continue
		}
		ov.nodes = appendUniqueNode(ov.nodes, va.Spec.NodeName)
		echoed++
	}
	if echoed > 0 {
		log.Infof("ListVolumes: reported %d FVS file or guest NFS volume attachment(s) as published by "+
			"echoing their guest VolumeAttachment; this provides no detection value for that subset", echoed)
	}
	return nil
}

// appendUniqueNode appends nodeName if not already present. This avoids double-counting a
// volume seen as both "foo" and "foo:detaching" on the same VM.
func appendUniqueNode(nodes []string, nodeName string) []string {
	for _, n := range nodes {
		if n == nodeName {
			return nodes
		}
	}
	return append(nodes, nodeName)
}

// flattenListVolumesEntries sorts handles and, within each, node IDs, so page boundaries are
// deterministic across rebuilds since map iteration order is not. Status is always non-nil,
// even when PublishedNodeIds is empty, because the attacher's lister silently drops any
// entry whose Status is nil. Returns the entries plus the total published pair count, logged
// by buildListVolumesCache.
func flattenListVolumesEntries(owned map[string]*ownedVolume) ([]*csi.ListVolumesResponse_Entry, int) {
	handles := make([]string, 0, len(owned))
	for h := range owned {
		handles = append(handles, h)
	}
	sort.Strings(handles)

	entries := make([]*csi.ListVolumesResponse_Entry, 0, len(handles))
	pairCount := 0
	for _, h := range handles {
		ov := owned[h]
		nodes := append([]string(nil), ov.nodes...)
		sort.Strings(nodes)
		pairCount += len(nodes)
		entries = append(entries, &csi.ListVolumesResponse_Entry{
			Volume: &csi.Volume{
				VolumeId:      h,
				CapacityBytes: ov.capacityBytes,
			},
			Status: &csi.ListVolumesResponse_VolumeStatus{
				PublishedNodeIds: nodes,
			},
		})
	}
	return entries, pairCount
}
