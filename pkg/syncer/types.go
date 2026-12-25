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
	"sync"
	"time"

	snapshotterClientSet "github.com/kubernetes-csi/external-snapshotter/client/v8/clientset/versioned"
	cnstypes "github.com/vmware/govmomi/cns/types"
	v1 "k8s.io/api/core/v1"
	clientset "k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	storagelistersv1 "k8s.io/client-go/listers/storage/v1"
	restclient "k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

// Version of the syncer. This should be set via ldflags.
var Version string

const (
	// default interval for csi full sync, used unless overridden by user in csi-controller YAML
	defaultFullSyncIntervalInMin = 30

	// default interval for PVC label/CNS CBT flags reconciliation on Supervisor
	defaultCBTSyncIntervalInMin = 30

	// key for HealthStatus annotation on PVC
	annVolumeHealth = "volumehealth.storage.kubernetes.io/health"

	// key for PV to backingDiskObjectId mapping annotation on PVC
	annPVtoBackingDiskObjectId = "cns.vmware.com/pv-to-backingdiskobjectid-mapping"

	// key for expressing timestamp for volume health annotation
	annVolumeHealthTS = "volumehealth.storage.kubernetes.io/health-timestamp"

	// default interval for csi volume health
	defaultVolumeHealthIntervalInMin = 5

	// default resync period for volume health reconciler
	volumeHealthResyncPeriod = 10 * time.Minute
	// default retry start interval time for volume health reconciler
	volumeHealthRetryIntervalStart = time.Second
	// default retry max interval time for volume health reconciler
	volumeHealthRetryIntervalMax = 5 * time.Minute
	// default number of threads concurrently running for volume health reconciler
	volumeHealthWorkers = 10
	// key for dynamically provisioned PV in volume attributes of PV spec
	attribCSIProvisionerID = "storage.kubernetes.io/csiProvisionerIdentity"

	// default interval for pv to backingdiskobjectid mapping
	defaultPVtoBackingDiskObjectIdIntervalInMin = 10
)

var (
	// cnsDeletionMap tracks volumes that exist in CNS but not in K8s.
	// It serves as the pv_missing grace tracker: if a volume exists in this
	// map across two fullsync cycles, it is labeled with `pv_missing=true` on
	// its existing CNS PV-type entity metadata (it is NOT deleted/unregistered
	// from CNS — that legacy behaviour was removed per the cns-health-
	// initiative design). A separate map is maintained for each VC.
	// The historical name is preserved to minimize churn in the syncer code
	// and tests.
	cnsDeletionMap map[commontypes.FQDN]map[string]bool

	// pvMissingLabeledMap tracks, per VC, the CNS volume IDs that full sync
	// has already labeled pv_missing=true. Once a volume is recorded here,
	// getMissingPVVolumeUpdateSpecs skips it without re-evaluating its CNS
	// metadata or reissuing UpdateVolumeMetadata, so a volume that remains
	// PV-missing across many cycles is only ever labeled once. Cleared when
	// the volume's PV reappears in K8s (see cleanupCnsMaps), so it is
	// re-evaluated and re-labeled if it goes missing again later.
	pvMissingLabeledMap map[commontypes.FQDN]map[string]bool

	// cnsCreationMap tracks volumes that exist in K8s but not in CNS
	// If a volume exists in this map across two fullsync cycles,
	// the volume is created in CNS
	// A separate map is maintained for each VC.
	cnsCreationMap map[commontypes.FQDN]map[string]bool

	// Metadata syncer and full sync share a global lock
	// to mitigate race conditions related to
	// static provisioning of volumes
	// There is a separate lock for each VC.
	volumeOperationsLock map[commontypes.FQDN]*sync.Mutex

	// volumeOperationsLockMapMu guards writes to the volumeOperationsLock map and the reads
	// of LockVolumeOperations. The CNS operator controllers start alongside the metadata
	// syncer and may look up a lock while the map is being created.
	volumeOperationsLockMapMu sync.RWMutex

	// volumeInfoCrDeletionMap tracks CRs for volumes that exist in
	// the cluster but the corresponding PV for that volume does not exist.
	// A separate map is maintained for each VC.
	volumeInfoCrDeletionMap map[commontypes.FQDN]map[string]bool
)

type (
	// Maps K8s PV names to respective PVC object
	pvcMap = map[string]*v1.PersistentVolumeClaim
	// Maps K8s PVC name to respective Pod object
	podMap = map[string][]*v1.Pod
	// Maps K8s PV's Spec.CSI.VolumeHandle to corresponding PVC object
	volumeHandlePVCMap = map[string]*v1.PersistentVolumeClaim
	// Maps CnsVolume's VolumeId.Id to vol.HealthStatus
	volumeIdHealthStatusMap = map[string]string
	// Maps CnsVolume's VolumeId.Id to pvuid
	volumeIdToPvUidMap = map[string]string
)

type metadataSyncInformer struct {
	volumeManager     volumes.Manager
	cnsOperatorClient client.Client
	supervisorClient  clientset.Interface
	guestClient       clientset.Interface
	pvLister          corelisters.PersistentVolumeLister
	pvcLister         corelisters.PersistentVolumeClaimLister
	vaLister          storagelistersv1.VolumeAttachmentLister
	podLister         corelisters.PodLister
	coCommonInterface commonco.COCommonInterface

	// Publish the guest configuration and replace the watcher under runtimeconfig.LockReload.
	guestSupervisor       *guestSupervisor
	guestPolicySyncCancel context.CancelFunc
	// fileVolumeClient is a controller-runtime client for reading FileVolume CRs
	// (fvs.vcf.broadcom.com/v1alpha1). Initialized only when IsVsanFileVolumeServiceEnabled
	// is true; nil otherwise.
	fileVolumeClient client.Client
	// map of VC Host to Volume Manager
	// Use this for Vanilla flavor Multi vCenter Topology feature
	volumeManagers     map[commontypes.FQDN]volumes.Manager
	configInfo         *config.ConfigurationInfo
	k8sInformerManager *k8s.InformerManager
	// topologyVCMap maintains a cache of topology tags to the vCenter IP/FQDN which holds the tag.
	// Example - {region1: {VC1: struct{}{}, VC2: struct{}{}},
	//            zone1: {VC1: struct{}{}},
	//            zone2: {VC2: struct{}{}}}
	// The vCenter IP/FQDN under each tag are maintained as a map of string with nil values to improve
	// retrieval and deletion performance.
	topologyVCMap map[string]map[commontypes.FQDN]struct{}
	// topologyVCMapLock guards topologyVCMap, which is updated by the CSINodeTopology
	// informer and read concurrently by full sync.
	topologyVCMapLock sync.RWMutex
	clusterFlavor     cnstypes.CnsClusterFlavor
	host              commontypes.FQDN
}

// guestSupervisor pins the identity and clients for one configuration.
// Once the namespace is resolved under the reload lock, only the snapshot
// cache can change. In-flight work retains its clients across a reload.
type guestSupervisor struct {
	gc         config.GCConfig
	namespace  string
	connection guestSupervisorConnection
	core       clientset.Interface
	cns        client.Client
	restConfig *restclient.Config

	snapClientMu                sync.Mutex
	guestSnapClient             snapshotterClientSet.Interface
	supervisorSnapClient        snapshotterClientSet.Interface
	supervisorSnapRuntimeClient client.Client
}

const (
	// resizeResyncPeriod represents the interval between two resize reconciler syncs
	resizeResyncPeriod = 10 * time.Minute
	// resizeRetryIntervalStart represents the start retry interval of the resize reconciler
	resizeRetryIntervalStart = time.Second
	// resizeRetryIntervalMax represents the max retry interval of the resize reconciler
	resizeRetryIntervalMax = 5 * time.Minute
	// resizeWorkers represents the number of running worker threads
	resizeWorkers = 10
)

const (
	// storagePolicyQuotaRetryIntervalStart represents the start retry interval of the storagePolicyQuota reconciler
	storagePolicyQuotaRetryIntervalStart = time.Second
	// storagePolicyQuotaRetryIntervalMax represents the max retry interval of the storagePolicyQuota reconciler
	storagePolicyQuotaRetryIntervalMax = 5 * time.Minute
	// storagePolicyQuotaWorkers represents the number of running worker threads
	storagePolicyQuotaWorkers = 10
)
