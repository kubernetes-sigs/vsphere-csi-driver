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

package manager

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"sync"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	"github.com/fsnotify/fsnotify"
	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha5"
	cnstypes "github.com/vmware/govmomi/cns/types"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	restclient "k8s.io/client-go/rest"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	cnsoperatorv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	cnsvolumemetadatav1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumemetadata/v1alpha1"
	cnsoperatorconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/config"
	wcpcapapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/wcpcapabilities"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	commonconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis"
	internalapiscnsoperatorconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsoperator/config"
	triggercsifullsyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsoperator/triggercsifullsync/v1alpha1"
	cnsvolumeoprequestv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeoperationrequest/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/csinodetopology"
	csinodetopologyconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/csinodetopology/config"
	csinodetopologyv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/csinodetopology/v1alpha1"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/controller"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/controller/attachbackfill"
)

var (
	// Serve controller-runtime metrics on loopback only by default. The endpoint is
	// plain HTTP with no authn/authz, and the Supervisor controller runs with
	// hostNetwork, so binding all interfaces would expose it on the node IP.
	// Set metricsBindAddressEnv to override the address, or to "0" to disable it.
	metricsHost       = "127.0.0.1"
	metricsPort int32 = 8383

	// Global scheme for thread-safe initialization
	globalScheme *runtime.Scheme
	schemeOnce   sync.Once
)

type cnsOperatorInfo struct {
	configInfo        *commonconfig.ConfigurationInfo
	coCommonInterface commonco.COCommonInterface
}

// metricsBindAddressEnv overrides the controller-runtime metrics bind address.
const metricsBindAddressEnv = "CNS_OPERATOR_METRICS_BIND_ADDR"

// metricsServerOptions returns the controller-runtime metrics server options
// for the CNS operator manager.
func metricsServerOptions() metricsserver.Options {
	bindAddress := net.JoinHostPort(metricsHost, strconv.Itoa(int(metricsPort)))
	if addr, ok := os.LookupEnv(metricsBindAddressEnv); ok {
		bindAddress = addr
	}
	return metricsserver.Options{
		BindAddress: bindAddress,
	}
}

// getGlobalScheme initializes and returns a thread-safe global scheme
// with all required API types registered once during the application lifecycle.
func getGlobalScheme(ctx context.Context) *runtime.Scheme {
	log := logger.GetLogger(ctx)
	schemeOnce.Do(func() {
		log.Info("Initializing global scheme for CNS Operator")

		// Start with the complete client-go scheme that includes all core Kubernetes types
		globalScheme = runtime.NewScheme()
		if err := clientgoscheme.AddToScheme(globalScheme); err != nil {
			log.Errorf("failed to add clientgoscheme to global scheme: %+v", err)
		}

		// Add all other schemes sequentially to avoid race conditions
		if err := cnsoperatorv1alpha1.AddToScheme(globalScheme); err != nil {
			log.Errorf("failed to add cnsoperatorv1alpha1 to global scheme: %+v", err)
		}
		if err := csinodetopologyv1alpha1.AddToScheme(globalScheme); err != nil {
			log.Errorf("failed to add csinodetopologyv1alpha1 to global scheme: %+v", err)
		}
		if err := internalapis.AddToScheme(globalScheme); err != nil {
			log.Errorf("failed to add internalapis to global scheme: %+v", err)
		}
		// CnsVolumeOperationRequest is registered so the CnsRegisterVolume reconciler can delete a
		// stale "delete-<volumeID>" record. It is not part of internalapis.AddToScheme.
		if err := cnsvolumeoprequestv1alpha1.AddToScheme(globalScheme); err != nil {
			log.Errorf("failed to add cnsvolumeoprequestv1alpha1 to global scheme: %+v", err)
		}
		if err := wcpcapapis.AddToScheme(globalScheme); err != nil {
			log.Errorf("failed to add wcpcapapis to global scheme: %+v", err)
		}
		if err := vmoperatortypes.AddToScheme(globalScheme); err != nil {
			log.Errorf("failed to add vmoperatortypes to global scheme: %+v", err)
		}
		if err := certmanagerv1.AddToScheme(globalScheme); err != nil {
			log.Errorf("failed to add certmanagerv1 to global scheme: %+v", err)
		}

		log.Info("Global scheme initialization completed successfully")
	})
	return globalScheme
}

// InitCnsOperator initializes the Cns Operator.
func InitCnsOperator(ctx context.Context, clusterFlavor cnstypes.CnsClusterFlavor,
	configInfo *commonconfig.ConfigurationInfo, coInitParams *interface{}) error {
	log := logger.GetLogger(ctx)
	log.Infof("Initializing CNS Operator")
	cnsOperator := &cnsOperatorInfo{}
	cnsOperator.configInfo = configInfo

	var volumeManager volumes.Manager
	if clusterFlavor == cnstypes.CnsClusterFlavorWorkload || clusterFlavor == cnstypes.CnsClusterFlavorVanilla {
		var (
			vCenter  *cnsvsphere.VirtualCenter
			err      error
			vcconfig *cnsvsphere.VirtualCenterConfig
		)
		vcconfig, err = cnsvsphere.GetVirtualCenterConfig(ctx, cnsOperator.configInfo.GetCfg())
		if err != nil {
			log.Errorf("failed to get VirtualCenterConfig. Err: %+v", err)
			return err
		}
		vCenter, err = cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
		if err != nil {
			return err
		}

		var clusterId string
		if clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
			clusterId = cnsOperator.configInfo.GetCfg().Global.SupervisorID
		} else {
			clusterId = cnsOperator.configInfo.GetCfg().Global.ClusterID
		}
		volumeManager, err = volumes.GetManager(ctx, vCenter, nil, false, false, false,
			clusterFlavor, clusterId, cnsOperator.configInfo.GetCfg().Global.ClusterDistribution)
		if err != nil {
			return logger.LogNewErrorf(log, "failed to create an instance of volume manager. err=%v", err)
		}
	}

	// Get a config to talk to the apiserver
	restConfig, err := config.GetConfig()
	if err != nil {
		log.Errorf("failed to get Kubernetes config. Err: %+v", err)
		return err
	}

	// Initialize the k8s orchestrator interface.
	cnsOperator.coCommonInterface, err = commonco.GetContainerOrchestratorInterface(ctx, common.Kubernetes,
		clusterFlavor, coInitParams)
	if err != nil {
		log.Errorf("failed to create CO agnostic interface. Err: %v", err)
		return err
	}

	// TODO: Verify leader election for CNS Operator in multi-master mode
	// Create CRD's for WCP flavor.
	if clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
		syncer.InitWorkloadPolicySyncCapabilities(ctx)
		if syncer.IsCNSBatchRelocatePolicySyncEnabled && syncer.IsVMPVCStoragePolicyMutabilityEnabled {
			vacSupported, vacErr := volumeAttributesClassAPIAvailable(restConfig)
			if vacErr != nil {
				log.Errorf("failed to discover VolumeAttributesClass API for CnsVolumePolicySync CRDs. Err: %+v",
					vacErr)
				return vacErr
			}
			if vacSupported {
				err = k8s.CreateOrUpdateCustomResourceDefinitionFromManifest(ctx,
					cnsoperatorconfig.EmbedCnsVolumePolicySyncCRFile,
					cnsoperatorconfig.EmbedCnsVolumePolicySyncCRFileName)
				if err != nil {
					crdName := cnsoperatorv1alpha1.CnsVolumePolicySyncPlural +
						"." + cnsoperatorv1alpha1.SchemeGroupVersion.Group
					log.Errorf("failed to create or update %q CRD. Err: %+v", crdName, err)
					return err
				}
				err = k8s.CreateOrUpdateCustomResourceDefinitionFromManifest(ctx,
					cnsoperatorconfig.EmbedCnsVolumePolicySyncItemCRFile,
					cnsoperatorconfig.EmbedCnsVolumePolicySyncItemCRFileName)
				if err != nil {
					crdName := cnsoperatorv1alpha1.CnsVolumePolicySyncItemPlural +
						"." + cnsoperatorv1alpha1.SchemeGroupVersion.Group
					log.Errorf("failed to create or update %q CRD. Err: %+v", crdName, err)
					return err
				}
			} else {
				log.Infof("VolumeAttributesClass API not served on this cluster; skipping CnsVolumePolicySync CRDs")
			}
		}
		if cnsOperator.coCommonInterface.IsFSSEnabled(ctx, common.SupportsExposingStoragePolicyAttributes) {
			err = k8s.CreateCustomResourceDefinitionFromManifest(ctx, cnsoperatorconfig.EmbedClusterStoragePolicyInfoCRFile,
				cnsoperatorconfig.EmbedClusterStoragePolicyInfoCRFileName)
			if err != nil {
				crdName := cnsoperatorv1alpha1.ClusterStoragePolicyInfoPlural + "." + cnsoperatorv1alpha1.SchemeGroupVersion.Group
				log.Errorf("failed to create %q CRD. Err: %+v", crdName, err)
				return err
			}

			// Create InfraStoragePolicyInfo CRD
			err = k8s.CreateCustomResourceDefinitionFromManifest(ctx, cnsoperatorconfig.EmbedInfraStoragePolicyInfoCRFile,
				cnsoperatorconfig.EmbedInfraStoragePolicyInfoCRFileName)
			if err != nil {
				crdNameInfraStoragePolicyInfo := cnsoperatorv1alpha1.InfraStoragePolicyInfoPlural +
					"." + cnsoperatorv1alpha1.SchemeGroupVersion.Group
				log.Errorf("failed to create %q CRD. Err: %+v", crdNameInfraStoragePolicyInfo, err)
				return err
			}

			// Create StoragePolicyInfo CRD
			err = k8s.CreateCustomResourceDefinitionFromManifest(ctx, cnsoperatorconfig.EmbedStoragePolicyInfoCRFile,
				cnsoperatorconfig.EmbedStoragePolicyInfoCRFileName)
			if err != nil {
				crdNameStoragePolicyInfo := cnsoperatorv1alpha1.StoragePolicyInfoPlural +
					"." + cnsoperatorv1alpha1.SchemeGroupVersion.Group
				log.Errorf("failed to create %q CRD. Err: %+v", crdNameStoragePolicyInfo, err)
				return err
			}
		}
		syncer.IsPodVMOnStretchSupervisorFSSEnabled = cnsOperator.coCommonInterface.IsFSSEnabled(ctx,
			common.PodVMOnStretchedSupervisor)
		// Create CnsNodeVmAttachment CRD
		err = k8s.CreateCustomResourceDefinitionFromManifest(ctx, cnsoperatorconfig.EmbedCnsNodeVmAttachmentCRFile,
			cnsoperatorconfig.EmbedCnsNodeVmAttachmentCRFileName)
		if err != nil {
			crdNameNodeVMAttachment := cnsoperatorv1alpha1.CnsNodeVMAttachmentPlural +
				"." + cnsoperatorv1alpha1.SchemeGroupVersion.Group
			log.Errorf("failed to create %q CRD. Err: %+v", crdNameNodeVMAttachment, err)
			return err
		}

		if cnsOperator.coCommonInterface.IsFSSEnabled(ctx,
			common.SharedDiskFss) {
			// Create CnsNodeVMBatchAttachment CRD
			err = k8s.CreateCustomResourceDefinitionFromManifest(ctx,
				cnsoperatorconfig.EmbedCnsNodeVMBatchAttachmentCRFile,
				cnsoperatorconfig.EmbedCnsNodeVmABatchttachmentCRFileName)
			if err != nil {
				crdNameNodeVmBatchAttachment := cnsoperatorv1alpha1.CnsNodeVMBatchAttachmentPlural +
					"." + cnsoperatorv1alpha1.SchemeGroupVersion.Group
				log.Errorf("failed to create %q CRD. Err: %+v", crdNameNodeVmBatchAttachment, err)
				return err
			}

			err = watcher(ctx, cnsOperator)
			if err != nil {
				log.Error("Failed to watch on config file for changes to "+
					"CnsPVCProtectionCleanupIntervalInMin. Error: %+v", err)
				return err
			}

			// Start cleanup routine to remove orphaned PVC finalizers.
			// This handles cases where CnsNodeVMBatchAttachment CRs are deleted before
			// removing finalizers from their associated PVCs.
			log.Info("Starting go routine to cleanup orphaned PVC finalizers from batch attach.")

			// The same routine counts the PVCs that have not moved to independent persistent mode
			// yet, once the attach-state backfill is done. Both settings are read once at startup.
			countPendingMode := attachbackfill.IsFeatureOn(ctx)
			var backfillDone backfillDoneChecker
			if countPendingMode {
				coreClient, clientErr := newForConfig(restConfig)
				if clientErr != nil {
					log.Errorf("failed to create the core API client. Not counting PVCs that have not moved "+
						"to independent persistent mode. Err: %+v", clientErr)
					countPendingMode = false
				} else {
					backfillDone = attachintent.NewBackfillDoneReader(coreClient, commonconfig.GetCSINamespace())
				}
			}
			go func() {
				for {
					ctx, log = logger.GetNewContextWithLogger()
					log.Info("Triggering PVC finalizer cleanup routine")
					cleanupOrphanedBatchAttachPVCs(ctx, *restConfig)
					log.Info("Completed PVC finalizer cleanup")
					countPendingIndependentModePVCs(ctx, countPendingMode, backfillDone)
					for i := 1; i <= cnsOperator.configInfo.GetCfg().Global.CnsPVCProtectionCleanupIntervalInMin; i++ {
						time.Sleep(1 * time.Minute)
					}
				}
			}()
		}

		// Create CnsVolumeMetadata CRD
		err = k8s.CreateCustomResourceDefinitionFromManifest(ctx, cnsoperatorconfig.EmbedCnsVolumeMetadataCRFile,
			cnsoperatorconfig.EmbedCnsVolumeMetadataCRFileName)
		if err != nil {
			crdKindVolumeMetadata := reflect.TypeOf(cnsvolumemetadatav1alpha1.CnsVolumeMetadata{}).Name()
			log.Errorf("failed to create %q CRD. Err: %+v", crdKindVolumeMetadata, err)
			return err
		}

		var stretchedSupervisor bool
		if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.TKGsHA) {
			clusterComputeResourceMoIds, _, err := common.GetClusterComputeResourceMoIds(ctx)
			if err != nil {
				log.Errorf("failed to get clusterComputeResourceMoIds. err: %v", err)
				return err
			}
			if len(clusterComputeResourceMoIds) > 1 {
				stretchedSupervisor = true
			}
		}
		if stretchedSupervisor {
			log.Info("Observed stretchedSupervisor setup")
		}
		if !stretchedSupervisor || syncer.IsPodVMOnStretchSupervisorFSSEnabled {
			// Create CnsRegisterVolume CRD from manifest.
			log.Infof("Creating %q CRD", cnsoperatorv1alpha1.CnsRegisterVolumePlural)
			err = k8s.CreateCustomResourceDefinitionFromManifest(ctx, cnsoperatorconfig.EmbedCnsRegisterVolumeCRFile,
				cnsoperatorconfig.EmbedCnsRegisterVolumeCRFileName)
			if err != nil {
				log.Errorf("Failed to create %q CRD. Err: %+v", cnsoperatorv1alpha1.CnsRegisterVolumePlural, err)
				return err
			}
			log.Infof("%q CRD is created successfully", cnsoperatorv1alpha1.CnsRegisterVolumePlural)

			// Clean up routine to cleanup successful CnsRegisterVolume instances.
			log.Info("Starting go routine to cleanup successful CnsRegisterVolume instances.")
			err = watcher(ctx, cnsOperator)
			if err != nil {
				log.Error("Failed to watch on config file for changes to "+
					"CnsRegisterVolumesCleanupIntervalInMin. Error: %+v", err)
				return err
			}
			go func() {
				for {
					ctx, log = logger.GetNewContextWithLogger()
					log.Infof("Triggering CnsRegisterVolume cleanup routine")
					cleanUpCnsRegisterVolumeInstances(ctx, restConfig,
						cnsOperator.configInfo.GetCfg().Global.CnsRegisterVolumesCleanupIntervalInMin)
					log.Infof("Completed CnsRegisterVolume cleanup")
					for i := 1; i <= cnsOperator.configInfo.GetCfg().Global.CnsRegisterVolumesCleanupIntervalInMin; i++ {
						time.Sleep(time.Duration(1 * time.Minute))
					}
				}
			}()

			if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.WCPMobilityNonDisruptiveImport) {
				// Create CnsUnregisterVolume CRD from manifest.
				log.Infof("Creating %q CRD", cnsoperatorv1alpha1.CnsUnregisterVolumePlural)
				err = k8s.CreateCustomResourceDefinitionFromManifest(ctx, cnsoperatorconfig.EmbedCnsUnregisterVolumeCRFile,
					cnsoperatorconfig.EmbedCnsUnregisterVolumeCRFileName)
				if err != nil {
					log.Errorf("Failed to create %q CRD. Err: %+v", cnsoperatorv1alpha1.CnsUnregisterVolumePlural, err)
					return err
				}
				log.Infof("%q CRD is created successfully", cnsoperatorv1alpha1.CnsUnregisterVolumePlural)

				// Clean up routine to cleanup successful CnsUnregisterVolume instances.
				log.Info("Starting go routine to cleanup successful CnsUnregisterVolume instances.")
				err = watcher(ctx, cnsOperator)
				if err != nil {
					log.Error("Failed to watch on config file for changes to "+
						"CnsRegisterVolumesCleanupIntervalInMin. Error: %+v", err)
					return err
				}
				go func() {
					for {
						ctx, log = logger.GetNewContextWithLogger()
						log.Infof("Triggering CnsUnregisterVolume cleanup routine")
						cleanUpCnsUnregisterVolumeInstances(ctx, restConfig,
							cnsOperator.configInfo.GetCfg().Global.CnsRegisterVolumesCleanupIntervalInMin)
						log.Infof("Completed CnsUnregisterVolume cleanup")
						for i := 1; i <= cnsOperator.configInfo.GetCfg().Global.CnsRegisterVolumesCleanupIntervalInMin; i++ {
							time.Sleep(time.Duration(1 * time.Minute))
						}
					}
				}()
			}
		}

		if !stretchedSupervisor || syncer.IsWorkloadDomainIsolationSupported {
			if cnsOperator.coCommonInterface.IsFSSEnabled(ctx, common.FileVolume) {
				// Create CnsFileAccessConfig CRD from manifest if file volume feature
				// is enabled.
				err = k8s.CreateCustomResourceDefinitionFromManifest(ctx, cnsoperatorconfig.EmbedCnsFileAccessConfigCRFile,
					cnsoperatorconfig.EmbedCnsFileAccessConfigCRFileName)
				if err != nil {
					log.Errorf("Failed to create %q CRD. Err: %+v", cnsoperatorv1alpha1.CnsFileAccessConfigPlural, err)
					return err
				}
				// Create FileVolumeClients CRD from manifest if file volume feature
				// is enabled.
				err = k8s.CreateCustomResourceDefinitionFromManifest(ctx,
					internalapiscnsoperatorconfig.EmbedCnsFileVolumeClientFile,
					internalapiscnsoperatorconfig.EmbedCnsFileVolumeClientFileName)
				if err != nil {
					log.Errorf("Failed to create %q CRD. Err: %+v", internalapis.CnsFileVolumeClientPlural, err)
					return err
				}
			}
		}
	} else if clusterFlavor == cnstypes.CnsClusterFlavorVanilla {
		// Create CSINodeTopology CRD.
		err = k8s.CreateCustomResourceDefinitionFromManifest(ctx, csinodetopologyconfig.EmbedCSINodeTopologyFile,
			csinodetopologyconfig.EmbedCSINodeTopologyFileName)
		if err != nil {
			log.Errorf("Failed to create %q CRD. Error: %+v", csinodetopology.CRDSingular, err)
			return err
		}
	} else if clusterFlavor == cnstypes.CnsClusterFlavorGuest {
		if cnsOperator.coCommonInterface.IsFSSEnabled(ctx, common.TKGsHA) {
			// Create CSINodeTopology CRD.
			err = k8s.CreateCustomResourceDefinitionFromManifest(ctx, csinodetopologyconfig.EmbedCSINodeTopologyFile,
				csinodetopologyconfig.EmbedCSINodeTopologyFileName)
			if err != nil {
				log.Errorf("Failed to create %q CRD. Error: %+v", csinodetopology.CRDSingular, err)
				return err
			}
		}

		if cnsOperator.coCommonInterface.IsFSSEnabled(ctx, common.SupportsExposingStoragePolicyAttributes) {
			// Create ClusterStoragePolicyInfo CRD in the guest cluster.
			err = k8s.CreateCustomResourceDefinitionFromManifest(ctx,
				cnsoperatorconfig.EmbedClusterStoragePolicyInfoCRFile,
				cnsoperatorconfig.EmbedClusterStoragePolicyInfoCRFileName)
			if err != nil {
				crdName := cnsoperatorv1alpha1.ClusterStoragePolicyInfoPlural +
					"." + cnsoperatorv1alpha1.SchemeGroupVersion.Group
				log.Errorf("failed to create %q CRD. Err: %+v", crdName, err)
				return err
			}

			// Create VKSStoragePolicyInfo CRD in the guest cluster. It mirrors the Supervisor's
			// namespaced StoragePolicyInfo, but Cluster-scoped: a guest cluster is provisioned
			// inside a single Supervisor namespace and is therefore single-tenant, so it only
			// ever needs one object per policy. It has its own Kind (rather than reusing the
			// Kind StoragePolicyInfo) so the differing scope doesn't masquerade under an
			// identical Kind name across the two clusters.
			err = k8s.CreateCustomResourceDefinitionFromManifest(ctx,
				cnsoperatorconfig.EmbedVKSStoragePolicyInfoCRFile,
				cnsoperatorconfig.EmbedVKSStoragePolicyInfoCRFileName)
			if err != nil {
				crdName := cnsoperatorv1alpha1.VKSStoragePolicyInfoPlural +
					"." + cnsoperatorv1alpha1.SchemeGroupVersion.Group
				log.Errorf("failed to create %q CRD. Err: %+v", crdName, err)
				return err
			}
		}

		if cnsOperator.coCommonInterface.IsFSSEnabled(ctx, common.VKSRegisterVolume) {
			// Create VKSRegisterVolume CRD in the guest cluster.
			err = k8s.CreateCustomResourceDefinitionFromManifest(ctx,
				cnsoperatorconfig.EmbedVKSRegisterVolumeCRFile,
				cnsoperatorconfig.EmbedVKSRegisterVolumeCRFileName)
			if err != nil {
				crdName := cnsoperatorv1alpha1.VKSRegisterVolumePlural +
					"." + cnsoperatorv1alpha1.SchemeGroupVersion.Group
				log.Errorf("failed to create %q CRD. Err: %+v", crdName, err)
				return err
			}
		}
	}

	// Initialize the global scheme once before creating the manager
	scheme := getGlobalScheme(ctx)

	// Create a new operator to provide shared dependencies and start components
	// Setting namespace to empty would let operator watch all namespaces.
	metricsOpts := metricsServerOptions()
	log.Infof("CNS Operator controller-runtime metrics bind address: %q", metricsOpts.BindAddress)
	mgr, err := manager.New(restConfig, manager.Options{
		Scheme:  scheme,
		Metrics: metricsOpts,
		// No controller here watches PVC/PV, only Get()s them, so don't let the manager
		// cache them — at 120K+ PVC scale that cache alone costs 1GB+.
		Client: client.Options{
			Cache: &client.CacheOptions{
				DisableFor: []client.Object{
					&corev1.PersistentVolumeClaim{},
					&corev1.PersistentVolume{},
				},
			},
		},
		// managedFields is never read; strip it from what this manager still caches.
		Cache: ctrlcache.Options{
			DefaultTransform: k8s.TransformStripManagedFields,
		},
	})
	if err != nil {
		log.Errorf("failed to create new Cns operator instance. Err: %+v", err)
		return err
	}

	log.Info("Registering Components for Cns Operator")

	// Setup all Controllers.
	if err := controller.AddToManager(mgr, clusterFlavor, cnsOperator.configInfo, volumeManager); err != nil {
		log.Errorf("failed to setup the controller for Cns operator. Err: %+v", err)
		return err
	}

	log.Info("Starting Cns Operator")

	// Start the operator.
	if err := mgr.Start(ctx); err != nil {
		log.Errorf("failed to start Cns operator. Err: %+v", err)
		return err
	}
	return nil
}

// InitCommonModules initializes the common modules for all flavors.
func InitCommonModules(ctx context.Context, clusterFlavor cnstypes.CnsClusterFlavor,
	coInitParams *interface{}) error {
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	var err error
	if clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
		commonco.ContainerOrchestratorUtility, err = commonco.GetContainerOrchestratorInterface(ctx,
			common.Kubernetes, cnstypes.CnsClusterFlavorWorkload, *coInitParams)
	} else if clusterFlavor == cnstypes.CnsClusterFlavorVanilla {
		commonco.ContainerOrchestratorUtility, err = commonco.GetContainerOrchestratorInterface(ctx,
			common.Kubernetes, cnstypes.CnsClusterFlavorVanilla, *coInitParams)
	} else if clusterFlavor == cnstypes.CnsClusterFlavorGuest {
		commonco.ContainerOrchestratorUtility, err = commonco.GetContainerOrchestratorInterface(ctx,
			common.Kubernetes, cnstypes.CnsClusterFlavorGuest, *coInitParams)
	}
	if err != nil {
		log.Errorf("failed to create CO agnostic interface. Err: %v", err)
		return err
	}

	if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.TriggerCsiFullSync) {
		log.Infof("Triggerfullsync feature enabled")
		err := k8s.CreateCustomResourceDefinitionFromManifest(ctx, internalapiscnsoperatorconfig.EmbedTriggerCsiFullSync,
			internalapiscnsoperatorconfig.EmbedTriggerCsiFullSyncName)
		if err != nil {
			log.Errorf("Failed to create %q CRD. Err: %+v", internalapis.TriggerCsiFullSyncPlural, err)
			return err
		}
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
		// Check if TriggerCsiFullSync instance is present. If not present,
		// create the TriggerCsiFullSync instance with name "csifullsync".
		// If present, update the TriggerCsiFullSync.Status.InProgress to false if
		// a full sync is already running.
		triggerCsiFullSyncInstance := &triggercsifullsyncv1alpha1.TriggerCsiFullSync{}
		key := k8stypes.NamespacedName{Namespace: "", Name: common.TriggerCsiFullSyncCRName}
		if err := cnsOperatorClient.Get(ctx, key, triggerCsiFullSyncInstance); err != nil {
			if apierrors.IsNotFound(err) {
				newtriggerCsiFullSyncInstance := triggercsifullsyncv1alpha1.CreateTriggerCsiFullSyncInstance()
				if err := cnsOperatorClient.Create(ctx, newtriggerCsiFullSyncInstance); err != nil {
					log.Errorf("Failed to create TriggerCsiFullSync instance: %q. Error: %v",
						common.TriggerCsiFullSyncCRName, err)
					return err
				}
				log.Infof("Created the a new instance of %q TriggerCsiFullSync instance as it was not found.",
					common.TriggerCsiFullSyncCRName)
			} else {
				log.Errorf("Failed to get TriggerCsiFullSync instance: %q. Error: %v",
					common.TriggerCsiFullSyncCRName, err)
				return err
			}
		}
		if triggerCsiFullSyncInstance.Status.InProgress {
			log.Infof("Found %q instance with InProgress set to true on syncer startup. "+
				"Resetting InProgress field to false as no full sync is currently running",
				common.TriggerCsiFullSyncCRName)
			triggerCsiFullSyncInstance.Status.InProgress = false
			if err := cnsOperatorClient.Update(ctx, triggerCsiFullSyncInstance); err != nil {
				log.Errorf("Failed to update TriggerCsiFullSync instance: %q with Status.InProgress set to false. "+
					"Error: %v", common.TriggerCsiFullSyncCRName, err)
				return err
			}
		}
	}
	return nil
}

// watcher watches on the vsphere.conf file mounted as secret within the syncer
// container.
func watcher(ctx context.Context, cnsOperator *cnsOperatorInfo) error {
	log := logger.GetLogger(ctx)
	cfgPath := commonconfig.GetConfigPath(ctx)
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		log.Errorf("Failed to create fsnotify watcher. Err: %+v", err)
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
					log.Infof("Reloading Configuration")
					err := reloadConfiguration(ctx, cnsOperator)
					if err != nil {
						log.Infof("Failed to reload configuration from: %q. Err: %+v", cfgPath, err)
					} else {
						log.Infof("Successfully reloaded configuration from: %q", cfgPath)
					}
				}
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
		log.Errorf("Failed to watch on path: %q. err=%v", cfgDirPath, err)
	}
	return err
}

// reloadConfiguration reloads configuration from the secret, and cnsOperatorInfo
// with the latest configInfo.
func reloadConfiguration(ctx context.Context, cnsOperator *cnsOperatorInfo) error {
	log := logger.GetLogger(ctx)
	cfg, err := commonconfig.GetConfig(ctx)
	if err != nil {
		log.Errorf("Failed to read config. Error: %+v", err)
		return err
	}
	// Update in place, as the controllers hold the same ConfigurationInfo pointer (see AddToManager) and must
	// observe the reloaded config.
	cnsOperator.configInfo.SetCfg(cfg)
	log.Infof("Reloaded the value for CnsRegisterVolumesCleanupIntervalInMin to %d",
		cnsOperator.configInfo.GetCfg().Global.CnsRegisterVolumesCleanupIntervalInMin)
	return nil
}

// volumeAttributesClassAPIAvailable reports whether the API server serves storage.k8s.io/v1
// VolumeAttributesClass (K8s 1.34+). It queries discovery for storage.k8s.io/v1 only.
func volumeAttributesClassAPIAvailable(cfg *restclient.Config) (bool, error) {
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return false, err
	}
	resources, err := dc.ServerResourcesForGroupVersion(storagev1.SchemeGroupVersion.String())
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	for i := range resources.APIResources {
		if resources.APIResources[i].Name == common.VolumeAttributesClassResourceName {
			return true, nil
		}
	}
	return false, nil
}
