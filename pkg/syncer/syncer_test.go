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
	"sync"
	"testing"
	"time"

	"github.com/davecgh/go-spew/spew"
	"github.com/google/uuid"
	promclient "github.com/prometheus/client_golang/prometheus"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/vim25/mo"
	vimtypes "github.com/vmware/govmomi/vim25/types"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	clientset "k8s.io/client-go/kubernetes"
	testclient "k8s.io/client-go/kubernetes/fake"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/node"
	cnsvolumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/prometheus"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
	csinodetopologyv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/csinodetopology/v1alpha1"
	k8stesting "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes/testing"
)

const (
	testVolumeName       = "test-pv"
	testPVCName          = "test-pvc"
	testSCName           = "test-sc"
	testPodName          = "test-pod"
	testClusterName      = "test-cluster"
	gbInMb               = 1024
	testVolumeType       = "BLOCK"
	testPVCLabelName     = "test-PVC-label"
	testPVCLabelValue    = "test-PVC-value"
	testPVLabelName      = "test-PV-label"
	testPVLabelValue     = "test-PV-value"
	testPodLabelName     = "test-Pod-label"
	testPodLabelValue    = "test-Pod-value"
	newTestPVLabelValue  = "new-test-PV-value"
	newTestPVCLabelValue = "new-test-PVC-value"
	PVC                  = "PVC"
	PV                   = "PV"
	POD                  = "POD"
	testNamespace        = "default"
)

var (
	csiConfig        *cnsconfig.Config
	ctx              context.Context
	cnsVCenterConfig *cnsvsphere.VirtualCenterConfig
	err              error
	virtualCenter    *cnsvsphere.VirtualCenter
	metadataSyncer   *metadataSyncInformer
	k8sclient        clientset.Interface
	dc               []*cnsvsphere.Datacenter
	volumeManager    cnsvolumes.Manager
	dsList           []vimtypes.ManagedObjectReference
	cancel           context.CancelFunc
)

func TestSyncerWorkflows(t *testing.T) {
	// Create context.
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()

	t.Log("TestSyncerWorkflows: start")
	vcsimParams := unittestcommon.VcsimParams{
		Datacenters:     1,
		Clusters:        1,
		HostsPerCluster: 2,
		VMsPerCluster:   2,
		StandaloneHosts: 0,
		Datastores:      1,
		Version:         "7.0.3",
		ApiVersion:      "7.0",
	}
	csiConfig, _ = unittestcommon.ConfigFromEnvOrVCSim(ctx, vcsimParams, false)
	defer func() {
		err = os.Unsetenv("VSPHERE_CSI_CONFIG")
		if err != nil {
			t.Logf("failed to unset VSPHERE_CSI_CONFIG. err=%v", err)
		}
		err = os.Remove("test_vsphere.conf")
		if err != nil {
			t.Logf("failed to remove test_vsphere.conf. err=%v", err)
		}
	}()

	// CNS based CSI requires a valid cluster name.
	csiConfig.Global.ClusterID = testClusterName
	// Normally set by InitMetadataSyncer
	clusterIDforVolumeMetadata = testClusterName

	// Init VC configuration.
	cnsVCenterConfig, err = cnsvsphere.GetVirtualCenterConfig(ctx, csiConfig)
	if err != nil {
		t.Errorf("failed to get virtualCenter. err=%v", err)
		t.Fatal(err)
	}

	configInfo := &cnsconfig.ConfigurationInfo{}
	configInfo.SetCfg(csiConfig)

	virtualCenter, err = cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, cnsVCenterConfig, false)
	if err != nil {
		t.Fatal(err)
	}

	err = virtualCenter.ConnectCns(ctx)
	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		if virtualCenter != nil {
			err = virtualCenter.Disconnect(ctx)
			if err != nil {
				t.Error(err)
			}
		}
	}()

	volumeManager, err = cnsvolumes.GetManager(ctx, virtualCenter, nil, false, false, false, "", "", "")
	if err != nil {
		t.Fatalf("failed to create an instance of volume manager. err=%v", err)
	}

	err = volumeManager.ResetManager(ctx, virtualCenter)
	if err != nil {
		t.Fatalf("failed to reset volume manager with new vcenter. err=%v", err)
	}

	// Initialize metadata syncer object.
	metadataSyncer = &metadataSyncInformer{
		volumeManagers: make(map[commontypes.FQDN]cnsvolumes.Manager),
	}
	metadataSyncer.configInfo = configInfo
	metadataSyncer.volumeManager = volumeManager
	metadataSyncer.volumeManagers[virtualCenter.Config.Host] = volumeManager
	metadataSyncer.host = virtualCenter.Config.Host
	volumeOperationsLock = make(map[commontypes.FQDN]*sync.Mutex)
	volumeOperationsLock[metadataSyncer.host] = &sync.Mutex{}

	// Create the kubernetes client from config or env.
	// Here we should use a faked client to avoid test inteference with running
	// metadata syncer pod in real Kubernetes cluster.
	k8sclient = testclient.NewClientset()
	// Use k8stesting.NewInformerForTest to create a fresh factory bound to the
	// new fake client without touching the process-level singleton. This ensures
	// each test run gets its own isolated informer and listers.
	metadataSyncer.k8sInformerManager = k8stesting.NewInformerForTest(ctx, k8sclient)
	metadataSyncer.k8sInformerManager.GetPodLister()
	metadataSyncer.pvLister = metadataSyncer.k8sInformerManager.GetPVLister()
	metadataSyncer.pvcLister = metadataSyncer.k8sInformerManager.GetPVCLister()
	metadataSyncer.podLister = metadataSyncer.k8sInformerManager.GetPodLister()
	metadataSyncer.k8sInformerManager.Listen()

	_, err := unittestcommon.GetFakeVolumeMigrationService(ctx,
		&metadataSyncer.volumeManager, metadataSyncer.configInfo.GetCfg())
	if err != nil {
		t.Fatalf("failed to get migration service. Err: %v", err)
	}
	metadataSyncer.coCommonInterface, err = unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	if err != nil {
		t.Fatalf("Failed to create co agnostic interface. err=%v", err)
	}

	var sharedDatastore string
	if v := os.Getenv("VSPHERE_DATASTORE_URL"); v != "" {
		sharedDatastore = v
	} else {
		datastores, err := find.NewFinder(virtualCenter.Client.Client).DatastoreList(ctx, "*")
		if err != nil {
			t.Fatalf("failed to get datastores. Err: %v", err)
		}
		var ds mo.Datastore
		err = virtualCenter.Client.RetrieveOne(ctx, datastores[0].Reference(), []string{"info"}, &ds)
		if err != nil {
			t.Fatalf("failed to get datastore info. Err: %v", err)
		}
		sharedDatastore = ds.Info.GetDatastoreInfo().Url
	}
	dc, err = virtualCenter.GetDatacenters(ctx)
	if err != nil || len(dc) == 0 {
		t.Errorf("failed to get datacenter for the path: %s. Error: %v", cnsVCenterConfig.DatacenterPaths[0], err)
		t.Fatal(err)
		return
	}

	datastoreInfoObj, err := dc[0].GetDatastoreInfoByURL(ctx, sharedDatastore)
	if err != nil {
		t.Errorf("failed to get datastore with URL: %s. Error: %v", sharedDatastore, err)
		t.Fatal(err)
		return
	}
	dsList = append(dsList, datastoreInfoObj.Datastore.Reference())
	runTestMetadataSyncInformer(t)
	runTestFullSyncWorkflows(t)
	runTestCsiFullSync_WorkloadCluster(t)
	t.Log("TestSyncerWorkflows: end")
}

// This test verifies the following workflows:
//    1. pv update/delete for dynamically created pv
//    2. pv update/delete for statically created pv
//    3. pvc update/delete
//    4. pod update/delete
//
// Test Steps:
//    1. Setup configuration.
//       a. VC config is either simulated or derived from env.
//       b. k8sclient is simulated or derived from env - based on env varible
//          USE_K8S_CLIENT.
//    2. Dynamically create a test volume on vc.
//    3. Verify pv update workflow.
//    4. Delete test volume with delete disk=false.
//    5. Statically create test volume on k8s with volumeHandle = recently
//       deleted volume.
//    5. Verify pv update workflow.
//    6. Create pvc on k8s to bound to recently created pv.
//    7. Verify pvc update workflow.
//    8. Create pod on k8s to bound to recently created pvc.
//    9. Verify pod update workflow.
//    10. Verify pod delete workflow.
//    11. Verify pvc delete workflow.
//    12. Verify pv delete workflow.

func runTestMetadataSyncInformer(t *testing.T) {

	t.Log("TestMetadataSyncInformer start")
	// Create a test volume.
	createSpec := cnstypes.CnsVolumeCreateSpec{
		DynamicData: vimtypes.DynamicData{},
		Name:        testPVCName,
		VolumeType:  testVolumeType,
		Datastores:  dsList,
		Metadata: cnstypes.CnsVolumeMetadata{
			DynamicData: vimtypes.DynamicData{},
			ContainerCluster: cnstypes.CnsContainerCluster{
				ClusterType: string(cnstypes.CnsClusterTypeKubernetes),
				ClusterId:   metadataSyncer.configInfo.GetCfg().Global.ClusterID,
				VSphereUser: metadataSyncer.configInfo.GetCfg().VirtualCenter[metadataSyncer.host].User,
			},
		},
		BackingObjectDetails: &cnstypes.CnsBlockBackingDetails{
			CnsBackingObjectDetails: cnstypes.CnsBackingObjectDetails{CapacityInMb: gbInMb},
		},
	}

	volumeInfo, _, err := volumeManager.CreateVolume(ctx, &createSpec, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Set volume id to be queried.
	queryFilter := cnstypes.CnsQueryFilter{
		VolumeIds: []cnstypes.CnsVolumeId{
			{
				Id: volumeInfo.VolumeID.Id,
			},
		},
	}

	// Verify if volume is created.
	queryResult, err := virtualCenter.CnsClient.QueryVolume(ctx, &queryFilter)
	if err != nil {
		t.Fatal(err)
	}

	if len(queryResult.Volumes) == 0 || queryResult.Volumes[0].VolumeId.Id != volumeInfo.VolumeID.Id {
		t.Fatalf("failed to find the newly created volume with ID: %s", volumeInfo.VolumeID.Id)
	}

	// Set old and new PV labels.
	var oldLabel map[string]string
	var newLabel map[string]string

	oldLabel = make(map[string]string)
	newLabel = make(map[string]string)
	newLabel[testPVLabelName] = testPVLabelValue

	// Test pvUpdate workflow for dynamic provisioning of Volume.
	pvName := testVolumeName + "-" + uuid.New().String()
	oldPv := getPersistentVolumeSpec(pvName, volumeInfo.VolumeID.Id,
		v1.PersistentVolumeReclaimRetain, oldLabel, v1.VolumeAvailable, "")
	newPv := getPersistentVolumeSpec(pvName, volumeInfo.VolumeID.Id,
		v1.PersistentVolumeReclaimRetain, newLabel, v1.VolumeAvailable, "")

	pvUpdated(oldPv, newPv, metadataSyncer)

	// Verify pv label of volume matches that of updated metadata.
	if queryResult, err = virtualCenter.CnsClient.QueryVolume(ctx, &queryFilter); err != nil {
		t.Fatal(err)
	}
	if err = verifyUpdateOperation(queryResult, volumeInfo.VolumeID.Id, PV, newPv.Name, testPVLabelValue); err != nil {
		t.Fatal(err)
	}

	// Delete volume with DeleteDisk=false.
	if _, err = volumeManager.DeleteVolume(ctx, volumeInfo.VolumeID.Id, false); err != nil {
		t.Fatal(err)
	}

	// Create PV on K8S with VolumeHandle of recently deleted Volume.
	pvcName := testPVCName + "-" + uuid.New().String()
	pv := getPersistentVolumeSpec(pvcName, volumeInfo.VolumeID.Id,
		v1.PersistentVolumeReclaimRetain, nil, v1.VolumeAvailable, "")
	if pv, err = k8sclient.CoreV1().PersistentVolumes().Create(ctx, pv, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	// Test pvUpdate workflow on VC for static provisioning of Volume.
	// pvUpdate should create the volume on vc for static provisioning.
	pvName = testVolumeName + "-" + uuid.New().String()
	oldPv = getPersistentVolumeSpec(pvName, volumeInfo.VolumeID.Id,
		v1.PersistentVolumeReclaimRetain, oldLabel, v1.VolumePending, "")
	newPv = getPersistentVolumeSpec(pvName, volumeInfo.VolumeID.Id,
		v1.PersistentVolumeReclaimRetain, newLabel, v1.VolumeAvailable, "")

	pvUpdated(oldPv, newPv, metadataSyncer)

	// Verify pv label of volume matches that of updated metadata.
	if queryResult, err = virtualCenter.CnsClient.QueryVolume(ctx, &queryFilter); err != nil {
		t.Fatal(err)
	}
	if err = verifyUpdateOperation(queryResult, volumeInfo.VolumeID.Id, PV, newPv.Name, testPVLabelValue); err != nil {
		t.Fatal(err)
	}

	// Create PVC on K8S to bound to recently created PV.
	namespace := testNamespace
	oldPVCLabel := make(map[string]string)
	newPVCLabel := make(map[string]string)
	newPVCLabel[testPVCLabelName] = testPVCLabelValue
	pvcName = testPVCName + "-" + uuid.New().String()
	pvc := getPersistentVolumeClaimSpec(pvcName, namespace, oldPVCLabel, pv.Name, "")
	if pvc, err = k8sclient.CoreV1().PersistentVolumeClaims(namespace).Create(
		ctx, pvc, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	// Test pvcUpdate workflow on VC.
	oldPvc := getPersistentVolumeClaimSpec(pvcName, testNamespace, oldPVCLabel, pv.Name, "")
	newPvc := getPersistentVolumeClaimSpec(pvcName, testNamespace, newPVCLabel, pv.Name, "")
	// Wait for the specific PV this PVC references to appear in the lister so
	// that pvcUpdated does not fall back to k8s.NewClient (which fails outside
	// a running cluster because there is no service-account token).
	waitForPVInLister(pv.Name)
	pvcUpdated(oldPvc, newPvc, metadataSyncer)

	// Verify pvc label of volume matches that of updated metadata.
	if queryResult, err = virtualCenter.CnsClient.QueryVolume(ctx, &queryFilter); err != nil {
		t.Fatal(err)
	}
	if err = verifyUpdateOperation(queryResult, volumeInfo.VolumeID.Id, PVC, newPvc.Name, testPVCLabelValue); err != nil {
		t.Fatal(err)
	}

	// Create Pod on K8S with claim = recently created pvc.
	oldPodLabel := make(map[string]string)
	newPodLabel := make(map[string]string)
	newPodLabel[testPodLabelName] = testPodLabelValue
	pod := getPodSpec(testNamespace, oldPodLabel, pvc.Name, v1.PodRunning)
	if pod, err = k8sclient.CoreV1().Pods(namespace).Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	// Test podUpdate workflow on VC.
	oldPod := getPodSpec(testNamespace, oldPodLabel, pvc.Name, v1.PodPending)
	newPod := getPodSpec(testNamespace, newPodLabel, pvc.Name, v1.PodRunning)
	podUpdated(oldPod, newPod, metadataSyncer)

	// Verify pod label of volume matches that of updated metadata.
	if queryResult, err = virtualCenter.CnsClient.QueryVolume(ctx, &queryFilter); err != nil {
		t.Fatal(err)
	}
	if err = verifyUpdateOperation(queryResult, volumeInfo.VolumeID.Id, POD, newPod.Name, ""); err != nil {
		t.Fatal(err)
	}

	// Test podDeleted workflow on VC.
	podDeleted(newPod, metadataSyncer)
	if queryResult, err = virtualCenter.CnsClient.QueryVolume(ctx, &queryFilter); err != nil {
		t.Fatal(err)
	}
	if err = verifyDeleteOperation(queryResult, volumeInfo.VolumeID.Id, POD); err != nil {
		t.Fatal(err)
	}

	// Test pvcDelete workflow.
	waitForPVInLister(pv.Name)
	pvcDeleted(newPvc, metadataSyncer)
	if queryResult, err = virtualCenter.CnsClient.QueryVolume(ctx, &queryFilter); err != nil {
		t.Fatal(err)
	}
	if err = verifyDeleteOperation(queryResult, volumeInfo.VolumeID.Id, PVC); err != nil {
		t.Fatal(err)
	}

	// Test pvDelete workflow.
	pvDeleted(newPv, metadataSyncer)
	if queryResult, err = virtualCenter.CnsClient.QueryVolume(ctx, &queryFilter); err != nil {
		t.Fatal(err)
	}
	if err = verifyDeleteOperation(queryResult, volumeInfo.VolumeID.Id, PV); err != nil {
		t.Fatal(err)
	}

	// Cleanup on K8S.
	if err = k8sclient.CoreV1().Pods(namespace).Delete(ctx, pod.Name, *metav1.NewDeleteOptions(0)); err != nil {
		t.Fatal(err)
	}
	if err = k8sclient.CoreV1().PersistentVolumeClaims(namespace).
		Delete(ctx, pvc.Name, *metav1.NewDeleteOptions(0)); err != nil {
		t.Fatal(err)
	}
	if err = k8sclient.CoreV1().PersistentVolumes().Delete(ctx, pv.Name, *metav1.NewDeleteOptions(0)); err != nil {
		t.Fatal(err)
	}

	t.Log("TestMetadataSyncInformer end")

}

// verifyDeleteOperation verifies if a delete operation was successful.
func verifyDeleteOperation(queryResult *cnstypes.CnsQueryResult, volumeID string, resourceType string) error {
	if len(queryResult.Volumes) == 0 && resourceType == PV {
		return nil
	}
	entityMetadata := queryResult.Volumes[0].Metadata.EntityMetadata
	for _, metadata := range entityMetadata {
		if len(metadata.GetCnsEntityMetadata().Labels) == 0 {
			continue
		}
		queryLabel := metadata.GetCnsEntityMetadata().Labels[0].Key
		queryValue := metadata.GetCnsEntityMetadata().Labels[0].Value
		if resourceType == PVC && queryLabel == testPVCLabelName && queryValue == testPVCLabelValue {
			return fmt.Errorf("delete operation failed for volume Id %s and resource type %s ", volumeID, resourceType)
		}
		if resourceType == PV && queryLabel == testPVLabelName && queryValue == testPVLabelValue {
			return fmt.Errorf("delete operation failed for volume Id %s and resource type %s ", volumeID, resourceType)
		}
		if resourceType == POD && queryLabel == testPodLabelName && queryValue == testPodLabelValue {
			return fmt.Errorf("delete operation failed for volume Id %s and resource type %s ", volumeID, resourceType)
		}
	}
	return nil
}

// verifyUpdateOperation verifies if an update operation was successful.
func verifyUpdateOperation(queryResult *cnstypes.CnsQueryResult, volumeID string,
	resourceType string, resourceName string, resourceNewLabel string) error {
	if len(queryResult.Volumes) == 0 || len(queryResult.Volumes[0].Metadata.EntityMetadata) == 0 {
		return fmt.Errorf("update operation failed for volume Id %s for resource type %s with queryResult: %v",
			volumeID, resourceType, spew.Sdump(queryResult))
	}
	entityMetadata := queryResult.Volumes[0].Metadata.EntityMetadata
	for _, baseMetadata := range entityMetadata {
		metadata := interface{}(baseMetadata).(*cnstypes.CnsKubernetesEntityMetadata)
		if resourceType == POD && metadata.EntityType == "POD" && metadata.EntityName == resourceName &&
			len(metadata.Labels) == 0 {
			return nil
		}
		if len(metadata.Labels) == 0 {
			return fmt.Errorf("update operation failed for volume Id %s and resource type %s queryResult: %v",
				volumeID, metadata.EntityType, spew.Sdump(queryResult))
		}
		queryLabel := metadata.Labels[0].Key
		queryValue := metadata.Labels[0].Value
		if resourceType == PVC && metadata.EntityType == "PERSISTENT_VOLUME_CLAIM" &&
			metadata.EntityName == resourceName && queryLabel == testPVCLabelName && queryValue == resourceNewLabel {
			return nil
		}
		if resourceType == PV && metadata.EntityType == "PERSISTENT_VOLUME" &&
			metadata.EntityName == resourceName && queryLabel == testPVLabelName && queryValue == resourceNewLabel {
			return nil
		}
	}
	return fmt.Errorf("update operation failed for volume Id: %s for resource type %s with queryResult: %v",
		volumeID, resourceType, spew.Sdump(queryResult))
}

// getPersistentVolumeSpec creates PV volume spec with given Volume Handle,
// Reclaim Policy, Labels and Phase.
func getPersistentVolumeSpec(volumeName string, volumeHandle string,
	persistentVolumeReclaimPolicy v1.PersistentVolumeReclaimPolicy, labels map[string]string,
	phase v1.PersistentVolumePhase, claimRefName string) *v1.PersistentVolume {
	var pv *v1.PersistentVolume
	var claimRef *v1.ObjectReference
	if claimRefName != "" {
		claimRef = &v1.ObjectReference{
			Name:      claimRefName,
			Namespace: testNamespace,
		}
	}
	pv = &v1.PersistentVolume{
		TypeMeta: metav1.TypeMeta{
			Kind:       "PersistentVolume",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:              volumeName,
			Generation:        0,
			CreationTimestamp: metav1.Time{},
		},
		Spec: v1.PersistentVolumeSpec{
			Capacity: v1.ResourceList{
				v1.ResourceName(v1.ResourceStorage): resource.MustParse("2Gi"),
			},
			PersistentVolumeSource: v1.PersistentVolumeSource{
				CSI: &v1.CSIPersistentVolumeSource{
					Driver:       csitypes.Name,
					VolumeHandle: volumeHandle,
					ReadOnly:     false,
					FSType:       "ext4",
				},
			},
			AccessModes: []v1.PersistentVolumeAccessMode{
				v1.ReadWriteOnce,
			},
			ClaimRef:                      claimRef,
			PersistentVolumeReclaimPolicy: persistentVolumeReclaimPolicy,
			StorageClassName:              "",
		},
		Status: v1.PersistentVolumeStatus{},
	}
	if labels != nil {
		pv.Labels = labels
	}
	pv.Status.Phase = phase
	return pv
}

// getPersistentVolumeClaimSpec gets vsphere persistent volume spec with given
// selector labels.
func getPersistentVolumeClaimSpec(pvcName string, namespace string,
	labels map[string]string, pvName string, scName string) *v1.PersistentVolumeClaim {
	pvc := &v1.PersistentVolumeClaim{
		TypeMeta: metav1.TypeMeta{
			Kind:       "",
			APIVersion: "",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:              pvcName,
			Namespace:         namespace,
			Generation:        0,
			CreationTimestamp: metav1.Time{},
		},
		Spec: v1.PersistentVolumeClaimSpec{
			AccessModes: []v1.PersistentVolumeAccessMode{
				v1.ReadWriteOnce,
			},
			Resources: v1.VolumeResourceRequirements{
				Requests: v1.ResourceList{
					v1.ResourceName(v1.ResourceStorage): resource.MustParse("1Gi"),
				},
			},
			VolumeName:       pvName,
			StorageClassName: &scName,
		},
		Status: v1.PersistentVolumeClaimStatus{
			Phase: "Bound",
		},
	}
	if labels != nil {
		pvc.Labels = labels
		pvc.Spec.Selector = &metav1.LabelSelector{MatchLabels: labels}
	}

	return pvc
}

// This test verifies the fullsync workflow:
//  1. PV does not exist in K8S, but exist in CNS cache, fullsync should
//     delete this volume from CNS cache.
//  2. PV and PVC exist in K8S, but does not exist in CNS cache, fullsync
//     should create this volume in CNS cache.
//  3. PV and PVC exist in K8S and CNS cache, update the label of PV and
//     PVC in K8S, fullsync should update the label in CNS cache.
//  4. Pod is created in K8S with PVC, fullsync should update the Pod in
//     CNS cache.
func runTestFullSyncWorkflows(t *testing.T) {
	t.Log("TestFullSyncWorkflows start")
	// Create spec for new volume.
	t.Logf("csiConfig: %v", csiConfig)
	createSpec := cnstypes.CnsVolumeCreateSpec{
		DynamicData: vimtypes.DynamicData{},
		Name:        testVolumeName,
		VolumeType:  testVolumeType,
		Datastores:  dsList,
		Metadata: cnstypes.CnsVolumeMetadata{
			DynamicData: vimtypes.DynamicData{},
			ContainerCluster: cnstypes.CnsContainerCluster{
				ClusterType: string(cnstypes.CnsClusterTypeKubernetes),
				ClusterId:   csiConfig.Global.ClusterID,
				VSphereUser: csiConfig.VirtualCenter[cnsVCenterConfig.Host].User,
			},
		},
		BackingObjectDetails: &cnstypes.CnsBlockBackingDetails{
			CnsBackingObjectDetails: cnstypes.CnsBackingObjectDetails{CapacityInMb: gbInMb},
		},
	}
	cnsCreationMap = make(map[commontypes.FQDN]map[string]bool)
	cnsCreationMap[csiConfig.Global.VCenterIP] = make(map[string]bool)

	volumeInfo, _, err := volumeManager.CreateVolume(ctx, &createSpec, nil)
	if err != nil {
		t.Errorf("failed to create volume. Error: %+v", err)
		t.Fatal(err)
		return
	}

	// Set volume id to be queried.
	queryFilter := cnstypes.CnsQueryFilter{
		VolumeIds: []cnstypes.CnsVolumeId{
			{
				Id: volumeInfo.VolumeID.Id,
			},
		},
	}

	// Verify if volume is created.
	queryResult, err := virtualCenter.CnsClient.QueryVolume(ctx, &queryFilter)
	if err != nil {
		t.Fatal(err)
	}

	if len(queryResult.Volumes) != 1 && queryResult.Volumes[0].VolumeId.Id != volumeInfo.VolumeID.Id {
		t.Fatalf("failed to find the newly created volume with ID: %s", volumeInfo.VolumeID.Id)
	}
	cnsDeletionMap = make(map[commontypes.FQDN]map[string]bool)
	cnsDeletionMap[csiConfig.Global.VCenterIP] = make(map[string]bool)
	pvMissingLabeledMap = make(map[commontypes.FQDN]map[string]bool)
	pvMissingLabeledMap[csiConfig.Global.VCenterIP] = make(map[string]bool)
	// PV does not exist in K8S, but volume exists in CNS cache.
	// Per the cns-health-initiative design, fullsync no longer unregisters
	// such volumes; instead it labels them with pv_missing=true on their
	// PV-type CnsKubernetesEntityMetadata after a two-cycle grace period.
	// This labeling is gated behind ImprovedVolumeVisibility, so enable it
	// for this scenario and restore the prior state afterward.
	fssSetter, ok := metadataSyncer.coCommonInterface.(interface {
		EnableFSS(context.Context, string) error
		DisableFSS(context.Context, string) error
	})
	if !ok {
		t.Fatalf("coCommonInterface does not support EnableFSS/DisableFSS")
	}
	if err := fssSetter.EnableFSS(ctx, common.ImprovedVolumeVisibility); err != nil {
		t.Fatalf("failed to enable %s FSS: %v", common.ImprovedVolumeVisibility, err)
	}
	defer func() {
		if err := fssSetter.DisableFSS(ctx, common.ImprovedVolumeVisibility); err != nil {
			t.Errorf("failed to disable %s FSS: %v", common.ImprovedVolumeVisibility, err)
		}
	}()
	waitForListerSync()
	err = CsiFullSync(ctx, metadataSyncer, csiConfig.Global.VCenterIP)
	if err != nil {
		t.Fatal(err)
	}
	err = CsiFullSync(ctx, metadataSyncer, csiConfig.Global.VCenterIP)
	if err != nil {
		t.Fatal(err)
	}

	// Verify the volume is still registered in CNS and now carries the
	// pv_missing=true label on a PV-type entity.
	queryResult, err = virtualCenter.CnsClient.QueryVolume(ctx, &queryFilter)
	if err != nil {
		t.Fatal(err)
	}

	if len(queryResult.Volumes) != 1 {
		t.Fatalf("Full sync should have retained the volume; got %d volume(s)", len(queryResult.Volumes))
	}
	foundPVMissing := false
	for _, baseEm := range queryResult.Volumes[0].Metadata.EntityMetadata {
		em, ok := baseEm.(*cnstypes.CnsKubernetesEntityMetadata)
		if !ok {
			continue
		}
		if em.EntityType != string(cnstypes.CnsKubernetesEntityTypePV) {
			continue
		}
		for _, kv := range em.Labels {
			if kv.Key == prometheus.PrometheusPVMissingLabelKey &&
				kv.Value == prometheus.PrometheusPVMissingLabelValue {
				foundPVMissing = true
				break
			}
		}
		if foundPVMissing {
			break
		}
	}
	if !foundPVMissing {
		t.Fatalf("Full sync did not apply pv_missing=true label after two cycles; queryResult: %+v",
			spew.Sdump(queryResult))
	}

	// PV and PVC exist in K8S, but does not exist in CNS cache.
	// FullSync should create this volume in CNS cache.

	// Create PV in K8S with VolumeHandle of recently deleted Volume.
	pvLabel := make(map[string]string)
	pvLabel[testPVLabelName] = testPVLabelValue
	pvName := testVolumeName + "-" + uuid.New().String()
	pv := getPersistentVolumeSpec(pvName, volumeInfo.VolumeID.Id,
		v1.PersistentVolumeReclaimRetain, pvLabel, v1.VolumeAvailable, "")
	if pv, err = k8sclient.CoreV1().PersistentVolumes().Create(ctx, pv, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	// Create PVC in K8S to bound to recently created PV.
	namespace := testNamespace
	pvcLabel := make(map[string]string)
	pvcLabel[testPVCLabelName] = testPVCLabelValue
	pvcName := testPVCName + "-" + uuid.New().String()
	pvc := getPersistentVolumeClaimSpec(pvcName, namespace, pvcLabel, pv.Name, "")
	if pvc, err = k8sclient.CoreV1().PersistentVolumeClaims(testNamespace).Create(
		ctx, pvc, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	// Allocate pvc claimRef for PV spec.
	pv = getPersistentVolumeSpec(pvName, volumeInfo.VolumeID.Id,
		v1.PersistentVolumeReclaimRetain, pvLabel, v1.VolumeBound, pvc.Name)
	if pv, err = k8sclient.CoreV1().PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	// Wait for the PV (and its Bound phase) to be visible in the lister so
	// that fullsync sees it as a K8S-side volume.
	waitForPVInLister(pv.Name)
	err = CsiFullSync(ctx, metadataSyncer, csiConfig.Global.VCenterIP)
	if err != nil {
		t.Fatal(err)
	}
	err = CsiFullSync(ctx, metadataSyncer, csiConfig.Global.VCenterIP)
	if err != nil {
		t.Fatal(err)
	}

	// Verify pv label of volume matches that of updated metadata.
	if queryResult, err = virtualCenter.CnsClient.QueryVolume(ctx, &queryFilter); err != nil {
		t.Fatal(err)
	}
	if err = verifyUpdateOperation(queryResult, volumeInfo.VolumeID.Id, PV, pv.Name, testPVLabelValue); err != nil {
		t.Fatal(err)
	}

	if err = verifyUpdateOperation(queryResult, volumeInfo.VolumeID.Id, PVC, pvc.Name, testPVCLabelValue); err != nil {
		t.Fatal(err)
	}

	// PV, PVC is updated in K8S with new label value, CNS cache still hold the
	// old label value. FullSync should update the metadata in CNS cache with
	// new label value.

	// Update pv with new label.
	newPVLabel := make(map[string]string)
	newPVLabel[testPVLabelName] = newTestPVLabelValue
	pv.Labels = newPVLabel
	if pv, err = k8sclient.CoreV1().PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	waitForPVLabelInLister(pv.Name, testPVLabelName, newTestPVLabelValue)
	err = CsiFullSync(ctx, metadataSyncer, csiConfig.Global.VCenterIP)
	if err != nil {
		t.Fatal(err)
	}
	// Verify pv label value has been updated in CNS cache.

	if queryResult, err = virtualCenter.CnsClient.QueryVolume(ctx, &queryFilter); err != nil {
		t.Fatal(err)
	}
	if err = verifyUpdateOperation(queryResult, volumeInfo.VolumeID.Id, PV, pv.Name, newTestPVLabelValue); err != nil {
		t.Fatal(err)
	}

	// Update pvc with new label.
	newPVCLabel := make(map[string]string)
	newPVCLabel[testPVCLabelName] = newTestPVCLabelValue
	pvc.Labels = newPVCLabel
	if pvc, err = k8sclient.CoreV1().PersistentVolumeClaims(testNamespace).Update(
		ctx, pvc, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	waitForPVCLabelInLister(testNamespace, pvc.Name, testPVCLabelName, newTestPVCLabelValue)
	err = CsiFullSync(ctx, metadataSyncer, csiConfig.Global.VCenterIP)
	if err != nil {
		t.Fatal(err)
	}

	// Verify pvc label value has been updated in CNS cache.

	if queryResult, err = virtualCenter.CnsClient.QueryVolume(ctx, &queryFilter); err != nil {
		t.Fatal(err)
	}
	if err = verifyUpdateOperation(queryResult, volumeInfo.VolumeID.Id, PVC, pvc.Name, newTestPVCLabelValue); err != nil {
		t.Fatal(err)
	}

	// Pod is created with PVC, CNS cache do not have the Pod metadata.
	// Fullsync should update the Pod in CNS cache.

	// Create Pod on K8S with claim = recently created pvc.
	pod := getPodSpec(testNamespace, nil, pvc.Name, v1.PodRunning)
	if pod, err = k8sclient.CoreV1().Pods(testNamespace).Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	waitForPodInLister(testNamespace, pod.Name)
	err = CsiFullSync(ctx, metadataSyncer, csiConfig.Global.VCenterIP)
	if err != nil {
		t.Fatal(err)
	}

	// Verify Pod metadata of volume matches that of updated metadata.
	if queryResult, err = virtualCenter.CnsClient.QueryVolume(ctx, &queryFilter); err != nil {
		t.Fatal(err)
	}
	if err = verifyUpdateOperation(queryResult, volumeInfo.VolumeID.Id, POD, pod.Name, ""); err != nil {
		t.Fatal(err)
	}

	// Cleanup in K8S.
	if err = k8sclient.CoreV1().PersistentVolumes().Delete(ctx, pv.Name, *metav1.NewDeleteOptions(0)); err != nil {
		t.Fatal(err)
	}
	if err = k8sclient.CoreV1().PersistentVolumeClaims(testNamespace).Delete(
		ctx, pvc.Name, *metav1.NewDeleteOptions(0)); err != nil {
		t.Fatal(err)
	}
	if err = k8sclient.CoreV1().Pods(testNamespace).Delete(ctx, pod.Name, *metav1.NewDeleteOptions(0)); err != nil {
		t.Fatal(err)
	}

	// Cleanup in CNS to delete the volume.
	if _, err = volumeManager.DeleteVolume(ctx, volumeInfo.VolumeID.Id, true); err != nil {
		t.Logf("failed to delete volume %v from CNS", volumeInfo.VolumeID.Id)
	}
	t.Log("TestFullSyncWorkflows end")
}

func getPodSpec(namespace string, labels map[string]string, pvcName string, phase v1.PodPhase) *v1.Pod {
	var pod *v1.Pod
	podVolume := []v1.Volume{
		{
			Name: testVolumeName,
			VolumeSource: v1.VolumeSource{
				PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{
					ClaimName: pvcName,
					ReadOnly:  false,
				},
			},
		},
	}

	podContainer := []v1.Container{
		{
			Name:  "my-frontend",
			Image: "busybox",
			Command: []string{
				"sleep",
				"1000000",
			},
			Resources: v1.ResourceRequirements{},
			VolumeMounts: []v1.VolumeMount{
				{
					Name:      testVolumeName,
					ReadOnly:  false,
					MountPath: "/data",
				},
			},
			TerminationMessagePath:   "/dev/termination-log",
			TerminationMessagePolicy: "File",
			ImagePullPolicy:          "Always",
		},
	}
	pod = &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testPodName,
			Namespace:         namespace,
			Generation:        0,
			CreationTimestamp: metav1.Time{},
			Labels:            labels,
		},
		Spec: v1.PodSpec{
			Volumes:       podVolume,
			Containers:    podContainer,
			RestartPolicy: "Always",
		},
		Status: v1.PodStatus{
			Phase: phase,
		},
	}
	return pod
}

// waitForListerSync waits up to 30 seconds for the informer cache to reflect
// PVs currently held by the fake k8s client. It replaces the previous fixed
// 1-second sleep which caused intermittent failures on slow CI machines where
// the informer factory goroutine had not yet populated the cache.
func waitForListerSync() {
	waitForPVInLister("")
}

// waitForPVInLister polls pvLister until the named PV appears in the informer
// cache, or until a 30-second deadline is exceeded.
// Pass an empty string to wait for any PV to appear (used by callers that only
// need the informer factory to be running, e.g. full-sync tests).
func waitForPVInLister(pvName string) {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if pvName == "" {
			pvs, err := metadataSyncer.pvLister.List(labels.Everything())
			if err == nil && len(pvs) > 0 {
				return
			}
		} else {
			pv, err := metadataSyncer.pvLister.Get(pvName)
			if err == nil && pv != nil {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// waitForPVLabelInLister polls pvLister until the named PV carries the given
// label key/value in the informer cache, or until a 30-second deadline is
// exceeded. Use this after a PV label update to ensure the cache has caught
// up before calling CsiFullSync.
func waitForPVLabelInLister(pvName, labelKey, labelValue string) {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		pv, err := metadataSyncer.pvLister.Get(pvName)
		if err == nil && pv != nil && pv.Labels[labelKey] == labelValue {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// waitForPVCLabelInLister polls pvcLister until the named PVC in the given
// namespace carries the given label key/value, or until a 30-second deadline
// is exceeded. Use this after a PVC label update to ensure the cache has
// caught up before calling CsiFullSync.
func waitForPVCLabelInLister(namespace, pvcName, labelKey, labelValue string) {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		pvc, err := metadataSyncer.pvcLister.PersistentVolumeClaims(namespace).Get(pvcName)
		if err == nil && pvc != nil && pvc.Labels[labelKey] == labelValue {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// waitForPodInLister polls podLister until the named pod in the given
// namespace appears in the informer cache, or until a 30-second deadline is
// exceeded. Use this after pod creation to ensure the cache has caught up
// before calling CsiFullSync.
func waitForPodInLister(namespace, podName string) {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		pod, err := metadataSyncer.podLister.Pods(namespace).Get(podName)
		if err == nil && pod != nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestGetVCForTopologySegments(t *testing.T) {
	// Create context.
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()

	tests := []struct {
		name                      string
		topologyVCMap             map[string]map[commontypes.FQDN]struct{}
		requestedTopologySegments map[string][]string
		expectedVC                string
		expectingErr              bool
	}{
		{
			name: "Higher-level topology label present in more than one VC",
			topologyVCMap: map[string]map[commontypes.FQDN]struct{}{
				"region-1": {commontypes.NewFQDN("10.100.100.0"): {}, commontypes.NewFQDN("10.100.100.1"): {}},
				"zone-1":   {commontypes.NewFQDN("10.100.100.0"): {}},
				"zone-2":   {commontypes.NewFQDN("10.100.100.1"): {}},
			},
			requestedTopologySegments: map[string][]string{
				"topology.csi.vmware.com/region": {"region-1"},
				"topology.csi.vmware.com/zone":   {"zone-2"},
			},
			expectedVC:   "10.100.100.1",
			expectingErr: false,
		},
		{
			name: "Invalid topology label given as input",
			topologyVCMap: map[string]map[commontypes.FQDN]struct{}{
				"region-1": {commontypes.NewFQDN("10.100.100.0"): {}, commontypes.NewFQDN("10.100.100.1"): {}},
				"zone-1":   {commontypes.NewFQDN("10.100.100.0"): {}},
				"zone-2":   {commontypes.NewFQDN("10.100.100.1"): {}},
			},
			requestedTopologySegments: map[string][]string{
				"topology.csi.vmware.com/region": {"region-1"},
				"topology.csi.vmware.com/zone":   {"zone-3"},
			},
			expectedVC:   "",
			expectingErr: true,
		},
		{
			name: "Topology label belongs to more than one VC",
			topologyVCMap: map[string]map[commontypes.FQDN]struct{}{
				"region-1": {commontypes.NewFQDN("10.100.100.0"): {}, commontypes.NewFQDN("10.100.100.1"): {}},
				"zone-1":   {commontypes.NewFQDN("10.100.100.0"): {}, commontypes.NewFQDN("10.100.100.1"): {}},
				"zone-2":   {commontypes.NewFQDN("10.100.100.1"): {}},
			},
			requestedTopologySegments: map[string][]string{
				"topology.csi.vmware.com/region": {"region-1"},
				"topology.csi.vmware.com/zone":   {"zone-1"},
			},
			expectedVC:   "",
			expectingErr: true,
		},
		{
			name: "Leaf-level topology label present in more than one VC",
			topologyVCMap: map[string]map[commontypes.FQDN]struct{}{
				"region-1": {commontypes.NewFQDN("10.100.100.0"): {}},
				"region-2": {commontypes.NewFQDN("10.100.100.1"): {}},
				"zone-1":   {commontypes.NewFQDN("10.100.100.0"): {}, commontypes.NewFQDN("10.100.100.1"): {}},
			},
			requestedTopologySegments: map[string][]string{
				"topology.csi.vmware.com/region": {"region-2"},
				"topology.csi.vmware.com/zone":   {"zone-1"},
			},
			expectedVC:   "10.100.100.1",
			expectingErr: false,
		},
		{
			name: "Topology labels distinct across VCs",
			topologyVCMap: map[string]map[commontypes.FQDN]struct{}{
				"region-1": {commontypes.NewFQDN("10.100.100.0"): {}},
				"region-2": {commontypes.NewFQDN("10.100.100.1"): {}},
				"zone-1":   {commontypes.NewFQDN("10.100.100.0"): {}},
				"zone-2":   {commontypes.NewFQDN("10.100.100.1"): {}},
				"city-1":   {commontypes.NewFQDN("10.100.100.0"): {}},
				"city-2":   {commontypes.NewFQDN("10.100.100.1"): {}},
			},
			requestedTopologySegments: map[string][]string{
				"topology.csi.vmware.com/region": {"region-2"},
				"topology.csi.vmware.com/zone":   {"zone-2"},
				"topology.csi.vmware.com/city":   {"city-2"},
			},
			expectedVC:   "10.100.100.1",
			expectingErr: false,
		},
		{
			name: "Multiple values for same topology key",
			topologyVCMap: map[string]map[commontypes.FQDN]struct{}{
				"region-1": {commontypes.NewFQDN("10.100.100.0"): {}},
				"region-2": {commontypes.NewFQDN("10.100.100.0"): {}},
				"zone-1":   {commontypes.NewFQDN("10.100.100.0"): {}},
				"zone-2":   {commontypes.NewFQDN("10.100.100.1"): {}},
			},
			requestedTopologySegments: map[string][]string{
				"topology.csi.vmware.com/region": {"region-1", "region-2"},
				"topology.csi.vmware.com/zone":   {"zone-1"},
			},
			expectedVC:   "10.100.100.0",
			expectingErr: false,
		},
	}

	MetadataSyncer = &metadataSyncInformer{}
	for _, tc := range tests {
		t.Run(tc.name, func(tt *testing.T) {
			MetadataSyncer.topologyVCMap = tc.topologyVCMap
			vc, err := getVCForTopologySegments(ctx, tc.requestedTopologySegments)
			gotError := err != nil
			if tc.expectingErr != gotError {
				tt.Errorf("Error expectation did not meet. Expected error: %t. Got error: %t. Error: %v",
					tc.expectingErr, gotError, err)
			}
			if tc.expectedVC != vc {
				tt.Errorf("VC expectation did not meet. Expected VC: %q. Got VC: %q",
					tc.expectedVC, vc)
			}
		})
	}
}

// fakeTopologyNodeManager is a node.Manager that resolves every node UUID to a
// VM on a fixed vCenter. Only GetNodeVMAndUpdateCache is implemented.
type fakeTopologyNodeManager struct {
	node.Manager
	vcHost commontypes.FQDN
}

func (f *fakeTopologyNodeManager) GetNodeVMAndUpdateCache(ctx context.Context, nodeUUID string,
	dc *cnsvsphere.Datacenter) (*cnsvsphere.VirtualMachine, error) {
	return &cnsvsphere.VirtualMachine{UUID: nodeUUID, VirtualCenterHost: f.vcHost}, nil
}

// TestTopologyVCMapConcurrentAccess verifies that CSINodeTopology informer updates to
// topologyVCMap can run concurrently with full sync reads of it. Run with -race to
// detect unsynchronized access.
func TestTopologyVCMapConcurrentAccess(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	origMetadataSyncer, origNodeMgr := MetadataSyncer, nodeMgr
	defer func() {
		MetadataSyncer, nodeMgr = origMetadataSyncer, origNodeMgr
	}()

	vc0 := commontypes.NewFQDN("10.100.100.0")
	vc1 := commontypes.NewFQDN("10.100.100.1")
	MetadataSyncer = &metadataSyncInformer{
		topologyVCMap: map[string]map[commontypes.FQDN]struct{}{
			"region-1": {vc0: {}},
			"zone-1":   {vc0: {}},
		},
	}
	nodeMgr = &fakeTopologyNodeManager{vcHost: vc1}

	const iterations = 500
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			nodeTopoObj := csinodetopologyv1alpha1.CSINodeTopology{
				Spec: csinodetopologyv1alpha1.CSINodeTopologySpec{NodeUUID: fmt.Sprintf("node-%d", i)},
				Status: csinodetopologyv1alpha1.CSINodeTopologyStatus{
					TopologyLabels: []csinodetopologyv1alpha1.TopologyLabel{
						{Key: "topology.csi.vmware.com/region", Value: "region-1"},
						{Key: "topology.csi.vmware.com/zone", Value: fmt.Sprintf("zone-vc1-%d", i)},
					},
				},
			}
			addLabelsToTopologyVCMap(ctx, nodeTopoObj)
			removeLabelsFromTopologyVCMap(ctx, nodeTopoObj)
		}
	}()
	go func() {
		defer wg.Done()
		segments := map[string][]string{
			"topology.csi.vmware.com/region": {"region-1"},
			"topology.csi.vmware.com/zone":   {"zone-1"},
		}
		for i := 0; i < iterations; i++ {
			// The result depends on interleaving with the writer, so only
			// concurrent safety is exercised here.
			_, _ = getVCForTopologySegments(ctx, segments)
		}
	}()
	wg.Wait()

	// Every vc1 mapping added above was removed again, so the segment resolves to vc0 only.
	vc, err := getVCForTopologySegments(ctx, map[string][]string{
		"topology.csi.vmware.com/region": {"region-1"},
		"topology.csi.vmware.com/zone":   {"zone-1"},
	})
	if err != nil {
		t.Fatalf("unexpected error resolving topology segments: %v", err)
	}
	if vc != vc0.String() {
		t.Errorf("expected VC %q, got %q", vc0, vc)
	}
}

// TestCsiFullSync_WorkloadCluster tests that CsiFullSync works correctly for WORKLOAD clusters
// This test runs as a subtest within TestSyncerWorkflows to ensure proper initialization
func runTestCsiFullSync_WorkloadCluster(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Initialize commonco.ContainerOrchestratorUtility for WORKLOAD cluster testing
	// This is required for CsiFullSync to work properly with WORKLOAD clusters
	fakeCommonCO, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	if err != nil {
		t.Fatalf("Failed to get fake CO interface: %v", err)
	}
	// Store the original value to restore later
	originalCO := commonco.ContainerOrchestratorUtility
	commonco.ContainerOrchestratorUtility = fakeCommonCO
	defer func() {
		commonco.ContainerOrchestratorUtility = originalCO
	}()

	// Store the original K8sNewclient to restore later
	origK8sClient := k8sNewClient
	defer func() {
		k8sNewClient = origK8sClient
	}()
	k8sNewClient = func(ctx context.Context) (clientset.Interface, error) {
		return k8sclient, nil
	}

	// Create a WORKLOAD cluster metadataSyncer (note: volumeManagers map is NOT populated)
	// This simulates the real WORKLOAD cluster setup where only volumeManager is set
	workloadMetadataSyncer := &metadataSyncInformer{
		clusterFlavor:     cnstypes.CnsClusterFlavorWorkload,
		volumeManager:     volumeManager, // Use the initialized global volumeManager
		host:              virtualCenter.Config.Host,
		configInfo:        metadataSyncer.configInfo,        // Use the global metadataSyncer's configInfo
		coCommonInterface: metadataSyncer.coCommonInterface, // Use the global metadataSyncer's coCommonInterface
		// Copy the Kubernetes listers from the global metadataSyncer
		pvLister:  metadataSyncer.pvLister,
		pvcLister: metadataSyncer.pvcLister,
		podLister: metadataSyncer.podLister,
		// volumeManagers map is intentionally NOT populated to simulate real WORKLOAD cluster
	}

	// Test that CsiFullSync works for WORKLOAD cluster - this is the high-level test
	// that verifies the entire full sync flow doesn't fail due to the regression
	err = CsiFullSync(ctx, workloadMetadataSyncer, virtualCenter.Config.Host)
	if err != nil {
		t.Errorf("CsiFullSync failed for WORKLOAD cluster: %v", err)
	}

	t.Logf("CsiFullSync completed successfully for WORKLOAD cluster")

	// A full sync that fails must be recorded as a failure in the metric. The client error
	// is returned from an inner scope of CsiFullSync, which declares its own err.
	errClient := errors.New("failed to create kubernetes client")
	k8sNewClient = func(ctx context.Context) (clientset.Interface, error) {
		return nil, errClient
	}
	passBefore := fullSyncMetricCount(t, prometheus.PrometheusPassStatus)
	failBefore := fullSyncMetricCount(t, prometheus.PrometheusFailStatus)
	if err := CsiFullSync(ctx, workloadMetadataSyncer, virtualCenter.Config.Host); !errors.Is(err, errClient) {
		t.Fatalf("expected CsiFullSync to return %v, got %v", errClient, err)
	}
	if got := fullSyncMetricCount(t, prometheus.PrometheusFailStatus) - failBefore; got != 1 {
		t.Errorf("expected 1 full sync recorded as failed, got %d", got)
	}
	if got := fullSyncMetricCount(t, prometheus.PrometheusPassStatus) - passBefore; got != 0 {
		t.Errorf("expected no full sync recorded as passed, got %d", got)
	}
}

// fullSyncMetricCount returns how many full syncs the metric has recorded with the given status.
func fullSyncMetricCount(t *testing.T, status string) uint64 {
	t.Helper()
	families, err := promclient.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("failed to gather metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() != "vsphere_full_sync_ops_histogram" {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "status" && label.GetValue() == status {
					return metric.GetHistogram().GetSampleCount()
				}
			}
		}
	}
	return 0
}
