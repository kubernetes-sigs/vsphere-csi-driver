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
	"encoding/json"
	stderrors "errors"
	"math"
	"net/http"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	snap "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	clientset "k8s.io/client-go/kubernetes"
	testclient "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlclientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	fakesnapshotclient "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fakesnapshot"

	policysync "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

const (
	testVolumeName = "pvc-12345"
	// The format of SupervisorPVCName is TanzuKubernetesClusterUID+"-"+ volumeUID.
	// The TanzuKubernetesClusterUID is empty in the unit test.
	testSupervisorPVCName = "-12345"
	testNamespace         = "test-namespace"
	testStorageClass      = "test-storageclass"
)

var (
	ctx                    context.Context
	isUnitTest             bool
	supervisorNamespace    string
	controllerTestInstance *controllerTest
	onceForControllerTest  sync.Once
)

type controllerTest struct {
	controller *controller
}

func configFromSim() (clientset.Interface, error) {
	isUnitTest = true
	supervisorClient := testclient.NewClientset()
	supervisorNamespace = testNamespace
	return supervisorClient, nil
}

func configFromEnvOrSim(ctx context.Context) (clientset.Interface, error) {
	cfg := &config.Config{}
	if err := config.FromEnvToGC(ctx, cfg); err != nil {
		return configFromSim()
	}
	isUnitTest = false
	restClientConfig := k8s.GetRestClientConfigForSupervisor(ctx, cfg.GC.Endpoint, cfg.GC.Port)
	supervisorClient, err := k8s.NewSupervisorClient(ctx, restClientConfig)
	if err != nil {
		return nil, err
	}
	return supervisorClient, nil
}

func getControllerTest(t *testing.T) *controllerTest {
	onceForControllerTest.Do(func() {
		// Create context.
		ctx = context.Background()
		supervisorClient, err := configFromEnvOrSim(ctx)
		if err != nil {
			t.Fatal(err)
		}

		// Create fake snapshot client
		fakeSnapshotClient := fakesnapshotclient.NewClientset()

		c := &controller{
			supervisorClient:            supervisorClient,
			supervisorSnapshotterClient: fakeSnapshotClient,
			supervisorNamespace:         supervisorNamespace,
			topologyEnabled:             true,
		}
		commonco.ContainerOrchestratorUtility, err =
			unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
		if err != nil {
			t.Fatalf("Failed to create co agnostic interface. err=%v", err)
		}

		controllerTestInstance = &controllerTest{
			controller: c,
		}
	})
	return controllerTestInstance
}

func createVolume(ctx context.Context, ct *controllerTest, reqCreate *csi.CreateVolumeRequest,
	response chan *csi.CreateVolumeResponse, error chan error) {
	defer close(response)
	defer close(error)
	res, err := ct.controller.CreateVolume(ctx, reqCreate)
	response <- res
	error <- err
}

// TestGuestCreateVolume creates volume.
func TestGuestClusterControllerFlow(t *testing.T) {
	ct := getControllerTest(t)
	modes := []csi.VolumeCapability_AccessMode_Mode{
		csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
		csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
	}
	for _, mode := range modes {

		// Create.
		params := make(map[string]string)

		params[common.AttributeSupervisorStorageClass] = testStorageClass
		if v := os.Getenv("SUPERVISOR_STORAGE_CLASS"); v != "" {
			params[common.AttributeSupervisorStorageClass] = v
		}
		capabilities := []*csi.VolumeCapability{
			{
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: mode,
				},
			},
		}

		reqCreate := &csi.CreateVolumeRequest{
			Name: testVolumeName,
			CapacityRange: &csi.CapacityRange{
				RequiredBytes: 1 * common.GbInBytes,
			},
			Parameters:         params,
			VolumeCapabilities: capabilities,
		}

		var respCreate *csi.CreateVolumeResponse
		var err error

		if isUnitTest {
			// Invoking CreateVolume in a separate thread and then setting the
			// Status to Bound explicitly.
			response := make(chan *csi.CreateVolumeResponse)
			error := make(chan error)

			go createVolume(ctx, ct, reqCreate, response, error)
			time.Sleep(1 * time.Second)
			pvc, _ := ct.controller.supervisorClient.CoreV1().PersistentVolumeClaims(
				ct.controller.supervisorNamespace).Get(ctx, testSupervisorPVCName, metav1.GetOptions{})
			pvc.Status.Phase = "Bound"
			_, err = ct.controller.supervisorClient.CoreV1().PersistentVolumeClaims(
				ct.controller.supervisorNamespace).Update(ctx, pvc, metav1.UpdateOptions{})
			if err != nil {
				t.Fatal(err)
			}
			respCreate, err = <-response, <-error
		} else {
			respCreate, err = ct.controller.CreateVolume(ctx, reqCreate)
			// Wait for create volume finish.
			time.Sleep(1 * time.Second)
		}

		if err != nil {
			t.Fatal(err)
		}

		supervisorPVCName := respCreate.Volume.VolumeId
		// Verify the pvc has been created.
		_, err = ct.controller.supervisorClient.CoreV1().PersistentVolumeClaims(
			ct.controller.supervisorNamespace).Get(ctx, supervisorPVCName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}

		// Delete.
		reqDelete := &csi.DeleteVolumeRequest{
			VolumeId: supervisorPVCName,
		}
		_, err = ct.controller.DeleteVolume(ctx, reqDelete)
		if err != nil {
			t.Fatal(err)
		}

		// Wait for delete volume finish.
		time.Sleep(1 * time.Second)
		// Verify the pvc has been deleted.
		_, err = ct.controller.supervisorClient.CoreV1().PersistentVolumeClaims(
			ct.controller.supervisorNamespace).Get(ctx, supervisorPVCName, metav1.GetOptions{})
		if !errors.IsNotFound(err) {
			t.Fatal(err)
		}
	}
}

// TestGuestClusterControllerFlowForTkgsHA creates volume.
func TestGuestClusterControllerFlowForTkgsHA(t *testing.T) {
	ct := getControllerTest(t)
	// Create.
	params := make(map[string]string)

	params[common.AttributeSupervisorStorageClass] = testStorageClass
	if v := os.Getenv("SUPERVISOR_STORAGE_CLASS"); v != "" {
		params[common.AttributeSupervisorStorageClass] = v
	}
	capabilities := []*csi.VolumeCapability{
		{
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
	}

	topologyRequirement := createTestTopologyRequirement()

	reqCreate := &csi.CreateVolumeRequest{
		Name: testVolumeName,
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: 1 * common.GbInBytes,
		},
		Parameters:                params,
		VolumeCapabilities:        capabilities,
		AccessibilityRequirements: topologyRequirement,
	}

	var respCreate *csi.CreateVolumeResponse
	var err error

	if isUnitTest {
		// Invoking CreateVolume in a separate thread and then setting the
		// Status to Bound explicitly.
		response := make(chan *csi.CreateVolumeResponse)
		error := make(chan error)

		go createVolume(ctx, ct, reqCreate, response, error)
		time.Sleep(1 * time.Second)
		pvc, _ := ct.controller.supervisorClient.CoreV1().PersistentVolumeClaims(
			ct.controller.supervisorNamespace).Get(ctx, testSupervisorPVCName, metav1.GetOptions{})
		// Update annotation on the supervisor PVC
		pvcAnnotations := make(map[string]string)
		pvcAnnotations[common.AnnVolumeAccessibleTopology] = `[{"R1" : "Zone1"}]`
		pvc.Annotations = pvcAnnotations
		pvc.Status.Phase = "Bound"
		_, err = ct.controller.supervisorClient.CoreV1().PersistentVolumeClaims(
			ct.controller.supervisorNamespace).Update(ctx, pvc, metav1.UpdateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		respCreate, err = <-response, <-error
	} else {
		// TODO: Skip currently until supervisor side changes are completed
		t.Skipf("Skipping test until supervisor side changes are complete.")
		//respCreate, err = ct.controller.CreateVolume(ctx, reqCreate)
		// Wait for create volume finish.
		//time.Sleep(1 * time.Second)
		return
	}

	if err != nil {
		t.Fatal(err)
	}

	// Verify the response to ensure Accessibility topology is set.
	if respCreate.Volume.AccessibleTopology == nil {
		t.Fatalf("AccessibleTopology was unset when volume was created with topology on guest cluster")
	}

	// Retrieve the segments
	respAccessibleTopology := respCreate.Volume.AccessibleTopology[0].Segments
	if val, ok := respAccessibleTopology["R1"]; !ok {
		t.Fatalf("AccessibleTopology inccorectly populated, key not present")
	} else {
		if val != "Zone1" {
			t.Fatalf("AccessibleTopology inccorectly populated, value incorrect")
		}
	}
	t.Log("AccessibleTopology was correctly set in create volume response")

	supervisorPVCName := respCreate.Volume.VolumeId
	// Verify the pvc has been created.
	_, err = ct.controller.supervisorClient.CoreV1().PersistentVolumeClaims(
		ct.controller.supervisorNamespace).Get(ctx, supervisorPVCName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// Delete.
	reqDelete := &csi.DeleteVolumeRequest{
		VolumeId: supervisorPVCName,
	}
	_, err = ct.controller.DeleteVolume(ctx, reqDelete)
	if err != nil {
		t.Fatal(err)
	}

	// Wait for delete volume finish.
	time.Sleep(1 * time.Second)
	// Verify the pvc has been deleted.
	_, err = ct.controller.supervisorClient.CoreV1().PersistentVolumeClaims(
		ct.controller.supervisorNamespace).Get(ctx, supervisorPVCName, metav1.GetOptions{})
	if !errors.IsNotFound(err) {
		t.Fatal(err)
	}
}

// TestGuestClusterControllerFlowForWorkloadDomainIsolation creates file volume with topology.
func TestGuestClusterControllerFlowForWorkloadDomainIsolation(t *testing.T) {
	ct := getControllerTest(t)
	// Create.
	params := make(map[string]string)

	params[common.AttributeSupervisorStorageClass] = testStorageClass
	if v := os.Getenv("SUPERVISOR_STORAGE_CLASS"); v != "" {
		params[common.AttributeSupervisorStorageClass] = v
	}
	capabilities := []*csi.VolumeCapability{
		{
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
			},
		},
	}

	topologyRequirement := createTestTopologyRequirement()

	reqCreate := &csi.CreateVolumeRequest{
		Name: testVolumeName,
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: 1 * common.GbInBytes,
		},
		Parameters:                params,
		VolumeCapabilities:        capabilities,
		AccessibilityRequirements: topologyRequirement,
	}

	var respCreate *csi.CreateVolumeResponse
	var err error

	if isUnitTest {
		// Invoking CreateVolume in a separate thread and then setting the
		// Status to Bound explicitly.
		response := make(chan *csi.CreateVolumeResponse)
		error := make(chan error)

		go createVolume(ctx, ct, reqCreate, response, error)
		time.Sleep(1 * time.Second)
		pvc, _ := ct.controller.supervisorClient.CoreV1().PersistentVolumeClaims(
			ct.controller.supervisorNamespace).Get(ctx, testSupervisorPVCName, metav1.GetOptions{})
		// Update annotation on the supervisor PVC
		pvcAnnotations := make(map[string]string)
		pvcAnnotations[common.AnnVolumeAccessibleTopology] = `[{"R1" : "Zone1"}]`
		pvc.Annotations = pvcAnnotations
		pvc.Status.Phase = "Bound"
		_, err = ct.controller.supervisorClient.CoreV1().PersistentVolumeClaims(
			ct.controller.supervisorNamespace).Update(ctx, pvc, metav1.UpdateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		respCreate, err = <-response, <-error
	} else {
		// TODO: Skip currently until supervisor side changes are completed
		t.Skipf("Skipping test until supervisor side changes are complete.")
		//respCreate, err = ct.controller.CreateVolume(ctx, reqCreate)
		// Wait for create volume finish.
		//time.Sleep(1 * time.Second)
		return
	}

	if err != nil {
		t.Fatal(err)
	}

	// Verify the response to ensure Accessibility topology is set.
	if respCreate.Volume.AccessibleTopology == nil {
		t.Fatalf("AccessibleTopology was unset when volume was created with topology on guest cluster")
	}

	// Retrieve the segments
	respAccessibleTopology := respCreate.Volume.AccessibleTopology[0].Segments
	if val, ok := respAccessibleTopology["R1"]; !ok {
		t.Fatalf("AccessibleTopology inccorectly populated, key not present")
	} else {
		if val != "Zone1" {
			t.Fatalf("AccessibleTopology inccorectly populated, value incorrect")
		}
	}
	t.Log("AccessibleTopology was correctly set in create volume response")

	supervisorPVCName := respCreate.Volume.VolumeId
	// Verify the pvc has been created.
	_, err = ct.controller.supervisorClient.CoreV1().PersistentVolumeClaims(
		ct.controller.supervisorNamespace).Get(ctx, supervisorPVCName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// Delete.
	reqDelete := &csi.DeleteVolumeRequest{
		VolumeId: supervisorPVCName,
	}
	_, err = ct.controller.DeleteVolume(ctx, reqDelete)
	if err != nil {
		t.Fatal(err)
	}

	// Wait for delete volume finish.
	time.Sleep(1 * time.Second)
	// Verify the pvc has been deleted.
	_, err = ct.controller.supervisorClient.CoreV1().PersistentVolumeClaims(
		ct.controller.supervisorNamespace).Get(ctx, supervisorPVCName, metav1.GetOptions{})
	if !errors.IsNotFound(err) {
		t.Fatal(err)
	}
}

func createTestTopologyRequirement() *csi.TopologyRequirement {
	// Create a dummy topology requirement.
	segment := make(map[string]string)
	segment["R1"] = "Zone1"
	topology := &csi.Topology{
		Segments: segment,
	}
	topologyRequirement := &csi.TopologyRequirement{
		Requisite: []*csi.Topology{topology},
		Preferred: []*csi.Topology{topology},
	}
	return topologyRequirement
}

// TestCreateVolume_TopologyDisabled_ZoneNotForwarded verifies the core fix for
// WFFC PVC provisioning failures on non-topology Guest Clusters with
// csi-provisioner 6.1.1.
//
// csi-provisioner 6.1.1 enables the Topology feature gate by default, so it
// populates AccessibilityRequirements even on non-topology clusters. When
// topologyEnabled=false the controller must NOT forward zone labels to the
// supervisor — otherwise the supervisor rejects the request with
// "StorageTopologyType is unset while topology label is present" for
// StorageClasses that lack storageTopologyType=zonal.
func TestCreateVolume_TopologyDisabled_ZoneNotForwarded(t *testing.T) {
	tCtx := context.Background()

	supervisorClient := testclient.NewClientset()
	co, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	require.NoError(t, err)

	oldCO := commonco.ContainerOrchestratorUtility
	commonco.ContainerOrchestratorUtility = co
	defer func() { commonco.ContainerOrchestratorUtility = oldCO }()

	// topologyEnabled=false: simulates a non-topology (single-zone) Guest Cluster.
	c := &controller{
		supervisorClient:    supervisorClient,
		supervisorNamespace: testNamespace,
		topologyEnabled:     false,
	}

	// AccessibilityRequirements is populated by csi-provisioner 6.1.1 even for
	// WFFC volumes on non-topology clusters — this is the failure trigger.
	reqCreate := &csi.CreateVolumeRequest{
		Name: testVolumeName,
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: 1 * common.GbInBytes,
		},
		Parameters: map[string]string{
			common.AttributeSupervisorStorageClass: testStorageClass,
		},
		VolumeCapabilities: []*csi.VolumeCapability{{
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		}},
		AccessibilityRequirements: createTestTopologyRequirement(),
	}

	type cvResult struct {
		resp *csi.CreateVolumeResponse
		err  error
	}
	resultCh := make(chan cvResult, 1)
	go func() {
		resp, err := c.CreateVolume(tCtx, reqCreate)
		resultCh <- cvResult{resp, err}
	}()

	// Wait for CreateVolume to create the supervisor PVC and start the Watch.
	time.Sleep(1 * time.Second)

	pvc, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).
		Get(tCtx, testSupervisorPVCName, metav1.GetOptions{})
	require.NoError(t, err, "supervisor PVC should exist once CreateVolume has started")

	// Zone annotation must NOT have been placed on the supervisor PVC.
	assert.Empty(t, pvc.Annotations[common.AnnGuestClusterRequestedTopology],
		"zone topology must not be forwarded to supervisor when topologyEnabled=false")

	// Bind the PVC (no AnnVolumeAccessibleTopology — supervisor won't set it for
	// non-topology storage classes).
	pvc.Status.Phase = v1.ClaimBound
	_, err = supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).
		Update(tCtx, pvc, metav1.UpdateOptions{})
	require.NoError(t, err)

	r := <-resultCh
	require.NoError(t, r.err,
		"CreateVolume must succeed even when AccessibilityRequirements is populated")

	// AccessibleTopology must not appear in the response.
	assert.Nil(t, r.resp.Volume.AccessibleTopology,
		"AccessibleTopology must not be set in response when topologyEnabled=false")
}

// TestGetCapacity_TopologyDisabled_ZoneIgnored verifies that GetCapacity returns
// full capacity (MaxInt64) on a non-topology Guest Cluster even when
// csi-provisioner 6.1.1 populates AccessibleTopology in the request.
//
// Without the c.topologyEnabled guard, the WorkloadDomainIsolationFSS block
// would execute with a nil zonesMap (fake returns nil for non-topology clusters)
// and return an error, stalling all capacity-based scheduling.
func TestGetCapacity_TopologyDisabled_ZoneIgnored(t *testing.T) {
	tCtx := context.Background()

	co, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	require.NoError(t, err)

	oldCO := commonco.ContainerOrchestratorUtility
	commonco.ContainerOrchestratorUtility = co
	defer func() { commonco.ContainerOrchestratorUtility = oldCO }()

	// topologyEnabled=false: simulates a non-topology (single-zone) Guest Cluster.
	c := &controller{
		supervisorNamespace: testNamespace,
		topologyEnabled:     false,
	}

	// AccessibleTopology populated by csi-provisioner 6.1.1 even for non-topology clusters.
	resp, err := c.GetCapacity(tCtx, &csi.GetCapacityRequest{
		AccessibleTopology: &csi.Topology{
			Segments: map[string]string{"topology.kubernetes.io/zone": "zone-1"},
		},
	})

	require.NoError(t, err,
		"GetCapacity must not error when topologyEnabled=false, even with AccessibleTopology set")
	assert.Equal(t, int64(math.MaxInt64), resp.AvailableCapacity,
		"capacity must be MaxInt64 (unlimited) when topologyEnabled=false")
}

// TestGenerateVolumeAccessibleTopologyFromPVCAnnotation helps unit test
// generateVolumeAccessibleTopologyFromPVCAnnotation function.
func TestGenerateVolumeAccessibleTopologyFromPVCAnnotation(t *testing.T) {
	claim := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "name",
			Namespace: "ns",
		},
	}
	claim.Annotations = make(map[string]string)
	claim.Annotations[common.AnnVolumeAccessibleTopology] =
		"[{\"topology.kubernetes.io/zone\":\"zone1\"},{\"topology.kubernetes.io/zone\":\"zone2\"}]"

	t.Logf("Calling generateVolumeAccessibleTopologyFromPVCAnnotation with "+
		"%s annotation value %q", common.AnnVolumeAccessibleTopology,
		claim.Annotations[common.AnnVolumeAccessibleTopology])

	accessibleTopologies, err := generateVolumeAccessibleTopologyFromPVCAnnotation(claim)
	if err != nil {
		t.Fatalf("failed to generate AccessibilityRequirements from PVC annotation. Err: %v", err)
	}

	expectedAccessibleTopologies := []map[string]string{
		{"topology.kubernetes.io/zone": "zone1"},
		{"topology.kubernetes.io/zone": "zone2"},
	}

	if !reflect.DeepEqual(accessibleTopologies, expectedAccessibleTopologies) {
		t.Fatalf("accessibleTopologies %v does not match with expectedAccessibleTopologies: %v",
			accessibleTopologies, expectedAccessibleTopologies)
	}
	t.Logf("accessibleTopologies %v match with expectedAccessibleTopologies: %v",
		accessibleTopologies, expectedAccessibleTopologies)
}

// TestGenerateVolumeAccessibleTopologyFromInvalidPVCAnnotation helps unit test
// generateVolumeAccessibleTopologyFromPVCAnnotation function for ill-formed annotation.
func TestGenerateVolumeAccessibleTopologyFromInvalidPVCAnnotation(t *testing.T) {
	claim := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "name",
			Namespace: "ns",
		},
	}
	claim.Annotations = make(map[string]string)
	claim.Annotations[common.AnnVolumeAccessibleTopology] =
		"[{\"topology.kubernetes.io/zone\":\"zone1\",{\"topology.kubernetes.io/zone\":\"zone2\"}]"

	t.Logf("Calling generateVolumeAccessibleTopologyFromPVCAnnotation with "+
		"%s annotation value %q", common.AnnVolumeAccessibleTopology,
		claim.Annotations[common.AnnVolumeAccessibleTopology])

	accessibleTopologies, err := generateVolumeAccessibleTopologyFromPVCAnnotation(claim)
	if err == nil {
		t.Fatalf("generateVolumeAccessibleTopologyFromPVCAnnotation should have failed. "+
			"accessibleTopologies: %v", accessibleTopologies)
	} else {
		t.Logf("expected error: %v", err)
	}
}

// TestGenerateGuestClusterRequestedTopologyJSON helps unit test
// generateGuestClusterRequestedTopologyJSON function
func TestGenerateGuestClusterRequestedTopologyJSON(t *testing.T) {
	volumeAccessibleTopology := make([]*csi.Topology, 0)
	volumeAccessibleTopology = append(volumeAccessibleTopology,
		&csi.Topology{Segments: map[string]string{"topology.kubernetes.io/zone": "zone1"}})
	volumeAccessibleTopology = append(volumeAccessibleTopology,
		&csi.Topology{Segments: map[string]string{"topology.kubernetes.io/zone": "zone2"}})

	t.Logf("Calling generateGuestClusterRequestedTopologyJSON with topologies: %v", volumeAccessibleTopology)
	volumeAccessibleTopologyJSON, err := generateGuestClusterRequestedTopologyJSON(volumeAccessibleTopology)
	if err != nil {
		t.Fatalf("failed to generate json string from volumeAccessibleTopology. Err: %v", err)
	}
	expectedVolumeAccessibleTopologyJSON :=
		"[{\"topology.kubernetes.io/zone\":\"zone1\"},{\"topology.kubernetes.io/zone\":\"zone2\"}]"

	if !reflect.DeepEqual(volumeAccessibleTopologyJSON, expectedVolumeAccessibleTopologyJSON) {
		t.Fatalf("volumeAccessibleTopologyJSON %v does not match with expectedVolumeAccessibleTopologyJSON: %v",
			volumeAccessibleTopologyJSON, expectedVolumeAccessibleTopologyJSON)
	}
	t.Logf("volumeAccessibleTopologyJSON %v match with expectedVolumeAccessibleTopologyJSON: %v",
		volumeAccessibleTopologyJSON, expectedVolumeAccessibleTopologyJSON)
}

func TestVirtualMachineVolumePatchWithOptimisticMerge(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = vmoperatortypes.AddToScheme(scheme)

	client := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(&vmoperatortypes.VirtualMachine{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "my-vm",
				Namespace: "my-namespace",
			},
			Spec: vmoperatortypes.VirtualMachineSpec{
				Volumes: []vmoperatortypes.VirtualMachineVolume{
					{
						Name: "my-vol-1",
						VirtualMachineVolumeSource: vmoperatortypes.VirtualMachineVolumeSource{
							PersistentVolumeClaim: &vmoperatortypes.PersistentVolumeClaimVolumeSource{
								PersistentVolumeClaimVolumeSource: v1.PersistentVolumeClaimVolumeSource{
									ClaimName: "my-pvc-1",
								},
							},
						},
					},
				},
			},
		}).
		WithStatusSubresource(&vmoperatortypes.VirtualMachine{}).
		Build()

	var (
		vm1 vmoperatortypes.VirtualMachine
		ctx = context.Background()
		key = ctrlclient.ObjectKey{Name: "my-vm", Namespace: "my-namespace"}
	)

	if err := client.Get(ctx, key, &vm1); err != nil {
		t.Fatal(err)
	}

	addVolumePatch := ctrlclient.MergeFromWithOptions(
		vm1.DeepCopy(),
		ctrlclient.MergeFromWithOptimisticLock{})

	vm1.Spec.Volumes = append(
		vm1.Spec.Volumes,
		vmoperatortypes.VirtualMachineVolume{
			Name: "my-vol-2",
			VirtualMachineVolumeSource: vmoperatortypes.VirtualMachineVolumeSource{
				PersistentVolumeClaim: &vmoperatortypes.PersistentVolumeClaimVolumeSource{
					PersistentVolumeClaimVolumeSource: v1.PersistentVolumeClaimVolumeSource{
						ClaimName: "my-pvc-2",
					},
				},
			},
		})

	if err := client.Patch(ctx, &vm1, addVolumePatch); err != nil {
		t.Fatal(err)
	}

	var vm2 vmoperatortypes.VirtualMachine
	if err := client.Get(ctx, key, &vm2); err != nil {
		t.Fatal(err)
	}

	if a, e := len(vm2.Spec.Volumes), 2; a != e {
		t.Fatalf("invalid number of volumes: a=%d, e=%d", a, e)
	}
	if a, e := vm2.Spec.Volumes[0].Name, "my-vol-1"; a != e {
		t.Fatalf("invalid volume name: a=%s, e=%s", a, e)
	}
	if a, e := vm2.Spec.Volumes[1].Name, "my-vol-2"; a != e {
		t.Fatalf("invalid volume name: a=%s, e=%s", a, e)
	}

	rmVolumePatch := ctrlclient.MergeFromWithOptions(
		vm2.DeepCopy(),
		ctrlclient.MergeFromWithOptimisticLock{})

	vm2.Spec.Volumes = []vmoperatortypes.VirtualMachineVolume{
		{
			Name: "my-vol-2",
			VirtualMachineVolumeSource: vmoperatortypes.VirtualMachineVolumeSource{
				PersistentVolumeClaim: &vmoperatortypes.PersistentVolumeClaimVolumeSource{
					PersistentVolumeClaimVolumeSource: v1.PersistentVolumeClaimVolumeSource{
						ClaimName: "my-pvc-2",
					},
				},
			},
		},
	}

	if err := client.Patch(ctx, &vm2, rmVolumePatch); err != nil {
		t.Fatal(err)
	}

	var vm3 vmoperatortypes.VirtualMachine
	if err := client.Get(ctx, key, &vm3); err != nil {
		t.Fatal(err)
	}

	if a, e := len(vm3.Spec.Volumes), 1; a != e {
		t.Fatalf("invalid number of volumes: a=%d, e=%d", a, e)
	}
	if a, e := vm3.Spec.Volumes[0].Name, "my-vol-2"; a != e {
		t.Fatalf("invalid volume name: a=%s, e=%s", a, e)
	}
}

// TestPatchObjectFunctionality tests the PatchObject functionality used in wcpguest controller
func TestPatchObjectFunctionality(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	err := v1.AddToScheme(scheme)
	require.NoError(t, err)

	tests := []struct {
		name        string
		setupPVC    func() *v1.PersistentVolumeClaim
		modifyPVC   func(*v1.PersistentVolumeClaim)
		expectError bool
	}{
		{
			name: "Successfully patch PVC finalizer removal",
			setupPVC: func() *v1.PersistentVolumeClaim {
				return &v1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-pvc",
						Namespace: "test-ns",
						Finalizers: []string{
							cnsoperatortypes.CNSVolumeFinalizer,
							"other-finalizer",
						},
					},
					Spec: v1.PersistentVolumeClaimSpec{
						Resources: v1.VolumeResourceRequirements{
							Requests: v1.ResourceList{
								v1.ResourceStorage: resource.MustParse("1Gi"),
							},
						},
					},
				}
			},
			modifyPVC: func(pvc *v1.PersistentVolumeClaim) {
				// Remove CNS finalizer (simulating finalizer removal logic)
				for i, finalizer := range pvc.ObjectMeta.Finalizers {
					if finalizer == cnsoperatortypes.CNSVolumeFinalizer {
						pvc.ObjectMeta.Finalizers = append(pvc.ObjectMeta.Finalizers[:i], pvc.ObjectMeta.Finalizers[i+1:]...)
						break
					}
				}
			},
			expectError: false,
		},
		{
			name: "Successfully patch PVC storage size increase",
			setupPVC: func() *v1.PersistentVolumeClaim {
				return &v1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-pvc",
						Namespace: "test-ns",
					},
					Spec: v1.PersistentVolumeClaimSpec{
						Resources: v1.VolumeResourceRequirements{
							Requests: v1.ResourceList{
								v1.ResourceStorage: resource.MustParse("1Gi"),
							},
						},
					},
				}
			},
			modifyPVC: func(pvc *v1.PersistentVolumeClaim) {
				// Increase storage size (simulating expansion logic)
				pvc.Spec.Resources.Requests[v1.ResourceStorage] = resource.MustParse("2Gi")
			},
			expectError: false,
		},
		{
			name: "Handle PVC with no changes gracefully",
			setupPVC: func() *v1.PersistentVolumeClaim {
				return &v1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-pvc",
						Namespace: "test-ns",
					},
					Spec: v1.PersistentVolumeClaimSpec{
						Resources: v1.VolumeResourceRequirements{
							Requests: v1.ResourceList{
								v1.ResourceStorage: resource.MustParse("1Gi"),
							},
						},
					},
				}
			},
			modifyPVC: func(pvc *v1.PersistentVolumeClaim) {
				// No changes - should still work
			},
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Setup
			pvc := tt.setupPVC()
			fakeClient := ctrlclientfake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(pvc).
				Build()

			// Create a copy for the original
			original := pvc.DeepCopy()

			// Apply modifications
			tt.modifyPVC(pvc)

			// Test PatchObject
			err := k8s.PatchObject(ctx, fakeClient, original, pvc)

			if tt.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)

				// Verify the patch was applied
				updatedPVC := &v1.PersistentVolumeClaim{}
				err = fakeClient.Get(ctx, ctrlclient.ObjectKey{
					Name:      pvc.Name,
					Namespace: pvc.Namespace,
				}, updatedPVC)
				assert.NoError(t, err)

				// Verify specific changes based on test case
				if tt.name == "Successfully patch PVC finalizer removal" {
					assert.NotContains(t, updatedPVC.Finalizers, cnsoperatortypes.CNSVolumeFinalizer)
					assert.Contains(t, updatedPVC.Finalizers, "other-finalizer")
				} else if tt.name == "Successfully patch PVC storage size increase" {
					expectedSize := resource.MustParse("2Gi")
					actualSize := updatedPVC.Spec.Resources.Requests[v1.ResourceStorage]
					assert.True(t, expectedSize.Equal(actualSize))
				}
			}
		})
	}
}

// TestControllerRuntimeClientCreation tests the controller-runtime client creation logic
func TestControllerRuntimeClientCreation(t *testing.T) {
	t.Run("Client creation with valid config", func(t *testing.T) {
		// Create a minimal rest config for testing
		config := &rest.Config{
			Host: "https://test-cluster",
		}

		// This should not fail even with a test config
		client, err := ctrlclient.New(config, ctrlclient.Options{})

		// We expect this to work in the test environment
		// The actual connection will fail, but client creation should succeed
		assert.NoError(t, err)
		assert.NotNil(t, client)
	})

	t.Run("Client creation with nil config should fail", func(t *testing.T) {
		client, err := ctrlclient.New(nil, ctrlclient.Options{})

		assert.Error(t, err)
		assert.Nil(t, client)
	})
}

// TestPatchObjectErrorHandling tests error scenarios in PatchObject usage
func TestPatchObjectErrorHandling(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	err := v1.AddToScheme(scheme)
	require.NoError(t, err)

	t.Run("PatchObject with non-existent object", func(t *testing.T) {
		fakeClient := ctrlclientfake.NewClientBuilder().WithScheme(scheme).Build()

		pvc := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "non-existent-pvc",
				Namespace: "test-ns",
			},
		}
		original := pvc.DeepCopy()
		pvc.Labels = map[string]string{"test": "label"}

		err := k8s.PatchObject(ctx, fakeClient, original, pvc)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "not found")
	})

	t.Run("PatchObject with invalid patch data", func(t *testing.T) {
		pvc := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-pvc",
				Namespace: "test-ns",
			},
		}
		fakeClient := ctrlclientfake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(pvc).
			Build()

		// Create original and modified objects that would create an invalid patch
		original := pvc.DeepCopy()
		// This should still work as the fake client is permissive
		err := k8s.PatchObject(ctx, fakeClient, original, pvc)
		assert.NoError(t, err) // Fake client allows this
	})
}

// TestCreateVolumeAnnotationLogic tests the annotation creation logic in isolation
func TestCreateVolumeAnnotationLogic(t *testing.T) {
	ctx := context.Background()

	// Setup global container orchestrator utility (required for feature switch)
	originalCO := commonco.ContainerOrchestratorUtility

	// Create properly initialized fake container orchestrator
	fakeOrchestrator, coErr := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	require.NoError(t, coErr)

	// Enable the ImprovedVolumeVisibility feature switch
	err := fakeOrchestrator.EnableFSS(ctx, common.ImprovedVolumeVisibility)
	require.NoError(t, err)

	commonco.ContainerOrchestratorUtility = fakeOrchestrator
	defer func() {
		commonco.ContainerOrchestratorUtility = originalCO
	}()

	// Setup test controller
	supervisorClient := testclient.NewClientset()

	controller := &controller{
		supervisorClient:           supervisorClient,
		supervisorNamespace:        "test-namespace",
		tanzukubernetesClusterUID:  "test-cluster-uid",
		tanzukubernetesClusterName: "test-cluster-name",
		guestClusterDist:           "test-distribution",
	}

	t.Run("Test annotation and label creation for PVC", func(t *testing.T) {
		// Test the annotation creation logic by directly creating a PVC with annotations
		// This simulates what CreateVolume does internally when external-provisioner
		// sets the PVC metadata parameters with --extra-create-metadata flag

		pvcName := "test-pvc-name"
		pvcNamespace := "test-pvc-namespace"

		// Create the annotations map as done in CreateVolume
		labels := make(map[string]string)
		annotations := make(map[string]string)

		// Add guest cluster label (from CreateVolume logic)
		key := controller.tanzukubernetesClusterName + "/" + controller.guestClusterDist
		labels[key] = controller.tanzukubernetesClusterUID

		// Create guest cluster annotation (from CreateVolume logic)
		guestClusterAnnot := make(map[string]string)
		guestClusterAnnot["clusterId"] = controller.tanzukubernetesClusterUID
		guestClusterAnnot["clusterName"] = controller.tanzukubernetesClusterName
		guestClusterAnnot["clusterDist"] = controller.guestClusterDist
		guestClusterAnnot["pvcName"] = pvcName
		guestClusterAnnot["pvcNamespace"] = pvcNamespace

		guestClusterAnnotJSON, err := json.Marshal(guestClusterAnnot)
		require.NoError(t, err, "Should marshal guest cluster annotation")
		annotations[common.AnnKeyGuestClusterPvc] = string(guestClusterAnnotJSON)

		// Create PVC with annotations and labels
		supervisorPVC := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "test-supervisor-pvc",
				Namespace:   controller.supervisorNamespace,
				Labels:      labels,
				Annotations: annotations,
			},
			Spec: v1.PersistentVolumeClaimSpec{
				AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
				Resources: v1.VolumeResourceRequirements{
					Requests: v1.ResourceList{
						v1.ResourceStorage: resource.MustParse("1Gi"),
					},
				},
			},
		}

		_, err = supervisorClient.CoreV1().PersistentVolumeClaims(controller.supervisorNamespace).
			Create(ctx, supervisorPVC, metav1.CreateOptions{})
		require.NoError(t, err)

		// Verify the PVC was created with correct annotations and labels
		createdPVC, err := supervisorClient.CoreV1().PersistentVolumeClaims(controller.supervisorNamespace).
			Get(ctx, "test-supervisor-pvc", metav1.GetOptions{})

		require.NoError(t, err)

		// Verify guest cluster label
		expectedLabelKey := controller.tanzukubernetesClusterName + "/" + controller.guestClusterDist
		assert.Equal(t, controller.tanzukubernetesClusterUID, createdPVC.Labels[expectedLabelKey],
			"Guest cluster label should match")

		// Verify guest cluster annotation
		guestClusterAnnotationJSON := createdPVC.Annotations[common.AnnKeyGuestClusterPvc]
		assert.NotEmpty(t, guestClusterAnnotationJSON, "Guest cluster annotation should be present")

		var retrievedAnnotation map[string]string
		err = json.Unmarshal([]byte(guestClusterAnnotationJSON), &retrievedAnnotation)
		require.NoError(t, err, "Guest cluster annotation should be valid JSON")

		// Verify annotation content
		assert.Equal(t, controller.tanzukubernetesClusterUID, retrievedAnnotation["clusterId"])
		assert.Equal(t, controller.tanzukubernetesClusterName, retrievedAnnotation["clusterName"])
		assert.Equal(t, controller.guestClusterDist, retrievedAnnotation["clusterDist"])
		assert.Equal(t, pvcName, retrievedAnnotation["pvcName"])
		assert.Equal(t, pvcNamespace, retrievedAnnotation["pvcNamespace"])
	})

	t.Run("Test annotation creation without PVC parameters", func(t *testing.T) {
		// Test when PVC name/namespace are missing

		labels := make(map[string]string)
		annotations := make(map[string]string)

		// Add guest cluster label
		key := controller.tanzukubernetesClusterName + "/" + controller.guestClusterDist
		labels[key] = controller.tanzukubernetesClusterUID

		// Create guest cluster annotation without PVC info
		guestClusterAnnot := make(map[string]string)
		guestClusterAnnot["clusterId"] = controller.tanzukubernetesClusterUID
		guestClusterAnnot["clusterName"] = controller.tanzukubernetesClusterName
		guestClusterAnnot["clusterDist"] = controller.guestClusterDist
		// No pvcName and pvcNamespace

		guestClusterAnnotJSON, err := json.Marshal(guestClusterAnnot)
		require.NoError(t, err)
		annotations[common.AnnKeyGuestClusterPvc] = string(guestClusterAnnotJSON)

		// Create PVC
		supervisorPVC := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "test-supervisor-pvc-no-params",
				Namespace:   controller.supervisorNamespace,
				Labels:      labels,
				Annotations: annotations,
			},
			Spec: v1.PersistentVolumeClaimSpec{
				AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
				Resources: v1.VolumeResourceRequirements{
					Requests: v1.ResourceList{
						v1.ResourceStorage: resource.MustParse("1Gi"),
					},
				},
			},
		}

		_, err = supervisorClient.CoreV1().PersistentVolumeClaims(controller.supervisorNamespace).
			Create(ctx, supervisorPVC, metav1.CreateOptions{})
		require.NoError(t, err)

		// Verify annotation content
		createdPVC, err := supervisorClient.CoreV1().PersistentVolumeClaims(controller.supervisorNamespace).
			Get(ctx, "test-supervisor-pvc-no-params", metav1.GetOptions{})
		require.NoError(t, err)

		guestClusterAnnotationJSON := createdPVC.Annotations[common.AnnKeyGuestClusterPvc]
		var retrievedAnnotation map[string]string
		err = json.Unmarshal([]byte(guestClusterAnnotationJSON), &retrievedAnnotation)
		require.NoError(t, err)

		// Should have cluster info but not PVC info
		assert.Equal(t, controller.tanzukubernetesClusterUID, retrievedAnnotation["clusterId"])
		assert.Equal(t, controller.tanzukubernetesClusterName, retrievedAnnotation["clusterName"])
		assert.Equal(t, controller.guestClusterDist, retrievedAnnotation["clusterDist"])
		assert.Empty(t, retrievedAnnotation["pvcName"])
		assert.Empty(t, retrievedAnnotation["pvcNamespace"])
	})

}

// TestCreateVolumeUpdatesVolumeNameAnnotation verifies that CreateVolume patches the
// supervisor PVC with the bound PV name inside the AnnKeyGuestClusterPvc annotation
// when the ImprovedVolumeVisibility FSS is enabled.
//
// The key behavior under test is that isPVCInSupervisorClusterBound now returns the
// bound PVC object, so CreateVolume can use it directly (no extra GET round-trip) to
// write volumeName into the annotation via a MergePatch.
func TestCreateVolumeUpdatesVolumeNameAnnotation(t *testing.T) {
	tCtx := context.Background()

	// Fresh, isolated client and controller — do not share with the sync.Once singleton.
	supervisorClient := testclient.NewClientset()
	co, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	require.NoError(t, err)
	require.NoError(t, co.EnableFSS(tCtx, common.ImprovedVolumeVisibility))

	oldCO := commonco.ContainerOrchestratorUtility
	commonco.ContainerOrchestratorUtility = co
	defer func() { commonco.ContainerOrchestratorUtility = oldCO }()

	const (
		clusterUID = "test-uid"
		// CreateVolume strips the leading "pvc-" prefix before building the supervisor PVC
		// name: supervisorPVCName = tanzukubernetesClusterUID + "-" + req.Name[4:]
		volReqName = "pvc-vol-abc"
		svPVCName  = clusterUID + "-vol-abc"
		// PV name that the supervisor cluster assigns once the PVC is bound.
		svPVName = "pv-test-backing"
	)

	c := &controller{
		supervisorClient:           supervisorClient,
		supervisorNamespace:        testNamespace,
		tanzukubernetesClusterUID:  clusterUID,
		tanzukubernetesClusterName: "test-cluster",
		guestClusterDist:           "test-dist",
	}

	reqCreate := &csi.CreateVolumeRequest{
		Name: volReqName,
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: 1 * common.GbInBytes,
		},
		Parameters: map[string]string{
			common.AttributeSupervisorStorageClass: testStorageClass,
		},
		VolumeCapabilities: []*csi.VolumeCapability{{
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		}},
	}

	type cvResult struct {
		resp *csi.CreateVolumeResponse
		err  error
	}
	resultCh := make(chan cvResult, 1)
	go func() {
		resp, err := c.CreateVolume(tCtx, reqCreate)
		resultCh <- cvResult{resp, err}
	}()

	// Wait long enough for CreateVolume to create the supervisor PVC and start the Watch.
	time.Sleep(1 * time.Second)

	// Simulate the supervisor cluster binding the PVC and assigning a backing PV name.
	// Because the fake client's Update propagates through the Watch channel, this wakes
	// up isPVCInSupervisorClusterBound and returns the object as boundPVC.
	pvc, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).
		Get(tCtx, svPVCName, metav1.GetOptions{})
	require.NoError(t, err, "supervisor PVC should exist once CreateVolume has started")

	pvc.Status.Phase = v1.ClaimBound
	pvc.Spec.VolumeName = svPVName
	_, err = supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).
		Update(tCtx, pvc, metav1.UpdateOptions{})
	require.NoError(t, err)

	r := <-resultCh
	require.NoError(t, r.err, "CreateVolume should succeed once PVC is bound")

	// After CreateVolume returns, it must have already MergePatch-ed the supervisor PVC
	// with volumeName — no extra GET was needed because isPVCInSupervisorClusterBound
	// now returns the fresh bound object directly.
	updated, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).
		Get(tCtx, svPVCName, metav1.GetOptions{})
	require.NoError(t, err)

	annotJSON, ok := updated.Annotations[common.AnnKeyGuestClusterPvc]
	require.True(t, ok, "AnnKeyGuestClusterPvc annotation must be present after bind")

	var annot map[string]string
	require.NoError(t, json.Unmarshal([]byte(annotJSON), &annot))

	// Core assertion: the PV name assigned by the supervisor must appear in the annotation.
	assert.Equal(t, svPVName, annot["volumeName"],
		"volumeName in annotation must equal the PV name returned by the supervisor cluster")

	// Fields written at creation time must survive the MergePatch.
	assert.Equal(t, clusterUID, annot["clusterId"])
	assert.Equal(t, "test-cluster", annot["clusterName"])
}

// annotateSnapshotSpy embeds FakeK8SOrchestrator and records the exact arguments
// passed to AnnotateVolumeSnapshot so tests can assert on them without relying
// on side-effects in an external client.
type annotateSnapshotSpy struct {
	*unittestcommon.FakeK8SOrchestrator
	calledName        string
	calledNamespace   string
	calledAnnotations map[string]string
}

func (s *annotateSnapshotSpy) AnnotateVolumeSnapshot(_ context.Context,
	volumeSnapshotName, volumeSnapshotNamespace string,
	annotations map[string]string) (bool, error) {
	s.calledName = volumeSnapshotName
	s.calledNamespace = volumeSnapshotNamespace
	s.calledAnnotations = annotations
	return true, nil
}

// TestCreateSnapshotWithAnnotations verifies the full CreateSnapshot path in the
// guest controller: supervisor PVC lookup, VolumeSnapshot readiness polling, and
// guest-cluster annotation propagation.
//
// The supervisor VolumeSnapshot is pre-created in the fake snapshotter client with
// ReadyToUse=true so that IsVolumeSnapshotReady returns on the first (immediate)
// poll without any real-time wait.
func TestCreateSnapshotWithAnnotations(t *testing.T) {
	ctx := context.Background()

	fakeOrch, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	require.NoError(t, err)
	spy := &annotateSnapshotSpy{
		FakeK8SOrchestrator: fakeOrch.(*unittestcommon.FakeK8SOrchestrator),
	}
	oldCO := commonco.ContainerOrchestratorUtility
	commonco.ContainerOrchestratorUtility = spy
	defer func() { commonco.ContainerOrchestratorUtility = oldCO }()
	require.NoError(t, spy.EnableFSS(ctx, common.ImprovedVolumeVisibility))

	// Use isolated fake clients so this test does not interfere with the shared
	// singleton controller used by the other tests in this package.
	const (
		snapReqName        = "snapshot-mysnap"
		sourcePVCName      = "source-pvc"
		guestSnapName      = "snapshot-mysnap"
		guestSnapNamespace = "guest-ns"
		// CreateSnapshot derives the supervisor snapshot name as:
		//   tanzukubernetesClusterUID + "-" + req.Name[9:]
		// The code assumes a "snapshot-" prefix (9 chars). With clusterUID
		// "tkc-uid" and req.Name = "snapshot-mysnap", supervisorSnapName = "tkc-uid-mysnap".
		clusterUID         = "tkc-uid"
		clusterName        = "my-tkc"
		supervisorSnapName = "tkc-uid-mysnap"
		wantSnapshotInfo   = "fcd-abc+snap-xyz"
		wantChangeID       = "change-id-123"
		wantVSCName        = "snapcontent-tkc-uid-mysnap"
	)

	supervisorFakeClient := testclient.NewClientset()
	fakeSnapshotClient := fakesnapshotclient.NewClientset()
	c := &controller{
		supervisorClient:            supervisorFakeClient,
		supervisorSnapshotterClient: fakeSnapshotClient,
		supervisorNamespace:         testNamespace,
		tanzukubernetesClusterUID:   clusterUID,
		tanzukubernetesClusterName:  clusterName,
	}

	// Create the supervisor PVC that backs the snapshot request.
	_, err = supervisorFakeClient.CoreV1().PersistentVolumeClaims(testNamespace).Create(ctx,
		&v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      sourcePVCName,
				Namespace: testNamespace,
			},
		}, metav1.CreateOptions{})
	require.NoError(t, err)

	// Register a reactor that enriches every supervisor VolumeSnapshot created by
	// the controller with ReadyToUse=true status and the info/change-id annotations
	// that the SV snapshot controller would normally populate. This lets
	// IsVolumeSnapshotReady return on the very first poll (immediate=true), keeping
	// the test fast while exercising the full annotation path.
	// Returning (false, nil, nil) lets the default object-tracker also handle the
	// Create, so the enriched VS is stored and subsequent Get calls find it.
	readyToUse := true
	creationTime := metav1.Now()
	restoreSize := resource.MustParse("1Gi")
	fakeSnapshotClient.PrependReactor("create", "volumesnapshots",
		func(action ktesting.Action) (bool, runtime.Object, error) {
			vs := action.(ktesting.CreateAction).GetObject().(*snap.VolumeSnapshot)
			vs.Status = &snap.VolumeSnapshotStatus{
				ReadyToUse:   &readyToUse,
				CreationTime: &creationTime,
				RestoreSize:  &restoreSize,
			}
			if vs.Annotations == nil {
				vs.Annotations = make(map[string]string)
			}
			vs.Annotations[common.VolumeSnapshotInfoKey] = wantSnapshotInfo
			vs.Annotations[common.VolumeSnapshotChangeIDKey] = wantChangeID
			return false, nil, nil
		})

	t.Run("returns correct snapshot fields on success", func(t *testing.T) {
		resp, err := c.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			Name:           snapReqName,
			SourceVolumeId: sourcePVCName,
			Parameters: map[string]string{
				common.AttributeSupervisorVolumeSnapshotClass: "test-snapshot-class",
				common.VolumeSnapshotNameKey:                  guestSnapName,
				common.VolumeSnapshotNamespaceKey:             guestSnapNamespace,
				common.VolumeSnapshotContentNameKey:           wantVSCName,
			},
		})
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.NotNil(t, resp.Snapshot)
		assert.Equal(t, supervisorSnapName, resp.Snapshot.SnapshotId)
		assert.True(t, resp.Snapshot.ReadyToUse)
		assert.NotNil(t, resp.Snapshot.CreationTime)

		// Verify AnnotateVolumeSnapshot was called with the correct target.
		assert.Equal(t, guestSnapName, spy.calledName)
		assert.Equal(t, guestSnapNamespace, spy.calledNamespace)

		// Verify snapshot-info and change-id annotations are mirrored from the
		// supervisor VolumeSnapshot to the guest VolumeSnapshot.
		assert.Equal(t, wantSnapshotInfo, spy.calledAnnotations[common.VolumeSnapshotInfoKey])
		assert.Equal(t, wantChangeID, spy.calledAnnotations[common.VolumeSnapshotChangeIDKey])

		// Verify that AnnKeyGuestClusterSnapshot is NOT on the guest VS annotations —
		// it is patched directly on the supervisor VolumeSnapshot instead.
		assert.Empty(t, spy.calledAnnotations[common.AnnKeyGuestClusterSnapshot],
			"guest-cluster-snapshot annotation must NOT be sent to the guest VS")

		// Verify the supervisor VolumeSnapshot was patched with AnnKeyGuestClusterSnapshot
		// carrying all expected fields: name, namespace, clusterName, sourceVolumeId,
		// and volumeSnapshotContentName.
		updatedSVS, err := fakeSnapshotClient.SnapshotV1().VolumeSnapshots(testNamespace).
			Get(ctx, supervisorSnapName, metav1.GetOptions{})
		require.NoError(t, err)
		var svAnnot map[string]string
		require.NoError(t, json.Unmarshal(
			[]byte(updatedSVS.Annotations[common.AnnKeyGuestClusterSnapshot]), &svAnnot))
		assert.Equal(t, snapReqName, svAnnot["name"])
		assert.Equal(t, guestSnapNamespace, svAnnot["namespace"])
		assert.Equal(t, clusterName, svAnnot["clusterName"])
		assert.Equal(t, wantVSCName, svAnnot["volumeSnapshotContentName"])
	})
}

// TestControllerGetCapabilitiesModifyVolumeGated verifies that MODIFY_VOLUME is
// advertised in ControllerGetCapabilities only when the VM_PVC_STORAGE_POLICY_MUTABILITY FSS is enabled.
func TestControllerGetCapabilitiesModifyVolumeGated(t *testing.T) {
	ct := getControllerTest(t)
	fakeOrch := commonco.ContainerOrchestratorUtility.(*unittestcommon.FakeK8SOrchestrator)

	hasModifyVolume := func() bool {
		resp, err := ct.controller.ControllerGetCapabilities(ctx, &csi.ControllerGetCapabilitiesRequest{})
		if err != nil {
			t.Fatalf("ControllerGetCapabilities failed: %v", err)
		}
		for _, c := range resp.Capabilities {
			if rpc := c.GetRpc(); rpc != nil && rpc.Type == csi.ControllerServiceCapability_RPC_MODIFY_VOLUME {
				return true
			}
		}
		return false
	}

	require.NoError(t, fakeOrch.DisableFSS(ctx, common.VMPVCStoragePolicyMutabilityFSS))
	if hasModifyVolume() {
		t.Fatalf("MODIFY_VOLUME should NOT be advertised when FSS disabled")
	}
	require.NoError(t, fakeOrch.EnableFSS(ctx, common.VMPVCStoragePolicyMutabilityFSS))
	defer func() { assert.NoError(t, fakeOrch.DisableFSS(ctx, common.VMPVCStoragePolicyMutabilityFSS)) }()
	if !hasModifyVolume() {
		t.Fatalf("MODIFY_VOLUME should be advertised when FSS enabled")
	}
}

func modifyGuestClient(handle, target string) *testclient.Clientset {
	pv := newGuestPVWithName("guest-volume", handle)
	pv.UID, pv.ResourceVersion = "guest-pv-uid", "12"
	pv.Status.Phase = v1.VolumeBound
	pv.Spec.ClaimRef = &v1.ObjectReference{Name: "claim", Namespace: "guest", UID: "guest-uid"}
	pvc := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "claim", Namespace: "guest", UID: "guest-uid"},
		Spec:       v1.PersistentVolumeClaimSpec{VolumeName: pv.Name, VolumeAttributesClassName: ptr.To("guest-target")},
		Status:     v1.PersistentVolumeClaimStatus{Phase: v1.ClaimBound},
	}
	vac := &storagev1.VolumeAttributesClass{ObjectMeta: metav1.ObjectMeta{Name: "guest-target", UID: "guest-vac-uid"},
		DriverName: common.VSphereCSIDriverName,
		Parameters: map[string]string{common.AttributeSupervisorVolumeAttributesClass: target}}
	return testclient.NewClientset(pv, pvc, vac)
}

// TestControllerModifyVolume tests the ControllerModifyVolume implementation
func TestControllerModifyVolume(t *testing.T) {
	ctx := context.Background()

	createTestSupervisorPVC := func(name, namespace string) *v1.PersistentVolumeClaim {
		return &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name: name,
				UID:  "supervisor-uid", ResourceVersion: "1",
				Namespace: namespace,
			},
			Spec:   v1.PersistentVolumeClaimSpec{},
			Status: v1.PersistentVolumeClaimStatus{},
		}
	}

	t.Run("FSS disabled returns Unimplemented", func(t *testing.T) {
		// Create fake clients
		guestClient := testclient.NewClientset()
		supervisorClient := testclient.NewClientset()
		runtimeClient := ctrlclientfake.NewClientBuilder().Build()

		c := &controller{
			guestClient:             guestClient,
			supervisorClient:        supervisorClient,
			supervisorRuntimeClient: runtimeClient,
			supervisorNamespace:     testNamespace,
		}

		// Setup fake orchestrator with FSS disabled
		fakeOrch, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
		require.NoError(t, err)
		originalCO := commonco.ContainerOrchestratorUtility
		commonco.ContainerOrchestratorUtility = fakeOrch
		defer func() { commonco.ContainerOrchestratorUtility = originalCO }()

		err = fakeOrch.DisableFSS(ctx, common.VMPVCStoragePolicyMutabilityFSS)
		require.NoError(t, err)

		req := &csi.ControllerModifyVolumeRequest{
			VolumeId:          "test-volume",
			MutableParameters: map[string]string{},
		}

		_, err = c.ControllerModifyVolume(ctx, req)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "VM_PVC_STORAGE_POLICY_MUTABILITY FSS is not enabled")
	})

	t.Run("empty volumeID returns InvalidArgument", func(t *testing.T) {
		// Create fake clients
		guestClient := testclient.NewClientset()
		supervisorClient := testclient.NewClientset()
		runtimeClient := ctrlclientfake.NewClientBuilder().Build()

		c := &controller{
			guestClient:             guestClient,
			supervisorClient:        supervisorClient,
			supervisorRuntimeClient: runtimeClient,
			supervisorNamespace:     testNamespace,
		}

		// Setup fake orchestrator with FSS enabled
		fakeOrch, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
		require.NoError(t, err)
		originalCO := commonco.ContainerOrchestratorUtility
		commonco.ContainerOrchestratorUtility = fakeOrch
		defer func() { commonco.ContainerOrchestratorUtility = originalCO }()

		err = fakeOrch.EnableFSS(ctx, common.VMPVCStoragePolicyMutabilityFSS)
		require.NoError(t, err)

		req := &csi.ControllerModifyVolumeRequest{
			VolumeId:          "",
			MutableParameters: map[string]string{},
		}

		_, err = c.ControllerModifyVolume(ctx, req)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "Volume ID must be provided")
	})

	t.Run("no VAC specified returns InvalidArgument", func(t *testing.T) {
		volumeID := "test-volume"

		// Create fake clients
		guestClient := testclient.NewClientset()
		supervisorClient := testclient.NewClientset()
		runtimeClient := ctrlclientfake.NewClientBuilder().Build()

		c := &controller{
			guestClient:             guestClient,
			supervisorClient:        supervisorClient,
			supervisorRuntimeClient: runtimeClient,
			supervisorNamespace:     testNamespace,
		}

		// Setup fake orchestrator with FSS enabled
		fakeOrch, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
		require.NoError(t, err)
		originalCO := commonco.ContainerOrchestratorUtility
		commonco.ContainerOrchestratorUtility = fakeOrch
		defer func() { commonco.ContainerOrchestratorUtility = originalCO }()

		err = fakeOrch.EnableFSS(ctx, common.VMPVCStoragePolicyMutabilityFSS)
		require.NoError(t, err)

		req := &csi.ControllerModifyVolumeRequest{
			VolumeId:          volumeID,
			MutableParameters: map[string]string{},
		}

		_, err = c.ControllerModifyVolume(ctx, req)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "no VolumeAttributesClass specified")
	})

	t.Run("idempotency check returns success when already at target VAC", func(t *testing.T) {
		volumeID := "test-volume"
		targetVAC := "target-vac"

		// Create fake clients
		guestClient := modifyGuestClient(volumeID, targetVAC)
		supervisorClient := testclient.NewClientset()
		runtimeClient := ctrlclientfake.NewClientBuilder().Build()

		supervisorPVC := createTestSupervisorPVC(volumeID, testNamespace)
		supervisorPVC.Spec.VolumeAttributesClassName = &targetVAC
		supervisorPVC.Status.CurrentVolumeAttributesClassName = &targetVAC
		supervisorPVC.Status.ModifyVolumeStatus = nil

		_, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).Create(
			ctx, supervisorPVC, metav1.CreateOptions{})
		require.NoError(t, err)

		c := &controller{
			guestClient:             guestClient,
			supervisorClient:        supervisorClient,
			supervisorRuntimeClient: runtimeClient,
			supervisorNamespace:     testNamespace,
		}

		// Setup fake orchestrator with FSS enabled
		fakeOrch, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
		require.NoError(t, err)
		originalCO := commonco.ContainerOrchestratorUtility
		commonco.ContainerOrchestratorUtility = fakeOrch
		defer func() { commonco.ContainerOrchestratorUtility = originalCO }()

		err = fakeOrch.EnableFSS(ctx, common.VMPVCStoragePolicyMutabilityFSS)
		require.NoError(t, err)

		req := &csi.ControllerModifyVolumeRequest{
			VolumeId: volumeID,
			MutableParameters: map[string]string{
				common.AttributeSupervisorVolumeAttributesClass: targetVAC,
			},
		}

		resp, err := c.ControllerModifyVolume(ctx, req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
	})

	t.Run("mutable_parameters key is matched case-insensitively", func(t *testing.T) {
		volumeID := "test-volume"
		targetVAC := "target-vac"

		guestClient := modifyGuestClient(volumeID, targetVAC)
		supervisorClient := testclient.NewClientset()
		runtimeClient := ctrlclientfake.NewClientBuilder().Build()

		supervisorPVC := createTestSupervisorPVC(volumeID, testNamespace)
		supervisorPVC.Spec.VolumeAttributesClassName = &targetVAC
		supervisorPVC.Status.CurrentVolumeAttributesClassName = &targetVAC

		_, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).Create(
			ctx, supervisorPVC, metav1.CreateOptions{})
		require.NoError(t, err)

		c := &controller{
			guestClient:             guestClient,
			supervisorClient:        supervisorClient,
			supervisorRuntimeClient: runtimeClient,
			supervisorNamespace:     testNamespace,
		}

		fakeOrch, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
		require.NoError(t, err)
		originalCO := commonco.ContainerOrchestratorUtility
		commonco.ContainerOrchestratorUtility = fakeOrch
		defer func() { commonco.ContainerOrchestratorUtility = originalCO }()

		err = fakeOrch.EnableFSS(ctx, common.VMPVCStoragePolicyMutabilityFSS)
		require.NoError(t, err)

		// csi-resizer passes the guest VAC parameter key as written in the VAC, e.g. svVolumeAttributesClass.
		req := &csi.ControllerModifyVolumeRequest{
			VolumeId:          volumeID,
			MutableParameters: map[string]string{"svVolumeAttributesClass": targetVAC},
		}

		resp, err := c.ControllerModifyVolume(ctx, req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
	})

	t.Run("successful modify volume completes successfully", func(t *testing.T) {
		volumeID := "test-volume"
		targetVAC := "target-vac"

		// Create fake clients
		guestClient := modifyGuestClient(volumeID, targetVAC)
		supervisorClient := testclient.NewClientset()

		// The patch and watch must observe the same PVC.
		runtimeClient := ctrlclientfake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object,
				patch ctrlclient.Patch, _ ...ctrlclient.PatchOption) error {
				body, err := patch.Data(obj)
				if err != nil {
					return err
				}
				_, err = supervisorClient.CoreV1().PersistentVolumeClaims(obj.GetNamespace()).Patch(
					ctx, obj.GetName(), patch.Type(), body, metav1.PatchOptions{})
				return err
			},
		}).Build()

		supervisorPVC := createTestSupervisorPVC(volumeID, testNamespace)

		_, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).Create(
			ctx, supervisorPVC, metav1.CreateOptions{})
		require.NoError(t, err)

		c := &controller{
			guestClient:             guestClient,
			supervisorClient:        supervisorClient,
			supervisorRuntimeClient: runtimeClient,
			supervisorNamespace:     testNamespace,
		}

		// Setup fake orchestrator with FSS enabled
		fakeOrch, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
		require.NoError(t, err)
		originalCO := commonco.ContainerOrchestratorUtility
		commonco.ContainerOrchestratorUtility = fakeOrch
		defer func() { commonco.ContainerOrchestratorUtility = originalCO }()

		err = fakeOrch.EnableFSS(ctx, common.VMPVCStoragePolicyMutabilityFSS)
		require.NoError(t, err)

		// Override the timeout for faster test
		originalTimeout := modifyVolumeTimeoutInMin
		modifyVolumeTimeoutInMin = 1 // 1 minute timeout
		defer func() { modifyVolumeTimeoutInMin = originalTimeout }()

		// Create a goroutine to simulate PVC status update after patch
		go func() {
			time.Sleep(100 * time.Millisecond) // Wait a bit for the watch to be established
			// Update supervisor PVC status to simulate completion
			updatedPVC := supervisorPVC.DeepCopy()
			updatedPVC.Spec.VolumeAttributesClassName = &targetVAC
			updatedPVC.Status.CurrentVolumeAttributesClassName = &targetVAC
			updatedPVC.Status.ModifyVolumeStatus = nil
			_, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).Update(
				ctx, updatedPVC, metav1.UpdateOptions{})
			if err != nil {
				t.Logf("Failed to update supervisor PVC: %v", err)
			}
		}()

		req := &csi.ControllerModifyVolumeRequest{
			VolumeId: volumeID,
			MutableParameters: map[string]string{
				common.AttributeSupervisorVolumeAttributesClass: targetVAC,
			},
		}

		resp, err := c.ControllerModifyVolume(ctx, req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
	})
}

// Supervisor crypto validation puts the field error in Status.Reason. The API
// server includes it in the denial message even for dependency failures.
func supervisorCryptoDenial(reason string) error {
	return &errors.StatusError{ErrStatus: metav1.Status{
		Code:    http.StatusUnprocessableEntity,
		Reason:  metav1.StatusReason(reason),
		Message: `admission webhook "validation.csi.vsphere.vmware.com" denied the request: ` + reason,
	}}
}

const incompatibleVAC = `spec.volumeAttributesClassName: Invalid value: "target": ` +
	`must specify an encryption storage policy while annotation csi.vsphere.encryption-class is set to "enc-class"`

func TestControllerModifyVolumeDistinguishesQuotaDenial(t *testing.T) {
	ctx := t.Context()
	fakeOrch, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	require.NoError(t, err)
	originalCO := commonco.ContainerOrchestratorUtility
	commonco.ContainerOrchestratorUtility = fakeOrch
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = originalCO })
	require.NoError(t, fakeOrch.EnableFSS(ctx, common.VMPVCStoragePolicyMutabilityFSS))

	const denied = `admission webhook "validation.csi.vsphere.vmware.com" denied the request: `
	const mismatch = "Supervisor VolumeAttributesClass no longer matches the scanned policy"
	for _, tc := range []struct {
		name     string
		patchErr error
		code     codes.Code
	}{
		{"quota", quotaWebhookDenial("persistentvolumeclaims", "validate-quota-on-update.k8s.io",
			insufficientQuotaMsg), codes.InvalidArgument},
		{"scanned policy mismatch", forbiddenErr("persistentvolumeclaims", denied+mismatch), codes.InvalidArgument},
		{"incompatible encryption policy", supervisorCryptoDenial(incompatibleVAC), codes.InvalidArgument},
		{"awaiting guest intent", forbiddenErr("persistentvolumeclaims", denied+
			`PVC policy sync metadata "cns.vmware.com/policy-sync-target" cannot be changed by user "guest"`), codes.Internal},
		{"crypto lookup failed", supervisorCryptoDenial(
			"spec.volumeAttributesClassName: Internal error: failed to read storage policy"), codes.Internal},
		{"webhook unavailable", errors.NewInternalError(stderrors.New("failed calling webhook")), codes.Internal},
		{"unrelated forbidden", forbiddenErr("persistentvolumeclaims", "restricted by RBAC"), codes.Internal},
		{"lookalike webhook", forbiddenErr("persistentvolumeclaims",
			`admission webhook "validate-quota-on-other.example.org" denied the request`), codes.Internal},
		{"unrelated webhook", forbiddenErr("persistentvolumeclaims",
			`admission webhook "other.example.org" denied the request: `+mismatch), codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
				Name: "pvc", Namespace: testNamespace, UID: "original", ResourceVersion: "50",
			}}
			runtimeClient := ctrlclientfake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
				Patch: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object,
					patch ctrlclient.Patch, _ ...ctrlclient.PatchOption) error {
					body, err := patch.Data(obj)
					require.NoError(t, err)
					assert.JSONEq(t, `{"metadata":{"uid":"original","resourceVersion":"50"},
						"spec":{"volumeAttributesClassName":"target"}}`, string(body))
					return tc.patchErr
				},
			}).Build()
			c := &controller{
				guestClient:      modifyGuestClient(pvc.Name, "target"),
				supervisorClient: testclient.NewClientset(pvc), supervisorRuntimeClient: runtimeClient,
				supervisorNamespace: testNamespace,
			}
			_, err := c.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{
				VolumeId: pvc.Name, MutableParameters: map[string]string{common.AttributeSupervisorVolumeAttributesClass: "target"},
			})
			require.Error(t, err)
			assert.Equal(t, tc.code, status.Code(err))
			assert.ErrorContains(t, err, tc.patchErr.Error())
			if tc.name == "quota" {
				assert.ErrorContains(t, err, "storage quota webhook denied VAC change")
			} else if tc.code == codes.InvalidArgument {
				assert.NotContains(t, err.Error(), "quota")
			} else {
				assert.ErrorContains(t, err, "failed to patch supervisor PVC")
			}
		})
	}
}

func TestControllerModifyVolumeRetryAfterSupervisorVACChange(t *testing.T) {
	ctx := t.Context()
	orch, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	require.NoError(t, err)
	original := commonco.ContainerOrchestratorUtility
	commonco.ContainerOrchestratorUtility = orch
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = original })
	require.NoError(t, orch.EnableFSS(ctx, common.VMPVCStoragePolicyMutabilityFSS))

	quota := errors.NewForbidden(v1.Resource("persistentvolumeclaims"), "backing",
		stderrors.New(`admission webhook "validate-quota-on-update.k8s.io" denied the request: quota`))
	for _, tc := range []struct {
		name       string
		firstPatch error
		firstCode  codes.Code
		sweep      bool
		retry      bool
	}{
		{name: "quota denial", firstPatch: quota, firstCode: codes.InvalidArgument, retry: true},
		{name: "incompatible encryption policy", firstPatch: supervisorCryptoDenial(incompatibleVAC),
			firstCode: codes.InvalidArgument, retry: true},
		{name: "crypto lookup failure", firstPatch: supervisorCryptoDenial(
			"spec.volumeAttributesClassName: Internal error: timeout"), firstCode: codes.Internal},
		{name: "completed after restart", firstCode: codes.OK, retry: true},
		{name: "infeasible after restart", firstCode: codes.InvalidArgument, retry: true},
		{name: "lost patch response", firstPatch: errors.NewTimeoutError("unknown outcome", 0), firstCode: codes.Internal},
		{name: "sweep after hint cleanup", firstPatch: quota, firstCode: codes.InvalidArgument, sweep: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backing := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
				Name: "backing", Namespace: testNamespace, UID: "original", ResourceVersion: "10",
			}}
			backing.Spec.VolumeAttributesClassName = ptr.To("A")
			backing.Status.CurrentVolumeAttributesClassName = ptr.To("A")
			guest := modifyGuestClient(backing.Name, "B")
			vac := &storagev1.VolumeAttributesClass{ObjectMeta: metav1.ObjectMeta{Name: "B"},
				DriverName: common.VSphereCSIDriverName, Parameters: map[string]string{common.AttributeStoragePolicyID: "policy-b"}}
			if tc.sweep {
				pv, err := guest.CoreV1().PersistentVolumes().Get(ctx, "guest-volume", metav1.GetOptions{})
				require.NoError(t, err)
				_, err = common.PinGuestModification(ctx, guest, pv, backing, "B", "sweep", "policy-b")
				require.NoError(t, err)
			}
			// Recreate the controller on every RPC. Only the guest PV carries the saved preconditions.
			invoke := func(pvc *v1.PersistentVolumeClaim, patchErr error) codes.Code {
				t.Helper()
				patched := false
				client := ctrlclientfake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
					Patch: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object,
						patch ctrlclient.Patch, _ ...ctrlclient.PatchOption) error {
						patched = true
						require.NotNil(t, patchErr, "unexpected Supervisor patch")
						body, err := patch.Data(obj)
						require.NoError(t, err)
						var update v1.PersistentVolumeClaim
						require.NoError(t, json.Unmarshal(body, &update))
						require.Equal(t, pvc.ResourceVersion, update.ResourceVersion)
						require.Equal(t, "B", ptr.Deref(update.Spec.VolumeAttributesClassName, ""))
						return patchErr
					},
				}).Build()
				c := &controller{guestClient: guest, supervisorNamespace: testNamespace,
					supervisorClient: testclient.NewClientset(pvc, vac), supervisorRuntimeClient: client}
				_, err := c.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{
					VolumeId: pvc.Name, MutableParameters: map[string]string{common.AttributeSupervisorVolumeAttributesClass: "B"},
				})
				assert.Equal(t, patchErr != nil, patched)
				return status.Code(err)
			}
			if tc.firstPatch == nil {
				// The initial patch committed but the response was lost. On retry
				// the Supervisor already reports the outcome for B.
				require.Equal(t, codes.Internal, invoke(backing, errors.NewTimeoutError("response lost", 0)))
				backing.ResourceVersion = "11"
				backing.Spec.VolumeAttributesClassName = ptr.To("B")
				if tc.firstCode == codes.OK {
					backing.Status.CurrentVolumeAttributesClassName = ptr.To("B")
				} else {
					backing.Status.ModifyVolumeStatus = &v1.ModifyVolumeStatus{
						TargetVolumeAttributesClassName: "B", Status: v1.PersistentVolumeClaimModifyVolumeInfeasible,
					}
				}
			}
			require.Equal(t, tc.firstCode, invoke(backing, tc.firstPatch))

			// A different backing UID must still be rejected, even after a definitive result.
			replacement := backing.DeepCopy()
			replacement.UID = "replacement"
			require.Equal(t, codes.FailedPrecondition, invoke(replacement, nil))

			// An administrator changed the original backing PVC to C. Only a finished
			// ordinary request can start a fresh attempt at B from the new version.
			backing.ResourceVersion = "20"
			backing.Spec.VolumeAttributesClassName = ptr.To("C")
			backing.Status.CurrentVolumeAttributesClassName = ptr.To("C")
			backing.Status.ModifyVolumeStatus = nil
			if tc.retry {
				require.Equal(t, codes.InvalidArgument, invoke(backing, quota))
			} else {
				require.Equal(t, codes.FailedPrecondition, invoke(backing, nil))
			}
		})
	}
}

func TestControllerModifyVolumeDoesNotPatchReplacement(t *testing.T) {
	ctx := t.Context()
	origCO := commonco.ContainerOrchestratorUtility
	defer func() { commonco.ContainerOrchestratorUtility = origCO }()
	orch, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	require.NoError(t, err)
	commonco.ContainerOrchestratorUtility = orch
	require.NoError(t, orch.EnableFSS(ctx, common.VMPVCStoragePolicyMutabilityFSS))
	pvc := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "backing", Namespace: "supervisor-ns", UID: "original", ResourceVersion: "50",
	}}
	pvc.Spec.VolumeAttributesClassName = ptr.To("old")
	replacement := pvc.DeepCopy()
	replacement.UID = "new-uid"
	replacement.ResourceVersion = "71"
	replacement.Spec.VolumeAttributesClassName = ptr.To("unrelated")
	patchCalled := false
	// Original PVC at Get. Replacement by the time the patch is submitted.
	client := ctrlclientfake.NewClientBuilder().WithObjects(replacement).WithInterceptorFuncs(interceptor.Funcs{
		Patch: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object,
			p ctrlclient.Patch, opts ...ctrlclient.PatchOption) error {
			patchCalled = true
			body, err := p.Data(obj)
			require.NoError(t, err)
			var precondition struct {
				Metadata metav1.ObjectMeta `json:"metadata"`
			}
			require.NoError(t, json.Unmarshal(body, &precondition))
			if precondition.Metadata.UID != "" && precondition.Metadata.UID != replacement.UID {
				return errors.NewConflict(v1.Resource("persistentvolumeclaims"), obj.GetName(),
					stderrors.New("PVC precondition failed"))
			}
			if err := c.Patch(ctx, obj, p, opts...); err != nil {
				return err
			}
			return stderrors.New("unexpected successful patch")
		},
	}).Build()
	c := &controller{
		guestClient:      modifyGuestClient(pvc.Name, "target"),
		supervisorClient: testclient.NewClientset(pvc), supervisorRuntimeClient: client, supervisorNamespace: pvc.Namespace,
	}
	_, err = c.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{
		VolumeId: pvc.Name, MutableParameters: map[string]string{common.AttributeSupervisorVolumeAttributesClass: "target"},
	})
	require.True(t, patchCalled)
	require.Equal(t, codes.Aborted, status.Code(err))
	sameClaim := replacement.DeepCopy()
	sameClaim.UID = pvc.UID
	alreadyAtTarget := replacement.DeepCopy()
	alreadyAtTarget.Spec.VolumeAttributesClassName = ptr.To("target")
	alreadyAtTarget.Status.CurrentVolumeAttributesClassName = ptr.To("target")
	for _, retry := range []*v1.PersistentVolumeClaim{replacement, sameClaim, alreadyAtTarget} {
		// A restarted controller shares only the persisted Kubernetes objects.
		restarted := &controller{guestClient: c.guestClient, supervisorClient: testclient.NewClientset(retry),
			supervisorRuntimeClient: client, supervisorNamespace: pvc.Namespace}
		patchCalled = false
		_, err = restarted.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{
			VolumeId: pvc.Name, MutableParameters: map[string]string{common.AttributeSupervisorVolumeAttributesClass: "target"},
		})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		require.False(t, patchCalled)
	}
	var after v1.PersistentVolumeClaim
	require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(replacement), &after))
	require.Equal(t, "unrelated", ptr.Deref(after.Spec.VolumeAttributesClassName, ""))
}

// TestWaitForSupervisorPVCModifyVolume tests the waitForSupervisorPVCModifyVolume helper function.
func TestWaitForSupervisorPVCModifyVolume(t *testing.T) {
	ctx := context.Background()

	t.Run("watch setup failure", func(t *testing.T) {
		supervisorClient := testclient.NewClientset()
		pvcName := "test-pvc"
		targetVAC := "target-vac"

		// Mock watch failure
		supervisorClient.PrependWatchReactor("persistentvolumeclaims",
			func(action ktesting.Action) (handled bool, ret watch.Interface, err error) {
				return true, nil, errors.NewInternalError(assert.AnError)
			})

		c := &controller{
			supervisorClient:    supervisorClient,
			supervisorNamespace: testNamespace,
		}

		pvc := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: pvcName}}
		err := c.waitForSupervisorPVCModifyVolume(ctx, pvc, targetVAC, time.Second)
		assert.Error(t, err)
		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.Internal, st.Code())
		assert.Contains(t, err.Error(), "failed to watch supervisor PVC")
	})

	t.Run("context cancellation", func(t *testing.T) {
		supervisorClient := testclient.NewClientset()
		pvcName := "test-pvc"
		targetVAC := "target-vac"

		// Create context that cancels immediately
		cancelCtx, cancel := context.WithCancel(ctx)
		cancel()

		c := &controller{
			supervisorClient:    supervisorClient,
			supervisorNamespace: testNamespace,
		}

		pvc := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: pvcName}}
		err := c.waitForSupervisorPVCModifyVolume(cancelCtx, pvc, targetVAC, time.Second)
		assert.Error(t, err)
		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.DeadlineExceeded, st.Code())
		assert.Contains(t, err.Error(), "context cancelled")
	})

	t.Run("successful completion", func(t *testing.T) {
		supervisorClient := testclient.NewClientset()
		pvcName := "test-pvc"
		targetVAC := "target-vac"

		// Create PVC
		pvc := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      pvcName,
				Namespace: testNamespace,
			},
			Spec:   v1.PersistentVolumeClaimSpec{VolumeAttributesClassName: &targetVAC},
			Status: v1.PersistentVolumeClaimStatus{},
		}
		_, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).Create(ctx, pvc, metav1.CreateOptions{})
		require.NoError(t, err)

		c := &controller{
			supervisorClient:    supervisorClient,
			supervisorNamespace: testNamespace,
		}

		// Simulate successful completion by updating PVC status in a goroutine
		go func() {
			time.Sleep(50 * time.Millisecond)
			updatedPVC := pvc.DeepCopy()
			updatedPVC.Status.CurrentVolumeAttributesClassName = &targetVAC
			updatedPVC.Status.ModifyVolumeStatus = nil
			_, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).Update(
				ctx, updatedPVC, metav1.UpdateOptions{})
			if err != nil {
				t.Logf("Failed to update PVC: %v", err)
			}
		}()

		err = c.waitForSupervisorPVCModifyVolume(ctx, pvc, targetVAC, 5*time.Second)
		assert.NoError(t, err)
	})

	t.Run("infeasible status", func(t *testing.T) {
		supervisorClient := testclient.NewClientset()
		pvcName := "test-pvc"
		targetVAC := "target-vac"

		// Create PVC
		pvc := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      pvcName,
				Namespace: testNamespace,
			},
			Spec:   v1.PersistentVolumeClaimSpec{VolumeAttributesClassName: &targetVAC},
			Status: v1.PersistentVolumeClaimStatus{},
		}
		_, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).Create(ctx, pvc, metav1.CreateOptions{})
		require.NoError(t, err)

		c := &controller{
			supervisorClient:    supervisorClient,
			supervisorNamespace: testNamespace,
		}

		// Simulate infeasible status by updating PVC status in a goroutine
		go func() {
			time.Sleep(50 * time.Millisecond)
			updatedPVC := pvc.DeepCopy()
			updatedPVC.Status.ModifyVolumeStatus = &v1.ModifyVolumeStatus{
				Status:                          v1.PersistentVolumeClaimModifyVolumeInfeasible,
				TargetVolumeAttributesClassName: targetVAC,
			}
			_, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).Update(
				ctx, updatedPVC, metav1.UpdateOptions{})
			if err != nil {
				t.Logf("Failed to update PVC: %v", err)
			}
		}()

		err = c.waitForSupervisorPVCModifyVolume(ctx, pvc, targetVAC, 5*time.Second)
		assert.Error(t, err)
		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.InvalidArgument, st.Code())
		assert.Contains(t, err.Error(), "marked as infeasible")
	})

	t.Run("timeout reached", func(t *testing.T) {
		supervisorClient := testclient.NewClientset()
		pvcName := "test-pvc"
		targetVAC := "target-vac"

		// Create PVC but don't update it
		pvc := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      pvcName,
				Namespace: testNamespace,
			},
			Spec:   v1.PersistentVolumeClaimSpec{VolumeAttributesClassName: &targetVAC},
			Status: v1.PersistentVolumeClaimStatus{},
		}
		_, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).Create(ctx, pvc, metav1.CreateOptions{})
		require.NoError(t, err)

		c := &controller{
			supervisorClient:    supervisorClient,
			supervisorNamespace: testNamespace,
		}

		// Use very short timeout
		err = c.waitForSupervisorPVCModifyVolume(ctx, pvc, targetVAC, 100*time.Millisecond)
		assert.Error(t, err)
		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.DeadlineExceeded, st.Code())
		assert.Contains(t, err.Error(), "timeout waiting")
	})

	t.Run("wrong target VAC ignored", func(t *testing.T) {
		supervisorClient := testclient.NewClientset()
		pvcName := "test-pvc"
		targetVAC := "target-vac"
		wrongVAC := "wrong-vac"

		// Create PVC
		pvc := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      pvcName,
				Namespace: testNamespace,
			},
			Spec:   v1.PersistentVolumeClaimSpec{VolumeAttributesClassName: &targetVAC},
			Status: v1.PersistentVolumeClaimStatus{},
		}
		_, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).Create(ctx, pvc, metav1.CreateOptions{})
		require.NoError(t, err)

		c := &controller{
			supervisorClient:    supervisorClient,
			supervisorNamespace: testNamespace,
		}

		// Simulate wrong VAC completion, then correct VAC
		go func() {
			time.Sleep(50 * time.Millisecond)
			// First update with wrong VAC - should be ignored
			updatedPVC := pvc.DeepCopy()
			updatedPVC.Status.CurrentVolumeAttributesClassName = &wrongVAC
			updatedPVC.Status.ModifyVolumeStatus = nil
			_, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).Update(
				ctx, updatedPVC, metav1.UpdateOptions{})
			if err != nil {
				t.Logf("Failed to update PVC with wrong VAC: %v", err)
				return
			}

			time.Sleep(50 * time.Millisecond)
			// Second update with correct VAC - should succeed
			updatedPVC.Status.CurrentVolumeAttributesClassName = &targetVAC
			_, err = supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).Update(
				ctx, updatedPVC, metav1.UpdateOptions{})
			if err != nil {
				t.Logf("Failed to update PVC with correct VAC: %v", err)
			}
		}()

		err = c.waitForSupervisorPVCModifyVolume(ctx, pvc, targetVAC, 5*time.Second)
		assert.NoError(t, err)
	})

	t.Run("infeasible status for wrong target VAC ignored", func(t *testing.T) {
		supervisorClient := testclient.NewClientset()
		pvcName := "test-pvc"
		targetVAC := "target-vac"
		wrongVAC := "wrong-vac"

		// Create PVC
		pvc := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      pvcName,
				Namespace: testNamespace,
			},
			Spec:   v1.PersistentVolumeClaimSpec{VolumeAttributesClassName: &targetVAC},
			Status: v1.PersistentVolumeClaimStatus{},
		}
		_, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).Create(ctx, pvc, metav1.CreateOptions{})
		require.NoError(t, err)

		c := &controller{
			supervisorClient:    supervisorClient,
			supervisorNamespace: testNamespace,
		}

		// Simulate infeasible for wrong VAC, then success for correct VAC
		go func() {
			time.Sleep(50 * time.Millisecond)
			// First update with infeasible for wrong VAC - should be ignored
			updatedPVC := pvc.DeepCopy()
			updatedPVC.Status.ModifyVolumeStatus = &v1.ModifyVolumeStatus{
				Status:                          v1.PersistentVolumeClaimModifyVolumeInfeasible,
				TargetVolumeAttributesClassName: wrongVAC,
			}
			_, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).Update(
				ctx, updatedPVC, metav1.UpdateOptions{})
			if err != nil {
				t.Logf("Failed to update PVC with wrong infeasible: %v", err)
				return
			}

			time.Sleep(50 * time.Millisecond)
			// Second update with success for correct VAC
			updatedPVC.Status.CurrentVolumeAttributesClassName = &targetVAC
			updatedPVC.Status.ModifyVolumeStatus = nil
			_, err = supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).Update(
				ctx, updatedPVC, metav1.UpdateOptions{})
			if err != nil {
				t.Logf("Failed to update PVC with success: %v", err)
			}
		}()

		err = c.waitForSupervisorPVCModifyVolume(ctx, pvc, targetVAC, 5*time.Second)
		assert.NoError(t, err)
	})
}

const (
	vacTestSupervisorNS = "test-namespace-vac"
	testVACName         = "gold-vac"
)

// newVACTestController creates a fresh isolated controller for VAC CreateVolume
// tests. The returned CO interface has the VMPVCStoragePolicyMutabilityFSS
// disabled by default; callers enable or disable it as needed. The original
// commonco.ContainerOrchestratorUtility is restored via t.Cleanup.
func newVACTestController(t *testing.T) (*controller, commonco.COCommonInterface) {
	t.Helper()
	supervisorClient := testclient.NewClientset()
	c := &controller{
		supervisorClient:    supervisorClient,
		supervisorNamespace: vacTestSupervisorNS,
		topologyEnabled:     true,
	}
	co, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	require.NoError(t, err)
	origCO := commonco.ContainerOrchestratorUtility
	commonco.ContainerOrchestratorUtility = co
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = origCO })
	return c, co
}

// vacCreateRequest builds a CreateVolumeRequest for block volumes with the
// given mutable_parameters.
func vacCreateRequest(mutableParams map[string]string) *csi.CreateVolumeRequest {
	return &csi.CreateVolumeRequest{
		Name: testVolumeName,
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: 1 * common.GbInBytes,
		},
		Parameters: map[string]string{
			common.AttributeSupervisorStorageClass: testStorageClass,
		},
		MutableParameters: mutableParams,
		VolumeCapabilities: []*csi.VolumeCapability{
			{AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			}},
		},
	}
}

// TestCreateVolumeVACSetsVolumeAttributesClassName tests that CreateVolume sets
// VolumeAttributesClassName on the supervisor PVC when VMPVCStoragePolicyMutabilityFSS
// is enabled and svvolumeattributesclass is present in mutable_parameters.
func TestCreateVolumeVACSetsVolumeAttributesClassName(t *testing.T) {
	c, co := newVACTestController(t)
	require.NoError(t, co.EnableFSS(context.Background(), common.VMPVCStoragePolicyMutabilityFSS))

	req := vacCreateRequest(map[string]string{
		common.AttributeSupervisorVolumeAttributesClass: testVACName,
	})

	pvc, _, err := runCreateVolumeAndBindSupervisorPVC(t, c, req)
	require.NoError(t, err)
	if pvc.Spec.VolumeAttributesClassName == nil {
		t.Fatalf("expected supervisor PVC to have VolumeAttributesClassName=%q, got nil", testVACName)
	}
	if *pvc.Spec.VolumeAttributesClassName != testVACName {
		t.Fatalf("expected VolumeAttributesClassName=%q, got %q",
			testVACName, *pvc.Spec.VolumeAttributesClassName)
	}
}

// TestCreateVolumeVACFileVolumeRejected tests that CreateVolume returns
// codes.Unimplemented when a file volume is requested alongside a VAC in
// mutable_parameters.
func TestCreateVolumeVACFileVolumeRejected(t *testing.T) {
	c, co := newVACTestController(t)
	require.NoError(t, co.EnableFSS(context.Background(), common.VMPVCStoragePolicyMutabilityFSS))

	req := &csi.CreateVolumeRequest{
		Name: testVolumeName,
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: 1 * common.GbInBytes,
		},
		Parameters: map[string]string{
			common.AttributeSupervisorStorageClass: testStorageClass,
		},
		MutableParameters: map[string]string{
			common.AttributeSupervisorVolumeAttributesClass: testVACName,
		},
		VolumeCapabilities: []*csi.VolumeCapability{
			{AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
			}},
		},
	}

	_, err := c.CreateVolume(context.Background(), req)
	require.Error(t, err)
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected codes.Unimplemented for file volume + VAC, got %v (err=%v)",
			status.Code(err), err)
	}
}

// TestCreateVolumeVACFSSDisabledIgnoresMutableParams tests that when
// VMPVCStoragePolicyMutabilityFSS is disabled, mutable_parameters are ignored and
// VolumeAttributesClassName is NOT set on the supervisor PVC.
func TestCreateVolumeVACFSSDisabledIgnoresMutableParams(t *testing.T) {
	c, co := newVACTestController(t)
	require.NoError(t, co.DisableFSS(context.Background(), common.VMPVCStoragePolicyMutabilityFSS))

	req := vacCreateRequest(map[string]string{
		common.AttributeSupervisorVolumeAttributesClass: testVACName,
	})

	pvc, _, err := runCreateVolumeAndBindSupervisorPVC(t, c, req)
	require.NoError(t, err)
	if pvc.Spec.VolumeAttributesClassName != nil {
		t.Fatalf("expected VolumeAttributesClassName to be nil when FSS disabled, got %q",
			*pvc.Spec.VolumeAttributesClassName)
	}
}

func TestWaitForSupervisorPVCModifyVolumeRejectsReplacement(t *testing.T) {
	original := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "backing", UID: "uid", ResourceVersion: "12"}}
	client := testclient.NewClientset()
	events := watch.NewRaceFreeFake()
	client.PrependWatchReactor("persistentvolumeclaims", func(action ktesting.Action) (bool, watch.Interface, error) {
		require.Equal(t, original.ResourceVersion, action.(ktesting.WatchAction).GetWatchRestrictions().ResourceVersion)
		return true, events, nil
	})
	replacement := original.DeepCopy()
	replacement.UID = "other"
	replacement.Spec.VolumeAttributesClassName = ptr.To("target")
	replacement.Status.CurrentVolumeAttributesClassName = ptr.To("target")
	events.Add(replacement)
	c := &controller{supervisorClient: client, supervisorNamespace: testNamespace}
	err := c.waitForSupervisorPVCModifyVolume(t.Context(), original, "target", time.Second)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func TestControllerModifyVolumeGuestRequestChanged(t *testing.T) {
	client := modifyGuestClient("backing", "different")
	c := &controller{guestClient: client}
	pvc := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "backing", UID: "original"}}
	params := map[string]string{common.AttributePvName: "guest-volume", common.AttributePvcName: "claim",
		common.AttributePvcNamespace: "guest"}
	_, err := c.checkGuestModification(t.Context(), pvc, params, "target")
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	for _, action := range client.Actions() {
		require.NotEqual(t, "patch", action.GetVerb())
		require.NotEqual(t, "list", action.GetVerb())
	}
}

func TestControllerModifyVolumeChecksPolicySyncIntent(t *testing.T) {
	ctx := t.Context()
	guest := modifyGuestClient("backing", "target")
	vac := &storagev1.VolumeAttributesClass{ObjectMeta: metav1.ObjectMeta{Name: "target", UID: "sv-vac"},
		DriverName: common.VSphereCSIDriverName, Parameters: map[string]string{common.AttributeStoragePolicyID: "different"}}
	c := &controller{guestClient: guest, supervisorClient: testclient.NewClientset(vac)}
	pv, err := guest.CoreV1().PersistentVolumes().Get(ctx, "guest-volume", metav1.GetOptions{})
	require.NoError(t, err)
	hint, err := policysync.MarshalPolicySyncHint(policysync.PolicySyncHint{
		Sweep: "sync", SweepUID: "sweep", TargetVAC: "target", Time: metav1.Now()})
	require.NoError(t, err)
	intent, err := policysync.MarshalPolicySyncGuestIntent(policysync.PolicySyncGuestIntent{
		SweepUID: "sweep", ItemUID: "item", GuestClusterID: "cluster", GuestPVUID: string(pv.UID),
		GuestPVCNamespace: "guest", GuestPVCName: "claim", GuestPVCUID: "guest-uid", GuestPVCResourceVersion: "20",
		TargetVAC: "guest-target", TargetVACUID: "replaced-vac"})
	require.NoError(t, err)
	backing := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "backing", UID: "backing-uid",
		Labels:      map[string]string{common.LabelPolicySyncPending: "true"},
		Annotations: map[string]string{common.AnnPolicySyncTarget: hint, common.AnnPolicySyncGuestIntent: intent}}}
	params := map[string]string{common.AttributePvName: pv.Name}
	_, err = c.checkGuestModification(ctx, backing, params, "target")
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.ErrorContains(t, err, "guest binding or VAC changed")

	// A delayed RPC must still check the scanned policy after Supervisor cleanup.
	_, err = common.PinGuestModification(ctx, guest, pv, backing, "target", "sweep", "policy-b")
	require.NoError(t, err)
	backing.Labels, backing.Annotations = nil, nil
	_, err = c.checkGuestModification(ctx, backing, params, "target")
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.ErrorContains(t, err, "scanned policy")
}
