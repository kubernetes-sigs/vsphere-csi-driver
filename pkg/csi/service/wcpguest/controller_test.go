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
	"fmt"
	"math"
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
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	clientset "k8s.io/client-go/kubernetes"
	testclient "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	ktesting "k8s.io/client-go/testing"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlclientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	cnsoperatorv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	cnsfileaccessconfigv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsfileaccessconfig/v1alpha1"
	fakesnapshotclient "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fakesnapshot"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	csifault "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fault"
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

// TestControllerModifyVolume tests the ControllerModifyVolume implementation
func TestControllerModifyVolume(t *testing.T) {
	ctx := context.Background()

	createTestSupervisorPVC := func(name, namespace string) *v1.PersistentVolumeClaim {
		return &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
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
		guestClient := testclient.NewClientset()
		supervisorClient := testclient.NewClientset()
		runtimeClient := ctrlclientfake.NewClientBuilder().Build()

		supervisorPVC := createTestSupervisorPVC(volumeID, testNamespace)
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

		guestClient := testclient.NewClientset()
		supervisorClient := testclient.NewClientset()
		runtimeClient := ctrlclientfake.NewClientBuilder().Build()

		supervisorPVC := createTestSupervisorPVC(volumeID, testNamespace)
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
		guestClient := testclient.NewClientset()
		supervisorClient := testclient.NewClientset()

		scheme := runtime.NewScheme()
		_ = v1.AddToScheme(scheme)
		runtimeClient := ctrlclientfake.NewClientBuilder().WithScheme(scheme).Build()

		supervisorPVC := createTestSupervisorPVC(volumeID, testNamespace)

		_, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).Create(
			ctx, supervisorPVC, metav1.CreateOptions{})
		require.NoError(t, err)

		// Add the supervisor PVC to the runtime client too
		err = runtimeClient.Create(ctx, supervisorPVC)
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

// TestGetUnpublishAttachment tests the getUnpublishAttachment helper used by
// ControllerUnpublishVolume to decide which teardown paths to run.
func TestGetUnpublishAttachment(t *testing.T) {
	ctx := context.Background()

	const (
		mockSupervisorNamespace = "mock-namespace"
		mockVolumeID            = "test-volume-123"
		mockNodeID              = "test-node"
	)

	newReq := func() *csi.ControllerUnpublishVolumeRequest {
		return &csi.ControllerUnpublishVolumeRequest{VolumeId: mockVolumeID, NodeId: mockNodeID}
	}

	makeSupervisorPVC := func(supervisorClient *testclient.Clientset, storageClassName string) {
		pvc := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: mockVolumeID, Namespace: mockSupervisorNamespace},
		}
		if storageClassName != "" {
			pvc.Spec.StorageClassName = &storageClassName
		}
		_, err := supervisorClient.CoreV1().PersistentVolumeClaims(mockSupervisorNamespace).Create(
			ctx, pvc, metav1.CreateOptions{})
		require.NoError(t, err)
	}

	cnsOperatorScheme := runtime.NewScheme()
	require.NoError(t, cnsoperatorv1alpha1.AddToScheme(cnsOperatorScheme))

	newCR := func() *cnsfileaccessconfigv1alpha1.CnsFileAccessConfig {
		return &cnsfileaccessconfigv1alpha1.CnsFileAccessConfig{
			ObjectMeta: metav1.ObjectMeta{
				Name:      mockNodeID + "-" + mockVolumeID,
				Namespace: mockSupervisorNamespace,
			},
		}
	}

	newController := func(supervisorClient *testclient.Clientset, cnsOperatorClient ctrlclient.Client) *controller {
		return &controller{
			supervisorClient:    supervisorClient,
			supervisorNamespace: mockSupervisorNamespace,
			cnsOperatorClient:   cnsOperatorClient,
		}
	}

	t.Run("FVS-backed supervisor PVC is an FVS file attachment, regardless of CnsFileAccessConfig", func(t *testing.T) {
		setVsanFileVolumeServiceEnabledForTest(t, true)

		supervisorClient := testclient.NewClientset()
		makeSupervisorPVC(supervisorClient, common.StorageClassVsanFileServicePolicy)
		c := newController(supervisorClient,
			ctrlclientfake.NewClientBuilder().WithScheme(cnsOperatorScheme).WithObjects(newCR()).Build())

		attachment, err := c.getUnpublishAttachment(ctx, newReq())
		assert.NoError(t, err)
		assert.Equal(t, fvsFileAttachment, attachment.kind)
		assert.Nil(t, attachment.cnsFileAccessConfig)
	})

	t.Run("late-binding FVS supervisor PVC is an FVS file attachment", func(t *testing.T) {
		setVsanFileVolumeServiceEnabledForTest(t, true)

		supervisorClient := testclient.NewClientset()
		makeSupervisorPVC(supervisorClient, common.StorageClassVsanFileServicePolicyLateBinding)
		c := newController(supervisorClient,
			ctrlclientfake.NewClientBuilder().WithScheme(cnsOperatorScheme).Build())

		attachment, err := c.getUnpublishAttachment(ctx, newReq())
		assert.NoError(t, err)
		assert.Equal(t, fvsFileAttachment, attachment.kind)
	})

	t.Run("CnsFileAccessConfig CR exists for this node/volume is a CnsFileAccess attachment", func(t *testing.T) {
		setVsanFileVolumeServiceEnabledForTest(t, false)

		supervisorClient := testclient.NewClientset()
		makeSupervisorPVC(supervisorClient, "")
		c := newController(supervisorClient,
			ctrlclientfake.NewClientBuilder().WithScheme(cnsOperatorScheme).WithObjects(newCR()).Build())

		attachment, err := c.getUnpublishAttachment(ctx, newReq())
		assert.NoError(t, err)
		assert.Equal(t, cnsFileAccessAttachment, attachment.kind)
		require.NotNil(t, attachment.cnsFileAccessConfig)
		assert.Equal(t, mockNodeID+"-"+mockVolumeID, attachment.cnsFileAccessConfig.Name)
	})

	t.Run("CR exists and Supervisor PVC is RWX or ROX skips block teardown", func(t *testing.T) {
		for _, mode := range []v1.PersistentVolumeAccessMode{v1.ReadWriteMany, v1.ReadOnlyMany} {
			setVsanFileVolumeServiceEnabledForTest(t, false)

			supervisorClient := testclient.NewClientset(&v1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: mockVolumeID, Namespace: mockSupervisorNamespace},
				Spec:       v1.PersistentVolumeClaimSpec{AccessModes: []v1.PersistentVolumeAccessMode{mode}},
			})
			c := newController(supervisorClient,
				ctrlclientfake.NewClientBuilder().WithScheme(cnsOperatorScheme).WithObjects(newCR()).Build())

			attachment, err := c.getUnpublishAttachment(ctx, newReq())
			assert.NoError(t, err)
			assert.Equal(t, cnsFileAccessAttachment, attachment.kind)
			assert.True(t, attachment.fileOnly, "access mode %v", mode)
		}
	})

	t.Run("CR exists and Supervisor PVC is RWO keeps block teardown", func(t *testing.T) {
		setVsanFileVolumeServiceEnabledForTest(t, false)

		supervisorClient := testclient.NewClientset(&v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: mockVolumeID, Namespace: mockSupervisorNamespace},
			Spec: v1.PersistentVolumeClaimSpec{
				AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce}},
		})
		c := newController(supervisorClient,
			ctrlclientfake.NewClientBuilder().WithScheme(cnsOperatorScheme).WithObjects(newCR()).Build())

		attachment, err := c.getUnpublishAttachment(ctx, newReq())
		assert.NoError(t, err)
		assert.Equal(t, cnsFileAccessAttachment, attachment.kind)
		assert.False(t, attachment.fileOnly)
	})

	t.Run("CR exists and Supervisor PVC cannot be read keeps block teardown", func(t *testing.T) {
		setVsanFileVolumeServiceEnabledForTest(t, false)

		supervisorClient := testclient.NewClientset()
		supervisorClient.PrependReactor("get", "persistentvolumeclaims",
			func(action ktesting.Action) (handled bool, ret runtime.Object, err error) {
				return true, nil, errors.NewInternalError(assert.AnError)
			})
		c := newController(supervisorClient,
			ctrlclientfake.NewClientBuilder().WithScheme(cnsOperatorScheme).WithObjects(newCR()).Build())

		attachment, err := c.getUnpublishAttachment(ctx, newReq())
		assert.NoError(t, err)
		assert.Equal(t, cnsFileAccessAttachment, attachment.kind)
		assert.False(t, attachment.fileOnly)
	})

	t.Run("no CnsFileAccessConfig CR and non-FVS PVC is a block attachment", func(t *testing.T) {
		setVsanFileVolumeServiceEnabledForTest(t, false)

		supervisorClient := testclient.NewClientset()
		makeSupervisorPVC(supervisorClient, "")
		c := newController(supervisorClient,
			ctrlclientfake.NewClientBuilder().WithScheme(cnsOperatorScheme).Build())

		attachment, err := c.getUnpublishAttachment(ctx, newReq())
		assert.NoError(t, err)
		assert.Equal(t, blockAttachment, attachment.kind)
	})

	t.Run("orphaned CnsFileAccessConfig CR is still found when the supervisor PVC is gone", func(t *testing.T) {
		setVsanFileVolumeServiceEnabledForTest(t, true)

		c := newController(testclient.NewClientset(),
			ctrlclientfake.NewClientBuilder().WithScheme(cnsOperatorScheme).WithObjects(newCR()).Build())

		attachment, err := c.getUnpublishAttachment(ctx, newReq())
		assert.NoError(t, err)
		assert.Equal(t, cnsFileAccessAttachment, attachment.kind)
		assert.False(t, attachment.fileOnly, "PVC is gone, so block teardown must still run")
	})

	t.Run("supervisor PVC gone and no CR is a block attachment", func(t *testing.T) {
		setVsanFileVolumeServiceEnabledForTest(t, true)

		c := newController(testclient.NewClientset(),
			ctrlclientfake.NewClientBuilder().WithScheme(cnsOperatorScheme).Build())

		attachment, err := c.getUnpublishAttachment(ctx, newReq())
		assert.NoError(t, err)
		assert.Equal(t, blockAttachment, attachment.kind)
	})

	t.Run("supervisor PVC API failure under FVS returns an error", func(t *testing.T) {
		setVsanFileVolumeServiceEnabledForTest(t, true)

		supervisorClient := testclient.NewClientset()
		supervisorClient.PrependReactor("get", "persistentvolumeclaims",
			func(action ktesting.Action) (handled bool, ret runtime.Object, err error) {
				return true, nil, errors.NewInternalError(assert.AnError)
			})
		c := newController(supervisorClient,
			ctrlclientfake.NewClientBuilder().WithScheme(cnsOperatorScheme).Build())

		_, err := c.getUnpublishAttachment(ctx, newReq())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to retrieve supervisor PVC")
	})

	t.Run("CnsFileAccessConfig Get API failure returns an error", func(t *testing.T) {
		setVsanFileVolumeServiceEnabledForTest(t, false)

		supervisorClient := testclient.NewClientset()
		makeSupervisorPVC(supervisorClient, "")
		c := newController(supervisorClient, errorInjectingClient{
			Client: ctrlclientfake.NewClientBuilder().WithScheme(cnsOperatorScheme).Build(),
			err:    errors.NewInternalError(assert.AnError),
		})

		_, err := c.getUnpublishAttachment(ctx, newReq())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to get CnsFileAccessConfig instance")
	})

	t.Run("CnsFileAccessConfig CRD not installed (NoKindMatch) is a block attachment", func(t *testing.T) {
		setVsanFileVolumeServiceEnabledForTest(t, false)

		supervisorClient := testclient.NewClientset()
		makeSupervisorPVC(supervisorClient, "")
		noMatchErr := &meta.NoKindMatchError{
			GroupKind:        cnsoperatorv1alpha1.SchemeGroupVersion.WithKind("CnsFileAccessConfig").GroupKind(),
			SearchedVersions: []string{cnsoperatorv1alpha1.SchemeGroupVersion.Version},
		}
		c := newController(supervisorClient, errorInjectingClient{
			Client: ctrlclientfake.NewClientBuilder().WithScheme(cnsOperatorScheme).Build(),
			err:    noMatchErr,
		})

		attachment, err := c.getUnpublishAttachment(ctx, newReq())
		assert.NoError(t, err)
		assert.Equal(t, blockAttachment, attachment.kind)
	})

	t.Run("Forbidden reading CnsFileAccessConfig is a block attachment", func(t *testing.T) {
		setVsanFileVolumeServiceEnabledForTest(t, false)

		supervisorClient := testclient.NewClientset()
		makeSupervisorPVC(supervisorClient, "")
		c := newController(supervisorClient, errorInjectingClient{
			Client: ctrlclientfake.NewClientBuilder().WithScheme(cnsOperatorScheme).Build(),
			err: errors.NewForbidden(schema.GroupResource{Resource: "cnsfileaccessconfigs"},
				mockNodeID+"-"+mockVolumeID, assert.AnError),
		})

		attachment, err := c.getUnpublishAttachment(ctx, newReq())
		assert.NoError(t, err)
		assert.Equal(t, blockAttachment, attachment.kind)
	})
}

// TestUnpublishAttachment tests which teardown paths unpublishAttachment runs for each attachment kind.
func TestUnpublishAttachment(t *testing.T) {
	const (
		mockSupervisorNamespace = "mock-namespace"
		mockVolumeID            = "test-volume-123"
		mockNodeID              = "test-node"
	)
	newReq := func() *csi.ControllerUnpublishVolumeRequest {
		return &csi.ControllerUnpublishVolumeRequest{VolumeId: mockVolumeID, NodeId: mockNodeID}
	}

	vmScheme := runtime.NewScheme()
	require.NoError(t, vmoperatortypes.AddToScheme(vmScheme))

	// newVMClient returns a VM client that counts every VirtualMachine Get, so a test can tell whether
	// block teardown ran. No VM exists, so block teardown returns success ("assuming already detached").
	newVMClient := func(vmGets *int) ctrlclient.Client {
		return ctrlclientfake.NewClientBuilder().WithScheme(vmScheme).WithInterceptorFuncs(
			interceptor.Funcs{
				Get: func(ctx context.Context, cl ctrlclient.WithWatch, key ctrlclient.ObjectKey,
					obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
					*vmGets++
					return cl.Get(ctx, key, obj, opts...)
				},
			}).Build()
	}

	t.Run("block attachment runs block teardown only", func(t *testing.T) {
		vmGets := 0
		c := &controller{vmOperatorClient: newVMClient(&vmGets), supervisorNamespace: mockSupervisorNamespace}

		resp, _, err := c.unpublishAttachment(context.Background(), newReq(),
			unpublishAttachment{kind: blockAttachment})
		assert.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Equal(t, 1, vmGets)
	})

	t.Run("FVS file attachment skips block teardown", func(t *testing.T) {
		vmGets := 0
		c := &controller{vmOperatorClient: newVMClient(&vmGets), supervisorNamespace: mockSupervisorNamespace}

		resp, _, err := c.unpublishAttachment(context.Background(), newReq(),
			unpublishAttachment{kind: fvsFileAttachment})
		assert.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Equal(t, 0, vmGets)
	})

	// With an unreachable API server, the file teardown fails at the watch. That proves the file path is
	// taken first, and that its failure stops the RPC before block teardown.
	for _, fssEnabled := range []bool{true, false} {
		t.Run(fmt.Sprintf("CnsFileAccess attachment runs file teardown first and stops on its failure "+
			"(FileVolume FSS enabled=%v)", fssEnabled), func(t *testing.T) {
			co := useFakeCO(t)
			require.NoError(t, co.EnableFSS(context.Background(), common.FileVolume))
			if !fssEnabled {
				require.NoError(t, co.DisableFSS(context.Background(), common.FileVolume))
			}
			vmGets := 0
			c := &controller{
				vmOperatorClient:    newVMClient(&vmGets),
				supervisorNamespace: mockSupervisorNamespace,
				restClientConfig:    &rest.Config{Host: "http://127.0.0.1:1"},
			}

			resp, faultType, err := c.unpublishAttachment(context.Background(), newReq(), unpublishAttachment{
				kind: cnsFileAccessAttachment,
				cnsFileAccessConfig: &cnsfileaccessconfigv1alpha1.CnsFileAccessConfig{
					ObjectMeta: metav1.ObjectMeta{Name: mockNodeID + "-" + mockVolumeID},
				},
			})
			require.Error(t, err)
			assert.Nil(t, resp)
			assert.Equal(t, csifault.CSIInternalFault, faultType)
			assert.Equal(t, codes.Internal, status.Code(err))
			assert.Equal(t, 0, vmGets)
		})
	}
}

// errorInjectingClient wraps a controller-runtime client and forces every Get call to fail
// with the configured error, used to exercise getUnpublishAttachment's error handling.
type errorInjectingClient struct {
	ctrlclient.Client
	err error
}

func (c errorInjectingClient) Get(ctx context.Context, key ctrlclient.ObjectKey, obj ctrlclient.Object,
	opts ...ctrlclient.GetOption) error {
	return c.err
}

// TestWaitForSupervisorPVCModifyVolume tests the waitForSupervisorPVCModifyVolume helper function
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

		err := c.waitForSupervisorPVCModifyVolume(ctx, pvcName, targetVAC, 1*time.Second)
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

		err := c.waitForSupervisorPVCModifyVolume(cancelCtx, pvcName, targetVAC, 1*time.Second)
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
			Spec:   v1.PersistentVolumeClaimSpec{},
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

		err = c.waitForSupervisorPVCModifyVolume(ctx, pvcName, targetVAC, 5*time.Second)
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
			Spec:   v1.PersistentVolumeClaimSpec{},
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

		err = c.waitForSupervisorPVCModifyVolume(ctx, pvcName, targetVAC, 5*time.Second)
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
			Spec:   v1.PersistentVolumeClaimSpec{},
			Status: v1.PersistentVolumeClaimStatus{},
		}
		_, err := supervisorClient.CoreV1().PersistentVolumeClaims(testNamespace).Create(ctx, pvc, metav1.CreateOptions{})
		require.NoError(t, err)

		c := &controller{
			supervisorClient:    supervisorClient,
			supervisorNamespace: testNamespace,
		}

		// Use very short timeout
		err = c.waitForSupervisorPVCModifyVolume(ctx, pvcName, targetVAC, 100*time.Millisecond)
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
			Spec:   v1.PersistentVolumeClaimSpec{},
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

		err = c.waitForSupervisorPVCModifyVolume(ctx, pvcName, targetVAC, 5*time.Second)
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
			Spec:   v1.PersistentVolumeClaimSpec{},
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

		err = c.waitForSupervisorPVCModifyVolume(ctx, pvcName, targetVAC, 5*time.Second)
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
