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

package wcp

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/google/uuid"
	"github.com/vmware/govmomi/pbm"
	vim25types "github.com/vmware/govmomi/vim25/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	wcpcapapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/wcpcapabilities"
	wcpcapv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/wcpcapabilities/v1alpha1"

	cnstypes "github.com/vmware/govmomi/cns/types"
	cnsvolume "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	csifault "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fault"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo"
)

const (
	notSupportedFaultType = "vim25:NotSupported"
	lcCryptoReason        = "Crypto ops are not supported when creating Linked Clone FCD."
	fullCloneVolumeID     = "full-clone-volume"

	// The PVC that the requests of newLinkedCloneRequestBuilder are for.
	linkedClonePVCName      = "linked-clone-pvc"
	linkedClonePVCNamespace = "default"
)

// createOutcome is what one CreateVolume call returns.
type createOutcome struct {
	info      *cnsvolume.CnsVolumeInfo
	faultType string
	err       error
}

// createCall records one CreateVolume call: whether the create spec carried a VolumeId, as it does with CSI
// transaction support, whether it asked for a linked clone of the snapshot, and whether the PVC already had the
// record of the fallback to a full clone when it was made.
type createCall struct {
	carriedVolumeID  bool
	linkedClone      bool
	fallbackRecorded bool
}

// scriptedCreateVolumeManager returns scripted outcomes from CreateVolume, one for each call; the last outcome repeats.
// It records the calls. Every other method is the wrapped manager's.
type scriptedCreateVolumeManager struct {
	cnsvolume.Manager
	outcomes []createOutcome
	calls    []createCall
	// fallbackRecorded reports whether the PVC has the record of the fallback to a full clone, if it is set.
	fallbackRecorded func() bool
}

func (m *scriptedCreateVolumeManager) CreateVolume(_ context.Context, spec *cnstypes.CnsVolumeCreateSpec,
	_ interface{}) (*cnsvolume.CnsVolumeInfo, string, error) {
	call := createCall{carriedVolumeID: spec.VolumeId != nil}
	if source, ok := spec.VolumeSource.(*cnstypes.CnsSnapshotVolumeSource); ok {
		call.linkedClone = source.LinkedClone
	}
	if m.fallbackRecorded != nil {
		call.fallbackRecorded = m.fallbackRecorded()
	}
	i := min(len(m.calls), len(m.outcomes)-1)
	m.calls = append(m.calls, call)
	return m.outcomes[i].info, m.outcomes[i].faultType, m.outcomes[i].err
}

// recordingVolumeInfoService records, for each CnsVolumeInfo that createBlockVolume creates, whether it is recorded as
// a linked clone. Every other method is unimplemented.
type recordingVolumeInfoService struct {
	cnsvolumeinfo.VolumeInfoService
	linkedClone []bool
}

func (s *recordingVolumeInfoService) CreateVolumeInfoWithPolicyInfo(_ context.Context, _, _, _, _, _, _ string,
	_ *resource.Quantity, isLinkedClone bool) error {
	s.linkedClone = append(s.linkedClone, isLinkedClone)
	return nil
}

// useLinkedClonePVC makes the controller use a new fake Kubernetes client, until the test ends, that has the linked
// clone PVC that the requests of newLinkedCloneRequestBuilder are for, and returns it. annotations are the annotations
// that the PVC has before the request. Each test has its own client, as the controller is shared between tests, and
// as the fallback leaves a record on the PVC. objects are added to the client.
func useLinkedClonePVC(t *testing.T, ct *controllerTest, annotations map[string]string,
	objects ...runtime.Object) *fake.Clientset {
	t.Helper()
	pvc := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name:        linkedClonePVCName,
		Namespace:   linkedClonePVCNamespace,
		Annotations: annotations,
	}}
	client := fake.NewClientset(append(objects, pvc)...)
	original := ct.controller.k8sClient
	ct.controller.k8sClient = client
	t.Cleanup(func() { ct.controller.k8sClient = original })
	return client
}

// fallbackRecordedOn returns whether the linked clone PVC has the record of the fallback to a full clone. A PVC that
// does not exist has none.
func fallbackRecordedOn(t *testing.T, client *fake.Clientset) bool {
	t.Helper()
	pvc, err := client.CoreV1().PersistentVolumeClaims(linkedClonePVCNamespace).Get(ctx, linkedClonePVCName,
		metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false
	}
	if err != nil {
		t.Fatal(err)
	}
	return pvc.Annotations[common.AnnKeyLinkedCloneFallback] == "true"
}

// failOn makes the verb on PVCs fail with err in the client.
func failOn(client *fake.Clientset, verb string, err error) {
	client.PrependReactor(verb, "persistentvolumeclaims",
		func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, err })
}

// newLinkedCloneRequestBuilder returns a function that builds linked clone CreateVolumeRequests, from one snapshot of
// a new volume, which createBlockVolume accepts when the linked clone feature is on. Both the source volume and the
// snapshot exist in the simulator, as the linked clone path looks up the datastore of the snapshot's volume, and the
// request is placed in the simulator's cluster, whose hosts the full clone path looks up. They are created once,
// because every simulator task adds to the chance of tripping over the simulator's own races. fssOverrides adds to the
// features that are enabled.
func newLinkedCloneRequestBuilder(t *testing.T, ct *controllerTest,
	fssOverrides map[string]bool) func(volumeName string) *csi.CreateVolumeRequest {
	t.Helper()
	capabilities := []*csi.VolumeCapability{{
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}}
	respCreate, err := ct.controller.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               testVolumeName + "-" + uuid.New().String(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 1 * common.GbInBytes},
		Parameters:         map[string]string{},
		VolumeCapabilities: capabilities,
	})
	if err != nil {
		t.Fatal(err)
	}
	srcVolID := respCreate.Volume.VolumeId
	t.Cleanup(func() {
		if _, err := ct.controller.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: srcVolID}); err != nil {
			t.Error(err)
		}
	})

	respCreateSnapshot, err := ct.controller.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		SourceVolumeId: srcVolID,
		Name:           "snapshot-" + uuid.New().String(),
		Parameters:     map[string]string{common.VolumeSnapshotNamespaceKey: "default"},
	})
	if err != nil {
		t.Fatal(err)
	}
	snapID := respCreateSnapshot.Snapshot.SnapshotId
	t.Cleanup(func() {
		if _, err := ct.controller.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snapID}); err != nil {
			t.Error(err)
		}
	})

	pc, err := pbm.NewClient(ctx, ct.vcenter.Client.Client)
	if err != nil {
		t.Fatal(err)
	}
	profileID, err := pc.ProfileIDByName(ctx, "vSAN Default Storage Policy")
	if err != nil {
		t.Fatal(err)
	}

	originalCO := commonco.ContainerOrchestratorUtility
	originalMultiCluster := IsMultipleClustersPerVsphereZoneFSSEnabled
	t.Cleanup(func() {
		commonco.ContainerOrchestratorUtility = originalCO
		IsMultipleClustersPerVsphereZoneFSSEnabled = originalMultiCluster
	})
	IsMultipleClustersPerVsphereZoneFSSEnabled = true
	capabilityEnabled, overridden := fssOverrides[common.SupportsCnsLinkedCloneNotSupportedFault]
	supervisorCapabilities := &wcpcapv1alpha1.Capabilities{
		ObjectMeta: metav1.ObjectMeta{Name: common.WCPCapabilitiesCRName},
		Status: wcpcapv1alpha1.CapabilitiesStatus{
			Supervisor: map[wcpcapv1alpha1.CapabilityName]wcpcapv1alpha1.CapabilityStatus{
				common.SupportsCnsLinkedCloneNotSupportedFault: {Activated: !overridden || capabilityEnabled},
			},
		},
	}
	scheme := runtime.NewScheme()
	if err := wcpcapapis.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	originalCapabilitiesClient := ct.controller.capabilitiesClient
	t.Cleanup(func() { ct.controller.capabilitiesClient = originalCapabilitiesClient })
	ct.controller.capabilitiesClient = ctrlfake.NewClientBuilder().
		WithScheme(scheme).WithObjects(supervisorCapabilities).Build()
	fss := map[string]bool{common.LinkedCloneSupport: true}
	for name, enabled := range fssOverrides {
		fss[name] = enabled
	}
	commonco.ContainerOrchestratorUtility = &fakeCOOverrides{
		COCommonInterface: originalCO,
		clusters:          clusterComputeResourceMoIds,
		fssOverrides:      fss,
	}

	return func(volumeName string) *csi.CreateVolumeRequest {
		return &csi.CreateVolumeRequest{
			Name:          volumeName,
			CapacityRange: &csi.CapacityRange{RequiredBytes: 1 * common.GbInBytes},
			Parameters: map[string]string{
				common.AttributePvcName:             linkedClonePVCName,
				common.AttributePvcNamespace:        linkedClonePVCNamespace,
				common.AttributeStorageClassName:    "linked-clone-sc",
				common.AttributeIsLinkedCloneKey:    "true",
				common.AttributeStoragePolicyID:     profileID,
				common.AttributeStorageTopologyType: "zonal",
			},
			VolumeCapabilities: capabilities,
			AccessibilityRequirements: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{{Segments: map[string]string{v1.LabelTopologyZone: "zone-1"}}},
				Requisite: []*csi.Topology{{Segments: map[string]string{v1.LabelTopologyZone: "zone-1"}}},
			},
			VolumeContentSource: &csi.VolumeContentSource{
				Type: &csi.VolumeContentSource_Snapshot{
					Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapID},
				},
			},
		}
	}
}

// TestCreateBlockVolumeLinkedCloneNotSupportedFault verifies that createBlockVolume creates a full clone when CNS
// rejects a linked clone as not supported, and only then; and that the retry of CreateVolume without a VolumeID, for
// a CNS that has no CSI transaction support, is kept.
func TestCreateBlockVolumeLinkedCloneNotSupportedFault(t *testing.T) {
	ct := getControllerTest(t)
	newRequest := newLinkedCloneRequestBuilder(t, ct, map[string]bool{common.FCDTransactionSupport: true})
	typedErr := errors.New("linked clone is not supported (" + csifault.VimFaultCnsLinkedCloneNotSupported + "): " +
		lcCryptoReason)
	genericErr := errors.New("failed to create volume with fault: generic")
	typed := createOutcome{faultType: csifault.VimFaultCnsLinkedCloneNotSupported, err: typedErr}
	notSupported := createOutcome{faultType: notSupportedFaultType, err: genericErr}
	otherFault := createOutcome{faultType: "vim.fault.CnsFault", err: genericErr}
	fullClone := createOutcome{info: &cnsvolume.CnsVolumeInfo{
		VolumeID: cnstypes.CnsVolumeId{Id: fullCloneVolumeID},
		Clusters: []vim25types.ManagedObjectReference{
			{Type: "ClusterComputeResource", Value: clusterComputeResourceMoIds[0]},
		},
	}}
	internalMsg := "failed to create volume. Error: " + genericErr.Error()

	tests := []struct {
		name string
		// stretchSupervisor sets the PodVMOnStretchSupervisor feature. A full clone of the snapshot needs it to be placed
		// in the clusters of the zone, as these requests are. It also enables the retry without a VolumeID, and records a
		// CnsVolumeInfo for the volume.
		stretchSupervisor bool
		// notLinkedClone removes the linked clone parameter from the request.
		notLinkedClone bool
		// pvcAnnotations are the annotations of the PVC before the request.
		pvcAnnotations map[string]string
		outcomes       []createOutcome
		wantCode       codes.Code
		wantFaultType  string
		wantMsg        string
		wantCalls      []createCall
		// wantFallbackRecorded is whether the PVC has the record of the fallback to a full clone afterwards.
		wantFallbackRecorded bool
		// wantLinkedCloneInfos records, for each CnsVolumeInfo created, whether it is recorded as a linked clone.
		wantLinkedCloneInfos []bool
	}{
		{
			name:              "linked clone not supported: a full clone is created, and recorded as one",
			stretchSupervisor: true,
			outcomes:          []createOutcome{typed, fullClone},
			wantCode:          codes.OK,
			wantCalls: []createCall{
				{carriedVolumeID: true, linkedClone: true},
				{carriedVolumeID: true, fallbackRecorded: true},
			},
			wantFallbackRecorded: true,
			wantLinkedCloneInfos: []bool{false},
		},
		{
			name:                 "the fallback was recorded by an earlier attempt: a full clone is created at once",
			stretchSupervisor:    true,
			pvcAnnotations:       map[string]string{common.AnnKeyLinkedCloneFallback: "true"},
			outcomes:             []createOutcome{fullClone},
			wantCode:             codes.OK,
			wantCalls:            []createCall{{carriedVolumeID: true, fallbackRecorded: true}},
			wantFallbackRecorded: true,
			wantLinkedCloneInfos: []bool{false},
		},
		{
			name:              "CNS without CSI transaction support: retried without a VolumeID, then a full clone",
			stretchSupervisor: true,
			outcomes:          []createOutcome{notSupported, typed, fullClone},
			wantCode:          codes.OK,
			wantCalls: []createCall{
				{carriedVolumeID: true, linkedClone: true},
				{linkedClone: true},
				{carriedVolumeID: true, fallbackRecorded: true},
			},
			wantFallbackRecorded: true,
			wantLinkedCloneInfos: []bool{false},
		},
		{
			name:              "the full clone fails too: its error is returned, without another attempt",
			stretchSupervisor: true,
			outcomes:          []createOutcome{typed, otherFault},
			wantCode:          codes.Internal,
			wantFaultType:     "vim.fault.CnsFault",
			wantMsg:           internalMsg,
			wantCalls: []createCall{
				{carriedVolumeID: true, linkedClone: true}, {carriedVolumeID: true, fallbackRecorded: true},
			},
			wantFallbackRecorded: true,
		},
		{
			name:          "generic NotSupported: no full clone is created",
			outcomes:      []createOutcome{notSupported},
			wantCode:      codes.Internal,
			wantFaultType: notSupportedFaultType,
			wantMsg:       internalMsg,
			wantCalls:     []createCall{{carriedVolumeID: true, linkedClone: true}},
		},
		{
			name:              "generic NotSupported, retried without a VolumeID: no full clone is created",
			stretchSupervisor: true,
			outcomes:          []createOutcome{notSupported},
			wantCode:          codes.Internal,
			wantFaultType:     notSupportedFaultType,
			wantMsg:           internalMsg,
			wantCalls:         []createCall{{carriedVolumeID: true, linkedClone: true}, {linkedClone: true}},
		},
		{
			name:          "another fault: no full clone is created",
			outcomes:      []createOutcome{otherFault},
			wantCode:      codes.Internal,
			wantFaultType: "vim.fault.CnsFault",
			wantMsg:       internalMsg,
			wantCalls:     []createCall{{carriedVolumeID: true, linkedClone: true}},
		},
		{
			name:              "not a linked clone request: nothing to fall back from",
			stretchSupervisor: true,
			notLinkedClone:    true,
			outcomes:          []createOutcome{typed},
			wantCode:          codes.Internal,
			wantFaultType:     csifault.VimFaultCnsLinkedCloneNotSupported,
			wantMsg:           "failed to create volume. Error: " + typedErr.Error(),
			wantCalls:         []createCall{{carriedVolumeID: true}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// A name that carries a UID makes the create spec carry a VolumeId, as with CSI transaction support.
			req := newRequest("pvc-" + uuid.New().String())
			if tt.notLinkedClone {
				delete(req.Parameters, common.AttributeIsLinkedCloneKey)
			}
			original := proto.Clone(req)
			client := useLinkedClonePVC(t, ct, tt.pvcAnnotations)

			originalStretch := isPodVMOnStretchSupervisorFSSEnabled
			originalManager := ct.controller.manager.VolumeManager
			originalVolumeInfoService := volumeInfoService
			t.Cleanup(func() {
				isPodVMOnStretchSupervisorFSSEnabled = originalStretch
				ct.controller.manager.VolumeManager = originalManager
				volumeInfoService = originalVolumeInfoService
			})
			isPodVMOnStretchSupervisorFSSEnabled = tt.stretchSupervisor
			scripted := &scriptedCreateVolumeManager{
				Manager:          originalManager,
				outcomes:         tt.outcomes,
				fallbackRecorded: func() bool { return fallbackRecordedOn(t, client) },
			}
			ct.controller.manager.VolumeManager = scripted
			infos := &recordingVolumeInfoService{}
			volumeInfoService = infos

			resp, faultType, err := ct.controller.createBlockVolume(ctx, req, true, clusterComputeResourceMoIds)

			if status.Code(err) != tt.wantCode {
				t.Fatalf("expected code %v, got %v: %v", tt.wantCode, status.Code(err), err)
			}
			if tt.wantCode == codes.OK {
				if resp.Volume.VolumeId != fullCloneVolumeID {
					t.Errorf("expected volume %q, got %q", fullCloneVolumeID, resp.Volume.VolumeId)
				}
				if _, ok := resp.Volume.VolumeContext[common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID]; ok {
					t.Errorf("a full clone must not carry the linked clone attribute: %v", resp.Volume.VolumeContext)
				}
			} else if st, _ := status.FromError(err); st.Message() != tt.wantMsg {
				t.Errorf("expected message %q, got %q", tt.wantMsg, st.Message())
			}
			if faultType != tt.wantFaultType {
				t.Errorf("expected fault type %q, got %q", tt.wantFaultType, faultType)
			}
			if !reflect.DeepEqual(scripted.calls, tt.wantCalls) {
				t.Errorf("CreateVolume calls = %+v, want %+v", scripted.calls, tt.wantCalls)
			}
			if !reflect.DeepEqual(infos.linkedClone, tt.wantLinkedCloneInfos) {
				t.Errorf("CnsVolumeInfo recorded as linked clone = %v, want %v", infos.linkedClone, tt.wantLinkedCloneInfos)
			}
			if got := fallbackRecordedOn(t, client); got != tt.wantFallbackRecorded {
				t.Errorf("fallback recorded on the PVC = %v, want %v", got, tt.wantFallbackRecorded)
			}
			if !proto.Equal(req, original) {
				t.Errorf("the fallback changed the caller's request: %+v, want %+v", req, original)
			}
		})
	}
}

// scriptCreateVolume makes the CreateVolume calls of the controller return outcomes, with the PodVMOnStretchSupervisor
// feature on, until the test ends. It returns the records of the calls and of the CnsVolumeInfos created.
func scriptCreateVolume(t *testing.T, ct *controllerTest, client *fake.Clientset,
	outcomes ...createOutcome) (*scriptedCreateVolumeManager, *recordingVolumeInfoService) {
	t.Helper()
	originalStretch := isPodVMOnStretchSupervisorFSSEnabled
	originalManager := ct.controller.manager.VolumeManager
	originalVolumeInfoService := volumeInfoService
	t.Cleanup(func() {
		isPodVMOnStretchSupervisorFSSEnabled = originalStretch
		ct.controller.manager.VolumeManager = originalManager
		volumeInfoService = originalVolumeInfoService
	})
	isPodVMOnStretchSupervisorFSSEnabled = true
	scripted := &scriptedCreateVolumeManager{
		Manager:          originalManager,
		outcomes:         outcomes,
		fallbackRecorded: func() bool { return fallbackRecordedOn(t, client) },
	}
	ct.controller.manager.VolumeManager = scripted
	infos := &recordingVolumeInfoService{}
	volumeInfoService = infos
	return scripted, infos
}

// TestCreateBlockVolumeLinkedCloneFallbackRetry verifies that the retry of a linked clone request, that fell back to a
// full clone, creates a full clone again. The retry still asks for a linked clone, and the idempotency feature returns
// the full clone that the first attempt created, so without the record of the fallback the full clone would be treated
// as a linked clone.
func TestCreateBlockVolumeLinkedCloneFallbackRetry(t *testing.T) {
	ct := getControllerTest(t)
	newRequest := newLinkedCloneRequestBuilder(t, ct, map[string]bool{common.FCDTransactionSupport: true})
	typed := createOutcome{
		faultType: csifault.VimFaultCnsLinkedCloneNotSupported,
		err:       errors.New("linked clone is not supported (" + csifault.VimFaultCnsLinkedCloneNotSupported + ")"),
	}
	// The full clone fails, for example because the request ran out of time while the full clone was still being made.
	fullCloneFails := createOutcome{faultType: "vim.fault.CnsFault", err: errors.New("failed to create volume")}
	fullClone := createOutcome{info: &cnsvolume.CnsVolumeInfo{
		VolumeID: cnstypes.CnsVolumeId{Id: fullCloneVolumeID},
		Clusters: []vim25types.ManagedObjectReference{
			{Type: "ClusterComputeResource", Value: clusterComputeResourceMoIds[0]},
		},
	}}
	client := useLinkedClonePVC(t, ct, nil)
	scripted, infos := scriptCreateVolume(t, ct, client, typed, fullCloneFails, fullClone)
	req := newRequest("pvc-" + uuid.New().String())

	if _, _, err := ct.controller.createBlockVolume(ctx, req, true, clusterComputeResourceMoIds); err == nil {
		t.Fatal("expected the first attempt to fail, as its full clone fails")
	}
	if !fallbackRecordedOn(t, client) {
		t.Fatal("expected the fallback to be recorded on the PVC by the first attempt")
	}

	resp, _, err := ct.controller.createBlockVolume(ctx, req, true, clusterComputeResourceMoIds)
	if err != nil {
		t.Fatalf("expected the retry to succeed: %v", err)
	}

	if resp.Volume.VolumeId != fullCloneVolumeID {
		t.Errorf("expected volume %q, got %q", fullCloneVolumeID, resp.Volume.VolumeId)
	}
	if _, ok := resp.Volume.VolumeContext[common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID]; ok {
		t.Errorf("a full clone must not carry the linked clone attribute: %v", resp.Volume.VolumeContext)
	}
	wantCalls := []createCall{
		{carriedVolumeID: true, linkedClone: true},
		{carriedVolumeID: true, fallbackRecorded: true},
		// The retry asks for a full clone at once.
		{carriedVolumeID: true, fallbackRecorded: true},
	}
	if !reflect.DeepEqual(scripted.calls, wantCalls) {
		t.Errorf("CreateVolume calls = %+v, want %+v", scripted.calls, wantCalls)
	}
	if want := []bool{false}; !reflect.DeepEqual(infos.linkedClone, want) {
		t.Errorf("CnsVolumeInfo recorded as linked clone = %v, want %v", infos.linkedClone, want)
	}
}

// TestCreateBlockVolumeLinkedCloneFallbackSwitchedOff verifies that switching the fallback off stops new fallbacks, and
// only those: a PVC that already fell back still gets a full clone, as its retry would otherwise take the full clone
// for a linked clone.
func TestCreateBlockVolumeLinkedCloneFallbackSwitchedOff(t *testing.T) {
	ct := getControllerTest(t)
	newRequest := newLinkedCloneRequestBuilder(t, ct, map[string]bool{
		common.FCDTransactionSupport:                   true,
		common.SupportsCnsLinkedCloneNotSupportedFault: false,
	})
	typedErr := errors.New("linked clone is not supported (" + csifault.VimFaultCnsLinkedCloneNotSupported + "): " +
		lcCryptoReason)
	typed := createOutcome{faultType: csifault.VimFaultCnsLinkedCloneNotSupported, err: typedErr}
	fullClone := createOutcome{info: &cnsvolume.CnsVolumeInfo{
		VolumeID: cnstypes.CnsVolumeId{Id: fullCloneVolumeID},
		Clusters: []vim25types.ManagedObjectReference{
			{Type: "ClusterComputeResource", Value: clusterComputeResourceMoIds[0]},
		},
	}}

	t.Run("linked clone not supported: the request fails, and nothing is created or recorded", func(t *testing.T) {
		client := useLinkedClonePVC(t, ct, nil)
		scripted, infos := scriptCreateVolume(t, ct, client, typed)

		_, faultType, err := ct.controller.createBlockVolume(ctx, newRequest("pvc-"+uuid.New().String()), true,
			clusterComputeResourceMoIds)

		if status.Code(err) != codes.Internal {
			t.Fatalf("expected code %v, got %v: %v", codes.Internal, status.Code(err), err)
		}
		if st, _ := status.FromError(err); st.Message() != "failed to create volume. Error: "+typedErr.Error() {
			t.Errorf("unexpected message %q", st.Message())
		}
		if faultType != csifault.VimFaultCnsLinkedCloneNotSupported {
			t.Errorf("expected fault type %q, got %q", csifault.VimFaultCnsLinkedCloneNotSupported, faultType)
		}
		wantCalls := []createCall{{carriedVolumeID: true, linkedClone: true}}
		if !reflect.DeepEqual(scripted.calls, wantCalls) {
			t.Errorf("CreateVolume calls = %+v, want %+v", scripted.calls, wantCalls)
		}
		if fallbackRecordedOn(t, client) {
			t.Error("the fallback must not be recorded on the PVC when it is switched off")
		}
		if len(infos.linkedClone) != 0 {
			t.Errorf("no CnsVolumeInfo should be created, got %v", infos.linkedClone)
		}
	})

	t.Run("capability read timeout returns Unavailable without recording a decision", func(t *testing.T) {
		client := useLinkedClonePVC(t, ct, nil)
		scripted, infos := scriptCreateVolume(t, ct, client, typed)
		original := ct.controller.capabilitiesClient
		t.Cleanup(func() { ct.controller.capabilitiesClient = original })
		ct.controller.capabilitiesClient = ctrlfake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
			Get: func(context.Context, ctrlclient.WithWatch, ctrlclient.ObjectKey,
				ctrlclient.Object, ...ctrlclient.GetOption) error {
				return apierrors.NewTimeoutError("capability lookup", 0)
			},
		}).Build()
		_, faultType, err := ct.controller.createBlockVolume(ctx, newRequest("pvc-"+uuid.New().String()), true,
			clusterComputeResourceMoIds)
		if status.Code(err) != codes.Unavailable || faultType != csifault.CSIInternalFault {
			t.Fatalf("unexpected failure: %s, %v", faultType, err)
		}
		if len(scripted.calls) != 1 || !scripted.calls[0].linkedClone || fallbackRecordedOn(t, client) ||
			len(infos.linkedClone) != 0 {
			t.Fatalf("unexpected fallback on timeout: %+v", scripted.calls)
		}
	})

	t.Run("the fallback was recorded before it was switched off: a full clone is created at once", func(t *testing.T) {
		client := useLinkedClonePVC(t, ct, map[string]string{common.AnnKeyLinkedCloneFallback: "true"})
		scripted, infos := scriptCreateVolume(t, ct, client, fullClone)

		resp, _, err := ct.controller.createBlockVolume(ctx, newRequest("pvc-"+uuid.New().String()), true,
			clusterComputeResourceMoIds)

		if err != nil {
			t.Fatalf("expected the request to succeed: %v", err)
		}
		if resp.Volume.VolumeId != fullCloneVolumeID {
			t.Errorf("expected volume %q, got %q", fullCloneVolumeID, resp.Volume.VolumeId)
		}
		if _, ok := resp.Volume.VolumeContext[common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID]; ok {
			t.Errorf("a full clone must not carry the linked clone attribute: %v", resp.Volume.VolumeContext)
		}
		wantCalls := []createCall{{carriedVolumeID: true, fallbackRecorded: true}}
		if !reflect.DeepEqual(scripted.calls, wantCalls) {
			t.Errorf("CreateVolume calls = %+v, want %+v", scripted.calls, wantCalls)
		}
		if want := []bool{false}; !reflect.DeepEqual(infos.linkedClone, want) {
			t.Errorf("CnsVolumeInfo recorded as linked clone = %v, want %v", infos.linkedClone, want)
		}
	})
}

// TestCreateBlockVolumeLinkedCloneFallbackRecordFailures verifies that the fallback to a full clone does not go on when
// it cannot be recorded on the PVC, and that a request that cannot find out whether it was recorded fails.
func TestCreateBlockVolumeLinkedCloneFallbackRecordFailures(t *testing.T) {
	ct := getControllerTest(t)
	newRequest := newLinkedCloneRequestBuilder(t, ct, map[string]bool{common.FCDTransactionSupport: true})
	typed := createOutcome{
		faultType: csifault.VimFaultCnsLinkedCloneNotSupported,
		err:       errors.New("linked clone is not supported (" + csifault.VimFaultCnsLinkedCloneNotSupported + ")"),
	}
	fullClone := createOutcome{info: &cnsvolume.CnsVolumeInfo{
		VolumeID: cnstypes.CnsVolumeId{Id: fullCloneVolumeID},
		Clusters: []vim25types.ManagedObjectReference{
			{Type: "ClusterComputeResource", Value: clusterComputeResourceMoIds[0]},
		},
	}}

	tests := []struct {
		name string
		// prepare changes the client before the request.
		prepare func(t *testing.T, client *fake.Clientset)
		// wantCalls is the CreateVolume calls: the full clone is not created when the fallback is not recorded.
		wantCalls []createCall
		wantMsg   string
	}{
		{
			name: "the fallback cannot be recorded: the full clone is not created",
			prepare: func(t *testing.T, client *fake.Clientset) {
				failOn(client, "patch", errors.New("patch denied"))
			},
			wantCalls: []createCall{{carriedVolumeID: true, linkedClone: true}},
			wantMsg:   "the fallback to a full clone could not be recorded on PVC default/linked-clone-pvc",
		},
		{
			name: "the PVC does not exist: the fallback cannot be recorded, the full clone is not created",
			prepare: func(t *testing.T, client *fake.Clientset) {
				err := client.CoreV1().PersistentVolumeClaims(linkedClonePVCNamespace).Delete(ctx, linkedClonePVCName,
					metav1.DeleteOptions{})
				if err != nil {
					t.Fatal(err)
				}
			},
			wantCalls: []createCall{{carriedVolumeID: true, linkedClone: true}},
			wantMsg:   "the fallback to a full clone could not be recorded on PVC default/linked-clone-pvc",
		},
		{
			name: "the PVC cannot be read: nothing is created",
			prepare: func(t *testing.T, client *fake.Clientset) {
				failOn(client, "get", errors.New("get denied"))
			},
			wantMsg: "failed to determine if PVC default/linked-clone-pvc fell back to a full clone",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := useLinkedClonePVC(t, ct, nil)
			scripted, infos := scriptCreateVolume(t, ct, client, typed, fullClone)
			tt.prepare(t, client)

			resp, faultType, err := ct.controller.createBlockVolume(ctx, newRequest("pvc-"+uuid.New().String()), true,
				clusterComputeResourceMoIds)

			if status.Code(err) != codes.Internal {
				t.Fatalf("expected code %v, got %v: %v (response %+v)", codes.Internal, status.Code(err), err, resp)
			}
			if st, _ := status.FromError(err); !strings.Contains(st.Message(), tt.wantMsg) {
				t.Errorf("expected a message with %q, got %q", tt.wantMsg, st.Message())
			}
			if faultType != csifault.CSIInternalFault {
				t.Errorf("expected fault type %q, got %q", csifault.CSIInternalFault, faultType)
			}
			if !reflect.DeepEqual(scripted.calls, tt.wantCalls) {
				t.Errorf("CreateVolume calls = %+v, want %+v", scripted.calls, tt.wantCalls)
			}
			if len(infos.linkedClone) != 0 {
				t.Errorf("expected no CnsVolumeInfo, got %v", infos.linkedClone)
			}
		})
	}
}

func TestFullCloneRequest(t *testing.T) {
	tests := []struct {
		name       string
		parameters map[string]string
		want       map[string]string
	}{
		{
			name: "removes the linked clone parameter",
			parameters: map[string]string{
				common.AttributeIsLinkedCloneKey: "true", common.AttributeStoragePolicyID: "policy",
			},
			want: map[string]string{common.AttributeStoragePolicyID: "policy"},
		},
		{
			name:       "matches the name case-insensitively",
			parameters: map[string]string{"CSI.vSphere.K8S.io/Linked-Clone": "true", "other": "value"},
			want:       map[string]string{"other": "value"},
		},
		{
			name:       "no linked clone parameter",
			parameters: map[string]string{common.AttributeStoragePolicyID: "policy"},
			want:       map[string]string{common.AttributeStoragePolicyID: "policy"},
		},
		{name: "no parameters"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &csi.CreateVolumeRequest{
				Name:       "pvc-1",
				Parameters: tt.parameters,
				VolumeContentSource: &csi.VolumeContentSource{
					Type: &csi.VolumeContentSource_Snapshot{
						Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: "volume+snapshot"},
					},
				},
			}
			original := proto.Clone(req)
			want := proto.Clone(req).(*csi.CreateVolumeRequest)
			want.Parameters = tt.want

			got := fullCloneRequest(req)

			if !proto.Equal(got, want) {
				t.Errorf("fullCloneRequest() = %+v, want %+v", got, want)
			}
			if !proto.Equal(req, original) {
				t.Errorf("fullCloneRequest changed its argument: %+v, want %+v", req, original)
			}
		})
	}
}

func TestLinkedCloneFallbackCapabilityTransitions(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := wcpcapapis.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	var timeoutNextRead bool
	client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&wcpcapv1alpha1.Capabilities{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, client ctrlclient.WithWatch, key ctrlclient.ObjectKey,
				obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
				if timeoutNextRead {
					timeoutNextRead = false
					return apierrors.NewTimeoutError("injected capabilities read timeout", 0)
				}
				return client.Get(ctx, key, obj, opts...)
			},
		}).Build()
	c := &controller{capabilitiesClient: client}
	checkCapability := func(want bool) {
		t.Helper()
		if got, err := c.supportsLinkedCloneFallback(ctx); err != nil || got != want {
			t.Fatalf("fallback capability = %t, %v, want %t, nil", got, err, want)
		}
	}
	checkCapability(false) // Missing Capabilities object.
	capabilities := &wcpcapv1alpha1.Capabilities{
		ObjectMeta: metav1.ObjectMeta{Name: common.WCPCapabilitiesCRName},
	}
	if err := client.Create(ctx, capabilities); err != nil {
		t.Fatal(err)
	}
	checkCapability(false) // Missing capability key.
	for _, enabled := range []bool{true, false, true} {
		capabilities.Status.Supervisor = map[wcpcapv1alpha1.CapabilityName]wcpcapv1alpha1.CapabilityStatus{
			common.SupportsCnsLinkedCloneNotSupportedFault: {Activated: enabled},
		}
		if err := client.Status().Update(ctx, capabilities); err != nil {
			t.Fatal(err)
		}
		checkCapability(enabled)
	}
	timeoutNextRead = true
	if enabled, err := c.supportsLinkedCloneFallback(ctx); enabled || !apierrors.IsTimeout(err) {
		t.Fatalf("expected a disabled result with the read timeout, got %t, %v", enabled, err)
	}
	checkCapability(true)
}
