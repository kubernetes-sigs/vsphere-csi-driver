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

package admissionhandler

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/agiledragon/gomonkey/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientset "k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco/k8sorchestrator"
)

func TestRestoreRequestedTopology(t *testing.T) {
	const (
		zone1     = `{"topology.kubernetes.io/zone":"az1"}`
		zone2     = `{"topology.kubernetes.io/zone":"az2"}`
		zone1Host = `{"topology.csi.vmware.com/host":"host-1","topology.kubernetes.io/zone":"az1"}`
		zone2Host = `{"topology.csi.vmware.com/host":"host-1","topology.kubernetes.io/zone":"az2"}`
		otherHost = `{"topology.csi.vmware.com/host":"host-9","topology.kubernetes.io/zone":"az1"}`
		zone1Node = `{"kubernetes.io/hostname":"node-1","topology.kubernetes.io/zone":"az1"}`
		zone2Node = `{"kubernetes.io/hostname":"node-2","topology.kubernetes.io/zone":"az2"}`
	)
	tests := []struct {
		name         string
		requested    string
		hasRequested bool
		source       string
		pinHost      string
		want         string
		wantMutated  bool
		wantDenied   bool
	}{
		{
			name: "shared: no request copies source", source: "[" + zone1 + "," + zone2 + "]",
			want: "[" + zone1 + "," + zone2 + "]", wantMutated: true,
		},
		{
			name: "shared: zone-only request filtered to source zones", hasRequested: true,
			requested: "[" + zone2 + "," + zone1 + "]", source: "[" + zone1 + "]",
			want: "[" + zone1 + "]", wantMutated: true,
		},
		{
			name: "shared: host/zone pairs preserved, not flattened", hasRequested: true,
			requested: "[" + zone1Node + "," + zone2Node + "]", source: "[" + zone2 + "]",
			want: "[" + zone2Node + "]", wantMutated: true,
		},
		{
			name: "shared: physical host pair preserved", hasRequested: true,
			requested: "[" + zone1Host + "," + zone2 + "]", source: "[" + zone1 + "," + zone2 + "]",
			want: "[" + zone1Host + "," + zone2 + "]",
		},
		{
			name: "shared: no overlap denied", hasRequested: true,
			requested: "[" + zone2 + "]", source: "[" + zone1 + "]", wantDenied: true,
		},
		{
			name: "shared: no zones on either side left alone", hasRequested: true,
			requested: `[{"kubernetes.io/hostname":"esx-1"}]`, source: `[{"kubernetes.io/hostname":"esx-2"}]`,
			want: `[{"kubernetes.io/hostname":"esx-1"}]`,
		},
		{
			name: "pinned: no request pins every source zone", source: "[" + zone2 + "," + zone1 + "]",
			pinHost: "host-1", want: "[" + zone1Host + "," + zone2Host + "]", wantMutated: true,
		},
		{
			name: "pinned: zone-only alternative narrowed to source host", hasRequested: true,
			requested: "[" + zone1 + "," + zone2 + "]", source: "[" + zone1 + "]", pinHost: "host-1",
			want: "[" + zone1Host + "]", wantMutated: true,
		},
		{
			name: "pinned: matching host alternative kept", hasRequested: true,
			requested: "[" + zone1Host + "]", source: "[" + zone1 + "]", pinHost: "host-1",
			want: "[" + zone1Host + "]",
		},
		{
			name: "pinned: other host dropped, valid alternative kept", hasRequested: true,
			requested: "[" + otherHost + "," + zone1 + "]", source: "[" + zone1 + "]", pinHost: "host-1",
			want: "[" + zone1Host + "]", wantMutated: true,
		},
		{
			name: "pinned: only other host denied", hasRequested: true,
			requested: "[" + otherHost + "]", source: "[" + zone1 + "]", pinHost: "host-1", wantDenied: true,
		},
		{
			name: "pinned: Supervisor Node alternative kept for CreateVolume", hasRequested: true,
			requested: "[" + zone1Node + "]", source: "[" + zone1 + "]", pinHost: "host-1",
			want: "[" + zone1Node + "]",
		},
		{
			name: "pinned: duplicates collapse", hasRequested: true,
			requested: "[" + zone1 + "," + zone1Host + "]", source: "[" + zone1 + "]", pinHost: "host-1",
			want: "[" + zone1Host + "]", wantMutated: true,
		},
		{
			name: "pinned: source without zone denied", source: `[{"kubernetes.io/hostname":"node-1"}]`,
			pinHost: "host-1", wantDenied: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, mutated, err := restoreRequestedTopology(tc.requested, tc.hasRequested, tc.source, tc.pinHost)
			if tc.wantDenied {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.JSONEq(t, tc.want, got)
			assert.Equal(t, tc.wantMutated, mutated)
		})
	}
}

func TestRestoreRequestedTopology_InvalidJSON(t *testing.T) {
	_, _, err := restoreRequestedTopology("", false, "not-json", "")
	assert.Error(t, err)
	_, _, err = restoreRequestedTopology("not-json", true, `[{"topology.kubernetes.io/zone":"az1"}]`, "")
	assert.Error(t, err)
}

func TestIsTargetPVCHostLocal(t *testing.T) {
	ctx := context.Background()
	hostLocal := map[string]string{common.AnnHostLocalPolicy: "true"}
	client := k8sfake.NewClientset(
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "hl-sc", Annotations: hostLocal}},
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "shared-sc"}},
		&storagev1.VolumeAttributesClass{ObjectMeta: metav1.ObjectMeta{Name: "hl-vac", Annotations: hostLocal}},
		&storagev1.VolumeAttributesClass{ObjectMeta: metav1.ObjectMeta{Name: "shared-vac"}},
	)
	orig := newK8sClient
	newK8sClient = func(ctx context.Context) (clientset.Interface, error) { return client, nil }
	t.Cleanup(func() { newK8sClient = orig })

	str := func(s string) *string { return &s }
	for _, tc := range []struct {
		name     string
		sc, vac  *string
		expected bool
	}{
		{name: "host-local SC", sc: str("hl-sc"), expected: true},
		{name: "shared SC", sc: str("shared-sc")},
		{name: "missing SC", sc: str("missing")},
		{name: "host-local VAC ignored", sc: str("shared-sc"), vac: str("hl-vac")},
		{name: "shared VAC ignored", sc: str("hl-sc"), vac: str("shared-vac"), expected: true},
		{name: "no class"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := &corev1.PersistentVolumeClaim{Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName: tc.sc, VolumeAttributesClassName: tc.vac}}
			got, err := isTargetPVCHostLocal(ctx, pvc)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, got)
		})
	}
}

// hostLocalRestoreCase drives mutateNewPVC for a restore or linked clone of a host-local source.
type hostLocalRestoreCase struct {
	linkedClone      bool
	requested        string
	sourceHost       string
	hostLocalEnabled bool
	podVMV2Enabled   bool
	targetHostLocal  bool
	targetErr        error
}

func runHostLocalRestore(t *testing.T, tc hostLocalRestoreCase) (admission.Response, *corev1.PersistentVolumeClaim,
	bool) {
	ctx := context.Background()
	origLC := featureIsLinkedCloneSupportEnabled
	featureIsLinkedCloneSupportEnabled = true
	t.Cleanup(func() { featureIsLinkedCloneSupportEnabled = origLC })

	targetLookedUp := false
	origTarget := isTargetPVCHostLocal
	isTargetPVCHostLocal = func(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (bool, error) {
		targetLookedUp = true
		return tc.targetHostLocal, tc.targetErr
	}
	t.Cleanup(func() { isTargetPVCHostLocal = origTarget })

	newPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "restored", Namespace: "default", Annotations: map[string]string{}},
		Spec: corev1.PersistentVolumeClaimSpec{
			DataSource: &corev1.TypedLocalObjectReference{Name: "vs-1", Kind: "VolumeSnapshot",
				APIGroup: func() *string { s := common.VolumeSnapshotApiGroup; return &s }()},
			StorageClassName: func() *string { s := "sc"; return &s }(),
		},
	}
	if tc.linkedClone {
		newPVC.Annotations[common.AnnKeyLinkedClone] = "true"
	}
	if tc.requested != "" {
		newPVC.Annotations[common.AnnGuestClusterRequestedTopology] = tc.requested
	}
	sourcePVC := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "src", Namespace: "default",
		Annotations: map[string]string{
			common.AnnVolumeAccessibleTopology: `[{"topology.kubernetes.io/zone":"az1"}]`,
		},
	}}
	if tc.sourceHost != "" {
		sourcePVC.Annotations[common.AnnESXiHostMoID] = tc.sourceHost
	}

	mockCO := &MockCOCommonInterface{podVMV2EnabledAtStartup: tc.podVMV2Enabled}
	mockCO.On("GetVolumeSnapshotPVCSource", ctx, "default", "vs-1").Return(sourcePVC, nil)
	mockCO.On("IsFSSEnabled", ctx, common.HostLocalStorageSupport).Return(tc.hostLocalEnabled).Maybe()

	patches := gomonkey.ApplyFunc(k8sorchestrator.GetPVCDataSource,
		func(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (*corev1.ObjectReference, error) {
			return &corev1.ObjectReference{Name: "vs-1", Namespace: "default", Kind: "VolumeSnapshot"}, nil
		})
	t.Cleanup(patches.Reset)

	raw, _ := json.Marshal(newPVC)
	req := admission.Request{AdmissionRequest: v1.AdmissionRequest{
		Kind:      metav1.GroupVersionKind{Kind: "PersistentVolumeClaim"},
		Operation: v1.Create,
		Object:    runtime.RawExtension{Raw: raw},
	}}
	webhook := &CSISupervisorMutationWebhook{coCommonInterface: mockCO, CryptoClient: &MockCryptoClient{}}
	resp := webhook.mutateNewPVC(ctx, req)
	return resp, newPVC, targetLookedUp
}

// requestedTopologyPatch returns the value the response sets for the requested topology.
func requestedTopologyPatch(resp admission.Response) (string, bool) {
	for _, p := range resp.Patches {
		switch p.Path {
		case "/metadata/annotations/csi.vsphere.volume-requested-topology":
			return p.Value.(string), true
		case "/metadata/annotations":
			if m, ok := p.Value.(map[string]interface{}); ok {
				if v, ok := m[common.AnnGuestClusterRequestedTopology].(string); ok {
					return v, true
				}
			}
		}
	}
	return "", false
}

const pinnedAZ1 = `[{"topology.csi.vmware.com/host":"host-1","topology.kubernetes.io/zone":"az1"}]`

func TestMutateNewPVC_HostLocalPodVMV2_LinkedClonePinsSourceHost(t *testing.T) {
	resp, _, lookedUp := runHostLocalRestore(t, hostLocalRestoreCase{linkedClone: true, sourceHost: "host-1",
		hostLocalEnabled: true, podVMV2Enabled: true})
	require.True(t, resp.Allowed, resp.Result)
	got, ok := requestedTopologyPatch(resp)
	require.True(t, ok)
	assert.JSONEq(t, pinnedAZ1, got)
	assert.False(t, lookedUp, "a linked clone is host-local without a class lookup")
}

func TestMutateNewPVC_HostLocalPodVMV2_HostLocalRestoreNarrowsZoneOnlyRequest(t *testing.T) {
	resp, _, _ := runHostLocalRestore(t, hostLocalRestoreCase{sourceHost: "host-1", hostLocalEnabled: true,
		podVMV2Enabled: true, targetHostLocal: true,
		requested: `[{"topology.kubernetes.io/zone":"az1"},{"topology.kubernetes.io/zone":"az2"}]`})
	require.True(t, resp.Allowed, resp.Result)
	got, ok := requestedTopologyPatch(resp)
	require.True(t, ok)
	assert.JSONEq(t, pinnedAZ1, got)
}

func TestMutateNewPVC_HostLocalPodVMV2_SharedRestoreStaysZoneOnly(t *testing.T) {
	resp, _, lookedUp := runHostLocalRestore(t, hostLocalRestoreCase{sourceHost: "host-1",
		hostLocalEnabled: true, podVMV2Enabled: true})
	require.True(t, resp.Allowed, resp.Result)
	got, ok := requestedTopologyPatch(resp)
	require.True(t, ok)
	assert.JSONEq(t, `[{"topology.kubernetes.io/zone":"az1"}]`, got)
	assert.True(t, lookedUp)
}

func TestMutateNewPVC_HostLocalPodVMV2_OtherHostDenied(t *testing.T) {
	resp, _, _ := runHostLocalRestore(t, hostLocalRestoreCase{linkedClone: true, sourceHost: "host-1",
		hostLocalEnabled: true, podVMV2Enabled: true,
		requested: `[{"topology.csi.vmware.com/host":"host-9","topology.kubernetes.io/zone":"az1"}]`})
	assert.False(t, resp.Allowed)
}

func TestMutateNewPVC_HostLocalPodVMV2_TargetLookupErrorFails(t *testing.T) {
	resp, _, _ := runHostLocalRestore(t, hostLocalRestoreCase{sourceHost: "host-1", hostLocalEnabled: true,
		podVMV2Enabled: true, targetErr: errors.New("boom")})
	assert.False(t, resp.Allowed)
	assert.Equal(t, int32(http.StatusInternalServerError), resp.Result.Code)
}

func TestMutateNewPVC_HostLocalWithoutPodVMV2_KeepsZoneOnly(t *testing.T) {
	for name, tc := range map[string]hostLocalRestoreCase{
		"PodVM v2 disabled":    {linkedClone: true, sourceHost: "host-1", hostLocalEnabled: true},
		"HostLocal disabled":   {linkedClone: true, sourceHost: "host-1", podVMV2Enabled: true},
		"source has no mirror": {linkedClone: true, hostLocalEnabled: true, podVMV2Enabled: true},
	} {
		t.Run(name, func(t *testing.T) {
			resp, _, lookedUp := runHostLocalRestore(t, tc)
			require.True(t, resp.Allowed, resp.Result)
			got, ok := requestedTopologyPatch(resp)
			require.True(t, ok)
			assert.JSONEq(t, `[{"topology.kubernetes.io/zone":"az1"}]`, got)
			assert.False(t, lookedUp)
		})
	}
}

// Without PodVM v2 the existing HostLocalStorage flow is unchanged: requested zone + hostname
// alternatives are still narrowed to zone-only segments, and the target class is not looked up.
func TestMutateNewPVC_HostLocalWithoutPodVMV2_LegacyNarrowingUnchanged(t *testing.T) {
	resp, _, lookedUp := runHostLocalRestore(t, hostLocalRestoreCase{sourceHost: "host-1",
		hostLocalEnabled: true, targetHostLocal: true,
		requested: `[{"kubernetes.io/hostname":"node-1","topology.kubernetes.io/zone":"az1"},` +
			`{"kubernetes.io/hostname":"node-2","topology.kubernetes.io/zone":"az2"}]`})
	require.True(t, resp.Allowed, resp.Result)
	got, ok := requestedTopologyPatch(resp)
	require.True(t, ok)
	assert.JSONEq(t, `[{"topology.kubernetes.io/zone":"az1"}]`, got)
	assert.False(t, lookedUp)
}
