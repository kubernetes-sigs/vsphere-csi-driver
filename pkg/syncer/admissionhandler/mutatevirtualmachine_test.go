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
	"testing"

	jsonpatch "github.com/evanphx/json-patch/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	vmopv1 "github.com/vmware-tanzu/vm-operator/api/v1alpha6"
	admissionv1 "k8s.io/api/admission/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
)

const (
	testVMNamespace   = "test-ns"
	testVMName        = "node-b"
	testClusterName   = "guest-cluster"
	testPvCSIUsername = "system:serviceaccount:test-ns:guest-cluster-pvcsi"
)

// pvcVolume returns a PVC volume with the given name and disk mode.
func pvcVolume(name string, mode vmopv1.VolumeDiskMode) vmopv1.VirtualMachineVolume {
	return vmopv1.VirtualMachineVolume{
		Name: name,
		VirtualMachineVolumeSource: vmopv1.VirtualMachineVolumeSource{
			PersistentVolumeClaim: &vmopv1.PersistentVolumeClaimVolumeSource{
				PersistentVolumeClaimVolumeSource: corev1.PersistentVolumeClaimVolumeSource{ClaimName: name},
			},
		},
		DiskMode: mode,
	}
}

// pvcVolumeWithAppType returns a PVC volume that has an application type.
func pvcVolumeWithAppType(name string, mode vmopv1.VolumeDiskMode,
	appType vmopv1.VolumeApplicationType) vmopv1.VirtualMachineVolume {
	vol := pvcVolume(name, mode)
	vol.ApplicationType = appType
	return vol
}

func TestVolumesToMakeIndependent(t *testing.T) {
	const (
		persistent  = vmopv1.VolumeDiskModePersistent
		independent = vmopv1.VolumeDiskModeIndependentPersistent
	)

	tests := []struct {
		name       string
		oldVolumes []vmopv1.VirtualMachineVolume
		newVolumes []vmopv1.VirtualMachineVolume
		want       []int
	}{
		{
			name:       "new PVC volume with Persistent",
			oldVolumes: []vmopv1.VirtualMachineVolume{pvcVolume("pvc-0", persistent)},
			newVolumes: []vmopv1.VirtualMachineVolume{pvcVolume("pvc-0", persistent), pvcVolume("pvc-1", persistent)},
			want:       []int{1},
		},
		{
			name:       "new PVC volume with an empty mode",
			newVolumes: []vmopv1.VirtualMachineVolume{pvcVolume("pvc-1", "")},
			want:       nil,
		},
		{
			name:       "new PVC volume that is already IndependentPersistent",
			newVolumes: []vmopv1.VirtualMachineVolume{pvcVolume("pvc-1", independent)},
			want:       nil,
		},
		{
			name:       "new PVC volume with NonPersistent",
			newVolumes: []vmopv1.VirtualMachineVolume{pvcVolume("pvc-1", vmopv1.VolumeDiskModeNonPersistent)},
			want:       nil,
		},
		{
			name:       "existing volume keeps its mode",
			oldVolumes: []vmopv1.VirtualMachineVolume{pvcVolume("pvc-0", persistent)},
			newVolumes: []vmopv1.VirtualMachineVolume{pvcVolume("pvc-0", persistent)},
			want:       nil,
		},
		{
			name: "volume with application type OracleRAC",
			newVolumes: []vmopv1.VirtualMachineVolume{
				pvcVolumeWithAppType("pvc-1", persistent, vmopv1.VolumeApplicationTypeOracleRAC)},
			want: nil,
		},
		{
			name: "volume with application type MicrosoftWSFC",
			newVolumes: []vmopv1.VirtualMachineVolume{
				pvcVolumeWithAppType("pvc-1", persistent, vmopv1.VolumeApplicationTypeMicrosoftWSFC)},
			want: nil,
		},
		{
			name: "volume that is not a PVC",
			newVolumes: []vmopv1.VirtualMachineVolume{
				{Name: "other", DiskMode: persistent},
			},
			want: nil,
		},
		{
			name:       "no volumes",
			newVolumes: nil,
			want:       nil,
		},
		{
			name:       "only the matching volumes are returned, with their indexes",
			oldVolumes: []vmopv1.VirtualMachineVolume{pvcVolume("pvc-0", persistent)},
			newVolumes: []vmopv1.VirtualMachineVolume{
				pvcVolume("pvc-0", persistent),
				pvcVolume("pvc-1", persistent),
				pvcVolume("pvc-2", ""),
				pvcVolumeWithAppType("pvc-3", persistent, vmopv1.VolumeApplicationTypeOracleRAC),
				pvcVolume("pvc-4", persistent),
			},
			want: []int{1, 4},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, volumesToMakeIndependent(tc.oldVolumes, tc.newVolumes))
		})
	}
}

// setAttachedDiskSnapshotProtection sets the capability flag for one test and restores it afterwards.
func setAttachedDiskSnapshotProtection(t *testing.T, enabled bool) {
	t.Helper()
	original := featureIsAttachedDiskSnapshotProtectionEnabled
	featureIsAttachedDiskSnapshotProtectionEnabled = enabled
	t.Cleanup(func() { featureIsAttachedDiskSnapshotProtectionEnabled = original })
}

// vksNodeLabels returns the labels of a VKS node VM.
func vksNodeLabels(key string) map[string]string {
	return map[string]string{key: "worker"}
}

// vmRaw encodes a VM with the given labels and volumes.
func vmRaw(t *testing.T, labels map[string]string, volumes ...vmopv1.VirtualMachineVolume) []byte {
	t.Helper()
	vm := vmopv1.VirtualMachine{
		TypeMeta:   metav1.TypeMeta{APIVersion: vmopv1.GroupVersion.String(), Kind: virtualMachineKind},
		ObjectMeta: metav1.ObjectMeta{Namespace: testVMNamespace, Name: testVMName, Labels: labels},
		Spec:       vmopv1.VirtualMachineSpec{Volumes: volumes},
	}
	raw, err := json.Marshal(vm)
	require.NoError(t, err)
	return raw
}

// vmRequest builds an admission request for a VM.
func vmRequest(op admissionv1.Operation, kind metav1.GroupVersionKind, user string,
	oldRaw, newRaw []byte) admission.Request {
	return admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Kind:      kind,
			Namespace: testVMNamespace,
			Name:      testVMName,
			Operation: op,
			UserInfo:  authenticationv1.UserInfo{Username: user},
			Object:    runtime.RawExtension{Raw: newRaw},
			OldObject: runtime.RawExtension{Raw: oldRaw},
		},
	}
}

var vmKind = metav1.GroupVersionKind{
	Group:   vmopv1.GroupVersion.Group,
	Version: vmopv1.GroupVersion.Version,
	Kind:    virtualMachineKind,
}

// newVMHandler returns a handler whose VSphereCluster informer is synced and holds one cluster.
func newVMHandler() *CSISupervisorVMMutationWebhook {
	return &CSISupervisorVMMutationWebhook{
		Client: fake.NewClientBuilder().WithScheme(setupSchemeForTest()).Build(),
		vsphereClusterStore: newFakeStore(
			makeVSphereCluster(testClusterName, testVMNamespace)),
		vsphereClusterHasSynced: func() bool { return true },
		vsphereClusterVersion:   vsphereClusterDefaultVersion,
	}
}

// patchedPaths returns the path and value of every patch operation in the response.
func patchedPaths(resp admission.Response) map[string]interface{} {
	paths := map[string]interface{}{}
	for _, p := range resp.Patches {
		paths[p.Path] = p.Value
	}
	return paths
}

func TestVMMutationHandle(t *testing.T) {
	const (
		persistent  = vmopv1.VolumeDiskModePersistent
		independent = vmopv1.VolumeDiskModeIndependentPersistent
	)
	capwLabels := vksNodeLabels(attachintent.CAPWClusterRoleLabelKey)
	capvLabels := vksNodeLabels(attachintent.CAPVClusterRoleLabelKey)
	oldRaw := vmRaw(t, capwLabels, pvcVolume("pvc-0", persistent))
	// A new volume that vm-operator has already defaulted.
	newDefaulted := vmRaw(t, capwLabels, pvcVolume("pvc-0", persistent), pvcVolume("pvc-1", persistent))
	wantPatch := map[string]interface{}{"/spec/volumes/1/diskMode": string(independent)}

	// An API server error while the informer has not synced.
	apiErrorClient := fake.NewClientBuilder().WithScheme(setupSchemeForTest()).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object,
				...client.GetOption) error {
				return errors.New("API server unavailable")
			},
		}).Build()
	// A client that holds the cluster, for the informer that has not synced.
	clientWithCluster := fake.NewClientBuilder().WithScheme(setupSchemeForTest()).
		WithObjects(makeVSphereCluster(testClusterName, testVMNamespace)).Build()
	notSynced := func() bool { return false }

	tests := []struct {
		name      string
		enabled   bool
		handler   func(h *CSISupervisorVMMutationWebhook)
		op        admissionv1.Operation
		kind      metav1.GroupVersionKind
		user      string
		oldRaw    []byte
		newRaw    []byte
		wantPatch map[string]interface{}
	}{
		{
			name: "capw labelled VKS node, new Persistent volume", enabled: true, op: admissionv1.Update,
			kind: vmKind, user: testPvCSIUsername, oldRaw: oldRaw, newRaw: newDefaulted, wantPatch: wantPatch,
		},
		{
			name: "capv labelled VKS node, new Persistent volume", enabled: true, op: admissionv1.Update,
			kind: vmKind, user: testPvCSIUsername,
			oldRaw:    vmRaw(t, capvLabels, pvcVolume("pvc-0", persistent)),
			newRaw:    vmRaw(t, capvLabels, pvcVolume("pvc-0", persistent), pvcVolume("pvc-1", persistent)),
			wantPatch: wantPatch,
		},
		{
			name: "informer not synced, the cluster is found with an API call", enabled: true,
			handler: func(h *CSISupervisorVMMutationWebhook) {
				h.Client, h.vsphereClusterHasSynced = clientWithCluster, notSynced
			},
			op: admissionv1.Update, kind: vmKind, user: testPvCSIUsername,
			oldRaw: oldRaw, newRaw: newDefaulted, wantPatch: wantPatch,
		},
		{
			name: "informer not synced, the cluster is not found", enabled: true,
			handler: func(h *CSISupervisorVMMutationWebhook) {
				h.vsphereClusterHasSynced = notSynced
			},
			op: admissionv1.Update, kind: vmKind, user: testPvCSIUsername, oldRaw: oldRaw, newRaw: newDefaulted,
		},
		{
			name: "informer not synced, the API call fails", enabled: true,
			handler: func(h *CSISupervisorVMMutationWebhook) {
				h.Client, h.vsphereClusterHasSynced = apiErrorClient, notSynced
			},
			op: admissionv1.Update, kind: vmKind, user: testPvCSIUsername, oldRaw: oldRaw, newRaw: newDefaulted,
		},
		{
			name: "capability is off", enabled: false, op: admissionv1.Update, kind: vmKind,
			user: testPvCSIUsername, oldRaw: oldRaw, newRaw: newDefaulted,
		},
		{
			name: "create request", enabled: true, op: admissionv1.Create, kind: vmKind,
			user: testPvCSIUsername, oldRaw: oldRaw, newRaw: newDefaulted,
		},
		{
			name: "update request for another API version", enabled: true, op: admissionv1.Update,
			kind: metav1.GroupVersionKind{Group: vmopv1.GroupVersion.Group, Version: "v1alpha5",
				Kind: virtualMachineKind},
			user: testPvCSIUsername, oldRaw: oldRaw, newRaw: newDefaulted,
		},
		{
			name: "VM Service VM without CAPI labels", enabled: true, op: admissionv1.Update, kind: vmKind,
			user:   testPvCSIUsername,
			oldRaw: vmRaw(t, nil, pvcVolume("pvc-0", persistent)),
			newRaw: vmRaw(t, nil, pvcVolume("pvc-0", persistent), pvcVolume("pvc-1", persistent)),
		},
		{
			name: "VM with unrelated labels", enabled: true, op: admissionv1.Update, kind: vmKind,
			user:   testPvCSIUsername,
			oldRaw: vmRaw(t, map[string]string{"app": "db"}, pvcVolume("pvc-0", persistent)),
			newRaw: vmRaw(t, map[string]string{"app": "db"}, pvcVolume("pvc-0", persistent),
				pvcVolume("pvc-1", persistent)),
		},
		{
			name: "caller is not a service account", enabled: true, op: admissionv1.Update, kind: vmKind,
			user: "kubernetes-admin", oldRaw: oldRaw, newRaw: newDefaulted,
		},
		{
			name: "caller is a -pvcsi account of a cluster that does not exist", enabled: true,
			op: admissionv1.Update, kind: vmKind, user: "system:serviceaccount:test-ns:other-cluster-pvcsi",
			oldRaw: oldRaw, newRaw: newDefaulted,
		},
		{
			name: "volume already in the previous VM", enabled: true, op: admissionv1.Update, kind: vmKind,
			user: testPvCSIUsername, oldRaw: newDefaulted, newRaw: newDefaulted,
		},
		{
			name: "new volume with an empty mode, before vm-operator's default", enabled: true,
			op: admissionv1.Update, kind: vmKind, user: testPvCSIUsername, oldRaw: oldRaw,
			newRaw: vmRaw(t, capwLabels, pvcVolume("pvc-0", persistent), pvcVolume("pvc-1", "")),
		},
		{
			name: "new volume that is already IndependentPersistent", enabled: true, op: admissionv1.Update,
			kind: vmKind, user: testPvCSIUsername, oldRaw: oldRaw,
			newRaw: vmRaw(t, capwLabels, pvcVolume("pvc-0", persistent), pvcVolume("pvc-1", independent)),
		},
		{
			name: "new volume with an application type", enabled: true, op: admissionv1.Update, kind: vmKind,
			user: testPvCSIUsername, oldRaw: oldRaw,
			newRaw: vmRaw(t, capwLabels, pvcVolume("pvc-0", persistent),
				pvcVolumeWithAppType("pvc-1", persistent, vmopv1.VolumeApplicationTypeOracleRAC)),
		},
		{
			name: "malformed new VM", enabled: true, op: admissionv1.Update, kind: vmKind,
			user: testPvCSIUsername, oldRaw: oldRaw, newRaw: []byte("{not json"),
		},
		{
			name: "malformed previous VM", enabled: true, op: admissionv1.Update, kind: vmKind,
			user: testPvCSIUsername, oldRaw: []byte("{not json"), newRaw: newDefaulted,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			setAttachedDiskSnapshotProtection(t, tc.enabled)
			h := newVMHandler()
			if tc.handler != nil {
				tc.handler(h)
			}

			resp := h.Handle(context.Background(), vmRequest(tc.op, tc.kind, tc.user, tc.oldRaw, tc.newRaw))

			assert.True(t, resp.Allowed, "the webhook must never deny")
			if tc.wantPatch == nil {
				assert.Empty(t, resp.Patches)
				return
			}
			assert.Equal(t, tc.wantPatch, patchedPaths(resp))
		})
	}
}

// defaultEmptyDiskModes stands in for vm-operator's mutating webhook. It sets Persistent on every
// PVC volume that has no disk mode, working on the generic JSON so unknown fields are kept.
func defaultEmptyDiskModes(t *testing.T, raw []byte) []byte {
	t.Helper()
	obj := map[string]interface{}{}
	require.NoError(t, json.Unmarshal(raw, &obj))
	spec := obj["spec"].(map[string]interface{})
	for _, v := range spec["volumes"].([]interface{}) {
		vol := v.(map[string]interface{})
		if _, isPVC := vol["persistentVolumeClaim"]; isPVC && vol["diskMode"] == nil {
			vol["diskMode"] = string(vmopv1.VolumeDiskModePersistent)
		}
	}
	out, err := json.Marshal(obj)
	require.NoError(t, err)
	return out
}

// callVMWebhook calls the handler and applies its patch, if any, to the current object.
func callVMWebhook(t *testing.T, h *CSISupervisorVMMutationWebhook, oldRaw, curRaw []byte) ([]byte, int) {
	t.Helper()
	resp := h.Handle(context.Background(),
		vmRequest(admissionv1.Update, vmKind, testPvCSIUsername, oldRaw, curRaw))
	require.True(t, resp.Allowed)
	if len(resp.Patches) == 0 {
		return curRaw, 0
	}
	patchJSON, err := json.Marshal(resp.Patches)
	require.NoError(t, err)
	patch, err := jsonpatch.DecodePatch(patchJSON)
	require.NoError(t, err)
	patched, err := patch.Apply(curRaw)
	require.NoError(t, err)
	return patched, len(resp.Patches)
}

// diskModes returns the disk mode of every volume in a VM by volume name.
func diskModes(t *testing.T, raw []byte) map[string]vmopv1.VolumeDiskMode {
	t.Helper()
	vm := vmopv1.VirtualMachine{}
	require.NoError(t, json.Unmarshal(raw, &vm))
	modes := map[string]vmopv1.VolumeDiskMode{}
	for _, vol := range vm.Spec.Volumes {
		modes[vol.Name] = vol.DiskMode
	}
	return modes
}

// TestVMMutationWebhookOrder checks that the update ends the same way whichever of the two mutating
// webhooks runs first, including when the API server calls this one twice.
func TestVMMutationWebhookOrder(t *testing.T) {
	setAttachedDiskSnapshotProtection(t, true)
	h := newVMHandler()
	labels := vksNodeLabels(attachintent.CAPVClusterRoleLabelKey)

	oldRaw := vmRaw(t, labels, pvcVolume("pvc-0", vmopv1.VolumeDiskModePersistent))
	// pvCSI adds pvc-1 with no mode. A field that the vendored API does not have is added to the
	// spec to show that the patch leaves every other field alone.
	submitted := vmRaw(t, labels, pvcVolume("pvc-0", vmopv1.VolumeDiskModePersistent), pvcVolume("pvc-1", ""))
	withUnknown := map[string]interface{}{}
	require.NoError(t, json.Unmarshal(submitted, &withUnknown))
	withUnknown["spec"].(map[string]interface{})["futureField"] = "kept"
	submitted, err := json.Marshal(withUnknown)
	require.NoError(t, err)

	want := map[string]vmopv1.VolumeDiskMode{
		"pvc-0": vmopv1.VolumeDiskModePersistent,
		"pvc-1": vmopv1.VolumeDiskModeIndependentPersistent,
	}
	assertFinal := func(t *testing.T, final []byte) {
		t.Helper()
		assert.Equal(t, want, diskModes(t, final))
		stored := map[string]interface{}{}
		require.NoError(t, json.Unmarshal(final, &stored))
		assert.Equal(t, "kept", stored["spec"].(map[string]interface{})["futureField"])
	}

	t.Run("this webhook runs before vm-operator's", func(t *testing.T) {
		cur, patches := callVMWebhook(t, h, oldRaw, submitted)
		assert.Equal(t, 0, patches, "the mode is still empty")
		cur = defaultEmptyDiskModes(t, cur)
		cur, patches = callVMWebhook(t, h, oldRaw, cur)
		assert.Equal(t, 1, patches, "called again after vm-operator's default")
		assertFinal(t, cur)
	})

	t.Run("this webhook runs after vm-operator's", func(t *testing.T) {
		cur := defaultEmptyDiskModes(t, submitted)
		cur, patches := callVMWebhook(t, h, oldRaw, cur)
		assert.Equal(t, 1, patches)
		cur, patches = callVMWebhook(t, h, oldRaw, cur)
		assert.Equal(t, 0, patches, "a second call sees IndependentPersistent and changes nothing")
		assertFinal(t, cur)
	})
}
