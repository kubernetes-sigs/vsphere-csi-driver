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

// The tests in this file pin the parts of vm-operator that the VM mutation webhook, its manifest entry and the
// attach-state backfill rely on. They run against the vm-operator API module vendored in go.mod, so they fail
// when a bump of that module changes any of them.
//
// If one fails after a bump, do not only update the test. Check that the webhook handler and the webhook entry
// in manifests/supervisorcluster/*/cns-csi.yaml still work with the new API, and tell the vm-operator owners.
//
// vm-operator's own admission webhooks and its CRDs are not in the API module, so these tests cannot cover
// them: the default that fills an empty disk mode, the check that lets a new volume have any disk mode, the
// disk modes the CRD accepts, and the volume status entries that vm-operator writes. The end-to-end tests on a
// Supervisor cover those.

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"testing"

	jsonpatch "github.com/evanphx/json-patch/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	vmopv1alpha2 "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	vmopv1alpha5 "github.com/vmware-tanzu/vm-operator/api/v1alpha5"
	vmopv1 "github.com/vmware-tanzu/vm-operator/api/v1alpha6"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/conversion"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
	"sigs.k8s.io/yaml"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
)

const (
	supervisorManifestsGlob = "../../../manifests/supervisorcluster/*/cns-csi.yaml"
	vmMutationWebhookName   = "mutation-virtualmachine.csi.vsphere.vmware.com"
)

// implements reports whether v has the interface type T.
func implements[T any](v interface{}) bool {
	_, ok := v.(T)
	return ok
}

// jsonOf encodes an object the way the API server sends it to a webhook.
func jsonOf(t *testing.T, obj interface{}) []byte {
	t.Helper()
	raw, err := json.Marshal(obj)
	require.NoError(t, err)
	return raw
}

// storedVKSNode returns a VKS node VM in the version vm-operator stores, v1alpha6.
func storedVKSNode(volumes ...vmopv1.VirtualMachineVolume) *vmopv1.VirtualMachine {
	return &vmopv1.VirtualMachine{
		TypeMeta: metav1.TypeMeta{APIVersion: vmopv1.GroupVersion.String(), Kind: virtualMachineKind},
		ObjectMeta: metav1.ObjectMeta{
			Namespace: testVMNamespace,
			Name:      testVMName,
			Labels:    vksNodeLabels(attachintent.CAPVClusterRoleLabelKey),
		},
		Spec: vmopv1.VirtualMachineSpec{Volumes: volumes},
	}
}

// pvCSIVolume returns a v1alpha2 PVC volume the way pvCSI adds it: a claim name and nothing else.
func pvCSIVolume(name string) vmopv1alpha2.VirtualMachineVolume {
	return vmopv1alpha2.VirtualMachineVolume{
		Name: name,
		VirtualMachineVolumeSource: vmopv1alpha2.VirtualMachineVolumeSource{
			PersistentVolumeClaim: &vmopv1alpha2.PersistentVolumeClaimVolumeSource{
				PersistentVolumeClaimVolumeSource: corev1.PersistentVolumeClaimVolumeSource{ClaimName: name},
			},
		},
	}
}

// pvCSIUpdate plays one pvCSI write. pvCSI reads the stored VM as v1alpha2, changes it, and writes it back, so
// the API server converts the VM to v1alpha2 and then back to v1alpha6, the version the webhook is called with.
func pvCSIUpdate(t *testing.T, stored *vmopv1.VirtualMachine,
	change func(vm *vmopv1alpha2.VirtualMachine)) *vmopv1.VirtualMachine {
	t.Helper()
	asV1alpha2 := &vmopv1alpha2.VirtualMachine{}
	require.NoError(t, asV1alpha2.ConvertFrom(stored.DeepCopy()))
	change(asV1alpha2)
	updated := &vmopv1.VirtualMachine{}
	require.NoError(t, asV1alpha2.ConvertTo(updated))
	return updated
}

func TestVMOperatorAPIVersions(t *testing.T) {
	const group = "vmoperator.vmware.com"
	// The handler accepts only this version, and the webhook entry in the manifest lists only this version.
	assert.Equal(t, group, vmopv1.GroupVersion.Group)
	assert.Equal(t, "v1alpha6", vmopv1.GroupVersion.Version,
		"the VM webhook handler and its manifest entry are written for v1alpha6")
	// pvCSI writes v1alpha2. The syncer reads v1alpha5.
	assert.Equal(t, group+"/v1alpha2", vmopv1alpha2.GroupVersion.String())
	assert.Equal(t, group+"/v1alpha5", vmopv1alpha5.GroupVersion.String())

	// vm-operator keeps the version it stores as the conversion hub, so the hub marks the storage version.
	// The webhook entry lists only v1alpha6 and relies on the API server converting v1alpha2 requests to it.
	assert.True(t, implements[conversion.Hub](&vmopv1.VirtualMachine{}),
		"v1alpha6 is no longer the version vm-operator converts through. Check which version it stores, "+
			"and which version the webhook entry must list")
	assert.True(t, implements[conversion.Convertible](&vmopv1alpha2.VirtualMachine{}),
		"v1alpha2 VirtualMachine is no longer converted. pvCSI writes this version")
	assert.True(t, implements[conversion.Convertible](&vmopv1alpha5.VirtualMachine{}),
		"v1alpha5 VirtualMachine is no longer converted. The syncer reads this version")
}

func TestVMOperatorDiskModeValues(t *testing.T) {
	// The handler compares with Persistent and writes IndependentPersistent. The backfill compares the modes it
	// reads from the v1alpha5 volume status with these strings.
	cases := []struct {
		name string
		got  string
		want string
	}{
		{"v1alpha6 Persistent", string(vmopv1.VolumeDiskModePersistent), "Persistent"},
		{"v1alpha6 IndependentPersistent", string(vmopv1.VolumeDiskModeIndependentPersistent), "IndependentPersistent"},
		{"v1alpha6 NonPersistent", string(vmopv1.VolumeDiskModeNonPersistent), "NonPersistent"},
		{"v1alpha6 IndependentNonPersistent", string(vmopv1.VolumeDiskModeIndependentNonPersistent),
			"IndependentNonPersistent"},
		{"v1alpha6 OracleRAC", string(vmopv1.VolumeApplicationTypeOracleRAC), "OracleRAC"},
		{"v1alpha6 MicrosoftWSFC", string(vmopv1.VolumeApplicationTypeMicrosoftWSFC), "MicrosoftWSFC"},
		{"v1alpha5 Persistent", string(vmopv1alpha5.VolumeDiskModePersistent), "Persistent"},
		{"v1alpha5 IndependentPersistent", string(vmopv1alpha5.VolumeDiskModeIndependentPersistent),
			"IndependentPersistent"},
		{"v1alpha5 NonPersistent", string(vmopv1alpha5.VolumeDiskModeNonPersistent), "NonPersistent"},
		{"v1alpha5 IndependentNonPersistent", string(vmopv1alpha5.VolumeDiskModeIndependentNonPersistent),
			"IndependentNonPersistent"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.got)
		})
	}
}

// The handler patches /spec/volumes/<i>/diskMode and skips volumes that have an applicationType. Both fields
// must stay direct children of the volume entry, next to name.
func TestVMOperatorDiskModeIsAVolumeField(t *testing.T) {
	t.Run("encoding", func(t *testing.T) {
		vol := pvcVolumeWithAppType("pvc-0", vmopv1.VolumeDiskModeIndependentPersistent,
			vmopv1.VolumeApplicationTypeOracleRAC)
		var fields map[string]interface{}
		require.NoError(t, json.Unmarshal(jsonOf(t, vol), &fields))

		assert.Equal(t, "pvc-0", fields["name"])
		assert.Equal(t, "IndependentPersistent", fields["diskMode"],
			"diskMode is no longer a field of the volume entry, so the handler's patch path is wrong")
		assert.Equal(t, "OracleRAC", fields["applicationType"],
			"applicationType is no longer a field of the volume entry, so the handler cannot skip those volumes")
		pvcSource, ok := fields["persistentVolumeClaim"].(map[string]interface{})
		require.True(t, ok)
		assert.NotContains(t, pvcSource, "diskMode")
		assert.NotContains(t, pvcSource, "applicationType")
	})

	t.Run("the handler's patch changes the mode", func(t *testing.T) {
		vm := jsonOf(t, storedVKSNode(
			pvcVolume("pvc-0", vmopv1.VolumeDiskModePersistent),
			pvcVolume("pvc-1", vmopv1.VolumeDiskModePersistent)))
		patchJSON := jsonOf(t, admission.Patched("",
			diskModePatch(1, vmopv1.VolumeDiskModeIndependentPersistent)).Patches)
		patch, err := jsonpatch.DecodePatch(patchJSON)
		require.NoError(t, err)
		patched, err := patch.Apply(vm)
		require.NoError(t, err, "the handler's patch no longer applies to a v1alpha6 VM")

		assert.Equal(t, map[string]vmopv1.VolumeDiskMode{
			"pvc-0": vmopv1.VolumeDiskModePersistent,
			"pvc-1": vmopv1.VolumeDiskModeIndependentPersistent,
		}, diskModes(t, patched))
	})
}

// pvCSI writes VirtualMachine as v1alpha2, which has no disk mode, and the webhook is called with v1alpha6.
// The API server converts between them with vm-operator's conversion code. The disk mode that the webhook sets
// has to survive the next pvCSI write, which is also a v1alpha2 round trip.
func TestPvCSIV1alpha2WriteReachesWebhookAsV1alpha6(t *testing.T) {
	setAttachedDiskSnapshotProtection(t, true)
	h := newVMHandler()
	stored := storedVKSNode(pvcVolume("my-pvc-0", vmopv1.VolumeDiskModePersistent))

	// The volume pvCSI adds has no mode, and the volume that was already there keeps its mode.
	submitted := pvCSIUpdate(t, stored, func(vm *vmopv1alpha2.VirtualMachine) {
		vm.Spec.Volumes = append(vm.Spec.Volumes, pvCSIVolume("my-pvc-1"))
	})
	require.Equal(t, map[string]vmopv1.VolumeDiskMode{
		"my-pvc-0": vmopv1.VolumeDiskModePersistent,
		"my-pvc-1": "",
	}, diskModes(t, jsonOf(t, submitted)),
		"a v1alpha2 write must restore the disk mode of existing volumes and leave a new volume empty")

	// vm-operator's webhook fills in the default, then the CSI webhook changes it.
	current := defaultEmptyDiskModes(t, jsonOf(t, submitted))
	current, patches := callVMWebhook(t, h, jsonOf(t, stored), current)
	assert.Equal(t, 1, patches)
	assert.Equal(t, map[string]vmopv1.VolumeDiskMode{
		"my-pvc-0": vmopv1.VolumeDiskModePersistent,
		"my-pvc-1": vmopv1.VolumeDiskModeIndependentPersistent,
	}, diskModes(t, current))

	// The VM is stored with that mode. pvCSI's next writes must not lose it.
	afterWebhook := &vmopv1.VirtualMachine{}
	require.NoError(t, json.Unmarshal(current, afterWebhook))

	t.Run("a later attach keeps the mode", func(t *testing.T) {
		got := pvCSIUpdate(t, afterWebhook, func(vm *vmopv1alpha2.VirtualMachine) {
			vm.Spec.Volumes = append(vm.Spec.Volumes, pvCSIVolume("my-pvc-2"))
		})
		assert.Equal(t, map[string]vmopv1.VolumeDiskMode{
			"my-pvc-0": vmopv1.VolumeDiskModePersistent,
			"my-pvc-1": vmopv1.VolumeDiskModeIndependentPersistent,
			"my-pvc-2": "",
		}, diskModes(t, jsonOf(t, got)))
	})

	t.Run("a detach keeps the mode of the other volumes", func(t *testing.T) {
		got := pvCSIUpdate(t, afterWebhook, func(vm *vmopv1alpha2.VirtualMachine) {
			vm.Spec.Volumes = slices.DeleteFunc(vm.Spec.Volumes, func(v vmopv1alpha2.VirtualMachineVolume) bool {
				return v.Name == "my-pvc-0"
			})
		})
		assert.Equal(t, map[string]vmopv1.VolumeDiskMode{
			"my-pvc-1": vmopv1.VolumeDiskModeIndependentPersistent,
		}, diskModes(t, jsonOf(t, got)))
	})
}

// vm-operator sets these labels on VKS node VMs. The handler (through attachintent.IsVKSNode) and the webhook
// entry in the manifest both use them to tell a VKS node from a VM Service VM.
func TestVKSNodeLabelKeys(t *testing.T) {
	assert.Equal(t, "capw.vmware.com/cluster.role", attachintent.CAPWClusterRoleLabelKey,
		"vm-operator's label for VKS nodes changed. Change attachintent and the webhook entry in the manifest too")
	assert.Equal(t, "capv.vmware.com/cluster.role", attachintent.CAPVClusterRoleLabelKey,
		"vm-operator's label for VKS nodes changed. Change attachintent and the webhook entry in the manifest too")
}

// The backfill reads status.volumes[] as v1alpha5. vm-operator stores v1alpha6, so the API server converts what
// the backfill reads. name, diskUUID and diskMode must keep their names and survive that conversion.
func TestVMOperatorV1alpha5VolumeStatus(t *testing.T) {
	t.Run("encoding", func(t *testing.T) {
		vm := vmopv1alpha5.VirtualMachine{Status: vmopv1alpha5.VirtualMachineStatus{
			Volumes: []vmopv1alpha5.VirtualMachineVolumeStatus{
				{Name: "vol-0", DiskUUID: "uuid-0", DiskMode: vmopv1alpha5.VolumeDiskModeIndependentPersistent},
			},
		}}
		// Plain maps keep the exact key names. Decoding into the typed API would accept other letter cases.
		var doc map[string]interface{}
		require.NoError(t, json.Unmarshal(jsonOf(t, vm), &doc))
		status, ok := doc["status"].(map[string]interface{})
		require.True(t, ok)
		volumes, ok := status["volumes"].([]interface{})
		require.True(t, ok, "status.volumes is no longer where the backfill reads volumes")
		require.Len(t, volumes, 1)
		volume, ok := volumes[0].(map[string]interface{})
		require.True(t, ok)
		assert.Equal(t, "vol-0", volume["name"])
		assert.Equal(t, "uuid-0", volume["diskUUID"])
		assert.Equal(t, "IndependentPersistent", volume["diskMode"])
	})

	t.Run("conversion from the stored version", func(t *testing.T) {
		stored := storedVKSNode()
		stored.Status.Volumes = []vmopv1.VirtualMachineVolumeStatus{
			{Name: "vol-0", DiskUUID: "uuid-0", DiskMode: vmopv1.VolumeDiskModeIndependentPersistent},
			{Name: "vol-1:detaching", DiskUUID: "uuid-1", DiskMode: vmopv1.VolumeDiskModePersistent},
		}
		asV1alpha5 := &vmopv1alpha5.VirtualMachine{}
		require.NoError(t, asV1alpha5.ConvertFrom(stored))

		require.Len(t, asV1alpha5.Status.Volumes, 2)
		assert.Equal(t, "uuid-0", asV1alpha5.Status.Volumes[0].DiskUUID)
		assert.Equal(t, vmopv1alpha5.VolumeDiskModeIndependentPersistent, asV1alpha5.Status.Volumes[0].DiskMode)
		assert.Equal(t, "vol-1:detaching", asV1alpha5.Status.Volumes[1].Name)
		assert.Equal(t, "uuid-1", asV1alpha5.Status.Volumes[1].DiskUUID,
			"the backfill finds a disk that was added again under a new name through its diskUUID")
		assert.Equal(t, vmopv1alpha5.VolumeDiskModePersistent, asV1alpha5.Status.Volumes[1].DiskMode)
	})
}

var yamlDocumentSeparator = regexp.MustCompile(`(?m)^---\s*$`)

// supervisorManifests returns the supervisor cns-csi.yaml files, the oldest Kubernetes version first.
func supervisorManifests(t *testing.T) []string {
	t.Helper()
	manifests, err := filepath.Glob(supervisorManifestsGlob)
	require.NoError(t, err)
	require.NotEmpty(t, manifests)
	minor := func(manifest string) int {
		n, err := strconv.Atoi(filepath.Base(filepath.Dir(manifest))[len("1."):])
		require.NoError(t, err, manifest)
		return n
	}
	sort.Slice(manifests, func(i, j int) bool { return minor(manifests[i]) < minor(manifests[j]) })
	return manifests
}

// vmMutationWebhook returns the VM mutation webhook of a manifest, or nil if the manifest has none.
func vmMutationWebhook(t *testing.T, manifest string) *admissionregistrationv1.MutatingWebhook {
	t.Helper()
	raw, err := os.ReadFile(manifest)
	require.NoError(t, err)
	for _, doc := range yamlDocumentSeparator.Split(string(raw), -1) {
		var meta metav1.TypeMeta
		if yaml.Unmarshal([]byte(doc), &meta) != nil || meta.Kind != "MutatingWebhookConfiguration" {
			continue
		}
		var config admissionregistrationv1.MutatingWebhookConfiguration
		require.NoError(t, yaml.Unmarshal([]byte(doc), &config), manifest)
		for i := range config.Webhooks {
			if config.Webhooks[i].Name == vmMutationWebhookName {
				return &config.Webhooks[i]
			}
		}
	}
	return nil
}

var (
	labelKeyInCondition = regexp.MustCompile(`['"]([^'"]+)['"]\s+in\s+object\.metadata\.labels`)
	callerPrefixInCEL   = regexp.MustCompile(`startsWith\(['"]system:serviceaccount:['"]\)`)
	callerSuffixInCEL   = regexp.MustCompile(`endsWith\(['"]-pvcsi['"]\)`)
)

// The webhook entry and the handler are written together. If the entry stops matching the requests the handler
// expects, the handler is never called and the volumes stay Persistent, with no error anywhere.
func TestVMMutationWebhookManifestMatchesHandler(t *testing.T) {
	foundIn := 0
	for _, manifest := range supervisorManifests(t) {
		webhook := vmMutationWebhook(t, manifest)
		if webhook == nil {
			// A version copied from an older manifest would silently lose the webhook.
			assert.Zero(t, foundIn, "%s has no %s, but an older manifest has it", manifest, vmMutationWebhookName)
			continue
		}
		foundIn++
		t.Run(manifest, func(t *testing.T) {
			requireWebhookMatchesHandler(t, webhook)
		})
	}
	require.NotZero(t, foundIn, "no supervisor manifest has the webhook %s", vmMutationWebhookName)
}

func requireWebhookMatchesHandler(t *testing.T, webhook *admissionregistrationv1.MutatingWebhook) {
	t.Helper()

	require.NotNil(t, webhook.ClientConfig.Service)
	require.NotNil(t, webhook.ClientConfig.Service.Path)
	assert.Equal(t, MutateVirtualMachineWebhookPath, *webhook.ClientConfig.Service.Path,
		"the webhook entry must call the path the handler is registered on")

	// The handler accepts only UPDATE requests of v1alpha6 VirtualMachines. pvCSI writes v1alpha2, so the
	// entry lists v1alpha6 and the API server converts the requests (matchPolicy Equivalent).
	require.Len(t, webhook.Rules, 1)
	rule := webhook.Rules[0]
	assert.Equal(t, []string{vmopv1.GroupVersion.Group}, rule.APIGroups)
	assert.Equal(t, []string{vmopv1.GroupVersion.Version}, rule.APIVersions,
		"the entry must list the version the handler decodes")
	assert.Equal(t, []string{"virtualmachines"}, rule.Resources)
	assert.Equal(t, []admissionregistrationv1.OperationType{admissionregistrationv1.Update}, rule.Operations)
	assert.True(t, webhook.MatchPolicy == nil || *webhook.MatchPolicy == admissionregistrationv1.Equivalent,
		"pvCSI writes v1alpha2, so the entry must match equivalent versions")

	// vm-operator's webhook fills in the default mode, and it may run after this one.
	require.NotNil(t, webhook.ReinvocationPolicy)
	assert.Equal(t, admissionregistrationv1.IfNeededReinvocationPolicy, *webhook.ReinvocationPolicy,
		"without reinvocation the handler can run before the default is filled in and change nothing")

	// The handler never denies a request, so a failure of the webhook must not block VM updates either.
	require.NotNil(t, webhook.FailurePolicy)
	assert.Equal(t, admissionregistrationv1.Ignore, *webhook.FailurePolicy)

	// The conditions pick the same requests the handler acts on: pvCSI service accounts, and VMs that
	// attachintent.IsVKSNode accepts.
	var expressions string
	var labelKeys []string
	for _, condition := range webhook.MatchConditions {
		expressions += condition.Expression + "\n"
		for _, m := range labelKeyInCondition.FindAllStringSubmatch(condition.Expression, -1) {
			labelKeys = append(labelKeys, m[1])
		}
	}
	assert.Regexp(t, callerPrefixInCEL, expressions, "the entry must match service accounts, as the handler does")
	assert.Regexp(t, callerSuffixInCEL, expressions, "the entry must match pvCSI service accounts, as the handler does")
	assert.ElementsMatch(t,
		[]string{attachintent.CAPWClusterRoleLabelKey, attachintent.CAPVClusterRoleLabelKey}, labelKeys,
		"the entry must filter on the labels that attachintent.IsVKSNode checks")
}
