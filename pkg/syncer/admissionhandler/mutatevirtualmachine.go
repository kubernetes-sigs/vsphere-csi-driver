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
	"fmt"

	vmopv1 "github.com/vmware-tanzu/vm-operator/api/v1alpha6"
	jsonpatch "gomodules.xyz/jsonpatch/v2"
	admissionv1 "k8s.io/api/admission/v1"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const (
	// MutateVirtualMachineWebhookPath is the path of the mutating webhook that sets the disk mode
	// of the PVC volumes that pvCSI adds to VKS node VirtualMachines.
	MutateVirtualMachineWebhookPath = "/mutate-virtualmachine"

	virtualMachineKind = "VirtualMachine"
)

var _ admission.Handler = &CSISupervisorVMMutationWebhook{}

// CSISupervisorVMMutationWebhook changes the disk mode of the PVC volumes that pvCSI adds to a VKS
// node VirtualMachine from Persistent to IndependentPersistent.
//
// It only mutates and never denies. Any problem returns Allowed with no patch, so the volume keeps
// vm-operator's default mode. The webhook is registered whether or not the attached-disk snapshot
// protection capability is on, so the handler checks the capability itself.
type CSISupervisorVMMutationWebhook struct {
	client.Client
	vsphereClusterStore     cache.Store
	vsphereClusterHasSynced cache.InformerSynced
	vsphereClusterVersion   string
}

// Handle returns a JSON patch that sets IndependentPersistent on the PVC volumes pvCSI has just
// added to a VKS node VM with vm-operator's default mode, Persistent. Every response is Allowed.
//
// The API server can call this handler twice for one update, before and after vm-operator's
// mutating webhook fills in the default mode. Only a call that sees Persistent on a new volume
// returns a patch: an empty mode or IndependentPersistent returns none, so the result is the same
// in either webhook order.
func (h *CSISupervisorVMMutationWebhook) Handle(ctx context.Context, req admission.Request) admission.Response {
	log := logger.GetLogger(ctx)
	vmName := req.Namespace + "/" + req.Name
	log.Infof("VirtualMachine mutation webhook called for VM %s, operation %s, user %q",
		vmName, req.Operation, req.UserInfo.Username)

	if !featureIsAttachedDiskSnapshotProtectionEnabled {
		log.Infof("Capability %s or FSS %s is disabled, leaving the disk modes of VM %s unchanged",
			common.SupportsAttachedDiskSnapshotProtection, common.AttachedVolumeSnapshotProtection, vmName)
		return admission.Allowed("")
	}
	if !isVirtualMachineUpdate(req) {
		log.Warnf("Unexpected %s request for %s on VM %s, leaving it unchanged",
			req.Operation, req.Kind.String(), vmName)
		return admission.Allowed("")
	}

	newVM := vmopv1.VirtualMachine{}
	if err := json.Unmarshal(req.Object.Raw, &newVM); err != nil {
		log.Warnf("Failed to decode VM %s, leaving its disk modes unchanged. Err: %v", vmName, err)
		return admission.Allowed("")
	}
	if !attachintent.IsVKSNode(newVM.Labels) {
		log.Infof("VM %s is not a VKS node, leaving its disk modes unchanged", vmName)
		return admission.Allowed("")
	}

	// pvCSI's VirtualMachine API version has no disk mode field, so Persistent on a volume it adds is
	// vm-operator's default and not a user's choice. This check runs before the old VM is decoded and the
	// volumes are compared, so requests from other users skip that work. It can call the API server
	// while the VSphereCluster informer is syncing.
	isPvCSIServiceAccount, err := validatePvCSIServiceAccount(ctx, req.UserInfo.Username, h.Client,
		vsphereClusterCache{
			store:     h.vsphereClusterStore,
			hasSynced: h.vsphereClusterHasSynced,
			version:   h.vsphereClusterVersion,
		})
	if err != nil {
		log.Warnf("Failed to check whether user %q is a pvCSI service account, leaving the disk modes "+
			"of VM %s unchanged. Err: %v", req.UserInfo.Username, vmName, err)
		return admission.Allowed("")
	}
	if !isPvCSIServiceAccount {
		log.Infof("User %q is not a pvCSI service account, leaving the disk modes of VM %s unchanged",
			req.UserInfo.Username, vmName)
		return admission.Allowed("")
	}

	oldVM := vmopv1.VirtualMachine{}
	if err := json.Unmarshal(req.OldObject.Raw, &oldVM); err != nil {
		log.Warnf("Failed to decode the previous version of VM %s, leaving its disk modes unchanged. Err: %v",
			vmName, err)
		return admission.Allowed("")
	}

	indexes := volumesToMakeIndependent(oldVM.Spec.Volumes, newVM.Spec.Volumes)
	if len(indexes) == 0 {
		log.Infof("VM %s has no new PVC volume with disk mode %s, nothing to change",
			vmName, vmopv1.VolumeDiskModePersistent)
		return admission.Allowed("")
	}

	patches := make([]jsonpatch.JsonPatchOperation, 0, len(indexes))
	volumeNames := make([]string, 0, len(indexes))
	for _, i := range indexes {
		patches = append(patches, diskModePatch(i, vmopv1.VolumeDiskModeIndependentPersistent))
		volumeNames = append(volumeNames, newVM.Spec.Volumes[i].Name)
	}
	log.Infof("Changing the disk mode of volumes %v on VKS node VM %s from %s to %s",
		volumeNames, vmName, vmopv1.VolumeDiskModePersistent, vmopv1.VolumeDiskModeIndependentPersistent)
	return admission.Patched("", patches...)
}

// isVirtualMachineUpdate returns true for an UPDATE of a v1alpha6 VirtualMachine, the only request
// the webhook is registered for. The API server converts requests sent in other versions to v1alpha6.
func isVirtualMachineUpdate(req admission.Request) bool {
	return req.Operation == admissionv1.Update &&
		req.Kind.Group == vmopv1.GroupVersion.Group &&
		req.Kind.Version == vmopv1.GroupVersion.Version &&
		req.Kind.Kind == virtualMachineKind
}

// volumesToMakeIndependent returns the indexes in newVolumes of the PVC volumes whose disk mode
// should change to IndependentPersistent: volumes that are not in oldVolumes, have no application
// type, and have the disk mode Persistent.
//
// Only Persistent is changed, never an empty mode: vm-operator fills in Persistent only when its own
// checks allow it, so acting after it keeps those checks in force. Volumes already in oldVolumes
// keep their mode, because vm-operator does not allow the mode of an existing volume to change.
// Volumes with an application type (Oracle RAC, Microsoft WSFC) follow their own disk mode rules.
func volumesToMakeIndependent(oldVolumes, newVolumes []vmopv1.VirtualMachineVolume) []int {
	existing := make(map[string]struct{}, len(oldVolumes))
	for _, vol := range oldVolumes {
		existing[vol.Name] = struct{}{}
	}

	var indexes []int
	for i, vol := range newVolumes {
		if vol.PersistentVolumeClaim == nil || vol.ApplicationType != "" {
			continue
		}
		if _, ok := existing[vol.Name]; ok {
			continue
		}
		if vol.DiskMode != vmopv1.VolumeDiskModePersistent {
			continue
		}
		indexes = append(indexes, i)
	}
	return indexes
}

// diskModePatch returns a JSON patch operation that replaces the disk mode of the volume at the given
// index in spec.volumes. The patch is built by hand rather than by diffing a re-encoded VM, because
// a re-encoded VM drops any field the vendored vm-operator API does not know, and the diff would
// then remove those fields from the stored VM.
func diskModePatch(index int, mode vmopv1.VolumeDiskMode) jsonpatch.JsonPatchOperation {
	return jsonpatch.NewOperation("replace", fmt.Sprintf("/spec/volumes/%d/diskMode", index), string(mode))
}
