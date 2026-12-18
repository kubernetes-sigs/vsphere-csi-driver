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

package cnsvolumepolicysync

import (
	"fmt"
	"strings"

	cnstypes "github.com/vmware/govmomi/cns/types"
	corev1 "k8s.io/api/core/v1"

	policysyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
)

// cnsVolumeTruth holds the relevant CNS query fields for one volume.
type cnsVolumeTruth struct {
	volumeID         string
	policyID         string
	complianceStatus string
	volumeType       string
}

// classifyInput holds all pre-collected inputs needed to classify one candidate PVC.
type classifyInput struct {
	pvc              *corev1.PersistentVolumeClaim
	hasGuestMetadata bool
	guest            guestVolumeMetadata
	volumeID         string
	cnsVol           *cnsVolumeTruth
	attached         bool
	coveringSPC      string
	hasMigrationPair bool
	policies         *policySnapshot
	// Without Supervisor hint publication, skip VKS-backed claims with ReasonGuestClusterUnavailable.
	allowVKSPath bool
}

// classifyResult is the pure outcome of classifying one PVC.
type classifyResult struct {
	inSync            bool
	state             policysyncv1alpha1.VolumeSyncState
	reason            string
	message           string
	fromPolicyID      string
	toPolicyID        string
	previousVAC       string
	targetVAC         string
	complianceStatus  string
	guestCluster      string
	guestClusterID    string
	guestPVCNamespace string
	guestPVCName      string
	guestPVCUID       string
}

// hasUnappliedVAC also covers the interval before csi-resizer sets ModifyVolumeStatus.
func hasUnappliedVAC(pvc *corev1.PersistentVolumeClaim) bool {
	return derefString(pvc.Spec.VolumeAttributesClassName) != "" && !crypto.IsVACPolicyEffective(pvc)
}

// classifyPVC applies the first-match classification rules of the CnsVolumePolicySync scan.
func classifyPVC(in classifyInput) classifyResult {
	res := classifyResult{}
	if in.pvc != nil && in.pvc.Spec.VolumeAttributesClassName != nil {
		res.previousVAC = *in.pvc.Spec.VolumeAttributesClassName
	}

	vks := detectVKSBackedPVC(in.pvc)
	vks.isVKS = vks.isVKS || in.hasGuestMetadata
	setVKSFields := func() {
		if !vks.isVKS {
			return
		}
		res.guestCluster = vks.guestCluster
		res.guestClusterID = vks.guestClusterID
		res.guestPVCNamespace = vks.guestPVCNamespace
		res.guestPVCName = vks.guestPVCName
	}

	// 1. Volume missing from CNS.
	if in.cnsVol == nil {
		setVKSFields()
		res.state = policysyncv1alpha1.VolumeSyncStateSkipped
		res.reason = policysyncv1alpha1.ReasonVolumeNotFoundInCNS
		res.message = fmt.Sprintf("volume %s was not returned by CNS", in.volumeID)
		return res
	}

	res.toPolicyID = in.cnsVol.policyID
	res.complianceStatus = in.cnsVol.complianceStatus

	// 2. File volumes are not supported by ModifyVolume.
	if strings.EqualFold(in.cnsVol.volumeType, string(cnstypes.CnsVolumeTypeFile)) ||
		strings.HasPrefix(strings.ToLower(in.volumeID), "file:") {
		setVKSFields()
		res.state = policysyncv1alpha1.VolumeSyncStateSkipped
		res.reason = policysyncv1alpha1.ReasonFileVolume
		res.message = fmt.Sprintf("volume %s is a file volume and cannot be modified via VolumeAttributesClass", in.volumeID)
		return res
	}

	// 3. Resolve effective PVC policy (VAC policy if set, else StorageClass policy).
	fromPolicyID, ok := in.policies.effectivePolicyID(in.pvc)
	if !ok {
		setVKSFields()
		res.state = policysyncv1alpha1.VolumeSyncStateSkipped
		res.reason = policysyncv1alpha1.ReasonUnknownEffectivePolicy
		res.message = "unable to resolve effective storage policy from the PVC's VolumeAttributesClass or StorageClass"
		return res
	}
	res.fromPolicyID = fromPolicyID

	// 4. Already in sync: no item is created.
	if strings.EqualFold(in.cnsVol.policyID, fromPolicyID) {
		return classifyResult{inSync: true}
	}

	// 5. Owned by VirtualMachine or VSphereMachine (VKS node disk or VM boot disk).
	// Intentionally omits guest cluster fields: node and boot disks are not guest workload PVCs.
	if isVKSNodeOrBootDiskPVC(in.pvc) {
		res.state = policysyncv1alpha1.VolumeSyncStateSkipped
		res.reason = policysyncv1alpha1.ReasonVKSNodeVolume
		res.message = "PVC is owned by a VirtualMachine or VSphereMachine (node or boot disk)"
		return res
	}

	// From here on, any VKS-backed PVC carries its guest cluster metadata on the item.
	setVKSFields()

	// 6. Attached volume (VolumeAttachment, VirtualMachine, batch or legacy CNS attachment).
	if in.attached {
		res.state = policysyncv1alpha1.VolumeSyncStateSkipped
		res.reason = policysyncv1alpha1.ReasonAttached
		res.message = "PVC is currently attached to a PodVM or VirtualMachine"
		return res
	}

	// 7. Covered by a StoragePolicyChange (either via migration pair label or SPC spec.volumes).
	if in.coveringSPC != "" {
		res.state = policysyncv1alpha1.VolumeSyncStateSkipped
		res.reason = policysyncv1alpha1.ReasonManagedByStoragePolicyChange
		res.message = fmt.Sprintf(
			"PVC is covered by StoragePolicyChange %s/%s; "+
				"change or delete that SPC to bring the PVC in line with the CNS policy",
			in.pvc.Namespace, in.coveringSPC)
		return res
	}

	// 8. A ModifyVolume / migration is already in flight.
	if in.pvc.Status.ModifyVolumeStatus != nil || in.hasMigrationPair || hasUnappliedVAC(in.pvc) {
		res.state = policysyncv1alpha1.VolumeSyncStateSkipped
		res.reason = policysyncv1alpha1.ReasonModifyInProgress
		res.message = "PVC already has a storage policy modification in progress"
		return res
	}

	// 9. Select the target VAC for the CNS policy.
	targetVAC, skipReason, skipMsg := in.policies.selectTargetVAC(in.cnsVol.policyID)
	if skipReason != "" {
		res.state = policysyncv1alpha1.VolumeSyncStateSkipped
		res.reason = skipReason
		res.message = skipMsg
		return res
	}
	res.targetVAC = targetVAC

	if in.policies.isHostLocalVACChange(in.pvc, targetVAC) {
		res.state = policysyncv1alpha1.VolumeSyncStateSkipped
		res.reason = policysyncv1alpha1.ReasonHostLocalPolicy
		res.message = hostLocalPolicySkipMessage
		return res
	}

	// 10. Check that the CNS policy is assigned to the PVC's namespace via StoragePolicyQuota.
	if !in.policies.isPolicyAssignedToNamespace(in.pvc.Namespace, in.cnsVol.policyID) {
		res.state = policysyncv1alpha1.VolumeSyncStateSkipped
		res.reason = policysyncv1alpha1.ReasonPolicyNotAssignedToNamespace
		res.message = fmt.Sprintf("storage policy %s has no StoragePolicyQuota in namespace %s",
			in.cnsVol.policyID, in.pvc.Namespace)
		return res
	}

	// 11. Encrypted PVC moving to a non-encryption target VAC would be rejected by the crypto webhook.
	if in.policies.isEncryptionPolicyMismatch(in.pvc, targetVAC) {
		res.state = policysyncv1alpha1.VolumeSyncStateSkipped
		res.reason = policysyncv1alpha1.ReasonEncryptionPolicyMismatch
		res.message = fmt.Sprintf(
			"PVC has an EncryptionClass on an encrypted policy, "+
				"but target VolumeAttributesClass %q does not support encryption",
			targetVAC)
		return res
	}

	// 12. Require an unambiguous guest identity before planning a hint.
	if vks.isVKS && in.allowVKSPath {
		g := in.guest
		if g.ambiguous || g.uid == "" || res.guestCluster == "" || g.clusterID != res.guestClusterID ||
			(res.guestPVCNamespace != "" && res.guestPVCNamespace != g.namespace) ||
			(res.guestPVCName != "" && res.guestPVCName != g.name) {
			res.state = policysyncv1alpha1.VolumeSyncStateSkipped
			res.reason = policysyncv1alpha1.ReasonGuestClusterUnavailable
			res.message = "cannot identify a unique guest claim from volume metadata"
			return res
		}
		res.guestPVCUID, res.guestPVCNamespace, res.guestPVCName = g.uid, g.namespace, g.name
	} else if vks.isVKS {
		res.state = policysyncv1alpha1.VolumeSyncStateSkipped
		res.reason = policysyncv1alpha1.ReasonGuestClusterUnavailable
		res.message = "VKS guest cluster hint-based policy sync is not yet enabled"
		return res
	}

	// 13. Ready to sync.
	res.state = policysyncv1alpha1.VolumeSyncStatePlanned
	return res
}
