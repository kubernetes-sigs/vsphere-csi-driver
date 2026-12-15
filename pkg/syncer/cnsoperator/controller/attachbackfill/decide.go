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

package attachbackfill

import (
	"fmt"
	"sort"
	"strings"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmattachment/v1alpha1"
	batchv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
)

// This file holds the decision of the per-PVC resolver. It does no I/O: the resolver reads the
// PVC, the attachment CRs and the VMs, and these functions turn them into the annotations to write.

// attachKind tells which kind of attachment CR a candidate came from.
type attachKind int

const (
	kindBatch attachKind = iota
	kindLegacy
)

// candidate is an annotation that the PVC should carry because an attachment CR names it.
type candidate struct {
	kind attachKind
	// crName is the name of the attachment CR, used in logs.
	crName string
	// key is the full annotation key.
	key  string
	mode attachintent.Mode
	// vmName is the VirtualMachine to read to decide the VKS flag and, for precedence, the VM identity.
	// It is empty when the VM cannot be named, for example a legacy CR without an owner.
	vmName string
	// uuid is the UUID the VM must report for its labels to be trusted. It is the instance UUID for
	// a batch candidate, and the BIOS UUID for a legacy candidate.
	uuid string
}

// vmFacts is what the resolver learned about a VirtualMachine. The zero value means not found.
type vmFacts struct {
	Found        bool
	InstanceUUID string
	BiosUUID     string
	Labels       map[string]string
}

// classification is the outcome of classify. It either asks for a requeue or lists the candidates.
type classification struct {
	requeue    bool
	reason     string
	candidates []candidate
}

func requeueWith(format string, args ...interface{}) classification {
	return classification{requeue: true, reason: fmt.Sprintf(format, args...)}
}

// classify applies the attachment rules to the CRs that name the PVC. volumeID is the CNS volume
// of the PVC. A status entry that carries a different volume ID belongs to an earlier PVC that had
// the same name, so it is ignored. Every requeue condition is evaluated for all CRs before any
// candidate is returned, so a PVC is never partly written.
func classify(pvcName string, volumeID string, batchCRs []batchv1alpha1.CnsNodeVMBatchAttachment,
	legacyCRs []v1alpha1.CnsNodeVmAttachment) classification {
	var candidates []candidate
	for i := range batchCRs {
		cr := &batchCRs[i]
		inSpec, inStatus := batchNamesPVC(cr, pvcName, volumeID)
		if !inSpec && !inStatus {
			continue
		}
		if cr.DeletionTimestamp != nil {
			return requeueWith("batch attachment %s is being deleted, so a detach is under way", cr.Name)
		}
		if !inSpec {
			return requeueWith("batch attachment %s has the volume in its status only, so a detach "+
				"is pending or in progress", cr.Name)
		}
		c, reason := batchCandidate(cr, pvcName)
		if reason != "" {
			return requeueWith("%s", reason)
		}
		candidates = append(candidates, c)
	}
	for i := range legacyCRs {
		cr := &legacyCRs[i]
		if volumeOfLegacyCR(cr) != "" && !strings.EqualFold(volumeOfLegacyCR(cr), volumeID) {
			continue
		}
		if cr.DeletionTimestamp != nil {
			return requeueWith("legacy attachment %s is being deleted, so a detach is under way", cr.Name)
		}
		c, reason := legacyCandidate(cr)
		if reason != "" {
			return requeueWith("%s", reason)
		}
		candidates = append(candidates, c)
	}
	return classification{candidates: candidates}
}

// batchNamesPVC reports whether the batch CR names the PVC in its spec, and in its status. A status
// entry counts only when its volume ID is empty or is the PVC's volume.
func batchNamesPVC(cr *batchv1alpha1.CnsNodeVMBatchAttachment, pvcName, volumeID string) (inSpec, inStatus bool) {
	for _, vol := range cr.Spec.Volumes {
		if vol.PersistentVolumeClaim.ClaimName == pvcName {
			inSpec = true
			break
		}
	}
	for _, vol := range cr.Status.VolumeStatus {
		status := vol.PersistentVolumeClaim
		if status.ClaimName != pvcName {
			continue
		}
		if status.CnsVolumeID == "" || strings.EqualFold(status.CnsVolumeID, volumeID) {
			inStatus = true
			break
		}
	}
	return inSpec, inStatus
}

// batchCandidate builds the candidate for a batch CR that has the PVC in its spec. When it cannot,
// it returns the reason to requeue.
func batchCandidate(cr *batchv1alpha1.CnsNodeVMBatchAttachment, pvcName string) (candidate, string) {
	instanceUUID := strings.TrimSpace(cr.Spec.InstanceUUID)
	if instanceUUID == "" {
		return candidate{}, fmt.Sprintf("batch attachment %s has an empty instanceUUID", cr.Name)
	}
	var diskMode string
	for _, vol := range cr.Spec.Volumes {
		if vol.PersistentVolumeClaim.ClaimName == pvcName {
			diskMode = string(vol.PersistentVolumeClaim.DiskMode)
			break
		}
	}
	mode, err := attachintent.ModeFromDiskMode(diskMode)
	if err != nil {
		return candidate{}, fmt.Sprintf("batch attachment %s: %v", cr.Name, err)
	}
	key, err := attachintent.UsedByVMKey(instanceUUID)
	if err != nil {
		return candidate{}, fmt.Sprintf("batch attachment %s: %v", cr.Name, err)
	}
	return candidate{kind: kindBatch, crName: cr.Name, key: key, mode: mode,
		vmName: cr.Name, uuid: instanceUUID}, ""
}

// volumeOfLegacyCR returns the volume ID that the legacy CR recorded when it attached, or empty.
func volumeOfLegacyCR(cr *v1alpha1.CnsNodeVmAttachment) string {
	return cr.Status.AttachmentMetadata[v1alpha1.AttributeCnsVolumeID]
}

// legacyCandidate builds the candidate for a legacy CR. A legacy attach never recorded a disk
// mode, so it is treated as dependent persistent, which can only block a snapshot. When it cannot
// build the candidate, it returns the reason to requeue.
func legacyCandidate(cr *v1alpha1.CnsNodeVmAttachment) (candidate, string) {
	nodeUUID := strings.TrimSpace(cr.Spec.NodeUUID)
	if nodeUUID == "" {
		return candidate{}, fmt.Sprintf("legacy attachment %s has an empty nodeuuid", cr.Name)
	}
	key, err := attachintent.UsedByLegacyKey(nodeUUID)
	if err != nil {
		return candidate{}, fmt.Sprintf("legacy attachment %s: %v", cr.Name, err)
	}
	vmName := ""
	if owner := metav1.GetControllerOf(cr); owner != nil {
		vmName = owner.Name
	}
	return candidate{kind: kindLegacy, crName: cr.Name, key: key, mode: attachintent.DependentPersistent,
		vmName: vmName, uuid: nodeUUID}, ""
}

// vmNamesToRead returns the VMs the resolver must read to build the annotations, without duplicates.
// A VM is read when the candidate is dependent persistent, because the VKS flag applies only then.
// When a legacy candidate exists, the VM of every batch candidate is read too, because a batch CR
// for the same VM takes precedence over the legacy CR.
func vmNamesToRead(candidates []candidate) []string {
	hasLegacy := false
	for _, c := range candidates {
		if c.kind == kindLegacy {
			hasLegacy = true
		}
	}
	seen := map[string]struct{}{}
	for _, c := range candidates {
		if c.vmName == "" {
			continue
		}
		needed := c.mode == attachintent.DependentPersistent || (hasLegacy && c.kind == kindBatch)
		if needed {
			seen[c.vmName] = struct{}{}
		}
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// vmMatches reports whether the VM that was read is the VM the candidate belongs to. A VM that was
// not found, or that reports a different UUID, is not trusted: it may be a different VM that has the
// same name.
func vmMatches(c candidate, vms map[string]vmFacts) bool {
	facts, ok := vms[c.vmName]
	if !ok || !facts.Found {
		return false
	}
	reported := facts.InstanceUUID
	if c.kind == kindLegacy {
		reported = facts.BiosUUID
	}
	return reported != "" && strings.EqualFold(strings.TrimSpace(reported), c.uuid)
}

// vmReportsNoUUID reports whether the VM was found but has not filled in the UUID that identifies
// it. That is a transient state, and the value written now would never be revisited, so the caller
// asks for a requeue instead of writing a value without the VKS flag.
func vmReportsNoUUID(c candidate, vms map[string]vmFacts) bool {
	facts, ok := vms[c.vmName]
	if !ok || !facts.Found {
		return false
	}
	reported := facts.InstanceUUID
	if c.kind == kindLegacy {
		reported = facts.BiosUUID
	}
	return strings.TrimSpace(reported) == ""
}

// decision is the annotation change for a PVC.
type decision struct {
	// set holds the keys to write. It always includes the synced marker.
	set map[string]string
	// skipped lists, for logging, the keys that were not written and why.
	skipped []string
}

// decide builds the annotations to write from the candidates and the VMs that were read. Keys that
// already have a value on the PVC are kept as they are, and an empty value is filled in. A legacy
// candidate is dropped when a batch candidate for the same VM exists, because the batch CR is the
// current attachment of that VM. The VM is the same when the batch VM reports the legacy node UUID
// as its BIOS UUID. When the batch VM cannot be found, both keys are written, which is the safe side.
func decide(pvc *v1.PersistentVolumeClaim, candidates []candidate, vms map[string]vmFacts) (decision, error) {
	d := decision{set: map[string]string{
		attachintent.AttachStateSyncedKey: attachintent.AttachStateSyncedValue,
	}}
	for _, c := range candidates {
		if c.kind == kindLegacy && legacySupersededByBatch(c, candidates, vms) {
			d.skipped = append(d.skipped, fmt.Sprintf(
				"%s (legacy attachment %s: a batch attachment of the same VM names the PVC)", c.key, c.crName))
			continue
		}
		if existing := pvc.Annotations[c.key]; existing != "" {
			d.skipped = append(d.skipped, fmt.Sprintf("%s (already set to %q)", c.key, existing))
			continue
		}
		if c.mode == attachintent.DependentPersistent && vmReportsNoUUID(c, vms) {
			return decision{}, &requeueError{reason: fmt.Sprintf("VirtualMachine %s of attachment %s "+
				"does not report its UUID yet, so its VKS flag cannot be decided", c.vmName, c.crName)}
		}
		vksNode := vmMatches(c, vms) && attachintent.IsVKSNode(vms[c.vmName].Labels)
		value, err := attachintent.BuildValue(c.mode, vksNode)
		if err != nil {
			return decision{}, fmt.Errorf("attachment %s: %w", c.crName, err)
		}
		d.set[c.key] = value
	}
	return d, nil
}

// legacySupersededByBatch reports whether a batch candidate belongs to the same VM as the legacy one.
func legacySupersededByBatch(legacy candidate, candidates []candidate, vms map[string]vmFacts) bool {
	for _, b := range candidates {
		if b.kind != kindBatch || !vmMatches(b, vms) {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(vms[b.vmName].BiosUUID), legacy.uuid) {
			return true
		}
	}
	return false
}
