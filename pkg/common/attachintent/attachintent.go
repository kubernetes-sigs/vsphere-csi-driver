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

// Package attachintent defines the PVC annotations that record how a PVC is
// attached to VMs, and the helpers that build, parse and interpret them. It is
// shared by the syncer (backfill, batch attach controller) and the CSI
// controller (CreateSnapshot) so that both sides agree on the format.
package attachintent

import (
	"fmt"
	"strings"
)

const (
	// UsedByVMPrefix is the prefix of the annotation key written on a PVC for
	// each VM that has the disk attached or is about to attach it
	// (full key: "cns.vmware.com/usedby-vm-<vmInstanceUUID>").
	UsedByVMPrefix = "cns.vmware.com/usedby-vm-"
	// UsedByLegacyPrefix is the prefix of the annotation key written by the
	// backfill for a legacy CnsNodeVmAttachment
	// (full key: "cns.vmware.com/usedby-legacy-<biosUUID>").
	UsedByLegacyPrefix = "cns.vmware.com/usedby-legacy-"
	// SnapshottingPrefix is the prefix of the marker annotation written by CSI
	// CreateSnapshot before the CNS call
	// (full key: "cns.vmware.com/snapshotting-<VolumeSnapshotContent name>").
	SnapshottingPrefix = "cns.vmware.com/snapshotting-"
	// AttachStateSyncedKey is set by the backfill once the existing attachments
	// of a PVC have been converted. The name is not final.
	AttachStateSyncedKey = "cns.vmware.com/attach-state-synced"
	// AttachStateSyncedValue is the value of AttachStateSyncedKey.
	AttachStateSyncedValue = "true"

	// MaxKeyNameLength is the Kubernetes limit on the name part of an
	// annotation key (the part after the "/").
	MaxKeyNameLength = 63

	// VKSNodeSuffix is appended to the mode, after a comma, when the attachment
	// belongs to a VKS node VM.
	VKSNodeSuffix = "vks-node"

	// CAPWClusterRoleLabelKey and CAPVClusterRoleLabelKey are the labels that
	// mark a VM as created by Cluster API (VKS node).
	CAPWClusterRoleLabelKey = "capw.vmware.com/cluster.role"
	CAPVClusterRoleLabelKey = "capv.vmware.com/cluster.role"
)

// Mode is the disk mode recorded in a usedby annotation. Unlike the batch
// attachment diskMode it always says whether the disk is dependent or
// independent.
type Mode string

const (
	DependentPersistent      Mode = "dependent_persistent"
	DependentNonPersistent   Mode = "dependent_nonpersistent"
	IndependentPersistent    Mode = "independent_persistent"
	IndependentNonPersistent Mode = "independent_nonpersistent"
)

// Batch attachment diskMode values (CnsNodeVMBatchAttachment spec.diskMode).
// They are strings here so this package does not depend on the API types.
const (
	diskModePersistent               = "persistent"
	diskModeNonPersistent            = "nonpersistent"
	diskModeIndependentPersistent    = "independent_persistent"
	diskModeIndependentNonPersistent = "independent_nonpersistent"
)

// IsDependent returns true for the modes that take part in VM snapshots.
func (m Mode) IsDependent() bool {
	return m == DependentPersistent || m == DependentNonPersistent
}

func (m Mode) valid() bool {
	switch m {
	case DependentPersistent, DependentNonPersistent,
		IndependentPersistent, IndependentNonPersistent:
		return true
	}
	return false
}

// ModeFromDiskMode maps the batch attachment spec diskMode to the mode stored
// in the annotation. The spec field is required, so an empty or unknown value is
// an error rather than being defaulted.
func ModeFromDiskMode(diskMode string) (Mode, error) {
	switch diskMode {
	case diskModePersistent:
		return DependentPersistent, nil
	case diskModeNonPersistent:
		return DependentNonPersistent, nil
	case diskModeIndependentPersistent:
		return IndependentPersistent, nil
	case diskModeIndependentNonPersistent:
		return IndependentNonPersistent, nil
	}
	return "", fmt.Errorf("unknown disk mode %q", diskMode)
}

// IsVKSNode returns true if the VM labels mark it as a VKS node. It is a copy
// of vm-operator's HasCAPILabels; keep it in sync with
// vm-operator/pkg/util/kube/label.go.
func IsVKSNode(labels map[string]string) bool {
	_, hasCAPW := labels[CAPWClusterRoleLabelKey]
	_, hasCAPV := labels[CAPVClusterRoleLabelKey]
	return hasCAPW || hasCAPV
}

// Value is a parsed usedby annotation value.
type Value struct {
	Mode    Mode
	VKSNode bool
}

// BuildValue builds the annotation value "<mode>[,vks-node]". The vks-node flag
// is added only when the mode is dependent_persistent.
func BuildValue(mode Mode, vksNode bool) (string, error) {
	if !mode.valid() {
		return "", fmt.Errorf("unknown mode %q", mode)
	}
	if vksNode && mode == DependentPersistent {
		return string(mode) + "," + VKSNodeSuffix, nil
	}
	return string(mode), nil
}

// BuildValueForDiskMode builds the annotation value from the batch spec
// diskMode and the labels of the VM.
func BuildValueForDiskMode(diskMode string, vmLabels map[string]string) (string, error) {
	mode, err := ModeFromDiskMode(diskMode)
	if err != nil {
		return "", err
	}
	return BuildValue(mode, IsVKSNode(vmLabels))
}

// ParseValue parses "<mode>[,vks-node]". It rejects an empty value (use
// IsUnknown to detect that case first), an unknown mode, an unknown suffix, and
// vks-node on any mode other than dependent_persistent.
func ParseValue(value string) (Value, error) {
	modePart, suffix, hasSuffix := strings.Cut(value, ",")
	mode := Mode(modePart)
	if !mode.valid() {
		return Value{}, fmt.Errorf("unknown mode %q in value %q", modePart, value)
	}
	if !hasSuffix {
		return Value{Mode: mode}, nil
	}
	if suffix != VKSNodeSuffix {
		return Value{}, fmt.Errorf("unknown suffix %q in value %q", suffix, value)
	}
	if mode != DependentPersistent {
		return Value{}, fmt.Errorf("%s is only valid with %s, got value %q",
			VKSNodeSuffix, DependentPersistent, value)
	}
	return Value{Mode: mode, VKSNode: true}, nil
}

// IsUnknown returns true for an empty value. Such a key is written by an older
// release, or before the mode was known, so the mode cannot be decided.
func IsUnknown(value string) bool {
	return value == ""
}

// IsBlocking returns true if the value is a dependent mode without vks-node,
// i.e. an FCD snapshot of this disk must be rejected. An empty or unparsable
// value is not blocking; callers handle that through IsUnknown / Decide.
func IsBlocking(value string) bool {
	v, err := ParseValue(value)
	if err != nil {
		return false
	}
	return v.Mode.IsDependent() && !v.VKSNode
}

// IsPendingIndependentMode returns true if the PVC annotations show a disk attached to a
// VKS node VM in dependent persistent mode, so the disk has not moved to independent
// persistent yet. Both the batch attachment keys (usedby-vm-*) and the legacy attachment
// keys (usedby-legacy-*) are checked. A value that is empty or cannot be parsed does not
// count, because the mode of that attachment is not known.
func IsPendingIndependentMode(annotations map[string]string) bool {
	for key, value := range annotations {
		if !strings.HasPrefix(key, UsedByVMPrefix) && !strings.HasPrefix(key, UsedByLegacyPrefix) {
			continue
		}
		parsed, err := ParseValue(value)
		if err != nil {
			continue
		}
		if parsed.VKSNode {
			return true
		}
	}
	return false
}

// Decision is the outcome of Decide.
type Decision int

const (
	// Allow means the snapshot may proceed.
	Allow Decision = iota
	// Reject means the snapshot must fail with FailedPrecondition.
	Reject
	// Unavailable means the answer is not known yet; return a retryable code.
	Unavailable
)

func (d Decision) String() string {
	switch d {
	case Allow:
		return "Allow"
	case Reject:
		return "Reject"
	case Unavailable:
		return "Unavailable"
	}
	return fmt.Sprintf("Decision(%d)", int(d))
}

// Decide implements one-pager section 7.2. It looks at every usedby-vm-* and
// usedby-legacy-* annotation on the PVC:
//  1. any blocking value: Reject (wins over everything else);
//  2. any empty or unparsable value: Unavailable;
//  3. backfill not done and the PVC lacks attach-state-synced: Unavailable;
//  4. otherwise Allow.
//
// An unparsable value is treated like an empty one: it cannot be classified, so
// the snapshot is held back with a retryable code rather than allowed.
func Decide(pvcAnnotations map[string]string, backfillDone bool) Decision {
	unavailable := false
	for key, value := range pvcAnnotations {
		if !strings.HasPrefix(key, UsedByVMPrefix) && !strings.HasPrefix(key, UsedByLegacyPrefix) {
			continue
		}
		if IsBlocking(value) {
			return Reject
		}
		if _, err := ParseValue(value); err != nil {
			unavailable = true
		}
	}
	if unavailable {
		return Unavailable
	}
	if !backfillDone && pvcAnnotations[AttachStateSyncedKey] != AttachStateSyncedValue {
		return Unavailable
	}
	return Allow
}

// nameLength returns the length of the name part of a key such as
// "cns.vmware.com/usedby-vm-<id>".
func nameLength(prefix, suffix string) int {
	_, name, _ := strings.Cut(prefix, "/")
	return len(name) + len(suffix)
}

func buildKey(prefix, suffix string) (string, error) {
	if suffix == "" {
		return "", fmt.Errorf("empty name for annotation key prefix %q", prefix)
	}
	if n := nameLength(prefix, suffix); n > MaxKeyNameLength {
		return "", fmt.Errorf("annotation key name for %q is %d characters, limit is %d",
			prefix+suffix, n, MaxKeyNameLength)
	}
	return prefix + suffix, nil
}

// UsedByVMKey returns "cns.vmware.com/usedby-vm-<vmInstanceUUID>".
func UsedByVMKey(vmInstanceUUID string) (string, error) {
	return buildKey(UsedByVMPrefix, vmInstanceUUID)
}

// UsedByLegacyKey returns "cns.vmware.com/usedby-legacy-<biosUUID>".
func UsedByLegacyKey(biosUUID string) (string, error) {
	return buildKey(UsedByLegacyPrefix, biosUUID)
}

// SnapshottingKey returns "cns.vmware.com/snapshotting-<VolumeSnapshotContent name>".
func SnapshottingKey(vscName string) (string, error) {
	return buildKey(SnapshottingPrefix, vscName)
}
