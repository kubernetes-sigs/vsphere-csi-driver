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

package v1alpha1

import (
	"unicode/utf8"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// VolumeSyncState is the state of one CnsVolumePolicySyncItem.
//
//	Supervisor PVC:  Planned -> InProgress -> Succeeded | Failed
//	VKS-backed PVC:  Planned -> AwaitingGuest -> InProgress -> Succeeded | Failed
//	                 AwaitingGuest -> Succeeded   (target reached before pvCSI's result)
//	                 AwaitingGuest -> Failed      (pvCSI reported Failed, or guest timeout)
//	Planned -> Failed          (the patch or the hint write was rejected)
//	Planned -> Skipped         (re-check before the change, PVC deleted or replaced, or sweep aborted)
//	InProgress -> Unresolved   (modifyWaitMinutes passed, or another writer changed the VAC)
//	AwaitingGuest | InProgress -> Unresolved   (PVC deleted or replaced, or sweep aborted)
//
// The scan creates an item directly in its first state, Planned or Skipped. Succeeded, Failed,
// Skipped and Unresolved are terminal: an item never leaves them. In a dry run Planned is final
// as well (see IsFinal).
//
// +kubebuilder:validation:Enum=Planned;AwaitingGuest;InProgress;Succeeded;Failed;Skipped;Unresolved
type VolumeSyncState string

const (
	// VolumeSyncStatePlanned means the PVC is out of sync, a target VAC was found, and nothing
	// has been changed yet. In a dry run every changeable PVC stays here, and Planned is final.
	VolumeSyncStatePlanned VolumeSyncState = "Planned"
	// VolumeSyncStateAwaitingGuest means the hint is on the Supervisor PVC of a VKS-backed PVC
	// and the sweep is waiting for that cluster's pvCSI. It uses a concurrency slot.
	VolumeSyncStateAwaitingGuest VolumeSyncState = "AwaitingGuest"
	// VolumeSyncStateInProgress means the change was requested: the Supervisor PVC was patched,
	// or pvCSI reported Applied. It uses a concurrency slot.
	VolumeSyncStateInProgress VolumeSyncState = "InProgress"
	// VolumeSyncStateSucceeded means the PVC's currentVolumeAttributesClassName is the target.
	VolumeSyncStateSucceeded VolumeSyncState = "Succeeded"
	// VolumeSyncStateFailed means the change was attempted and did not complete. The PVC is left
	// as it is; spec.previousVAC says what it was.
	VolumeSyncStateFailed VolumeSyncState = "Failed"
	// VolumeSyncStateSkipped means the sweep left the PVC's VAC untouched. The scan or
	// re-check ruled the change out, the PVC was deleted or replaced, or the sweep aborted.
	VolumeSyncStateSkipped VolumeSyncState = "Skipped"
	// VolumeSyncStateUnresolved means the change was requested (or, for AwaitingGuest, may have
	// been) but the sweep stopped following it. The wait expired, another writer changed the
	// VAC, the PVC was deleted or replaced, or the sweep aborted. The change may still finish.
	VolumeSyncStateUnresolved VolumeSyncState = "Unresolved"
)

// IsTerminal reports whether an item in this state never changes again.
func (s VolumeSyncState) IsTerminal() bool {
	switch s {
	case VolumeSyncStateSucceeded, VolumeSyncStateFailed, VolumeSyncStateSkipped, VolumeSyncStateUnresolved:
		return true
	}
	return false
}

// IsFinal reports whether an item in this state is done for its sweep, which is Completed once
// every item is final. A dry run never changes anything, so Planned is final there; otherwise
// IsFinal is IsTerminal.
func (s VolumeSyncState) IsFinal(dryRun bool) bool {
	return s.IsTerminal() || (dryRun && s == VolumeSyncStatePlanned)
}

// IsKnown reports whether s is one of the VolumeSyncState values.
func (s VolumeSyncState) IsKnown() bool {
	_, ok := AllowedReasons[s]
	return ok
}

// HoldsSlot reports whether an item in this state counts against maxConcurrentModifications.
func (s VolumeSyncState) HoldsSlot() bool {
	return s == VolumeSyncStateAwaitingGuest || s == VolumeSyncStateInProgress
}

// Reasons of a Skipped item, set by the scan.
const (
	ReasonVolumeNotFoundInCNS          = "VolumeNotFoundInCNS"
	ReasonFileVolume                   = "FileVolume"
	ReasonVKSNodeVolume                = "VKSNodeVolume"
	ReasonAttached                     = "Attached"
	ReasonManagedByStoragePolicyChange = "ManagedByStoragePolicyChange"
	ReasonModifyInProgress             = "ModifyInProgress"
	ReasonNoVACForPolicy               = "NoVACForPolicy"
	ReasonAmbiguousVAC                 = "AmbiguousVAC"
	ReasonPolicyNotAssignedToNamespace = "PolicyNotAssignedToNamespace"
	ReasonUnknownEffectivePolicy       = "UnknownEffectivePolicy"
	ReasonEncryptionPolicyMismatch     = "EncryptionPolicyMismatch"
	ReasonHostLocalPolicy              = "HostLocalPolicy"
	ReasonGuestClusterUnavailable      = "GuestClusterUnavailable"
	ReasonAlreadyInSync                = "AlreadyInSync"
	ReasonPVCChanged                   = "PVCChanged"
	ReasonCNSPolicyChanged             = "CNSPolicyChanged"
	ReasonTargetVACChanged             = "TargetVACChanged"
	ReasonPVCReplaced                  = "PVCReplaced"
	ReasonPVCDeleted                   = "PVCDeleted"
	ReasonSweepAborted                 = "SweepAborted"
	ReasonQuotaExceeded                = "QuotaExceeded"
	ReasonWebhookDenied                = "WebhookDenied"
	ReasonPatchFailed                  = "PatchFailed"
	ReasonRecheckFailed                = "RecheckFailed"
	ReasonInfeasible                   = "Infeasible"
	ReasonGuestNotResponding           = "GuestNotResponding"
	ReasonInvalidSupervisorHint        = "InvalidSupervisorHint"
	ReasonStaleSupervisorHint          = "StaleSupervisorHint"
	ReasonNoVACInGuest                 = "NoVACInGuest"
	ReasonAmbiguousVACInGuest          = "AmbiguousVACInGuest"
	ReasonGuestOptedOut                = "GuestOptedOut"
	ReasonGuestWebhookDenied           = "GuestWebhookDenied"
	ReasonStillWaiting                 = "StillWaiting"
	ReasonOvertaken                    = "Overtaken"
	ReasonInvalidGuestResult           = "InvalidGuestResult"
)

// AllowedReasons lists the reasons each state may carry. It has a key for every state: Planned,
// AwaitingGuest, InProgress and Succeeded map to no reasons. The reasons are fixed CamelCase
// words; the details go in status.message.
//
// Attached and ModifyInProgress appear under both Skipped and Failed: Skipped means the
// Supervisor found the condition itself, Failed means pvCSI found it in the guest after the
// hint was written. PVCDeleted, PVCReplaced and SweepAborted are Skipped before the change
// was requested and Unresolved after.
var AllowedReasons = map[VolumeSyncState][]string{
	VolumeSyncStatePlanned:       nil,
	VolumeSyncStateAwaitingGuest: nil,
	VolumeSyncStateInProgress:    nil,
	VolumeSyncStateSucceeded:     nil,
	VolumeSyncStateSkipped: {
		// At scan.
		ReasonVolumeNotFoundInCNS, ReasonFileVolume, ReasonVKSNodeVolume, ReasonAttached,
		ReasonManagedByStoragePolicyChange, ReasonModifyInProgress, ReasonNoVACForPolicy,
		ReasonAmbiguousVAC, ReasonPolicyNotAssignedToNamespace, ReasonUnknownEffectivePolicy,
		ReasonEncryptionPolicyMismatch, ReasonHostLocalPolicy, ReasonGuestClusterUnavailable,
		// At re-check, before the change is requested.
		ReasonAlreadyInSync, ReasonPVCChanged, ReasonCNSPolicyChanged, ReasonTargetVACChanged,
		// Any time before the change is requested.
		ReasonPVCReplaced, ReasonPVCDeleted, ReasonSweepAborted,
	},
	VolumeSyncStateFailed: {
		// QuotaExceeded, WebhookDenied and PatchFailed are rejections of the patch (or of the
		// hint write) and can come straight from Planned. pvCSI may also report PatchFailed
		// for permanent native API validation errors on the guest patch.
		ReasonQuotaExceeded, ReasonWebhookDenied, ReasonPatchFailed, ReasonRecheckFailed, ReasonInfeasible,
		// VKS-backed only: the Supervisor's own.
		ReasonGuestNotResponding, ReasonInvalidGuestResult,
		// VKS-backed only: what pvCSI reports (GuestFailureReasons).
		ReasonInvalidSupervisorHint, ReasonStaleSupervisorHint, ReasonNoVACInGuest,
		ReasonAmbiguousVACInGuest, ReasonAttached, ReasonModifyInProgress, ReasonGuestOptedOut,
		ReasonGuestWebhookDenied,
	},
	VolumeSyncStateUnresolved: {
		ReasonStillWaiting, ReasonOvertaken, ReasonPVCReplaced, ReasonPVCDeleted, ReasonSweepAborted,
	},
}

// GuestFailureReasons are the reasons pvCSI may put in a Failed PolicySyncResult. They are the
// Failed reasons the guest can detect; the Supervisor's own (such as GuestNotResponding) are not
// among them. Infeasible is reported when the guest PVC goes Infeasible after Applied.
var GuestFailureReasons = []string{
	ReasonInfeasible, ReasonInvalidSupervisorHint, ReasonStaleSupervisorHint, ReasonNoVACInGuest,
	ReasonAmbiguousVACInGuest, ReasonAttached, ReasonModifyInProgress, ReasonGuestOptedOut,
	ReasonGuestWebhookDenied, ReasonPatchFailed,
}

// IsAllowedReason reports whether reason is valid for state. An unknown state accepts nothing,
// and states that carry no reason only accept the empty string.
func IsAllowedReason(state VolumeSyncState, reason string) bool {
	allowed, known := AllowedReasons[state]
	if !known {
		return false
	}
	if reason == "" {
		return len(allowed) == 0
	}
	for _, r := range allowed {
		if r == reason {
			return true
		}
	}
	return false
}

// CnsVolumePolicySyncItemSpec is written once by the scan and is immutable.
//
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable"
type CnsVolumePolicySyncItemSpec struct {
	// SyncName is the parent CnsVolumePolicySync.
	SyncName string `json:"syncName"`
	// SyncUID is the UID of the parent CnsVolumePolicySync. A sweep that is deleted and
	// recreated with the same name has the same syncName but a new syncUID.
	SyncUID string `json:"syncUID"`
	// PVCName is the Supervisor PVC, also for VKS-backed items.
	PVCName string `json:"pvcName"`
	// PVCUID guards against a PVC that was deleted and recreated with the same name.
	PVCUID string `json:"pvcUID"`
	// +optional
	VolumeID string `json:"volumeID,omitempty"`
	// FromStoragePolicyID is the effective policy of the PVC before the sweep: the policy of
	// its VAC if it has one, else the one of its StorageClass.
	// +optional
	FromStoragePolicyID string `json:"fromStoragePolicyID,omitempty"`
	// ToStoragePolicyID is the real CNS policy.
	// +optional
	ToStoragePolicyID string `json:"toStoragePolicyID,omitempty"`
	// PreviousVAC is the PVC's spec.volumeAttributesClassName at scan time. It is empty when
	// the PVC had none. Kubernetes does not allow clearing a VAC once one was applied, so a
	// manual revert sets the VAC of fromStoragePolicyID instead of restoring an empty value.
	// +optional
	PreviousVAC string `json:"previousVAC,omitempty"`
	// TargetVAC is the VAC of toStoragePolicyID.
	// +optional
	TargetVAC string `json:"targetVAC,omitempty"`
	// ComplianceStatus is the SPBM compliance of the volume against its CNS policy at scan time:
	// compliant, nonCompliant, outOfDate, unknown or notApplicable. Informational only: it never
	// changes the outcome of the item.
	// +optional
	ComplianceStatus string `json:"complianceStatus,omitempty"`
	// GuestCluster is the VKS cluster name, for VKS-backed PVCs only. Set means the item is
	// applied through the pvCSI hint instead of a direct patch.
	// +optional
	GuestCluster string `json:"guestCluster,omitempty"`
	// GuestClusterID is the VKS cluster UID.
	// +optional
	GuestClusterID string `json:"guestClusterID,omitempty"`
	// GuestPVCUID identifies the guest claim observed in CnsVolumeMetadata at scan time.
	// +optional
	GuestPVCUID string `json:"guestPVCUID,omitempty"`
}

// CnsVolumePolicySyncItemStatus is the outcome of one item.
type CnsVolumePolicySyncItemStatus struct {
	State VolumeSyncState `json:"state"`
	// Reason is a fixed CamelCase word from AllowedReasons for the state.
	// +kubebuilder:validation:MaxLength=64
	// +optional
	Reason string `json:"reason,omitempty"`
	// Message gives the details, for example the text of a webhook denial. Writers cut it with
	// TruncateMessage, because a longer value makes the whole item write fail.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	Message string `json:"message,omitempty"`
	// HintWrittenTime is when the hint was written, for VKS-backed items. It drives
	// guestTimeoutMinutes.
	// +optional
	HintWrittenTime *metav1.Time `json:"hintWrittenTime,omitempty"`
	// ModifyRequestedTime is when the change was requested. It drives modifyWaitMinutes.
	// +optional
	ModifyRequestedTime *metav1.Time `json:"modifyRequestedTime,omitempty"`
	// LastTransitionTime is when the item entered its current state. Writers must set it
	// when creating the item and whenever its state changes. The CRD rejects a zero timestamp.
	LastTransitionTime metav1.Time `json:"lastTransitionTime"`
	// GuestPVCNamespace and GuestPVCName identify the guest PVC behind a VKS-backed Supervisor
	// PVC. The scan reads the guest-cluster-pvc annotation and requires matching
	// CnsVolumeMetadata for a planned guest item. The spec pins the claim UID.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	GuestPVCNamespace string `json:"guestPVCNamespace,omitempty"`
	// +kubebuilder:validation:MaxLength=253
	// +optional
	GuestPVCName string `json:"guestPVCName,omitempty"`
}

// CnsVolumePolicySyncItem is the plan and the result for one PVC that is not in sync. It is a
// child of a CnsVolumePolicySync: it is owned by it, and deleting the sweep deletes its items.
//
// The item deliberately has no status subresource. The state label and status.state have to
// change together, and the scan creates the item with its first state; both are one write when
// status is part of the main resource. Users only ever read items.
//
// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +k8s:openapi-gen=true
// +kubebuilder:object:root=true
// +kubebuilder:resource:path=cnsvolumepolicysyncitems,scope=Namespaced,shortName=cnsvpsitem
// +kubebuilder:printcolumn:name="PVC",type=string,JSONPath=`.spec.pvcName`
// +kubebuilder:printcolumn:name="Guest Cluster",type=string,JSONPath=`.spec.guestCluster`,priority=1
// +kubebuilder:printcolumn:name="Guest NS",type=string,JSONPath=`.status.guestPVCNamespace`,priority=1
// +kubebuilder:printcolumn:name="Guest PVC",type=string,JSONPath=`.status.guestPVCName`
// +kubebuilder:printcolumn:name="Target VAC",type=string,JSONPath=`.spec.targetVAC`
// +kubebuilder:printcolumn:name="State",type=string,JSONPath=`.status.state`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.reason`
type CnsVolumePolicySyncItem struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:Required
	Spec CnsVolumePolicySyncItemSpec `json:"spec"`
	// +kubebuilder:validation:Required
	Status CnsVolumePolicySyncItemStatus `json:"status"`
}

// CnsVolumePolicySyncItemList contains a list of CnsVolumePolicySyncItem.
//
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +kubebuilder:object:root=true
type CnsVolumePolicySyncItemList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []CnsVolumePolicySyncItem `json:"items"`
}

// ItemName returns the deterministic name of the item for a PVC: <syncUID>-<pvcUID>, 73
// characters for two UUIDs. Deterministic names make the scan idempotent: AlreadyExists means
// this sweep already created the item. The name is built from the sweep's UID, not its name, so a
// sweep that is deleted and recreated with the same name never collides with the old sweep's
// items while the garbage collector is still removing them.
func ItemName(syncUID, pvcUID string) string {
	return syncUID + "-" + pvcUID
}

// MaxMessageLength is the CRD limit of status.message, in characters.
const MaxMessageLength = 1024

// TruncateMessage cuts s to MaxMessageLength characters (not bytes, as the API server counts),
// so a long webhook denial or guest message never makes an item write fail.
func TruncateMessage(s string) string {
	if utf8.RuneCountInString(s) <= MaxMessageLength {
		return s
	}
	const ellipsis = "..."
	r := []rune(s)
	return string(r[:MaxMessageLength-len(ellipsis)]) + ellipsis
}
