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
//	Planned -> Failed          (the request could not be made)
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
	// VolumeSyncStateAwaitingGuest means the item is ready for the owning pvCSI to
	// process. It uses a concurrency slot.
	VolumeSyncStateAwaitingGuest VolumeSyncState = "AwaitingGuest"
	// VolumeSyncStateInProgress means the controller recorded a native patch intent,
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
	ReasonStaleRequest                 = "StaleRequest"
	ReasonNoVACInGuest                 = "NoVACInGuest"
	ReasonAmbiguousVACInGuest          = "AmbiguousVACInGuest"
	ReasonGuestOptedOut                = "GuestOptedOut"
	ReasonGuestWebhookDenied           = "GuestWebhookDenied"
	ReasonStillWaiting                 = "StillWaiting"
	ReasonOvertaken                    = "Overtaken"
)

// AllowedReasons lists the reasons each state may carry. It has a key for every state: Planned,
// AwaitingGuest, InProgress and Succeeded map to no reasons. The reasons are fixed CamelCase
// words; the details go in status.message.
//
// Attached and ModifyInProgress appear under both Skipped and Failed: Skipped means the
// Supervisor found the condition itself, Failed means pvCSI found it in the guest after the
// request was issued. PVCDeleted, PVCReplaced and SweepAborted are Skipped before the change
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
		ReasonQuotaExceeded, ReasonWebhookDenied, ReasonPatchFailed, ReasonRecheckFailed, ReasonInfeasible,
		// VKS-backed only: the Supervisor's own.
		ReasonGuestNotResponding,
		// VKS-backed only: what pvCSI reports (GuestFailureReasons).
		ReasonStaleRequest, ReasonNoVACInGuest,
		ReasonAmbiguousVACInGuest, ReasonAttached, ReasonModifyInProgress, ReasonGuestOptedOut,
		ReasonGuestWebhookDenied,
	},
	VolumeSyncStateUnresolved: {
		ReasonStillWaiting, ReasonOvertaken, ReasonPVCReplaced, ReasonPVCDeleted, ReasonSweepAborted,
	},
}

// GuestFailureReasons are the reasons pvCSI may put in status.guest when its phase
// is Failed. Keep this list in sync with the schema enum on GuestSyncStatus.Reason.
var GuestFailureReasons = []string{
	ReasonInfeasible, ReasonStaleRequest, ReasonNoVACInGuest, ReasonAmbiguousVACInGuest,
	ReasonAttached, ReasonModifyInProgress, ReasonGuestOptedOut, ReasonGuestWebhookDenied,
	ReasonQuotaExceeded,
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
	// GuestCluster is the name of the VKS cluster that owns the guest PVC.
	// +optional
	GuestCluster string `json:"guestCluster,omitempty"`
	// GuestClusterID is the VKS cluster UID.
	// +optional
	GuestClusterID string `json:"guestClusterID,omitempty"`
	// GuestPVCUID identifies the guest claim discovered by the Supervisor scan.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=36
	// +optional
	GuestPVCUID string `json:"guestPVCUID,omitempty"`
}

// CnsVolumePolicySyncItemStatus is the outcome of one item.
//
// +kubebuilder:validation:XValidation:rule="!has(self.guestRequestedTime) || self.guestRequestedTime > timestamp('0001-01-01T00:00:00Z')",message="guestRequestedTime must be nonzero"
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
	// NativePatch records the Supervisor PVC patch precondition and retry state.
	// +optional
	NativePatch *NativePatchStatus `json:"nativePatch,omitempty"`
	// GuestRequestedTime is when a VKS item entered AwaitingGuest, in UTC at second precision.
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:Pattern="^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$"
	// +optional
	GuestRequestedTime *metav1.Time `json:"guestRequestedTime,omitempty"`
	// ModifyRequestedTime is when the change was requested. It drives modifyWaitMinutes.
	// +optional
	ModifyRequestedTime *metav1.Time `json:"modifyRequestedTime,omitempty"`
	// LastTransitionTime is when the item entered its current state. Writers must set it
	// when creating the item and whenever its state changes. The CRD rejects a zero timestamp.
	LastTransitionTime metav1.Time `json:"lastTransitionTime"`
	// GuestPVCNamespace and GuestPVCName display the guest claim identified by the Supervisor scan.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	GuestPVCNamespace string `json:"guestPVCNamespace,omitempty"`
	// +kubebuilder:validation:MaxLength=253
	// +optional
	GuestPVCName string `json:"guestPVCName,omitempty"`
	// Guest is the response written by the owning pvCSI.
	// +optional
	Guest *GuestSyncStatus `json:"guest,omitempty"`
}

// NativePatchStatus is written by the Supervisor before patching a native PVC.
// A replay keeps the original PVC version even if the replay itself is rejected.
//
// +kubebuilder:validation:XValidation:rule="has(self.throttleAttempts) == has(self.notBefore)",message="throttleAttempts and notBefore must be set together"
// +kubebuilder:validation:XValidation:rule="!has(self.notBefore) || self.notBefore > timestamp('0001-01-01T00:00:00Z')",message="notBefore must be nonzero"
// +kubebuilder:validation:XValidation:rule="!has(self.conflicts) || (!has(self.throttleAttempts) && (!has(self.replayed) || !self.replayed))",message="conflicts require a fresh, unthrottled attempt"
type NativePatchStatus struct {
	// ResourceVersion is the PVC version required for this attempt.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	ResourceVersion string `json:"resourceVersion"`
	// Conflicts counts consecutive definite conflicts awaiting a fresh recheck.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=3
	// +optional
	Conflicts int32 `json:"conflicts,omitempty"`
	// Replayed means an earlier PATCH may still have succeeded.
	// +optional
	Replayed bool `json:"replayed,omitempty"`
	// ThrottleAttempts counts consecutive HTTP 429 responses.
	// +kubebuilder:validation:Minimum=1
	// +optional
	ThrottleAttempts int32 `json:"throttleAttempts,omitempty"`
	// NotBefore is the earliest retry after throttling, rounded up to a UTC second.
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:Pattern="^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$"
	// +optional
	NotBefore *metav1.Time `json:"notBefore,omitempty"`
}

// GuestSyncPhase identifies which part of a request the owning pvCSI has completed.
//
// +kubebuilder:validation:Enum=Prepared;Applied;Failed
type GuestSyncPhase string

const (
	// GuestSyncPhasePrepared records the guest patch preconditions before the write.
	GuestSyncPhasePrepared GuestSyncPhase = "Prepared"
	// GuestSyncPhaseApplied means the guest claim requests the target VAC.
	GuestSyncPhaseApplied GuestSyncPhase = "Applied"
	// GuestSyncPhaseFailed means the guest could not apply the request or observed its failure.
	GuestSyncPhaseFailed GuestSyncPhase = "Failed"
)

// GuestFailureReason is a failure that pvCSI can report.
//
// +kubebuilder:validation:MaxLength=64
// +kubebuilder:validation:Enum=Infeasible;StaleRequest;NoVACInGuest;AmbiguousVACInGuest;Attached;ModifyInProgress;GuestOptedOut;GuestWebhookDenied;QuotaExceeded
type GuestFailureReason string

// GuestSyncStatus records the guest-side outcome and the identities and preconditions
// frozen before the guest patch. A failure before preparation may omit those fields.
//
// +kubebuilder:validation:XValidation:rule="self.phase == 'Failed' || (has(self.pvUID) && has(self.pvcResourceVersion) && has(self.targetVAC) && has(self.targetVACUID))",message="Prepared and Applied require the guest PV UID, PVC resource version, target VAC and target VAC UID"
// +kubebuilder:validation:XValidation:rule="(self.phase == 'Failed') == has(self.reason)",message="reason is required only for Failed"
// +kubebuilder:validation:XValidation:rule="self.lastTransitionTime > timestamp('0001-01-01T00:00:00Z')",message="lastTransitionTime must be nonzero"
type GuestSyncStatus struct {
	Phase GuestSyncPhase `json:"phase"`
	// PVUID is the UID of the PV bound to the guest PVC.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=36
	// +optional
	PVUID string `json:"pvUID,omitempty"`
	// PVCResourceVersion is the guest PVC resource version before the patch.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	// +optional
	PVCResourceVersion string `json:"pvcResourceVersion,omitempty"`
	// PreviousVAC is the VAC requested before the guest patch. Empty means no VAC.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	PreviousVAC string `json:"previousVAC,omitempty"`
	// TargetVAC is the mapped VAC in the guest cluster.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	TargetVAC string `json:"targetVAC,omitempty"`
	// TargetVACUID identifies the guest VAC selected before the patch.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=36
	// +optional
	TargetVACUID string `json:"targetVACUID,omitempty"`
	// Reason is a GuestFailureReasons value.
	// +optional
	Reason GuestFailureReason `json:"reason,omitempty"`
	// Message is a diagnostic from pvCSI, limited by TruncateMessage.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	Message string `json:"message,omitempty"`
	// LastTransitionTime is when pvCSI entered the current guest phase, in UTC at second precision.
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:Pattern="^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$"
	LastTransitionTime metav1.Time `json:"lastTransitionTime"`
}

// CnsVolumePolicySyncItem is the plan and the result for one PVC that is not in sync. It is a
// child of a CnsVolumePolicySync: it is owned by it, and deleting the sweep deletes its items.
//
// The item deliberately has no status subresource. The state label and status.state have to
// change together, and the scan creates the item with its first state; both are one write when
// status is part of the main resource. pvCSI writes only status.guest.
//
// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +k8s:openapi-gen=true
// +kubebuilder:object:root=true
// +kubebuilder:selectablefield:JSONPath=".spec.syncUID"
// +kubebuilder:resource:path=cnsvolumepolicysyncitems,scope=Namespaced,shortName=cnsvpsitem
// +kubebuilder:validation:XValidation:rule="self.status.state != 'AwaitingGuest' || (has(self.spec.guestCluster) && size(self.spec.guestCluster) > 0 && has(self.spec.guestClusterID) && size(self.spec.guestClusterID) > 0 && has(self.spec.guestPVCUID) && has(self.status.guestRequestedTime))",message="AwaitingGuest requires the guest cluster name and ID, guest PVC UID and request time"
// +kubebuilder:validation:XValidation:rule="self.status.state != 'AwaitingGuest' || (has(self.spec.targetVAC) && size(self.spec.targetVAC) > 0 && has(self.spec.toStoragePolicyID) && size(self.spec.toStoragePolicyID) > 0)",message="AwaitingGuest requires the target VAC and storage policy ID"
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
