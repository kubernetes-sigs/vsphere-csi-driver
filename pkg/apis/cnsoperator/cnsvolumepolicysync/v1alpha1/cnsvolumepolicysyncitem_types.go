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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// VolumeSyncState is the state of one CnsVolumePolicySyncItem.
//
//	Supervisor PVC:  Planned -> InProgress -> Succeeded | Failed
//	VKS-backed PVC:  Planned -> AwaitingGuest -> InProgress -> Succeeded | Failed
//	                 AwaitingGuest -> Succeeded   (target reached before pvCSI's result)
//	                 AwaitingGuest -> Failed      (pvCSI reported Failed, or guest timeout)
//	InProgress -> Unresolved   (modifyWaitMinutes passed, or another writer changed the VAC)
//	Any non-terminal state -> Skipped   (scan, re-check before the change, or PVC deleted/replaced)
//
// Succeeded, Failed, Skipped and Unresolved are terminal: an item never leaves them.
//
// +kubebuilder:validation:Enum=Planned;AwaitingGuest;InProgress;Succeeded;Failed;Skipped;Unresolved
type VolumeSyncState string

const (
	// VolumeSyncStatePlanned means the PVC is out of sync, a target VAC was found, and nothing
	// has been changed yet. In a dry run every changeable PVC stays here.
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
	// VolumeSyncStateSkipped means the change was never attempted, or stopped before it was
	// requested. The PVC is untouched.
	VolumeSyncStateSkipped VolumeSyncState = "Skipped"
	// VolumeSyncStateUnresolved means the change was requested but the sweep stopped waiting for
	// it. Nothing failed: the PVC is not touched again and the change may still finish.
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
	ReasonGuestClusterUnavailable      = "GuestClusterUnavailable"
	ReasonAlreadyInSync                = "AlreadyInSync"
	ReasonPVCChanged                   = "PVCChanged"
	ReasonCNSPolicyChanged             = "CNSPolicyChanged"
	ReasonPVCReplaced                  = "PVCReplaced"
	ReasonPVCDeleted                   = "PVCDeleted"
	ReasonQuotaExceeded                = "QuotaExceeded"
	ReasonWebhookDenied                = "WebhookDenied"
	ReasonPatchFailed                  = "PatchFailed"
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
)

// AllowedReasons lists the reasons each state may carry. Planned, AwaitingGuest, InProgress and
// Succeeded carry none. The reasons are fixed CamelCase words; the details go in status.message.
//
// Attached and ModifyInProgress appear under both Skipped and Failed: Skipped means the
// Supervisor found the condition itself, Failed means pvCSI found it in the guest after the
// hint was written.
var AllowedReasons = map[VolumeSyncState][]string{
	VolumeSyncStateSkipped: {
		// At scan.
		ReasonVolumeNotFoundInCNS, ReasonFileVolume, ReasonVKSNodeVolume, ReasonAttached,
		ReasonManagedByStoragePolicyChange, ReasonModifyInProgress, ReasonNoVACForPolicy,
		ReasonAmbiguousVAC, ReasonPolicyNotAssignedToNamespace, ReasonUnknownEffectivePolicy,
		ReasonEncryptionPolicyMismatch, ReasonGuestClusterUnavailable,
		// At re-check, before the change is requested.
		ReasonAlreadyInSync, ReasonPVCChanged, ReasonCNSPolicyChanged, ReasonPVCReplaced,
		// Any time before a terminal state.
		ReasonPVCDeleted,
	},
	VolumeSyncStateFailed: {
		ReasonQuotaExceeded, ReasonWebhookDenied, ReasonPatchFailed, ReasonInfeasible,
		// VKS-backed only: the Supervisor's own, and what pvCSI reports.
		ReasonGuestNotResponding, ReasonInvalidSupervisorHint, ReasonStaleSupervisorHint,
		ReasonNoVACInGuest, ReasonAmbiguousVACInGuest, ReasonAttached, ReasonModifyInProgress,
		ReasonGuestOptedOut, ReasonGuestWebhookDenied,
	},
	VolumeSyncStateUnresolved: {ReasonStillWaiting, ReasonOvertaken},
}

// IsAllowedReason reports whether reason is valid for state. States that carry no reason only
// accept the empty string.
func IsAllowedReason(state VolumeSyncState, reason string) bool {
	allowed := AllowedReasons[state]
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
}

// CnsVolumePolicySyncItemStatus is the outcome of one item.
type CnsVolumePolicySyncItemStatus struct {
	State VolumeSyncState `json:"state"`
	// Reason is a fixed CamelCase word from AllowedReasons for the state.
	// +kubebuilder:validation:MaxLength=64
	// +optional
	Reason string `json:"reason,omitempty"`
	// Message gives the details, for example the text of a webhook denial.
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
	LastTransitionTime  metav1.Time  `json:"lastTransitionTime"`
	// GuestPVCNamespace and GuestPVCName identify the guest PVC behind a VKS-backed Supervisor
	// PVC. The scan copies them from the guest-cluster-pvc annotation when present; pvCSI reports
	// them in every result and the guest-reported value wins.
	// +optional
	GuestPVCNamespace string `json:"guestPVCNamespace,omitempty"`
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

// ItemName returns the deterministic name of the item for a PVC: <syncName>-<pvcUID>. The parent
// name is limited to 63 characters, so the result is at most 100. Deterministic names make the
// scan idempotent: AlreadyExists means the item was already created.
func ItemName(syncName, pvcUID string) string {
	return syncName + "-" + pvcUID
}
