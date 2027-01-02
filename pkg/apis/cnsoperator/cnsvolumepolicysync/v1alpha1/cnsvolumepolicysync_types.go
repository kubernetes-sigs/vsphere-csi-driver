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
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// LabelSync is set on every CnsVolumePolicySyncItem to the name of its parent
	// CnsVolumePolicySync, so an admin can list a sweep's items with a label selector. A sweep
	// that is deleted and recreated with the same name has the same value, and the old items
	// linger until the garbage collector removes them, so the controller must not use this label:
	// it selects by sweep UID.
	LabelSync = "cns.vmware.com/volume-policy-sync"
	// LabelSyncUID is set on every CnsVolumePolicySyncItem to the UID of its parent
	// CnsVolumePolicySync. The controller uses the label for tracking and the immutable
	// spec.syncUID for retirement during deletion, even if the label has been lost.
	LabelSyncUID = "cns.vmware.com/volume-policy-sync-uid"
	// LabelState is set on every CnsVolumePolicySyncItem to status.state. It is written in the
	// same update as the status, so it never disagrees with it.
	LabelState = "cns.vmware.com/volume-policy-sync-state"
	// LabelGuestCluster is set on the items of VKS-backed PVCs to spec.guestCluster.
	LabelGuestCluster = "cns.vmware.com/guest-cluster"
)

// SyncPhase is the phase of a CnsVolumePolicySync.
// +kubebuilder:validation:Enum=Pending;Scanning;Modifying;Completed;Failed
type SyncPhase string

const (
	// SyncPhasePending means the sweep is waiting for another sweep to finish (singleton rule).
	SyncPhasePending SyncPhase = "Pending"
	// SyncPhaseScanning means the controller is comparing CNS with the PVCs and creating items.
	SyncPhaseScanning SyncPhase = "Scanning"
	// SyncPhaseModifying means the scan is done and the planned changes are being applied.
	SyncPhaseModifying SyncPhase = "Modifying"
	// SyncPhaseCompleted means every item reached a final state (VolumeSyncState.IsFinal): a
	// terminal state, or Planned in a dry run. It is used even when some items Failed: per-volume
	// failures are reported on the items, not on the sweep.
	SyncPhaseCompleted SyncPhase = "Completed"
	// SyncPhaseFailed is only for sweep-level errors, such as an invalid spec or a CNS query
	// that keeps failing.
	SyncPhaseFailed SyncPhase = "Failed"
)

// IsTerminal reports whether a sweep in this phase is never reconciled again.
func (p SyncPhase) IsTerminal() bool {
	return p == SyncPhaseCompleted || p == SyncPhaseFailed
}

const (
	// ConditionScanComplete is True once every item of the sweep has been created.
	ConditionScanComplete = "ScanComplete"
	// ConditionInventoryAmbiguous stays True once the sweep has seen more items than
	// the completed scan accounts for, even if some items disappear during retirement.
	ConditionInventoryAmbiguous = "InventoryAmbiguous"
	// ConditionReady summarizes the sweep. It is False while the sweep is running or queued and
	// True when the sweep is Completed (for a dry run: once the scan is done).
	ConditionReady = "Ready"

	// ReasonScanned is the reason of ScanComplete=True.
	ReasonScanned = "Scanned"
	// ReasonScanning is the reason of ScanComplete=False.
	ReasonScanning = "Scanning"
	// ReasonAnotherSyncInProgress is the reason of Ready=False while the sweep is queued behind
	// another sweep.
	ReasonAnotherSyncInProgress = "AnotherSyncInProgress"
	// ReasonModifying is the reason of Ready=False while changes are being applied.
	ReasonModifying = "Modifying"
	// ReasonCompleted is the reason of Ready=True.
	ReasonCompleted = "Completed"
	// ReasonInvalidSpec is the reason of Ready=False on a Failed sweep whose spec cannot be used.
	ReasonInvalidSpec = "InvalidSpec"
	// ReasonScanFailed is the reason of Ready=False on a Failed sweep whose scan kept failing.
	ReasonScanFailed = "ScanFailed"
	// ReasonItemsMissing records a mismatch with the completed scan, including during retirement.
	ReasonItemsMissing = "ItemsMissing"
	// ReasonExcessItems means the original set of scanned items cannot be identified.
	ReasonExcessItems = "ExcessItems"
)

// CnsVolumePolicySyncSpec selects what one sweep covers and how it runs. The spec is immutable:
// a sweep runs once, and to sweep again a new CnsVolumePolicySync is created.
// Defaults give omitted and zero-valued selectors the same representation after a typed
// client round trip, so metadata-only updates can pass the whole-spec equality check.
//
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable"
// +kubebuilder:validation:XValidation:rule="(has(self.allVolumes) && self.allVolumes) != (has(self.volumeIDs) && size(self.volumeIDs) > 0)",message="set exactly one of allVolumes=true or a non-empty volumeIDs"
type CnsVolumePolicySyncSpec struct {
	// DryRun computes and reports the plan without patching or annotating any PVC. Its items
	// stay Planned, and the sweep is Completed once the scan is done. It is always stored, also
	// when false, so the DryRun printer column never shows <none>.
	// +kubebuilder:default=false
	// +optional
	DryRun bool `json:"dryRun"`

	// AllVolumes sweeps every PVC in the Supervisor. Set it to true explicitly and leave
	// VolumeIDs empty to select all volumes.
	// +kubebuilder:default=false
	// +optional
	AllVolumes bool `json:"allVolumes,omitempty"`

	// VolumeIDs limits the sweep to these CNS volume IDs (FCD IDs), for example the volumes that
	// were just batch-relocated. An ID cannot be empty or contain whitespace. The controller
	// lower-cases and de-duplicates the list.
	// IDs that match no bound PVC in this Supervisor are reported in status.unmatchedVolumeIDs;
	// they are not errors. These are Supervisor-side FCD IDs: a VKS guest PVC is covered by
	// listing the FCD ID of its Supervisor PVC.
	//
	// At most 1000 IDs. A vSphere batch relocate moves at most 200 volumes, so one CR covers
	// five full batch relocates, and 1000 UUIDs are about 39 KB, which keeps the CR well below
	// the kubectl last-applied-configuration annotation limit (256 KiB) and the 1.5 MiB request
	// limit. For more volumes, create several CRs; they run one after another.
	// +kubebuilder:default={}
	// +kubebuilder:validation:MaxItems=1000
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=64
	// +kubebuilder:validation:items:Pattern=`^\S+$`
	// +listType=atomic
	// +optional
	VolumeIDs []string `json:"volumeIDs,omitempty"`

	// MaxConcurrentModifications bounds how many PVC VAC changes are in flight at once. Each one
	// creates a Mobility VolumeMigration and a CNS workflow. It limits concurrency, not the size
	// of the sweep. Supervisor PVCs and VKS-backed PVCs share this one window.
	// +kubebuilder:default=10
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=200
	// +optional
	MaxConcurrentModifications int32 `json:"maxConcurrentModifications,omitempty"`

	// GuestTimeoutMinutes is how long an item can wait for pvCSI in AwaitingGuest.
	// On timeout the item fails and withdraws the request. At most one week.
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=5
	// +kubebuilder:validation:Maximum=10080
	// +optional
	GuestTimeoutMinutes int32 `json:"guestTimeoutMinutes,omitempty"`

	// ModifyWaitMinutes is how long an item may stay InProgress (the VAC change was requested)
	// before the sweep stops waiting for it. The item then becomes Unresolved / StillWaiting and
	// frees its concurrency slot. The PVC is not touched again and the change may still finish
	// through the normal VAC flow. At most one week, so the value always fits a time.Duration.
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=5
	// +kubebuilder:validation:Maximum=10080
	// +optional
	ModifyWaitMinutes int32 `json:"modifyWaitMinutes,omitempty"`

	// TTLSecondsAfterFinished deletes the CR (and, through ownerReferences, its items) this many
	// seconds after status.completionTime, once the phase is Completed or Failed. Unset keeps the
	// CR until someone deletes it.
	// +kubebuilder:validation:Minimum=0
	// +optional
	TTLSecondsAfterFinished *int32 `json:"ttlSecondsAfterFinished,omitempty"`
}

// SyncSummary puts every scanned PVC in exactly one bucket:
//
//	scanned = inSync + planned + inProgress + succeeded + failed + skipped + unresolved
//
// unmatched is outside that sum: it counts listed volumeIDs that have no PVC, so there was
// nothing to scan.
type SyncSummary struct {
	// Scanned is the number of PVCs in scope: all PVCs, or those matching spec.volumeIDs.
	Scanned int32 `json:"scanned"`
	// InSync is the number of PVCs already on the CNS policy. No item is created for them.
	InSync int32 `json:"inSync"`
	// Planned is the number of items not started yet (in a dry run: the ones that would change).
	Planned int32 `json:"planned"`
	// InProgress is the number of items with a change requested, including AwaitingGuest.
	InProgress int32 `json:"inProgress"`
	// Succeeded is the number of PVCs now on the target VAC.
	Succeeded int32 `json:"succeeded"`
	// Failed is the number of items whose change was attempted and did not complete.
	Failed int32 `json:"failed"`
	// Skipped is the number of PVCs that were not touched. The item says why.
	Skipped int32 `json:"skipped"`
	// Unresolved counts changes the sweep stopped waiting for and items missing after the scan.
	// Requested changes may still finish.
	Unresolved int32 `json:"unresolved"`
	// Unmatched is the number of listed volumeIDs with no bound PVC in this Supervisor.
	// +optional
	Unmatched int32 `json:"unmatched,omitempty"`
}

// GuestClusterRef has the same buckets as SyncSummary (minus inSync) for the VKS-backed PVCs of
// one VKS cluster. Its counts are also included in the summary.
type GuestClusterRef struct {
	// Name is the VKS cluster name.
	Name string `json:"name"`
	// Namespace is the Supervisor namespace of the VKS cluster.
	Namespace  string `json:"namespace"`
	Planned    int32  `json:"planned"`
	InProgress int32  `json:"inProgress"`
	Succeeded  int32  `json:"succeeded"`
	// Failed includes GuestNotResponding and GuestOptedOut.
	Failed     int32 `json:"failed"`
	Skipped    int32 `json:"skipped"`
	Unresolved int32 `json:"unresolved"`
}

// CnsVolumePolicySyncStatus holds only bounded data: phase, counts, conditions, a bounded
// guest-cluster list and a bounded unmatched-ID list. Per-volume results live in
// CnsVolumePolicySyncItem objects, never here, so the status stays a few tens of KB no matter
// how many PVCs the sweep touches.
type CnsVolumePolicySyncStatus struct {
	// +optional
	Phase SyncPhase `json:"phase,omitempty"`
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`
	// Summary counts items by status.state. If the sweep fails with ItemsMissing, each
	// missing item also counts toward unresolved.
	// +optional
	Summary SyncSummary `json:"summary,omitempty"`
	// GuestClusters has one entry per VKS cluster that owns items of this sweep (not per PVC).
	// +kubebuilder:validation:MaxItems=256
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	// +optional
	GuestClusters []GuestClusterRef `json:"guestClusters,omitempty"`
	// GuestClustersTruncated is true when more than 256 VKS clusters own items of this sweep and
	// guestClusters lists only the first 256.
	// +optional
	GuestClustersTruncated bool `json:"guestClustersTruncated,omitempty"`
	// UnmatchedVolumeIDs lists the requested IDs that match no bound PVC in this Supervisor
	// (another cluster's volume, a deleted PVC, a typo, an FCD that was never registered). No
	// item is created for them, because there is no namespace to put it in. It is never longer
	// than spec.volumeIDs.
	// +kubebuilder:validation:MaxItems=1000
	// +listType=atomic
	// +optional
	UnmatchedVolumeIDs []string `json:"unmatchedVolumeIDs,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// CnsVolumePolicySync is a one-shot sweep that brings the PVCs of detached volumes that were
// batch-relocated to a new storage policy in line with the real CNS policy, by setting each
// PVC's VolumeAttributesClass to the one of that policy. Everything after that is the existing
// VAC / ModifyVolume flow.
//
// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +k8s:openapi-gen=true
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:path=cnsvolumepolicysyncs,scope=Cluster,shortName=cnsvps
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="DryRun",type=boolean,JSONPath=`.spec.dryRun`
// +kubebuilder:printcolumn:name="Scanned",type=integer,JSONPath=`.status.summary.scanned`
// +kubebuilder:printcolumn:name="InProgress",type=integer,JSONPath=`.status.summary.inProgress`
// +kubebuilder:printcolumn:name="Succeeded",type=integer,JSONPath=`.status.summary.succeeded`
// +kubebuilder:printcolumn:name="Failed",type=integer,JSONPath=`.status.summary.failed`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 63",message="name must be at most 63 characters"
type CnsVolumePolicySync struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:Required
	Spec   CnsVolumePolicySyncSpec   `json:"spec"`
	Status CnsVolumePolicySyncStatus `json:"status,omitempty"`
}

// IsAborting reports whether a sweep must finish retiring items before it can fail.
func (s *CnsVolumePolicySync) IsAborting() bool {
	ready := meta.FindStatusCondition(s.Status.Conditions, ConditionReady)
	return !s.Status.Phase.IsTerminal() && ready != nil && ready.Status == metav1.ConditionFalse &&
		ready.Reason == ReasonItemsMissing
}

// AllowsModification reports whether a live sweep is accepting work. Callers
// must separately verify that its UID matches the request.
func (s *CnsVolumePolicySync) AllowsModification() bool {
	return s.DeletionTimestamp.IsZero() && !s.Spec.DryRun && s.Status.Phase == SyncPhaseModifying &&
		meta.IsStatusConditionTrue(s.Status.Conditions, ConditionScanComplete) && !s.IsAborting()
}

// CnsVolumePolicySyncList contains a list of CnsVolumePolicySync.
//
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +kubebuilder:object:root=true
type CnsVolumePolicySyncList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []CnsVolumePolicySync `json:"items"`
}
