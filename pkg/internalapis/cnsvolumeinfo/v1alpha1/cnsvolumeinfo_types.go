/*
Copyright 2022 The Kubernetes Authors.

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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// CRDSingular represents the singular name of CNSVolumeInfo CRD.
	CRDSingular = "cnsvolumeinfo"
)

// CNSVolumeInfoSpec defines the desired state of CNSVolumeInfo
type CNSVolumeInfoSpec struct {

	// VolumeID is the FCD ID obtained from creating volume using CNS API.
	VolumeID string `json:"volumeID"`

	// Namespace of the PersistentVolumeClaim.
	Namespace string `json:"namespace,omitempty"`

	// vCenterServer is the IP/FQDN of the vCenter host on which the CNS volume is accessible.
	VCenterServer string `json:"vCenterServer"`

	// ID of the storage policy
	StoragePolicyID string `json:"storagePolicyID,omitempty"`

	// K8sCompliantName is the K8s-compliant name derived from storage policy name to ensure
	// unique identification across multiple vCenters.
	K8sCompliantName string `json:"k8sCompliantName,omitempty"`

	// Name of the storage class
	StorageClassName string `json:"storageClassName,omitempty"`

	// VolumeAttributeClassName is the name of the K8s volume attributes class.
	VolumeAttributeClassName string `json:"volumeAttributeClassName,omitempty"`

	// Capacity stores the current capacity of the PersistentVolume this volume represents.
	Capacity *resource.Quantity `json:"capacity,omitempty"`

	// ValidAggregatedSnapshotSize defines if the presented AggregatedSnapshotSize is valid.
	ValidAggregatedSnapshotSize bool `json:"validaggregatedsnapshotsize"`

	// AggregatedSnapshotSize stores the aggregate snapshot size for volume.
	AggregatedSnapshotSize *resource.Quantity `json:"aggregatedsnapshotsize,omitempty"`

	// SharedCapacity is the volume's share of the blocks that a linked clone has in common with a parent
	// chain that is not an FCD, as reported by CNS. It counts against quota in addition to Capacity.
	// Nil means that CNS has not reported it, which is not the same as zero.
	SharedCapacity *resource.Quantity `json:"sharedcapacity,omitempty"`

	// These are Zones of the volume post provisioning.
	Zones []string `json:"zones"`

	// Associated time stamp of the create or delete snapshot task completion.
	// This is used to ordering concurrent snapshots on same volume.
	SnapshotLatestOperationCompleteTime metav1.Time `json:"snapshotlatestoperationcompletetime"`

	// IsLinkedClone reports if the volume is linked clone volume
	IsLinkedClone bool `json:"isLinkedClone"`
}

const (
	// MigrationConditionInProgress indicates the migration is currently in progress
	MigrationConditionInProgress = "InProgress"

	// MigrationConditionInfeasible indicates the migration cannot be performed
	MigrationConditionInfeasible = "Infeasible"

	// MigrationConditionComplete indicates the migration has completed successfully
	MigrationConditionComplete = "Complete"
)

// CNSVolumeInfoStatus defines the observed state of CNSVolumeInfo
type CNSVolumeInfoStatus struct {
	// MigrationConditions describe the current conditions of the migration.
	//
	// Known condition types are:
	//
	// "InProgress"
	// "Infeasible"
	// "Complete"
	//
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MaxItems=8
	MigrationConditions []metav1.Condition `json:"migrationConditions,omitempty"`

	// MigrationTargetStoragePolicyID is the storage policy that the current
	// MigrationConditions apply to. The CSI Syncer writes it in the same status
	// patch as MigrationConditions, so ControllerModifyVolume can ignore a
	// condition left over from a previous modify to a different policy.
	// +optional
	MigrationTargetStoragePolicyID string `json:"migrationTargetStoragePolicyID,omitempty"`

	// Conditions describe the observed state of the volume, other than migration.
	//
	// Known condition types are:
	//
	// "SnapshotSizeRestored"
	//
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MaxItems=8
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

const (
	// ConditionSnapshotSizeRestored reports, on a CNSVolumeInfo created by a SnapService restore,
	// whether the snapshot size was copied from the CnsDeletedVolumeInfo of the volume.
	ConditionSnapshotSizeRestored = "SnapshotSizeRestored"

	// ReasonSeededFromDeletedVolumeInfo means the snapshot size was copied from a matching
	// CnsDeletedVolumeInfo.
	ReasonSeededFromDeletedVolumeInfo = "SeededFromDeletedVolumeInfo"

	// ReasonDeletedVolumeInfoNotFound means the restore found no CnsDeletedVolumeInfo for the volume.
	ReasonDeletedVolumeInfoNotFound = "DeletedVolumeInfoNotFound"

	// ReasonDeletedVolumeInfoNamespaceMismatch means the CnsDeletedVolumeInfo of the volume charges a
	// different namespace than the one the volume was restored into.
	ReasonDeletedVolumeInfoNamespaceMismatch = "DeletedVolumeInfoNamespaceMismatch"

	// ReasonMeasuredByCNS means the snapshot size was not copied at restore, and CNS has since
	// reported a valid value.
	ReasonMeasuredByCNS = "MeasuredByCNS"
)

const (
	// AnnSnapServiceRestore marks a CnsRegisterVolume, and the PV created from it, as a SnapService
	// restore. Only the value "true" marks a restore.
	AnnSnapServiceRestore = "protectionandrecovery.vmware.com/snapservice-restore"

	// AnnRestoredByCnsRegisterVolume records, on a restored PV and CNSVolumeInfo, the UID of the
	// CnsRegisterVolume that restored the volume.
	AnnRestoredByCnsRegisterVolume = "cns.vmware.com/restored-by-cnsregistervolume"

	// AnnRestoreNotProcessed marks a CnsRegisterVolume whose restore is not processed because another
	// CnsRegisterVolume restored the same volume. Its value is the UID of that CnsRegisterVolume.
	AnnRestoreNotProcessed = "cns.vmware.com/restore-not-processed"

	// SnapServiceFinalizer is the finalizer with which SnapService holds a protected volume's
	// CNSVolumeInfo until the deletion is recorded in a CnsDeletedVolumeInfo.
	SnapServiceFinalizer = "protectionandrecovery.vmware.com/snapservice-finalizer"
)

//+kubebuilder:object:root=true
//+kubebuilder:subresource:status

// CNSVolumeInfo is the Schema for the cnsvolumeinfoes API
type CNSVolumeInfo struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   CNSVolumeInfoSpec   `json:"spec"`
	Status CNSVolumeInfoStatus `json:"status,omitempty"`
}

//+kubebuilder:object:root=true

// CNSVolumeInfoList contains a list of CNSVolumeInfo
type CNSVolumeInfoList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []CNSVolumeInfo `json:"items"`
}

// GetConditions returns the list of conditions for the CNSVolumeInfo object.
// Implements the conditions.Getter interface.
func (in *CNSVolumeInfo) GetConditions() []metav1.Condition {
	return in.Status.MigrationConditions
}

// SetConditions sets the list of conditions for the CNSVolumeInfo object.
// Implements the conditions.Setter interface.
func (in *CNSVolumeInfo) SetConditions(conditions []metav1.Condition) {
	in.Status.MigrationConditions = conditions
}
