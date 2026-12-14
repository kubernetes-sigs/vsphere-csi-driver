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

package apigate

import (
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Check selects how a Requirement is verified.
type Check int

const (
	// ListCheck lists one object at the exact version. It proves the version is
	// served and, for versions that need conversion, that the webhook answers.
	ListCheck Check = iota
	// DiscoveryCheck only looks the resource up in API discovery. It is used for
	// versions served through a conversion webhook that CSI should not wait for.
	DiscoveryCheck
)

// String returns the name of the check for logs.
func (c Check) String() string {
	if c == DiscoveryCheck {
		return "discovery"
	}
	return "list"
}

// Requirement is one external CRD version the controller cannot work without.
type Requirement struct {
	// GVR is the resource and exact version that must be served.
	GVR schema.GroupVersionResource
	// Check selects how the version is verified.
	Check Check
	// Reason names the workflow that needs the resource. It appears in logs and Events.
	Reason string
	// Capability, when set, names a Supervisor capability that must be activated for the
	// resource to be required. While the capability is not activated, or the Capabilities
	// resource does not exist, the entry is skipped. It is empty for entries that are
	// always required.
	Capability string
}

// CapabilityCSIBackupAPI is the Supervisor capability that turns on the CSI backup API
// (change block tracking and the snapshot metadata service).
const CapabilityCSIBackupAPI = "supports_CSI_Backup_API"

// Requirements lists every external CRD version that must be usable before the
// controller starts. An entry without a Capability is always required. An entry
// with a Capability is required only while that capability is activated, and is
// skipped otherwise.
//
// A resource whose presence depends on the Supervisor type, or on a capability
// that has no entry here yet, is not listed. Neither is a resource from a package
// that is installed after CSI or that needs CSI's own CRDs to start: the gate would
// wait on a package that cannot become ready before CSI does. Such resources appear
// in the exceptions map of requirements_test.go instead, and the code that uses them
// handles a missing CRD itself.
var Requirements = []Requirement{
	{StoragePolicyQuotasV1alpha2GVR, ListCheck, "storage policy quota webhook and usage accounting", ""},
	{StoragePolicyQuotasV1alpha3GVR, ListCheck, "storage policy quota reconciliation", ""},
	{StoragePolicyReservationsV1alpha2GVR, ListCheck, "storage policy reservation handling", ""},
	{StoragePolicyUsagesV1alpha3GVR, ListCheck, "storage policy usage accounting", ""},
	{StorageQuotaPeriodicSyncsV1alpha1GVR, ListCheck, "storage quota periodic sync", ""},
	{ZonesGVR, ListCheck, "topology and zone-aware provisioning", ""},
	{AvailabilityZonesGVR, ListCheck, "topology and zone-aware provisioning", ""},
	{VirtualMachinesV1alpha2GVR, DiscoveryCheck, "volume attach and detach", ""},
	{VirtualMachinesV1alpha5GVR, DiscoveryCheck, "volume attach and detach", ""},
	{VirtualMachinesV1alpha6GVR, DiscoveryCheck, "disk mode of volumes added to VKS node virtual machines", ""},
	{VirtualMachineSnapshotsV1alpha5GVR, DiscoveryCheck, "virtual machine snapshot volume accounting", ""},
	{EncryptionClassesV1alpha1GVR, DiscoveryCheck, "encrypted volume provisioning", ""},
	{CertificatesV1GVR, DiscoveryCheck, "webhook and quota extension certificate cascade", ""},
	{CBTConfigsGVR, DiscoveryCheck, "change block tracking enablement", CapabilityCSIBackupAPI},
	{SnapshotMetadataServicesGVR, DiscoveryCheck, "snapshot metadata service endpoint publishing", CapabilityCSIBackupAPI},
}
