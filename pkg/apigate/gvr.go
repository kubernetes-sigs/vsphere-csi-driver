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

// Package apigate holds the list of external CRD versions the CSI controller
// depends on and a Wait function that blocks until all of them are usable.
//
// Every external GroupVersionResource used by the driver is declared once in
// this package, so a test can tell which versions the code relies on.
package apigate

import (
	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	snapshotmetadatav1beta1 "github.com/kubernetes-csi/external-snapshot-metadata/client/apis/snapshotmetadataservice/v1beta1"
	vmoperatorv1alpha2 "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	vmoperatorv1alpha5 "github.com/vmware-tanzu/vm-operator/api/v1alpha5"
	vmoperatorv1alpha6 "github.com/vmware-tanzu/vm-operator/api/v1alpha6"
	byokv1 "github.com/vmware-tanzu/vm-operator/external/byok/api/v1alpha1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ccV1beta2 "sigs.k8s.io/cluster-api/api/core/v1beta2"

	cbtconfigv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cbtconfig/v1alpha1"
	storagepolicyv1alpha3 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagepolicy/v1alpha3"
	sqperiodicsyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagequotaperiodicsync/v1alpha1"
	filevolume "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/filevolume"
)

const (
	groupCNS          = "cns.vmware.com"
	groupTopology     = "topology.tanzu.vmware.com"
	groupNSXCRD       = "crd.nsx.vmware.com"
	groupNSX          = "nsx.vmware.com"
	groupVMwareLegacy = "vmware.com"
	groupNetOperator  = "netoperator.vmware.com"
	groupMobility     = "mobility-operator.vmware.com"
	groupVirtualNode  = "virtualnode.vmware.com"
	groupPrivateIaaS  = "private.iaas.vmware.com"
	groupAddons       = "addons.kubernetes.vmware.com"
)

// Storage policy quota resources served by the storage-policy-quota Addon.
var (
	// StoragePolicyQuotasV1alpha2GVR is the v1alpha2 StoragePolicyQuota resource.
	StoragePolicyQuotasV1alpha2GVR = schema.GroupVersionResource{
		Group: groupCNS, Version: "v1alpha2", Resource: "storagepolicyquotas"}
	// StoragePolicyQuotasV1alpha3GVR is the v1alpha3 StoragePolicyQuota resource, the SPQ storage version.
	StoragePolicyQuotasV1alpha3GVR = storagepolicyv1alpha3.GroupVersion.WithResource("storagepolicyquotas")
	// StoragePolicyReservationsV1alpha2GVR is the v1alpha2 StoragePolicyReservation resource.
	StoragePolicyReservationsV1alpha2GVR = schema.GroupVersionResource{
		Group: groupCNS, Version: "v1alpha2", Resource: "storagepolicyreservations"}
	// StoragePolicyUsagesV1alpha3GVR is the v1alpha3 StoragePolicyUsage resource.
	StoragePolicyUsagesV1alpha3GVR = storagepolicyv1alpha3.GroupVersion.WithResource("storagepolicyusages")
	// StorageQuotaPeriodicSyncsV1alpha1GVR is the v1alpha1 StorageQuotaPeriodicSync resource.
	StorageQuotaPeriodicSyncsV1alpha1GVR = sqperiodicsyncv1alpha1.GroupVersion.WithResource("storagequotaperiodicsyncs")
)

// Topology resources served by supervisor-apis.
var (
	// ZonesGVR is the Zone resource.
	ZonesGVR = schema.GroupVersionResource{
		Group: groupTopology, Version: "v1alpha1", Resource: "zones"}
	// AvailabilityZonesGVR is the AvailabilityZone resource.
	AvailabilityZonesGVR = schema.GroupVersionResource{
		Group: groupTopology, Version: "v1alpha1", Resource: "availabilityzones"}
)

// Resources served by vm-operator.
var (
	// VirtualMachinesV1alpha2GVR is the v1alpha2 VirtualMachine resource.
	VirtualMachinesV1alpha2GVR = vmoperatorv1alpha2.GroupVersion.WithResource("virtualmachines")
	// VirtualMachinesV1alpha5GVR is the v1alpha5 VirtualMachine resource.
	VirtualMachinesV1alpha5GVR = vmoperatorv1alpha5.GroupVersion.WithResource("virtualmachines")
	// VirtualMachinesV1alpha6GVR is the v1alpha6 VirtualMachine resource.
	VirtualMachinesV1alpha6GVR = vmoperatorv1alpha6.GroupVersion.WithResource("virtualmachines")
	// VirtualMachineSnapshotsV1alpha5GVR is the v1alpha5 VirtualMachineSnapshot resource.
	VirtualMachineSnapshotsV1alpha5GVR = vmoperatorv1alpha5.GroupVersion.WithResource("virtualmachinesnapshots")
	// EncryptionClassesV1alpha1GVR is the v1alpha1 EncryptionClass resource.
	EncryptionClassesV1alpha1GVR = byokv1.GroupVersion.WithResource("encryptionclasses")
)

// CertificatesV1GVR is the cert-manager Certificate resource.
var CertificatesV1GVR = certmanagerv1.SchemeGroupVersion.WithResource("certificates")

// ClustersV1beta2GVR is the Cluster API Cluster resource.
var ClustersV1beta2GVR = ccV1beta2.GroupVersion.WithResource("clusters")

// Resources whose presence depends on the Supervisor network provider. The code
// that uses them handles a missing CRD itself, so they are never required.
var (
	// VirtualNetworksGVR is the NCP VirtualNetwork resource.
	VirtualNetworksGVR = schema.GroupVersionResource{
		Group: groupVMwareLegacy, Version: "v1alpha1", Resource: "virtualnetworks"}
	// NetworkInfosGVR is the NSX NetworkInfo resource.
	NetworkInfosGVR = schema.GroupVersionResource{
		Group: groupNSXCRD, Version: "v1alpha1", Resource: "networkinfos"}
	// NamespaceNetworkInfosGVR is the NSX NamespaceNetworkInfo resource.
	NamespaceNetworkInfosGVR = schema.GroupVersionResource{
		Group: groupNSX, Version: "v1alpha1", Resource: "namespacenetworkinfos"}
	// VPCNetworkConfigurationsGVR is the NSX VPCNetworkConfiguration resource.
	VPCNetworkConfigurationsGVR = schema.GroupVersionResource{
		Group: groupNSXCRD, Version: "v1alpha1", Resource: "vpcnetworkconfigurations"}
	// NetworkSettingsGVR is the net-operator NetworkSettings resource.
	NetworkSettingsGVR = schema.GroupVersionResource{
		Group: groupNetOperator, Version: "v1alpha1", Resource: "networksettings"}
)

// Resources served by mobility-operator.
var (
	// VirtualMachineInfraMigrationsGVR is the VirtualMachineInfraMigration resource.
	VirtualMachineInfraMigrationsGVR = schema.GroupVersionResource{
		Group: groupMobility, Version: "v1alpha4", Resource: "virtualmachineinframigrations"}
	// VolumeMigrationsGVR is the VolumeMigration resource.
	VolumeMigrationsGVR = schema.GroupVersionResource{
		Group: groupMobility, Version: "v1alpha4", Resource: "volumemigrations"}
	// StoragePolicyChangesGVR is the StoragePolicyChange resource.
	StoragePolicyChangesGVR = schema.GroupVersionResource{
		Group: groupMobility, Version: "v1alpha4", Resource: "storagepolicychanges"}
)

// Resources whose CRD is registered only when a capability is enabled. The code
// that uses them checks the capability first, so they are never required.
var (
	// FileVolumesGVR is the FileVolume resource of the file volume service.
	FileVolumesGVR = filevolume.SchemeGroupVersion.WithResource("filevolumes")
	// FileVolumeServicesGVR is the FileVolumeService resource of the file volume service.
	FileVolumeServicesGVR = filevolume.SchemeGroupVersion.WithResource("filevolumeservices")
	// NodeMappingsGVR is the NodeMapping resource used by PodVM v2.
	NodeMappingsGVR = schema.GroupVersionResource{
		Group: groupVirtualNode, Version: "v1alpha1", Resource: "nodemappings"}
	// PodVMPlacementsGVR is the PodVMPlacement resource used by PodVM v2.
	PodVMPlacementsGVR = schema.GroupVersionResource{
		Group: groupPrivateIaaS, Version: "v1alpha1", Resource: "podvmplacements"}
	// ConfigExportsGVR is the addon framework ConfigExport resource.
	ConfigExportsGVR = schema.GroupVersionResource{
		Group: groupAddons, Version: "v1alpha1", Resource: "configexports"}
)

// Kinds that are watched or written as unstructured objects.
var (
	// ConfigExportGVK is the kind of ConfigExportsGVR.
	ConfigExportGVK = ConfigExportsGVR.GroupVersion().WithKind("ConfigExport")
	// ZoneGVK is the kind of ZonesGVR.
	ZoneGVK = ZonesGVR.GroupVersion().WithKind("Zone")
	// AvailabilityZoneGVK is the kind of AvailabilityZonesGVR.
	AvailabilityZoneGVK = AvailabilityZonesGVR.GroupVersion().WithKind("AvailabilityZone")
)

// Resources of the data protection and snapshot metadata features, which are
// registered only when the backup API capability is enabled.
var (
	// CBTConfigsGVR is the CBTConfig resource.
	CBTConfigsGVR = cbtconfigv1alpha1.GroupVersion.WithResource("cbtconfigs")
	// SnapshotMetadataServicesGVR is the SnapshotMetadataService resource.
	SnapshotMetadataServicesGVR = snapshotmetadatav1beta1.SchemeGroupVersion.WithResource("snapshotmetadataservices")
)
