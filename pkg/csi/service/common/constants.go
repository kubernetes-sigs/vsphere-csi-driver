/*
Copyright 2019 The Kubernetes Authors.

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

package common

import "time"

const (
	// MbInBytes is the number of bytes in one mebibyte.
	MbInBytes = int64(1024 * 1024)

	// GbInBytes is the number of bytes in one gibibyte.
	GbInBytes = int64(1024 * 1024 * 1024)

	// DefaultGbDiskSize is the default disk size in gibibytes.
	// TODO: will make the DefaultGbDiskSize configurable in the future.
	DefaultGbDiskSize = int64(10)

	// DiskTypeBlockVolume is the value for PersistentVolume's attribute "type".
	DiskTypeBlockVolume = "vSphere CNS Block Volume"

	// DiskTypeFileVolume is the value for PersistentVolume's attribute "type".
	DiskTypeFileVolume = "vSphere CNS File Volume"

	// AttributeDiskType is a PersistentVolume's attribute.
	AttributeDiskType = "type"

	// LinkedClonePVCLabel indicates if the PVC is a linked clone
	LinkedClonePVCLabel = "linked-clone"

	// VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID is a PersistentVolume's attribute.
	VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID = "linked-clone-source-uid"

	// AttributeDatastoreURL represents URL of the datastore in the StorageClass.
	// For Example: DatastoreURL: "ds:///vmfs/volumes/5c9bb20e-009c1e46-4b85-0200483b2a97/".
	AttributeDatastoreURL = "datastoreurl"

	// AttributeStoragePolicyName represents name of the Storage Policy in the
	// Storage Class.
	// For Example: StoragePolicy: "vSAN Default Storage Policy".
	AttributeStoragePolicyName = "storagepolicyname"

	// AttributeStoragePolicyID represents Storage Policy Id in the Storage Classs.
	// For Example: StoragePolicyId: "251bce41-cb24-41df-b46b-7c75aed3c4ee".
	AttributeStoragePolicyID = "storagepolicyid"

	// AttributeK8sCompliantName represents the K8s-compliant name derived from the storage policy name.
	AttributeK8sCompliantName = "k8scompliantname"

	// AttributeSupervisorStorageClass represents name of the Storage Class.
	// For example: StorageClassName: "silver".
	AttributeSupervisorStorageClass = "svstorageclass"

	// AttributeStorageTopologyType is a storageClass parameter.
	// It represents a zonal or a crossZonal volume provisioning.
	// For example: StorageTopologyType: "zonal"
	AttributeStorageTopologyType = "storagetopologytype"

	// AttributeFsType represents filesystem type in the Storage Classs.
	// For Example: FsType: "ext4".
	AttributeFsType = "fstype"

	// AttributeStoragePool represents name of the StoragePool on which to place
	// the PVC. For example: StoragePool: "storagepool-vsandatastore".
	AttributeStoragePool = "storagepool"

	// AttributeHostLocal represents the presence of HostLocal functionality in
	// the given storage policy. For Example: HostLocal: "True".
	AttributeHostLocal = "hostlocal"

	// AttributeHostLocalPolicy is a CreateVolume parameter injected by the external
	// provisioner (as "hostLocalPolicy") when the requested StorageClass uses a
	// host-local storage policy. When set to "true" (and the supports_host_local_storage
	// capability is enabled), the WCP CSI controller provisions the volume against target
	// hosts supplied to CNS and builds PV node affinity from the host CNS selects. Using
	// this marker avoids a PBM lookup during provisioning. Stored lowercase to match the
	// case-insensitive parameter names received in CreateVolumeRequest.
	AttributeHostLocalPolicy = "hostlocalpolicy"

	// AnnHostLocalPolicy is "true" on StorageClasses and VolumeAttributesClasses
	// backed by a host-local storage policy.
	AnnHostLocalPolicy = "cns.vmware.com/hostLocalPolicy"

	// AttributePvName represents the name of the PV
	AttributePvName = "csi.storage.k8s.io/pv/name"

	// AttributePvcName represents the name of the PVC
	AttributePvcName = "csi.storage.k8s.io/pvc/name"

	// AttributePvcNamespace represents the namespace of the PVC
	AttributePvcNamespace = "csi.storage.k8s.io/pvc/namespace"

	// AttributeStorageClassName represents name of the Storage Class.
	AttributeStorageClassName = "csi.storage.k8s.io/sc/name"

	// StorageClassVsanFileServicePolicy is the supervisor StorageClass for vSAN file service (immediate binding).
	StorageClassVsanFileServicePolicy = "vsan-file-service-policy"
	// StorageClassVsanFileServicePolicyLateBinding is the supervisor StorageClass for vSAN file service (late binding).
	StorageClassVsanFileServicePolicyLateBinding = "vsan-file-service-policy-latebinding"

	// FVSVolumeIDPrefix is the CSI volume ID prefix for the FVS FileVolume CR workflow
	// (fv:<instance-namespace>:<filevolume-name>).
	FVSVolumeIDPrefix = "fv:"

	// GuestNFSVolumeIDPrefix is the prefix of the volume and snapshot IDs of guest-local NFS
	// volumes (guestnfs:<server>/<share>/<subdir>). Those volumes live entirely in the guest
	// cluster: they have no Supervisor PVC, so nothing keyed by the volume handle may be looked up
	// on, or created in, the Supervisor.
	GuestNFSVolumeIDPrefix = "guestnfs:"

	// AttributeIsLinkedClone represents if this is a linked clone request
	AttributeIsLinkedClone = "csi.vsphere.volume/fast-provisioning"

	// AttributeIsLinkedCloneKey represents if this is a linked clone request
	AttributeIsLinkedCloneKey = "csi.vsphere.k8s.io/linked-clone"

	// LinkedCloneCountLabel represents linkedclone count label
	LinkedCloneCountLabel = "csi.vsphere.volume/linked-clone-count"

	// HostMoidAnnotationKey represents the Node annotation key that has the value
	// of VC's ESX host moid of this node.
	HostMoidAnnotationKey = "vmware-system-esxi-node-moid"

	// Ext4FsType represents the default filesystem type for block volume.
	Ext4FsType = "ext4"

	// Ext3FsType represents the ext3 filesystem type for block volume.
	Ext3FsType = "ext3"

	// XFSType represents the xfs filesystem type for block volume.
	XFSType = "xfs"

	// NfsV4FsType represents nfs4 mount type.
	NfsV4FsType = "nfs4"

	// NTFSFsType represents ntfs
	NTFSFsType = "ntfs"

	// NfsFsType represents nfs mount type.
	NfsFsType = "nfs"

	// ProviderPrefix is the prefix used for the ProviderID set on the node.
	// Example: vsphere://4201794a-f26b-8914-d95a-edeb7ecc4a8f
	ProviderPrefix = "vsphere://"

	// AttributeFirstClassDiskUUID is the SCSI Disk Identifier.
	AttributeFirstClassDiskUUID = "diskUUID"

	// AttributeVmUUID is the vmUUID to which volume is attached to.
	AttributeVmUUID = "vmUUID"

	// AttributeVmMoRef and AttributeVCenterInstanceUUID identify the VM used at
	// attach time even when vCenter can no longer find it by UUID.
	AttributeVmMoRef             = "vmMoRef"
	AttributeVCenterInstanceUUID = "vCenterInstanceUUID"

	// AttributeFakeAttached is the flag that indicates if a volume is fake
	// attached.
	AttributeFakeAttached = "fake-attach"

	// BlockVolumeType is the VolumeType for CNS Volume.
	BlockVolumeType = "BLOCK"

	// FileVolumeType is the VolumeType for CNS File Share Volume.
	FileVolumeType = "FILE"

	// UnknownVolumeType is assigned to CNS volumes whose type couldn't be determined.
	UnknownVolumeType = "UNKNOWN"

	// Nfsv3AccessPointKey is the key for NFSv3 access point.
	Nfsv3AccessPointKey = "NFSv3"

	// Nfsv4AccessPointKey is the key for NFSv4 access point.
	Nfsv4AccessPointKey = "NFSv4.1"

	// Nfsv3ExportPathAnnotationKey specifies the NFSv3 export path annotation key on PVC
	Nfsv3ExportPathAnnotationKey = "csi.vsphere.exportpath.nfs3"

	// Nfsv4ExportPathAnnotationKey specifies the NFSv4.1 export path annotation key on PVC
	Nfsv4ExportPathAnnotationKey = "csi.vsphere.exportpath.nfs41"

	// FileStoreLabelKey is the label key set by the FVS controller on a FileVolume CR to identify the
	// backing vSAN file store. The same key is returned in the CreateVolume response VolumeContext so
	// external-provisioner can publish it as a label on the PVC. Users are not allowed to set this
	// label themselves on a dynamically provisioned PVC; that is enforced by a supervisor webhook.
	FileStoreLabelKey = "fvs.vcf.broadcom.com/file-store"

	// Nfsv4AccessPoint is the access point of file volume.
	Nfsv4AccessPoint = "Nfsv4AccessPoint"

	// MinSupportedVCenterMajor is the minimum, major version of vCenter
	// on which CNS is supported.
	MinSupportedVCenterMajor int = 6

	// MinSupportedVCenterMinor is the minimum, minor version of vCenter
	// on which CNS is supported.
	MinSupportedVCenterMinor int = 7

	// MinSupportedVCenterPatch is the minimum patch version of vCenter
	// on which CNS is supported.
	MinSupportedVCenterPatch int = 3

	// SnapshotSupportedVCenterMajor is the minimum major version of vCenter
	// on which Snapshot feature is supported.
	SnapshotSupportedVCenterMajor int = 7

	// SnapshotSupportedVCenterMinor is the minimum minor version of vCenter
	// on which Snapshot feature is supported.
	SnapshotSupportedVCenterMinor int = 0

	// SnapshotSupportedVCenterPatch is the minimum patch version of vCenter
	// on which Snapshot feature is supported.
	SnapshotSupportedVCenterPatch int = 3

	// VSphere67u3Version is the minimum vSphere version to use Vslm APIs
	// to support volume migration feature.
	VSphere67u3Version string = "6.7.3"

	// VSphere7Version is the maximum vSphere version to use Vslm APIs
	// to support volume migration feature.
	VSphere7Version string = "7.0.0"

	// VSphere8VersionMajorInt indicates the major version value in integer
	VSphere8VersionMajorInt int = 8

	// VSphere67u3lBuildInfo is the build number for vCenter in 6.7 Update 3l
	// GA bits.
	VSphere67u3lBuildInfo int = 17137327

	// VsanAffinityKey is the profile param key to indicate which node the FCD
	// should be affinitized to.
	VsanAffinityKey string = "VSAN/affinity/affinity"

	// VsanAffinityMandatory is the profile param key to turn on affinity of
	// the volume to a specific ESX host.
	VsanAffinityMandatory string = "VSAN/affinityMandatory/affinityMandatory"

	// VsanMigrateForDecom is the profile param key to set the migrate mode
	// for the volume.
	VsanMigrateForDecom string = "VSAN/migrateForDecom/migrateForDecom"

	// VsanDatastoreType is the string to identify datastore type as vsan.
	VsanDatastoreType string = "vsan"

	// CSIMigrationParams helps identify if volume creation is requested by
	// in-tree storageclass or CSI storageclass.
	CSIMigrationParams = "csimigration"

	// AttributeInitialVolumeFilepath represents the path of volume where volume
	// is created.
	AttributeInitialVolumeFilepath = "initialvolumefilepath"

	// DatastoreMigrationParam is used to supply datastore name for Volume
	// provisioning.
	DatastoreMigrationParam = "datastore-migrationparam"

	// DiskFormatMigrationParam supplies disk foramt (thin, thick, zeoredthick)
	// for Volume provisioning.
	DiskFormatMigrationParam = "diskformat-migrationparam"

	// HostFailuresToTolerateMigrationParam is raw vSAN Policy Parameter.
	HostFailuresToTolerateMigrationParam = "hostfailurestotolerate-migrationparam"

	// ForceProvisioningMigrationParam is raw vSAN Policy Parameter.
	ForceProvisioningMigrationParam = "forceprovisioning-migrationparam"

	// CacheReservationMigrationParam is raw vSAN Policy Parameter.
	CacheReservationMigrationParam = "cachereservation-migrationparam"

	// DiskstripesMigrationParam is raw vSAN Policy Parameter.
	DiskstripesMigrationParam = "diskstripes-migrationparam"

	// ObjectspacereservationMigrationParam is raw vSAN Policy Parameter.
	ObjectspacereservationMigrationParam = "objectspacereservation-migrationparam"

	// IopslimitMigrationParam is raw vSAN Policy Parameter.
	IopslimitMigrationParam = "iopslimit-migrationparam"

	// AnnMigratedTo annotation is added to a PVC and PV that is supposed to be
	// provisioned/deleted by its corresponding CSI driver.
	AnnMigratedTo = "pv.kubernetes.io/migrated-to"

	// AnnBetaStorageProvisioner annotation is added to a PVC that is supposed to
	// be dynamically provisioned. Its value is name of volume plugin that is
	// supposed to provision a volume for this PVC.
	AnnBetaStorageProvisioner = "volume.beta.kubernetes.io/storage-provisioner"

	// AnnStorageProvisioner annotation is added to a PVC that is supposed to
	// be dynamically provisioned. Its value is name of volume plugin that is
	// supposed to provision a volume for this PVC.
	AnnStorageProvisioner = "volume.kubernetes.io/storage-provisioner"

	// VSphereCSIDriverName vSphere CSI driver name
	VSphereCSIDriverName = "csi.vsphere.vmware.com"

	// AnnDynamicallyProvisioned annotation is added to a PV that has been
	// dynamically provisioned by Kubernetes. Its value is name of volume plugin
	// that created the volume. It serves both user (to show where a PV comes
	// from) and Kubernetes (to recognize dynamically provisioned PVs in its
	// decisions).
	AnnDynamicallyProvisioned = "pv.kubernetes.io/provisioned-by"

	// InTreePluginName is the name of vsphere cloud provider in kubernetes.
	InTreePluginName = "kubernetes.io/vsphere-volume"

	// DsPriv is the privilege need to write on that datastore.
	DsPriv = "Datastore.FileManagement"

	// SysReadPriv is the privilege to view an entity.
	SysReadPriv = "System.Read"

	// HostConfigStoragePriv is the privilege for file volumes.
	HostConfigStoragePriv = "Host.Config.Storage"

	// AnnVolumeHealth is the key for HealthStatus annotation on volume claim.
	AnnVolumeHealth = "volumehealth.storage.kubernetes.io/health"

	// AnnFakeAttached is the key for fake attach annotation on volume claim.
	AnnFakeAttached = "csi.vmware.com/fake-attached"

	// VolHealthStatusAccessible is volume health status for accessible volume.
	VolHealthStatusAccessible = "accessible"

	// VolHealthStatusInaccessible is volume health status for inaccessible volume.
	VolHealthStatusInaccessible = "inaccessible"

	// FileVolumeConditionBackendReady is the condition type on a FileVolume CR
	// indicating that the VDFS backend volume is created and accessible.
	FileVolumeConditionBackendReady = "BackendReady"

	// FileVolumeConditionExportReady is the condition type on a FileVolume CR
	// indicating that the NFS export is configured and active.
	FileVolumeConditionExportReady = "ExportReady"

	// AnnIgnoreInaccessiblePV is annotation key on volume claim to indicate
	// if inaccessible PV can be fake attached.
	AnnIgnoreInaccessiblePV = "pv.attach.kubernetes.io/ignore-if-inaccessible"

	// TriggerCsiFullSyncCRName is the instance name of TriggerCsiFullSync
	// All other names will be rejected by TriggerCsiFullSync controller.
	TriggerCsiFullSyncCRName = "csifullsync"

	// QuerySnapshotLimit is the maximum number of snapshots that can be retrieved per QuerySnapshot call.
	// The 128 size limit is specified by CNS QuerySnapshot API.
	QuerySnapshotLimit = int64(128)

	// VSphereCSISnapshotIdDelimiter is the delimiter for concatenating CNS VolumeID and CNS SnapshotID
	VSphereCSISnapshotIdDelimiter = "+"

	// TopologyLabelsDomain is the domain name used to identify user-defined
	// topology labels applied on the node by vSphere CSI driver.
	TopologyLabelsDomain = "topology.csi.vmware.com"

	// GuestClusterTopologyLabelHost is the host-scoped topology key published on VKS/guest cluster
	// CSINode objects when host-local storage provisioning is available. It must be translated to
	// v1.LabelHostname ("kubernetes.io/hostname") on the Supervisor PVC's requested/accessible
	// topology annotations, since the Supervisor only recognizes the standard hostname label.
	GuestClusterTopologyLabelHost = TopologyLabelsDomain + "/host"

	// AnnGuestClusterRequestedTopology is the key for guest cluster requested topology
	AnnGuestClusterRequestedTopology = "csi.vsphere.volume-requested-topology"

	// ControlPlaneNodeRoleLabel marks a guest cluster Node as a control plane node.
	// Used to identify hosts/zones that only run control plane VMs, so that host/zone
	// topology requirements pinned solely to such hosts/zones (where no worker node,
	// and therefore no workload pod, will ever be scheduled) can be discarded from
	// volume provisioning requests.
	ControlPlaneNodeRoleLabel = "node-role.kubernetes.io/control-plane"

	// AnnVolumeAccessibleTopology is the annotation set by the supervisor cluster on PVC
	AnnVolumeAccessibleTopology = "csi.vsphere.volume-accessible-topology"

	// AnnESXiHostMoID holds the MoID of the ESX host backing a host-local volume. It is a CSI
	// volume attribute on the Supervisor PV, and is mirrored as an annotation on the Supervisor PVC.
	AnnESXiHostMoID = "cns.vmware.com/esxi-host-moid"

	// AnnPodVMHostPinned is set on a Supervisor host-local PV to the MoID of its backing ESX host.
	// The PV node affinity holds only the zone, so the scheduler reads this annotation to keep the
	// volume's consumers on that host.
	AnnPodVMHostPinned = "cns.vmware.com/podvm-host-pinned"

	// PVtoBackingDiskObjectIdSupportedVCenterMajor is the minimum major version of vCenter
	// on which PV to BackingDiskObjectId mapping feature is supported.
	PVtoBackingDiskObjectIdSupportedVCenterMajor int = 7

	// PVtoBackingDiskObjectIdSupportedVCenterMinor is the minimum minor version of vCenter
	// on which PV to BackingDiskObjectId mapping feature is supported.
	PVtoBackingDiskObjectIdSupportedVCenterMinor int = 0

	// PVtoBackingDiskObjectIdSupportedVCenterPatch is the minimum patch version of vCenter
	// on which PV to BackingDiskObjectId mapping feature is supported.
	PVtoBackingDiskObjectIdSupportedVCenterPatch int = 2

	// PreferredDatastoresCategory points to the vSphere Category
	// created to tag preferred datastores in a topology-aware environment.
	PreferredDatastoresCategory = "cns.vmware.topology-preferred-datastores"

	// VolumeSnapshotNameKey represents the volumesnapshot CR name within
	// the request parameters
	VolumeSnapshotNameKey = "csi.storage.k8s.io/volumesnapshot/name"

	// VolumeSnapshotNamespaceKey represents the volumesnapshot CR namespace within
	// the request parameters
	VolumeSnapshotNamespaceKey = "csi.storage.k8s.io/volumesnapshot/namespace"

	// VolumeSnapshotContentNameKey represents the volumesnapshotcontent CR name within
	// the request parameters
	VolumeSnapshotContentNameKey = "csi.storage.k8s.io/volumesnapshotcontent/name"

	// VolumeSnapshotInfoKey represents the annotation key of the fcd-id + snapshot-id
	// on the VolumeSnapshot CR
	VolumeSnapshotInfoKey = "csi.vsphere.volume/snapshot"

	// VolumeSnapshotChangeIDKey represents the annotation key that stores the
	// vSphere change-id of the FCD snapshot on a VolumeSnapshot CR. In the paravirtual
	// architecture the Supervisor populates this annotation on the Supervisor VolumeSnapshot
	// during CreateSnapshot, and the guest pvCSI driver mirrors the same value onto the
	// guest-cluster VolumeSnapshot so both clusters expose identical change-ids.
	VolumeSnapshotChangeIDKey = "csi.vsphere.volume/change-id"

	// SupervisorVolumeSnapshotAnnotationKey represents the annotation key on VolumeSnapshot CR
	// in Supervisor cluster which is used to indicate that snapshot operation is initiated from
	// Guest cluster.
	SupervisorVolumeSnapshotAnnotationKey = "csi.vsphere.guest-initiated-csi-snapshot"

	// ConfigMapCSILimits is the ConfigMap name for CSI limits configuration
	ConfigMapCSILimits = "cns-csi-limits"

	// ConfigMapKeyMaxSnapshotsPerVolume is the ConfigMap key for snapshot limit per volume
	ConfigMapKeyMaxSnapshotsPerVolume = "max-snapshots-per-volume"

	// DefaultMaxSnapshotsPerVolume is the default maximum number of snapshots per block volume in WCP
	DefaultMaxSnapshotsPerVolume = 4

	// AbsoluteMaxSnapshotsPerVolume is the hard cap for maximum snapshots per block volume
	AbsoluteMaxSnapshotsPerVolume = 32

	// AttributeSupervisorVolumeSnapshotClass represents name of VolumeSnapshotClass
	AttributeSupervisorVolumeSnapshotClass = "svvolumesnapshotclass"

	// AttributeSupervisorVolumeAttributesClass represents the name of the supervisor-side
	// VolumeAttributesClass to use when creating a volume. It is passed in the
	// mutable_parameters field of the CSI CreateVolumeRequest (sourced from the guest
	// VolumeAttributesClass parameters), consistent with the CSI spec which requires that
	// mutable_parameters take precedence over parameters.
	AttributeSupervisorVolumeAttributesClass = "svvolumeattributesclass"

	// VolumeAttributesClassResourceName is the plural resource name of the VolumeAttributesClass
	// API (storage.k8s.io), as reported by discovery in APIResource.Name. Used to check whether
	// the API is served by a given cluster.
	VolumeAttributesClassResourceName = "volumeattributesclasses"

	// VolumeSnapshotApiGroup represents the VolumeSnapshot API Group name
	VolumeSnapshotApiGroup = "snapshot.storage.k8s.io"

	// VolumeSnapshotKind represents the VolumeSnapshot Kind name
	VolumeSnapshotKind = "VolumeSnapshot"

	// CreateCSINodeAnnotation is the annotation applied by spherelet
	// to convey to CSI driver to create a CSINode instance for each node.
	CreateCSINodeAnnotation = "vmware-system/csi-create-csinode-object"

	// KubeSystemNamespace is the namespace for system resources.
	KubeSystemNamespace = "kube-system"

	// WCPCapabilitiesCRName is the name of the CR where WCP component's capabilities are stored
	WCPCapabilitiesCRName = "supervisor-capabilities"

	// AnnKeyLinkedClone is the linked clone annotation on the PVC
	AnnKeyLinkedClone = "csi.vsphere.volume/fast-provisioning"

	// AnnKeyLinkedCloneFallback is set to "true" on a linked clone PVC when CSI creates a full clone of the snapshot for
	// it, because CNS rejected the linked clone as not supported. It records the decision for the retries of
	// CreateVolume, which still ask for a linked clone. The linked clone annotation is left as it is: it cannot be
	// changed once it is set.
	//
	// Whoever decides from the linked clone annotation whether a volume is a linked clone must also check this one:
	// CreateVolume (retries), full sync (CnsVolumeInfo.IsLinkedClone), pvCSI (the linked clone attribute of the PV) and
	// the webhooks that refuse to expand a linked clone PVC, or to create a linked clone from a snapshot of one, do.
	//
	// pvCSI mirrors the supervisor record to the guest PVC at provisioning and during full sync.
	// Guest full sync also marks historical PVs that still carry a linked-clone source attribute.
	// The PVC webhooks reserve this annotation for CSI. Strip it from exported PVCs before restoring them.
	AnnKeyLinkedCloneFallback = "csi.vsphere.volume/linked-clone-fallback"

	// AnnKeyGuestCluster is the guest cluster annotation containing JSON with cluster info, PVC name and namespace
	AnnKeyGuestClusterPvc = "csi.vsphere.volume/guest-cluster-pvc"

	// AnnKeyGuestClusterSnapshot is the guest cluster annotation containing JSON with cluster info, PVC name and namespace
	AnnKeyGuestClusterSnapshot = "csi.vsphere.volume/guest-cluster-snapshot"

	// AnnKeyProvisioningError is set by pvCSI on the guest cluster PVC when the supervisor rejects
	// the volume creation or expansion request (e.g. by the storage quota webhook). It is removed
	// once the volume is created or expanded successfully.
	AnnKeyProvisioningError = "csi.vsphere.volume/provisioning-error"

	// The following constants are the field keys inside the JSON value stored under
	// the guest-cluster annotations on supervisor resources: AnnKeyGuestClusterPvc
	// on a supervisor PVC and AnnKeyGuestClusterSnapshot on a supervisor
	// VolumeSnapshot. They are the single source of truth shared by the provisioning
	// paths, the full-sync backfill, and the metadata-syncer cleanup so the key set
	// cannot drift between them. clusterId/volumeName apply to PVCs and
	// volumeSnapshotContentName applies to snapshots; clusterName/name/namespace are
	// common to both.
	GuestClusterAnnotKeyClusterID   = "clusterId"
	GuestClusterAnnotKeyClusterName = "clusterName"
	GuestClusterAnnotKeyName        = "name"
	GuestClusterAnnotKeyNamespace   = "namespace"
	GuestClusterAnnotKeyVolumeName  = "volumeName"
	GuestClusterAnnotKeyVSCName     = "volumeSnapshotContentName"

	// AnnKeyBackingDiskType is the type of the backing disk.
	// It is added on the PVC during static volume provisioning
	// and is used to specify the `CnsBackingType` during volume attachment.
	AnnKeyBackingDiskType = "cns.vmware.com.protected/disk-backing"

	// AnnPrefixCsiVolumeType is the common prefix for all PVC annotations
	// that classify a supervisor PVC according to its consumer workload type.
	// Annotations under this prefix are managed by supervisor full-sync (see
	// annotateSupervisorPVCsWithWorkloadType in pkg/syncer/fullsync.go) and
	// must not be hand-edited — full-sync re-reconciles them every cycle.
	//
	// The classification is encoded as boolean tags rather than a single
	// enumerated value because a PVC can in principle satisfy more than one
	// signal (e.g., a guest-cluster Pod volume that also gained a VM owner
	// reference). Boolean tags let the syncer record both signals without
	// information loss; consumers can OR / AND them as needed.
	AnnPrefixCsiVolumeType = "csi.vsphere.volume.type/"

	// AnnKeyVKSNode is set to "true" on a supervisor PVC when it is owned
	// (directly, via an OwnerReference of Kind "VirtualMachine" or
	// "VSphereMachine") by a VKS guest-cluster Node VM. Since a PVC's
	// OwnerReference can claim either Kind, the underlying VM is looked up
	// and classified as a Node VM only if that VM itself is owned by a
	// "VSphereMachine". Deletion of the node VM cascades to the PVC. See
	// classifySupervisorPVC.
	AnnKeyVKSNode = AnnPrefixCsiVolumeType + "vks-node"

	// AnnKeySupervisorVMBootDisk is set to "true" on a supervisor PVC when
	// it is owned (via an OwnerReference of Kind "VirtualMachine" or
	// "VSphereMachine") by a standalone Supervisor VM (such as a VM Service
	// VM) rather than a VKS guest-cluster Node VM — determined by looking
	// up the VM and finding it has no OwnerReferences of its own. See
	// classifySupervisorPVC.
	AnnKeySupervisorVMBootDisk = AnnPrefixCsiVolumeType + "supervisor-vm-boot-disk"

	// AnnKeyVKSWorkload is set to "true" on a supervisor PVC when one of its
	// labels carries the "<guest-cluster-name>/TKGService" marker. This
	// identifies PVCs created on the supervisor on behalf of a workload Pod
	// running inside a VKS (TKGService) guest cluster. Such PVCs do not have
	// a VM owner reference; their lifetime is tied to the guest-cluster PVC,
	// not to any particular Node VM.
	AnnKeyVKSWorkload = AnnPrefixCsiVolumeType + "vks-workload"

	// AnnKeySupervisorPodVM marks a PVC attached to a native Supervisor Pod (PodVM),
	// detected via a VolumeAttachment reference (see classifySupervisorPVC).
	AnnKeySupervisorPodVM = AnnPrefixCsiVolumeType + "supervisor-podvm"

	// AnnKeySupervisorVM marks a PVC attached as a data disk to a standalone
	// VM Service VM, detected via a referencing CnsNodeVMBatchAttachment CR (see
	// classifySupervisorPVC).
	AnnKeySupervisorVM = AnnPrefixCsiVolumeType + "supervisor-vm"

	// AnnKeySupervisorWorkload is set to "true" on a supervisor PVC that
	// matches none of AnnKeyVKSNode, AnnKeySupervisorVMBootDisk,
	// AnnKeyVKSWorkload, AnnKeySupervisorPodVM, or AnnKeySupervisorVM
	// — i.e., the PVC was created directly on
	// the supervisor cluster (by an admin, by a third-party operator, or is
	// simply not yet attached to any consumer) rather than by a VKS guest
	// cluster or a recognized Supervisor-side attach path. The annotation is
	// set explicitly rather than implied by absence so that "annotation
	// missing" reliably means "fullsync has not yet evaluated this PVC"
	// rather than "this is a supervisor workload".
	AnnKeySupervisorWorkload = AnnPrefixCsiVolumeType + "supervisor-workload"

	// AnnValueTrue is the canonical value used for the boolean
	// csi.vsphere.volume.type/* annotations.
	AnnValueTrue = "true"

	// OwnerKindVirtualMachine is the Kind value used in OwnerReferences for
	// VM Operator (vmoperator.vmware.com) VirtualMachine objects. VKS node
	// VMs are managed by VM Operator and use this Kind.
	OwnerKindVirtualMachine = "VirtualMachine"

	// OwnerKindVSphereMachine is the Kind value used in OwnerReferences for
	// Cluster API VSphere provider (infrastructure.cluster.x-k8s.io)
	// VSphereMachine objects. Some VKS configurations expose CAPV machines
	// as the owner instead of (or in addition to) the VM Operator VM.
	OwnerKindVSphereMachine = "VSphereMachine"

	// TKGServiceLabelMarker is the substring matched inside PVC label keys
	// to identify VKS guest-cluster (TKGService) Pod volumes. The fully
	// qualified label key has the form "<guest-cluster-name>/TKGService"
	// (the prefix encodes the guest-cluster identifier). This is the same
	// marker already used elsewhere in the syncer to locate the guest
	// cluster name (see RemoveCNSFinalizerFromPVCIfTKGClusterDeleted).
	TKGServiceLabelMarker = "TKGService"

	// PvcUIDLabelKey is a label which gets added to CnsNodeVMAttachment instances
	// to indicate the PVC that it has attached.
	PvcUIDLabelKey = "cns.vmware.com/pvc-uid"
)

// Supported container orchestrators.
const (
	// Default container orchestrator for TKC, Supervisor Cluster and Vanilla K8s.
	Kubernetes = iota
)

// Constants related to Feature state
const (
	// Default interval to check if the feature is enabled or not.
	DefaultFeatureEnablementCheckInterval = 1 * time.Minute
	// OnlineVolumeExtend guards the feature for online volume expansion.
	OnlineVolumeExtend = "online-volume-extend"
	// CSISVFeatureStateReplication is feature flag for SV feature state
	// replication feature.
	CSISVFeatureStateReplication = "csi-sv-feature-states-replication"
	// FileVolume is feature flag name for file volume support in WCP.
	FileVolume = "file-volume"
	// TriggerCSIFullSyync is feature flag to trigger full sync.
	TriggerCsiFullSync = "trigger-csi-fullsync"
	// CSIVolumeManagerIdempotency is the feature flag for idempotency handling
	// in CSI volume manager.
	CSIVolumeManagerIdempotency = "improved-csi-idempotency"
	// BlockVolumeSnapshot is the feature to support CSI Snapshots for block
	// volume on vSphere CSI driver.
	BlockVolumeSnapshot = "block-volume-snapshot"
	// CSIWindowsSupport is the feature to support csi block volumes for windows
	// node.
	CSIWindowsSupport = "csi-windows-support"
	// TKGsHA is the feature gate to check whether TKGS HA feature
	// is enabled.
	TKGsHA = "tkgs-ha"
	// ListVolumes is the feature to support list volumes API
	ListVolumes = "list-volumes"
	// PVtoBackingDiskObjectIdMapping is the feature to support pv to backingDiskObjectId mapping on vSphere CSI driver.
	PVtoBackingDiskObjectIdMapping = "pv-to-backingdiskobjectid-mapping"
	// Block Create Volume for datastores that are in suspended mode
	CnsMgrSuspendCreateVolume = "cnsmgr-suspend-create-volume"
	// PodVMOnStretchedSupervisor is the WCP FSS which determines if PodVM
	// support is available on stretched supervisor cluster.
	PodVMOnStretchedSupervisor = "PodVM_On_Stretched_Supervisor_Supported"
	// StorageQuotaM2 enables support for snapshot quota feature
	StorageQuotaM2 = "storage-quota-m2"
	// CSIDetachOnSupervisor enables CSI to detach the disk from the podvm in a supervisor environment
	CSIDetachOnSupervisor = "CSI_Detach_Supported"
	// WorkloadDomainIsolation is the name of the WCP capability which determines if
	// workload domain isolation feature is available on a supervisor cluster.
	WorkloadDomainIsolation = "Workload_Domain_Isolation_Supported"
	// WorkloadDomainIsolationFSS is FSS for Workload Domain isolation feature
	// Used in PVCSI
	WorkloadDomainIsolationFSS = "workload-domain-isolation"
	// MultipleClustersPerVsphereZone hold WCP capability name which determines if
	// multiple vsphere cluster per zone feature is available on a supervisor cluster.
	MultipleClustersPerVsphereZone = "supports_multiple_clusters_per_zone"
	// VPCCapabilitySupervisor is a supervisor capability indicating if VPC FSS is enabled
	VPCCapabilitySupervisor = "VPC_Supported"
	// BYOKEncryption enables Bring Your Own Key (BYOK) encryption capabilities.
	BYOKEncryption = "supports_BYOK_encryption"
	// SVPVCSnapshotProtectionFinalizer is FSS that controls add/remove
	// CNS finalizer on supervisor PVC/Snapshots from PVCSI
	SVPVCSnapshotProtectionFinalizer = "sv-pvc-snapshot-protection-finalizer"
	// SVPVCSnapshotFinalizerClusterDeletionCleanup is a supervisor (cns-csi) FSS that tells pvCSI
	// the supervisor removes CNS finalizers from a guest cluster's supervisor PVCs/VolumeSnapshots
	// when that guest cluster is deleted. Supervisors released before that cleanup also have
	// SVPVCSnapshotProtectionFinalizer enabled, so that FSS alone cannot tell them apart; pvCSI
	// adds the finalizers only when this key is enabled too, and they never get stuck on old supervisors.
	SVPVCSnapshotFinalizerClusterDeletionCleanup = "sv-pvc-snapshot-finalizer-cluster-deletion-cleanup"
	// FileVolumesWithVmService is an FSS to support file volumes with VM service VMs.
	FileVolumesWithVmService = "supports_file_volumes_with_VM_service_VMs"
	// SharedDiskFss is an FSS that tells whether shared disks are supported or not
	SharedDiskFss = "supports_shared_disks_with_VM_service_VMs"
	// FCDTransactionSupport is the wcp capability that tells whether transaction is supported in CSI
	FCDTransactionSupport = "supports_FCD_transaction"
	// CSITransactionSupport is an FSS for transaction support
	CSITransactionSupport = "csi-transaction-support"
	// VolFromSnapshotOnTargetDs is a FSS that tells whether creation of volumes from
	// snapshots on different datastores feature is supported in CSI.
	VolFromSnapshotOnTargetDs = "supports_vol_from_snapshot_on_target_ds"
	// WCPMobilityNonDisruptiveImport feature is assumed to be enabled in CSI when
	// "supports_mobility_non_disruptive_import" capability is enabled in supervisor.
	// This capability guards CNSUnregisterVolume and StoragePolicyReservation.
	WCPMobilityNonDisruptiveImport = "supports_mobility_non_disruptive_import"
	// LinkedCloneSupport is an FSS that tells whether LinkedClone feature is supported in CSI.
	LinkedCloneSupport = "supports_FCD_linked_clone"
	// LinkedCloneSupportFSS is an FSS for LinkedClone support in pvcsi
	LinkedCloneSupportFSS = "linked-clone-support"
	// SupportsCnsLinkedCloneNotSupportedFault gates new full-clone fallbacks when CNS returns the typed fault.
	// CSI continues to honor previously recorded fallback decisions when the capability is disabled.
	SupportsCnsLinkedCloneNotSupportedFault = "supports_cns_linked_clone_not_supported_fault"
	// VsanFileVolumeService is the WCP capability for provisioning file volumes using the vSAN file service architecture.
	VsanFileVolumeService = "supports_vsan_fileservice"
	// VsanFileVolumeServiceSupportFSS is the PVCSI FSS paired with VsanFileVolumeService on the supervisor.
	VsanFileVolumeServiceSupportFSS = "vsan-file-volume-service-support"
	// WCPVMServiceVMSnapshots is a supervisor capability indicating
	// if supports_VM_service_VM_snapshots FSS is enabled
	WCPVMServiceVMSnapshots = "supports_VM_service_VM_snapshots"
	// HighPVNodeDensity is an FSS for guest cluster nodes that, when enabled,
	// raises MAX_VOLUMES_PER_NODE from 59 to 255 in NodeGetInfo responses.
	HighPVNodeDensity = "high-pv-node-density"
	// CSI_Backup_API is an WCP capability for Changed Block Tracking(CBT) support in CNS-CSI.
	// This is a feature to support Changed Block Tracking (CBT) for efficient
	// backup and restore operations using CSI SnapshotMetadata service.
	// This enables GetMetadataAllocated and GetMetadataDelta RPCs.
	CSI_Backup_API = "supports_CSI_Backup_API"
	// CSI_Backup_API_FSS is an FSS for Changed Block Tracking(CBT) support in pvCSI
	CSI_Backup_API_FSS = "CSI_Backup_API"
	// DefaultSupervisorMaxConcurrentCBTSessions is the default cap on concurrent CBT
	// (GetMetadataAllocated/GetMetadataDelta) gRPC sessions served by the Supervisor
	// CSI driver. CNS limits 500 sessions per datastore and 4000 per VC, but CSI
	// cannot enforce a per-datastore limit and 4000 is too high, so CSI uses 1024.
	DefaultSupervisorMaxConcurrentCBTSessions = 1024
	// DefaultGuestMaxConcurrentCBTSessions is the default cap on concurrent CBT gRPC
	// sessions served by pvCSI in a guest cluster. Every guest session is forwarded
	// to the Supervisor CSI driver, whose limit is shared by all VKS clusters, so the
	// guest limit is kept at 1/8 of it to stop one VKS cluster from exhausting it.
	DefaultGuestMaxConcurrentCBTSessions = 128
	// SupportsExposingStoragePolicyAttributes is the supervisor capability that gates exposing
	// storage policy attributes to devops users. The same name is reused as the pvCSI FSS in
	// guest clusters (see WCPFeatureStateAssociatedWithPVCSI), so the guest installs the
	// ClusterStoragePolicyInfo and StoragePolicyInfo CRDs only when both the pvCSI FSS and this
	// supervisor capability are enabled. InfraStoragePolicyInfo is not used in guest clusters.
	SupportsExposingStoragePolicyAttributes = "supports_exposing_storage_policy_attributes"
	// SupportsPerNamespaceNetworkProviders is a WCP capability indicating that network provider
	// is resolved per namespace (NetworkSettings CR) rather than from the global wcp-network-config.
	SupportsPerNamespaceNetworkProviders = "supports_per_namespace_network_provider"

	// SupportsSelfManagedMode is the WCP capability of a Supervisor whose CSI driver is deployed by the
	// addon framework. The runtime configuration sources (VSphereCSIRuntimeConfig) are only used
	// when it is on.
	SupportsSelfManagedMode = "supports_self_managed_mode"

	// VSphereCSIRuntimeConfig is an internal FSS on Supervisor. When enabled, the driver takes the
	// vCenter credentials from the vsphere-auth VSphereServiceAccount Secret, the vSAN file-share
	// settings from the vsphere-csi-file-volume-config ConfigMap, and follows trust-bundle
	// rotation through the ConfigMap volume's ..data symlink. When disabled, the driver reads all
	// of these from the vSphere config secret only.
	VSphereCSIRuntimeConfig = "vsphere-csi-runtime-config"

	// ImprovedVolumeVisibility is the FSS that gates improved volume
	// visibility in guest cluster, when enabled it enables guest cluster
	// related annotations and other visibility enhancements for better
	// visibility of the guest cluster resources in the supervisor.
	ImprovedVolumeVisibility = "improved-volume-visibility"

	// GuestNFSVolume is the pvCSI FSS that gates guest-local NFS volumes in guest clusters:
	// when enabled, a StorageClass "server" parameter routes volume operations to the
	// vendored NFS driver (pkg/csi/service/wcpguest/nfsdriver) instead of the Supervisor.
	// It has no Supervisor or CNS dependency, so the guest does not consult any Supervisor
	// FSS or capability for it.
	GuestNFSVolume = "guest-nfs-volume"

	// VMPVCStoragePolicyMutability is the WCP capability for the DevOps storage-policy
	// change feature on VMs and PVCs. When enabled on the supervisor, the CSI driver
	// will advertise the CSI MODIFY_VOLUME capability and accept ControllerModifyVolume
	// calls that delegate the policy change to the Mobility Operator.
	VMPVCStoragePolicyMutability = "supports_VM_PVC_storage_policy_mutability"
	// VMPVCStoragePolicyMutabilityFSS is the pvCSI FSS paired with VMPVCStoragePolicyMutability
	// on the supervisor.
	VMPVCStoragePolicyMutabilityFSS = "VM_PVC_STORAGE_POLICY_MUTABILITY"

	// AnnMigrationCRKind is the SV PVC annotation set by the Mobility Operator that
	// names the kind of the migration CR it created (one of MigrationCRKindVMInfra
	// or MigrationCRKindVolume). The CSI Syncer uses this annotation, together with
	// AnnMigrationCRName, to discover which migration CR to watch for the volume's
	// storage-policy change progress.
	AnnMigrationCRKind = "cns.vmware.com/migration-cr-kind"
	// AnnMigrationCRName is the SV PVC annotation set by the Mobility Operator that
	// names the migration CR it created. Paired with AnnMigrationCRKind.
	AnnMigrationCRName = "cns.vmware.com/migration-cr-name"
	// MigrationCRKindVMInfra is the value of AnnMigrationCRKind for attached PVCs.
	// The Mobility Operator handles attached PVCs via the VirtualMachineInfraMigration CR.
	MigrationCRKindVMInfra = "VirtualMachineInfraMigration"
	// MigrationCRKindVolume is the value of AnnMigrationCRKind for detached PVCs.
	// The Mobility Operator handles detached PVCs via the VolumeMigration CR.
	MigrationCRKindVolume = "VolumeMigration"
	// LabelManagedBySPC is set by the Mobility Operator on a migration CR managed by a
	// StoragePolicyChange, with the SPC name as the label value.
	LabelManagedBySPC = "mobility-operator.vmware.com/managed-by-spc"

	// CNSBatchRelocatePolicySync is the WCP capability of a Supervisor that supports syncing the
	// Kubernetes view of a volume's storage policy after a CNS batch relocate: the
	// CnsVolumePolicySync controller, its CRDs, and the hint handling on Supervisor PVCs. WCP
	// sets it at build time; there is no vCenter side switch.
	//
	// It is in WCPFeatureStatesSupportsLateEnablement, which only makes IsFSSEnabled re-read the
	// Capabilities CR while the capability is false. The syncer, on the Supervisor and in pvCSI,
	// reads it once at startup into syncer.IsCNSBatchRelocatePolicySyncEnabled and starts
	// HandleLateEnablementOfCapability while it is false, so the syncer restarts when WCP turns it
	// on. On the Supervisor, InitWorkloadPolicySyncCapabilities does this before the CNS operator starts.
	// Consumers read that cached value, never IsFSSEnabled per PVC: each check of a false value
	// is a GET on the Capabilities CR.
	CNSBatchRelocatePolicySync = "supports_CNS_batch_relocate_policy_sync"
	// CNSBatchRelocatePolicySyncFSS is the pvCSI FSS paired with CNSBatchRelocatePolicySync. The
	// hint watcher in a VKS cluster runs only when both are enabled.
	CNSBatchRelocatePolicySyncFSS = "CNS_BATCH_RELOCATE_POLICY_SYNC"

	// AnnVolumePolicySync is set by a CnsVolumePolicySync sweep on the PVC it changed, with the
	// name of the sweep as the value, so the change can be traced. It is set on the Supervisor
	// PVC for a Supervisor PVC, and by pvCSI on the guest PVC for a VKS-backed PVC. Its key differs
	// from the item label cnsvolumepolicysync/v1alpha1.LabelSync on purpose: it is an annotation,
	// so a label selector on PVCs never matches it.
	AnnVolumePolicySync = "cns.vmware.com/volume-policy-synced-by"
	// AnnVolumePolicySyncUID identifies which sweep patched a Supervisor PVC, even if the name is reused.
	AnnVolumePolicySyncUID = "cns.vmware.com/volume-policy-synced-by-uid"
	// AnnVolumePolicySyncPreviousVAC records the VAC (possibly empty) a guest PVC had before
	// pvCSI applied a sweep's hint.
	AnnVolumePolicySyncPreviousVAC = "cns.vmware.com/volume-policy-sync-previous-vac"
	// LabelPolicySyncPending is set to "true" on a Supervisor PVC that backs a VKS guest PVC
	// while a sweep's hint is on it. A hint is JSON and cannot be a label, so the label exists
	// only so that pvCSI can run one cheap, filtered watch instead of reading every PVC.
	LabelPolicySyncPending = "cns.vmware.com/policy-sync-pending"
	// AnnPolicySyncTarget is the Supervisor PVC annotation that carries the hint (a JSON
	// PolicySyncHint). Only the Supervisor CSI service account may write it.
	AnnPolicySyncTarget = "cns.vmware.com/policy-sync-target"
	// AnnPolicySyncResult is the Supervisor PVC annotation that carries pvCSI's result for a hint
	// (a JSON PolicySyncResult). Only the pvCSI service account of the owning VKS cluster, or the
	// Supervisor CSI service account when it cleans up, may write it.
	AnnPolicySyncResult = "cns.vmware.com/policy-sync-result"
	// AnnPolicySyncOptOut opts a guest PVC, or a whole guest namespace, out of hints from the
	// Supervisor when its value is PolicySyncOptOutDisabled.
	AnnPolicySyncOptOut = "cns.vmware.com/policy-sync"
	// PolicySyncOptOutDisabled is the AnnPolicySyncOptOut value that opts out.
	PolicySyncOptOutDisabled = "disabled"

	// AnnVMDeleteProtectionCleared is set on a PVC after the keepAfterDeleteVm
	// control flag has been cleared due to VM ownerRef presence. This prevents
	// redundant VSLM calls on syncer restarts or during periodic resyncs.
	AnnVMDeleteProtectionCleared = "cns.vmware.com/vm-delete-protection-cleared"

	// HostLocalStorageSupport is the WCP capability for host-local storage policy
	// provisioning. When enabled on the supervisor, the CSI driver honors the
	// hostLocalPolicy volume parameter, supplies target hosts to CNS in the
	// CnsVolumeCreateSpec, and builds PV node affinity (zone + hostname) from the
	// host returned in the CNS placement result.
	//
	// When the PodVMV2Support capability is also enabled, host-local volumes use the
	// HostLocalStorage + PodVM v2 contract instead: candidate hosts are resolved from
	// physical host constraints, the result carries zone-only topology,
	// and the backing host MoID is returned separately in AnnESXiHostMoID.
	HostLocalStorageSupport = "supports_host_local_storage"
	// HostLocalStorageSupportFSS is the pvCSI FSS paired with HostLocalStorageSupport
	// on the supervisor.
	HostLocalStorageSupportFSS = "host-local-storage-support"

	// AttributeESXiHostMoID is the actual backing host returned by CNS and mirrored to the PVC.
	// Written only when HostLocalStorage and PodVM v2 are both enabled.
	AttributeESXiHostMoID = "cns.vmware.com/esxi-host-moid"

	// AttributeHostLocalTopology is a CreateVolume parameter set by the Supervisor
	// external-provisioner for a host-local class. Accepted only when HostLocalStorage
	// and PodVM v2 are both enabled; rejected otherwise.
	AttributeHostLocalTopology = "cns.vmware.com/host-local-topology"

	// CnsVolumeAffinity is the WCP capability that indicates the vCenter accepts and
	// returns the affinity (zones and host) of a volume in the CNS volume metadata. When it
	// is enabled on the supervisor, the syncer records a volume's zones from the PV node
	// affinity in CNS so that clients need not infer them from the datastore.
	CnsVolumeAffinity = "supports_cns_volume_affinity"

	// PodVMV2Support indicates Supervisor support for cluster-backed virtual nodes.
	PodVMV2Support = "supports_podvm_v2"
	// PodVMV2SupportFSS is the pvCSI FSS paired with PodVMV2Support on the supervisor.
	// PVCSI applies the HostLocalStorage + PodVM v2 host-local behavior only when this FSS,
	// HostLocalStorageSupportFSS and both associated Supervisor capabilities are enabled.
	PodVMV2SupportFSS = "podvm-v2-support"

	// VSphereDPLPModernApp is the WCP capability that gates the Supervisor
	// CnsRegisterVolume controller accepting a spec with both VolumeID and DiskURLPath
	// set (the VKS volume-restore path). It is activated when VC >= 9.1.2,
	// Supervisor >= 9.1.2, TKG >= 3.8.0, and the dp-operator snapservice has been
	// registered and activated. The capability string matches the entry in
	// supervisor-capabilities.yaml owned by the snapservice team.
	//
	// This capability is NOT associated with the VKSRegisterVolume guest-cluster FSS
	// below: whether the VKSRegisterVolume controller starts does not depend on any
	// Supervisor capability, only on the two-ConfigMap FSS check (see VKSRegisterVolume).
	VSphereDPLPModernApp = "supports_vsphere_dp_lp_modern_app"

	// SupportsSnapServiceLocalProtection is the WCP capability that indicates whether
	// Snap Service local protection is supported by the Supervisor.
	SupportsSnapServiceLocalProtection = "supports_snap_service_local_protection"

	// SupportsAttachedDiskSnapshotProtection is the WCP capability that indicates whether
	// the Supervisor supports attached-disk snapshot protection. Each CSI process reads it
	// once at startup and restarts through late enablement when it turns on.
	SupportsAttachedDiskSnapshotProtection = "supports_attached_disk_snapshot_protection"

	// AttachedVolumeSnapshotProtection is the CSI-internal FSS, in the csi-feature-states
	// ConfigMap, that gates attached-disk snapshot protection together with the
	// SupportsAttachedDiskSnapshotProtection capability. The feature is on only when both are on.
	// Each CSI process reads it once at startup, so a change takes effect on the next restart.
	// It is not a WCP capability, so it is deliberately absent from WCPFeatureStates.
	AttachedVolumeSnapshotProtection = "attached-volume-snapshot-protection"

	// VKSRegisterVolume is the guest-cluster FSS that gates the VKSRegisterVolume
	// operator. Requires the flag to be true in both the guest PVCSI ConfigMap and the
	// Supervisor csi-feature-states ConfigMap (two-ConfigMap gating, not associated with
	// any WCP capability — deliberately absent from WCPFeatureStateAssociatedWithPVCSI).
	VKSRegisterVolume = "vks-register-volume"

	// LegacyVsanFileShareExpansion is a CSI-only FSS that gates volume expansion of legacy vSAN file
	// share (CNS file volume, "file:<uuid>") RWX volumes in the vanilla driver. It does not apply to
	// the new File Volume Service (FVS) volumes. Not associated with any WCP capability.
	LegacyVsanFileShareExpansion = "legacy-vsan-file-share-expansion"
	// VsanFileVolumeExpansion is a CSI-only FSS that gates volume expansion of legacy vSAN file
	// service (CNS) RWX file volumes on both supervisor and guest clusters. In the guest cluster it
	// requires the flag to be true in both the PVCSI ConfigMap and the Supervisor csi-feature-states
	// ConfigMap. Not associated with any WCP capability.
	VsanFileVolumeExpansion = "vsanfs-file-volume-expansion"
)

var WCPFeatureStates = map[string]struct{}{
	PodVMOnStretchedSupervisor:              {},
	CSIDetachOnSupervisor:                   {},
	WorkloadDomainIsolation:                 {},
	VPCCapabilitySupervisor:                 {},
	VolFromSnapshotOnTargetDs:               {},
	SharedDiskFss:                           {},
	LinkedCloneSupport:                      {},
	SupportsCnsLinkedCloneNotSupportedFault: {},
	WCPMobilityNonDisruptiveImport:          {},
	WCPVMServiceVMSnapshots:                 {},
	BYOKEncryption:                          {},
	FCDTransactionSupport:                   {},
	MultipleClustersPerVsphereZone:          {},
	FileVolumesWithVmService:                {},
	VsanFileVolumeService:                   {},
	CSI_Backup_API:                          {},
	SupportsExposingStoragePolicyAttributes: {},
	SupportsPerNamespaceNetworkProviders:    {},
	VMPVCStoragePolicyMutability:            {},
	HostLocalStorageSupport:                 {},
	CnsVolumeAffinity:                       {},
	PodVMV2Support:                          {},
	VSphereDPLPModernApp:                    {},
	SupportsSnapServiceLocalProtection:      {},
	SupportsAttachedDiskSnapshotProtection:  {},
	SupportsSelfManagedMode:                 {},
	CNSBatchRelocatePolicySync:              {},
}

// WCPFeatureStatesSupportsLateEnablement contains capabilities that can be enabled later
// after CSI upgrade
// During FSS check if driver detects that the capabilities is disabled in the cached configmap,
// it will re-fetch the configmap and update the cached configmap.
var WCPFeatureStatesSupportsLateEnablement = map[string]struct{}{
	WorkloadDomainIsolation:                 {},
	LinkedCloneSupport:                      {},
	SupportsCnsLinkedCloneNotSupportedFault: {},
	MultipleClustersPerVsphereZone:          {},
	WCPVMServiceVMSnapshots:                 {},
	BYOKEncryption:                          {},
	SharedDiskFss:                           {},
	FileVolumesWithVmService:                {},
	VsanFileVolumeService:                   {},
	CSI_Backup_API:                          {},
	SupportsExposingStoragePolicyAttributes: {},
	SupportsPerNamespaceNetworkProviders:    {},
	VMPVCStoragePolicyMutability:            {},
	HostLocalStorageSupport:                 {},
	CnsVolumeAffinity:                       {},
	PodVMV2Support:                          {},
	VSphereDPLPModernApp:                    {},
	SupportsSnapServiceLocalProtection:      {},
	SupportsAttachedDiskSnapshotProtection:  {},
	SupportsSelfManagedMode:                 {},
	CNSBatchRelocatePolicySync:              {},
}

// WCPFeatureAssociatedWithPVCSI contains FSS name used in PVCSI and associated WCP Capability name on a
// supervisor cluster. Add entry in this map only for PVCSI feature for which there is any associated Capability
// on supervisor cluster. If PVCSI feature is enabled, then we need to check if associated Capability is enabled
// or not on the supervisor cluster to decide if effective value of this FSS is enabled or disabled.
var WCPFeatureStateAssociatedWithPVCSI = map[string]string{
	WorkloadDomainIsolationFSS:              WorkloadDomainIsolation,
	LinkedCloneSupportFSS:                   LinkedCloneSupport,
	VsanFileVolumeServiceSupportFSS:         VsanFileVolumeService,
	CSI_Backup_API_FSS:                      CSI_Backup_API,
	VMPVCStoragePolicyMutabilityFSS:         VMPVCStoragePolicyMutability,
	HostLocalStorageSupportFSS:              HostLocalStorageSupport,
	PodVMV2SupportFSS:                       PodVMV2Support,
	SupportsExposingStoragePolicyAttributes: SupportsExposingStoragePolicyAttributes,
	CNSBatchRelocatePolicySyncFSS:           CNSBatchRelocatePolicySync,
}
