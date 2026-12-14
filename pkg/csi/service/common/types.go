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

import (
	"errors"

	"github.com/container-storage-interface/spec/lib/go/csi"
	vim25types "github.com/vmware/govmomi/vim25/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
	cnsvolume "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
)

var (
	// BlockVolumeCaps represents how the block volume could be accessed.
	// CNS block volumes support only SINGLE_NODE_WRITER where the volume is
	// attached to a single node at any given time.
	BlockVolumeCaps = []csi.VolumeCapability_AccessMode_Mode{
		csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
	}

	// MultiNodeVolumeCaps represents how the file volume or shared raw block volume
	// could be accessed.
	// CNS file volumes or shared raw block volumes support
	//  MULTI_NODE_READER_ONLY, MULTI_NODE_SINGLE_WRITER
	// and MULTI_NODE_MULTI_WRITER
	MultiNodeVolumeCaps = []csi.VolumeCapability_AccessMode_Mode{
		csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY,
		csi.VolumeCapability_AccessMode_MULTI_NODE_SINGLE_WRITER,
		csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
	}

	// ErrNotFound represents not found error
	ErrNotFound = errors.New("not found")
)

// Manager type comprises VirtualCenterConfig, CnsConfig, VolumeManager and VirtualCenterManager
type Manager struct {
	VcenterConfig  *cnsvsphere.VirtualCenterConfig
	CnsConfig      *config.Config
	VolumeManager  cnsvolume.Manager
	VcenterManager cnsvsphere.VirtualCenterManager
	CryptoClient   crypto.Client
}

// Managers type comprises VirtualCenterConfigs, CnsConfig, VolumeManagers and VirtualCenterManager
// If k8s cluster is deployed on single vCenter server VcenterConfigs and VolumeManagers will hold single entry
// if k8s cluster is deployed on multi vCenter server, we will have VirtualCenterConfig and VolumeManagers for each
// participating vCenter server.
type Managers struct {
	// map of VC Host to *VirtualCenterConfig
	VcenterConfigs map[commontypes.FQDN]*cnsvsphere.VirtualCenterConfig
	CnsConfig      *config.Config
	// map of VC Host to Volume Manager
	VolumeManagers map[commontypes.FQDN]cnsvolume.Manager
	VcenterManager cnsvsphere.VirtualCenterManager
}

// CreateVolumeSpec is the Volume Spec used by CSI driver
type CreateVolumeSpec struct {
	ScParams    *StorageClassParams
	CryptoKeyID *CryptoKeyID
	Name        string
	// TODO: Move this StorageClassParams
	StoragePolicyID string
	// TODO: Move this StorageClassParams
	AffineToHost            string
	VolumeType              string
	VsanDatastoreURL        string // Datastore URL used by host local volumes (vSAN Direct/vSAN SNA)
	ContentSourceSnapshotID string // SnapshotID from VolumeContentSource in CreateVolumeRequest
	CapacityMB              int64
	IsLinkedCloneRequest    bool
	// Hosts holds the candidate ESX HostSystem MoRefs supplied to CNS for host-local storage
	// policy provisioning. CNS selects the final host from this set and returns it in the
	// placement result. Empty for non-host-local volumes.
	Hosts []vim25types.ManagedObjectReference
}

// StorageClassParams represents the storage class parameterss
type StorageClassParams struct {
	DatastoreURL      string
	StoragePolicyName string
	// StoragePolicyID is the storage policy's immutable SPBM profile UUID, set via the
	// "storagepolicyid" StorageClass parameter (vanilla only). When set, it is
	// authoritative: it is used directly without a PBM name lookup, and if
	// StoragePolicyName is also set, the name is treated as a human-readable comment and
	// is neither validated nor resolved. See ResolveStoragePolicyID.
	StoragePolicyID string
	CSIMigration    string
	Datastore       string
}

type CryptoKeyID struct {
	KeyID       string
	KeyProvider string
}
