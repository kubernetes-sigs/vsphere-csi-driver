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

package types

import (
	"time"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
)

const (
	// CNSFinalizer is the finalizer on CNSNodeVmAttachment and CnsVolumeMetadata controllers
	CNSFinalizer = "cns.vmware.com"

	// CNSPvcFinalizer is the finalizer on Supervisor PVC managed by CNsNodeVMAttachment controller
	// to avoid Detach-Delete race which in-turn avoids ResourceInUse errors
	CNSPvcFinalizer = "cns.vmware.com/pvc-protection"

	// UsedByVMAnnotationPrefix is the prefix of the annotation written on a PVC when it is
	// attached to a VM Service VM (full key: "cns.vmware.com/usedby-vm-<vm-instance-uuid>").
	// Written by CnsNodeVMBatchAttachment on attach and removed on detach.
	UsedByVMAnnotationPrefix = attachintent.UsedByVMPrefix

	// CNSVolumeFinalizer is the finalizer on Supervisor PVC created from Guest cluster
	// and associated with Guest cluster PVC,
	// This finalizer is added to avoid deletion of such PVCs directly from Supervisor.
	CNSVolumeFinalizer = "cns.vmware.com/pvc-delete-protection"

	// CNSSnapshotFinalizer is the finalizer on Supervisor VolumeSnapshot created from Guest cluster
	// and associated with Guest cluster VolumeSnapshot,
	// This finalizer is added to avoid deletion of such VolumeSnapshots directly from Supervisor.
	CNSSnapshotFinalizer = "cns.vmware.com/volumesnapshot-protection"

	// CNSUnregisterVolumeFinalizer is the finalizer added to CNSUnregisterVolume CRs
	// to handle deletion gracefully.
	CNSUnregisterVolumeFinalizer = "cns.vmware.com/unregister-volume"

	// CNSUnregisterProtectionFinalizer is the finalizer on Supervisor PVC
	// to avoid deletion of PVCs which are in the process of being unregistered.
	CNSUnregisterProtectionFinalizer = "cns.vmware.com/unregister-protection"

	// CNSRegisterVolumeFinalizer is the finalizer added to CNSRegisterVolume CRs
	// to handle deletion gracefully and prevent race conditions with unregister operations.
	CNSRegisterVolumeFinalizer = "cns.vmware.com/register-volume"

	// CNSVolumePolicySyncFinalizer is the finalizer on a CnsVolumePolicySync. On delete the
	// controller removes the hints (and their labels and results) that the sweep wrote on
	// Supervisor PVCs, so a deleted sweep leaves nothing for a VKS cluster to act on.
	CNSVolumePolicySyncFinalizer = "cns.vmware.com/volume-policy-sync-cleanup"

	// VSphereCSIDriverName is the vsphere CSI driver name
	VSphereCSIDriverName = "csi.vsphere.vmware.com"

	// Label that points to a VM name. This is added to CNSRegisterVolume CR and PVC.
	LabelVirtualMachineName = "vm.consumer.storage.com/name"
	// Label that points to a StoragePolicyReservation CR name. This is added to CNSRegisterVolume CR and PVC.
	LabelStoragePolicyReservationName = "quota.storage.vmware.com/storagepolicyreservation-name"
	// MaxBackOffDurationForReconciler for supervisor APIs is set to 5 minutes
	MaxBackOffDurationForReconciler = 5 * time.Minute
)
