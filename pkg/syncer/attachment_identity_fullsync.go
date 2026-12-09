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

package syncer

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/object"
	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	clientset "k8s.io/client-go/kubernetes"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// backfillAttachmentVMIdentities is best effort and bounded so an unavailable VM
// or API server cannot hold up the rest of full sync indefinitely. Only PVs owned
// by this full-sync vCenter are eligible. Never infer an old attachment's VM from
// a current Node/CSINode: that node name may have been reused after VM deletion.
func backfillAttachmentVMIdentities(ctx context.Context, metadataSyncer *metadataSyncInformer,
	vc *vsphere.VirtualCenter, pvs []*v1.PersistentVolume) {
	if metadataSyncer.vaLister == nil || (metadataSyncer.clusterFlavor != cnstypes.CnsClusterFlavorVanilla &&
		metadataSyncer.clusterFlavor != cnstypes.CnsClusterFlavorWorkload) {
		return
	}
	log := logger.GetLogger(ctx).With("operation", "attachmentIdentityFullSync", "vCenter", vc.Config.Host)
	attachments, err := metadataSyncer.vaLister.List(labels.Everything())
	if err != nil {
		log.Warnw("Cannot list VolumeAttachments", "error", err)
		return
	}
	pvNames := make(map[string]struct{}, len(pvs))
	for _, pv := range pvs {
		pvNames[pv.Name] = struct{}{}
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	instanceUUID := metadataSyncer.clusterFlavor == cnstypes.CnsClusterFlavorWorkload
	// Resolve each VM at most once per pass, including failed lookups. Completed
	// identities are skipped on subsequent passes; failures are retried then.
	identities := make(map[string]map[string]string)
	for _, va := range attachments {
		if ctx.Err() != nil {
			log.Warnw("Stopping attachment identity backfill pass", "error", ctx.Err())
			return
		}
		metadata := va.Status.AttachmentMetadata
		if va.Spec.Attacher != common.VSphereCSIDriverName || !va.Status.Attached ||
			va.Spec.Source.PersistentVolumeName == nil || metadata[common.AttributeDiskType] != common.DiskTypeBlockVolume ||
			metadata[common.AttributeFakeAttached] == "true" ||
			metadata[common.AttributeVmMoRef] != "" || metadata[common.AttributeVCenterInstanceUUID] != "" {
			continue
		}
		if _, belongsToVC := pvNames[*va.Spec.Source.PersistentVolumeName]; !belongsToVC {
			continue
		}
		attachmentLog := log.With("volumeAttachment", va.Name, "nodeName", va.Spec.NodeName)
		vmUUID := metadata[common.AttributeVmUUID]
		if !instanceUUID {
			vmUUID = va.Annotations["csi.alpha.kubernetes.io/node-id"]
			if savedUUID := metadata[common.AttributeVmUUID]; savedUUID != "" && !strings.EqualFold(savedUUID, vmUUID) {
				attachmentLog.Warnw("Conflicting attachment VM UUIDs", "nodeID", vmUUID, "savedVMUUID", savedUUID)
				continue
			}
		}
		vmUUID = strings.ToLower(vmUUID)
		attachmentLog = attachmentLog.With("vmUUID", vmUUID)
		if _, err := uuid.Parse(vmUUID); err != nil {
			attachmentLog.Warnw("VolumeAttachment has no saved VM UUID", "error", err)
			continue
		}
		identity, lookedUp := identities[vmUUID]
		if !lookedUp {
			identity, err = lookupAttachmentVMIdentity(ctx, vc, vmUUID, instanceUUID)
			identities[vmUUID] = identity
			if err != nil {
				attachmentLog.Warnw("Cannot verify attachment VM", "error", err)
				continue
			}
		}
		if identity == nil {
			continue
		}
		if err := patchAttachmentVMIdentity(ctx, metadataSyncer.k8sInformerManager.Client(), va, identity); err != nil {
			attachmentLog.Warnw("Cannot backfill VolumeAttachment", "error", err)
			continue
		}
		attachmentLog.Info("Backfilled VolumeAttachment VM identity")
	}
}

func lookupAttachmentVMIdentity(ctx context.Context, vc *vsphere.VirtualCenter, vmUUID string,
	instanceUUID bool) (map[string]string, error) {
	// Search only this vCenter, using the UUID persisted when the volume was attached.
	ref, err := object.NewSearchIndex(vc.Client.Client).FindByUuid(ctx, nil, vmUUID, true, &instanceUUID)
	if err != nil {
		return nil, err
	}
	if ref == nil {
		return nil, vsphere.ErrVMNotFound
	}
	identity, err := common.AttachmentVMIdentity(vc, &vsphere.VirtualMachine{
		VirtualMachine: object.NewVirtualMachine(vc.Client.Client, ref.Reference()), UUID: vmUUID,
	})
	if err != nil {
		return nil, err
	}
	vm, err := common.GetSavedAttachmentVM(ctx, vc, identity, instanceUUID)
	if err != nil {
		return nil, err
	}
	if vm == nil {
		return nil, errors.New("VM disappeared during identity lookup")
	}
	return identity, nil
}

func patchAttachmentVMIdentity(ctx context.Context, client clientset.Interface,
	va *storagev1.VolumeAttachment, identity map[string]string) error {
	// Optimistic concurrency protects a newer attach/detach or a replacement VA.
	// Merge only the identity keys, preserving the attacher's other status fields.
	patch, err := json.Marshal(map[string]interface{}{
		"metadata": map[string]interface{}{"uid": va.UID, "resourceVersion": va.ResourceVersion},
		"status":   map[string]interface{}{"attachmentMetadata": identity},
	})
	if err != nil {
		return err
	}
	_, err = client.StorageV1().VolumeAttachments().Patch(ctx, va.Name, types.MergePatchType,
		patch, metav1.PatchOptions{}, "status")
	return err
}
