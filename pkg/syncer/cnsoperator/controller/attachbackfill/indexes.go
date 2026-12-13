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

package attachbackfill

import (
	"context"
	"fmt"

	"sigs.k8s.io/controller-runtime/pkg/client"

	legacyv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmattachment/v1alpha1"
	batchv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
)

const (
	// BatchAttachmentClaimNameIndex is the field index on CnsNodeVMBatchAttachment that is keyed by
	// PVC name. It holds every claim name in the spec and in the status.
	BatchAttachmentClaimNameIndex = "attachbackfill.batch.claimName"
	// LegacyAttachmentVolumeNameIndex is the field index on CnsNodeVmAttachment that is keyed by
	// the PVC name in spec.volumename.
	LegacyAttachmentVolumeNameIndex = "attachbackfill.legacy.volumeName"
)

// batchAttachmentClaimNames returns the PVC names that a CnsNodeVMBatchAttachment names in its spec
// or in its status, without duplicates and without empty names. A status entry can name a PVC that
// is no longer in the spec while a detach is under way, so both lists are indexed.
func batchAttachmentClaimNames(obj client.Object) []string {
	cr, ok := obj.(*batchv1alpha1.CnsNodeVMBatchAttachment)
	if !ok {
		return nil
	}
	seen := make(map[string]struct{}, len(cr.Spec.Volumes)+len(cr.Status.VolumeStatus))
	names := make([]string, 0, len(cr.Spec.Volumes)+len(cr.Status.VolumeStatus))
	add := func(name string) {
		if name == "" {
			return
		}
		if _, dup := seen[name]; dup {
			return
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}
	for _, vol := range cr.Spec.Volumes {
		add(vol.PersistentVolumeClaim.ClaimName)
	}
	for _, vol := range cr.Status.VolumeStatus {
		add(vol.PersistentVolumeClaim.ClaimName)
	}
	return names
}

// legacyAttachmentVolumeName returns the PVC name that a legacy CnsNodeVmAttachment names in
// spec.volumename, or nil when it is empty.
func legacyAttachmentVolumeName(obj client.Object) []string {
	cr, ok := obj.(*legacyv1alpha1.CnsNodeVmAttachment)
	if !ok || cr.Spec.VolumeName == "" {
		return nil
	}
	return []string{cr.Spec.VolumeName}
}

// registerIndexes registers the PVC-name field indexes on both attachment CR kinds.
// It must be called before the manager starts.
func registerIndexes(ctx context.Context, indexer client.FieldIndexer) error {
	if err := indexer.IndexField(ctx, &batchv1alpha1.CnsNodeVMBatchAttachment{},
		BatchAttachmentClaimNameIndex, batchAttachmentClaimNames); err != nil {
		return fmt.Errorf("failed to add field index %q for CnsNodeVMBatchAttachment: %w",
			BatchAttachmentClaimNameIndex, err)
	}
	if err := indexer.IndexField(ctx, &legacyv1alpha1.CnsNodeVmAttachment{},
		LegacyAttachmentVolumeNameIndex, legacyAttachmentVolumeName); err != nil {
		return fmt.Errorf("failed to add field index %q for CnsNodeVmAttachment: %w",
			LegacyAttachmentVolumeNameIndex, err)
	}
	return nil
}

// ListBatchAttachmentsForPVC returns the CnsNodeVMBatchAttachments in the namespace that name the
// PVC in their spec or status. The reader must be backed by a cache that has the index registered.
func ListBatchAttachmentsForPVC(ctx context.Context, c client.Reader, namespace,
	pvcName string) ([]batchv1alpha1.CnsNodeVMBatchAttachment, error) {
	list := &batchv1alpha1.CnsNodeVMBatchAttachmentList{}
	if err := c.List(ctx, list, client.InNamespace(namespace),
		client.MatchingFields{BatchAttachmentClaimNameIndex: pvcName}); err != nil {
		return nil, fmt.Errorf("failed to list CnsNodeVMBatchAttachments for PVC %s/%s: %w",
			namespace, pvcName, err)
	}
	return list.Items, nil
}

// ListLegacyAttachmentsForPVC returns the legacy CnsNodeVmAttachments in the namespace that name
// the PVC in spec.volumename. The reader must be backed by a cache that has the index registered.
func ListLegacyAttachmentsForPVC(ctx context.Context, c client.Reader, namespace,
	pvcName string) ([]legacyv1alpha1.CnsNodeVmAttachment, error) {
	list := &legacyv1alpha1.CnsNodeVmAttachmentList{}
	if err := c.List(ctx, list, client.InNamespace(namespace),
		client.MatchingFields{LegacyAttachmentVolumeNameIndex: pvcName}); err != nil {
		return nil, fmt.Errorf("failed to list CnsNodeVmAttachments for PVC %s/%s: %w",
			namespace, pvcName, err)
	}
	return list.Items, nil
}
