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

package k8sorchestrator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"

	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const (
	attachmentNodeIndex = "csiAttachmentNode"
	// The external-attacher persists the CSI node ID before calling attach.
	attachmentNodeIDAnnotation = "csi.alpha.kubernetes.io/node-id"
)

func attachmentNodeIndexFunc(obj interface{}) ([]string, error) {
	va, ok := obj.(*storagev1.VolumeAttachment)
	if !ok {
		return nil, errors.New("expected VolumeAttachment")
	}
	if va.Spec.Attacher != common.VSphereCSIDriverName {
		return nil, nil
	}
	keys := []string{"name/" + va.Spec.NodeName}
	if nodeID := va.Annotations[attachmentNodeIDAnnotation]; nodeID != "" {
		keys = append(keys, "id/"+nodeID)
	}
	return keys, nil
}

// getVolumeAttachmentByNodeID works after Node deletion and controller restart.
// The external-attacher's node ID annotation selects candidates; the standard VA
// name binds the request's original volume handle to the Kubernetes node name.
// In particular, migrated handles must not be replaced with their CNS ID here.
func (c *K8sOrchestrator) getVolumeAttachmentByNodeID(ctx context.Context, volumeID, nodeID string) (
	*storagev1.VolumeAttachment, error) {
	log := logger.GetLogger(ctx).With("volumeID", volumeID, "nodeID", nodeID)
	informer := c.informerManager.GetVolumeAttachmentInformer()
	if informer == nil {
		return nil, errors.New("volume attachment informer is not registered")
	}
	if !informer.HasSynced() {
		return nil, errors.New("volume attachment cache has not synced")
	}
	var match *storagev1.VolumeAttachment
	for _, key := range []string{"id/" + nodeID, "name/" + nodeID} {
		candidates, err := informer.GetIndexer().ByIndex(attachmentNodeIndex, key)
		if err != nil {
			return nil, err
		}
		for _, obj := range candidates {
			va := obj.(*storagev1.VolumeAttachment)
			digest := sha256.Sum256([]byte(volumeID + common.VSphereCSIDriverName + va.Spec.NodeName))
			name := "csi-" + hex.EncodeToString(digest[:])
			if va.Name != name {
				continue
			}
			if match != nil && match.Name != va.Name {
				log.Errorw("Multiple volume attachments match request", "volumeAttachments", []string{match.Name, va.Name})
				return nil, errors.New("multiple volume attachments match request")
			}
			match = va
		}
	}
	if match == nil {
		return nil, apierrors.NewNotFound(storagev1.Resource("volumeattachments"), volumeID+"/"+nodeID)
	}
	// Read current metadata before using a saved VM identity. A delayed informer
	// update must not cause us to act on an old incarnation of an attachment.
	current, err := c.k8sClient.StorageV1().VolumeAttachments().Get(ctx, match.Name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if current.UID != match.UID || current.Spec.Attacher != common.VSphereCSIDriverName ||
		current.Spec.NodeName != match.Spec.NodeName ||
		(current.Annotations[attachmentNodeIDAnnotation] != nodeID && current.Spec.NodeName != nodeID) {
		log.Errorw("Volume attachment changed during lookup", "volumeAttachment", match.Name,
			"cachedUID", match.UID, "currentUID", current.UID, "currentNodeID", current.Annotations[attachmentNodeIDAnnotation])
		return nil, errors.New("volume attachment changed during lookup")
	}
	return current, nil
}
