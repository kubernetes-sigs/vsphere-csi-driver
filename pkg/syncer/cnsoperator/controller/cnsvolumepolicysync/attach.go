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

package cnsvolumepolicysync

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	clientset "k8s.io/client-go/kubernetes"
	storagelistersv1 "k8s.io/client-go/listers/storage/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	cnsnodevmattachmentv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmattachment/v1alpha1"
	cnsnodevmbatchattachmentv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/utils"
)

// attachmentSnapshot records every PV and PVC currently attached across all Supervisor attachment
// sources: VolumeAttachments (PodVMs), VirtualMachine spec/status volumes (VKS node VMs and VM
// Service VMs), CnsNodeVMBatchAttachments, and legacy CnsNodeVmAttachments.
type attachmentSnapshot struct {
	attachedPVs  map[string]struct{}
	attachedPVCs map[string]struct{} // keyed by "<namespace>/<pvcName>"
}

func newAttachmentSnapshot() *attachmentSnapshot {
	return &attachmentSnapshot{
		attachedPVs:  make(map[string]struct{}),
		attachedPVCs: make(map[string]struct{}),
	}
}

func (a *attachmentSnapshot) isAttached(pvc *corev1.PersistentVolumeClaim) bool {
	if a == nil || pvc == nil {
		return false
	}
	if pvc.Spec.VolumeName != "" {
		if _, ok := a.attachedPVs[pvc.Spec.VolumeName]; ok {
			return true
		}
	}
	_, ok := a.attachedPVCs[pvcKey(pvc.Namespace, pvc.Name)]
	return ok
}

func pvcKey(namespace, name string) string {
	return namespace + "/" + name
}

// loadAttachmentSnapshot builds an attachmentSnapshot for the given namespaces.
func loadAttachmentSnapshot(
	ctx context.Context,
	namespaces []string,
	k8sClient clientset.Interface,
	vaLister storagelistersv1.VolumeAttachmentLister,
	cnsClient client.Reader,
	vmOperatorClient client.Client,
) (*attachmentSnapshot, error) {
	snap := newAttachmentSnapshot()

	if err := loadVolumeAttachmentPVs(ctx, k8sClient, vaLister, snap.attachedPVs); err != nil {
		return nil, err
	}

	seenNS := make(map[string]struct{}, len(namespaces))
	for _, ns := range namespaces {
		if ns == "" {
			continue
		}
		if _, dup := seenNS[ns]; dup {
			continue
		}
		seenNS[ns] = struct{}{}

		if err := loadNamespaceAttachments(ctx, ns, cnsClient, vmOperatorClient, snap.attachedPVCs); err != nil {
			return nil, err
		}
	}
	return snap, nil
}

func loadVolumeAttachmentPVs(
	ctx context.Context,
	k8sClient clientset.Interface,
	vaLister storagelistersv1.VolumeAttachmentLister,
	dst map[string]struct{},
) error {
	var vas []*storagev1.VolumeAttachment
	if vaLister != nil {
		list, err := vaLister.List(labels.Everything())
		if err != nil {
			return fmt.Errorf("failed to list VolumeAttachments from cache: %w", err)
		}
		vas = list
	} else if k8sClient != nil {
		list, err := k8sClient.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
		if err != nil {
			return fmt.Errorf("failed to list VolumeAttachments: %w", err)
		}
		vas = make([]*storagev1.VolumeAttachment, len(list.Items))
		for i := range list.Items {
			vas[i] = &list.Items[i]
		}
	}
	for _, va := range vas {
		if va.Spec.Source.PersistentVolumeName != nil && *va.Spec.Source.PersistentVolumeName != "" {
			dst[*va.Spec.Source.PersistentVolumeName] = struct{}{}
		}
	}
	return nil
}

func loadNamespaceAttachments(
	ctx context.Context,
	namespace string,
	cnsClient client.Reader,
	vmOperatorClient client.Client,
	dst map[string]struct{},
) error {
	if vmOperatorClient != nil {
		vmList, err := utils.ListVirtualMachines(ctx, vmOperatorClient, namespace)
		if err != nil {
			return fmt.Errorf("failed to list VirtualMachines in namespace %q: %w", namespace, err)
		}
		for i := range vmList.Items {
			vm := &vmList.Items[i]
			for _, vol := range vm.Spec.Volumes {
				if vol.PersistentVolumeClaim != nil && vol.PersistentVolumeClaim.ClaimName != "" {
					dst[pvcKey(namespace, vol.PersistentVolumeClaim.ClaimName)] = struct{}{}
				}
			}
			for _, volStatus := range vm.Status.Volumes {
				// VM Operator keeps reporting a detaching volume until detach finishes.
				if name := strings.TrimSuffix(volStatus.Name, ":detaching"); name != "" {
					dst[pvcKey(namespace, name)] = struct{}{}
				}
			}
		}
	}

	if cnsClient != nil {
		batchList := &cnsnodevmbatchattachmentv1alpha1.CnsNodeVMBatchAttachmentList{}
		if err := cnsClient.List(ctx, batchList, client.InNamespace(namespace)); err != nil {
			if !meta.IsNoMatchError(err) && !apierrors.IsNotFound(err) {
				return fmt.Errorf("failed to list CnsNodeVMBatchAttachments in namespace %q: %w", namespace, err)
			}
		} else {
			for i := range batchList.Items {
				ba := &batchList.Items[i]
				for _, vol := range ba.Spec.Volumes {
					if vol.PersistentVolumeClaim.ClaimName != "" {
						dst[pvcKey(namespace, vol.PersistentVolumeClaim.ClaimName)] = struct{}{}
					}
				}
				for _, volStatus := range ba.Status.VolumeStatus {
					if volStatus.PersistentVolumeClaim.ClaimName != "" {
						dst[pvcKey(namespace, volStatus.PersistentVolumeClaim.ClaimName)] = struct{}{}
					}
				}
			}
		}

		legacyList := &cnsnodevmattachmentv1alpha1.CnsNodeVmAttachmentList{}
		if err := cnsClient.List(ctx, legacyList, client.InNamespace(namespace)); err != nil {
			if !meta.IsNoMatchError(err) && !apierrors.IsNotFound(err) {
				return fmt.Errorf("failed to list CnsNodeVmAttachments in namespace %q: %w", namespace, err)
			}
		} else {
			for i := range legacyList.Items {
				att := &legacyList.Items[i]
				if att.Spec.VolumeName != "" {
					dst[pvcKey(namespace, att.Spec.VolumeName)] = struct{}{}
				}
			}
		}
	}

	return nil
}

// isPVCAttachedFresh performs a fresh attachment check for a single PVC across all attachment
// sources before patching or writing a hint.
func isPVCAttachedFresh(
	ctx context.Context,
	pvc *corev1.PersistentVolumeClaim,
	k8sClient clientset.Interface,
	apiReader client.Reader,
	vmOperatorClient client.Client,
) (bool, error) {
	if pvc == nil {
		return false, nil
	}
	snap, err := loadAttachmentSnapshot(ctx, []string{pvc.Namespace}, k8sClient, nil, apiReader, vmOperatorClient)
	if err != nil {
		return false, err
	}
	return snap.isAttached(pvc), nil
}
