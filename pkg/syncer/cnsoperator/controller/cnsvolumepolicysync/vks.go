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
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/validate/content"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	metadata "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumemetadata/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

// A retained guest PV can outlive its claim. Preserve the claim identity
// separately from the fact that a volume has guest references.
type guestVolumeMetadata struct {
	clusterID, namespace, name, uid string
	ambiguous                       bool
}

// listGuestVolumeNames finds Supervisor PVCs already referenced by guest metadata.
// Statically registered volumes may have metadata before pvCSI backfills the PVC's markers.
func listGuestVolumeNames(ctx context.Context, reader client.Reader, namespace string) (
	map[string]guestVolumeMetadata, error) {
	list := &metadata.CnsVolumeMetadataList{}
	if err := reader.List(ctx, list, client.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("failed to list guest volume metadata in namespace %q: %w", namespace, err)
	}
	names := make(map[string]guestVolumeMetadata)
	for _, item := range list.Items {
		spec := &item.Spec
		for _, name := range spec.VolumeNames {
			info, seen := names[name]
			if spec.GuestClusterID == "" || (seen && info.clusterID != spec.GuestClusterID) {
				info.ambiguous = true
			}
			info.clusterID = spec.GuestClusterID
			if spec.EntityType == metadata.CnsOperatorEntityTypePVC {
				uid, ok := strings.CutPrefix(item.Name, spec.GuestClusterID+"-")
				if !ok || uid == "" || info.uid != "" || len(spec.VolumeNames) != 1 ||
					item.DeletionTimestamp != nil || spec.EntityName == "" || spec.Namespace == "" {
					info.ambiguous = true
				}
				info.uid, info.name, info.namespace = uid, spec.EntityName, spec.Namespace
			}
			names[name] = info
		}
	}
	return names, nil
}

const (
	maxGuestPVCNamespaceLen = 63
	maxGuestPVCNameLen      = 253
)

// guestPVCInfo holds the VKS guest identity extracted from a Supervisor PVC.
type guestPVCInfo struct {
	isVKS             bool
	guestCluster      string
	guestClusterID    string
	guestPVCNamespace string
	guestPVCName      string
}

// detectVKSBackedPVC identifies whether pvc backs a VKS guest PVC and extracts its guest cluster
// and guest PVC metadata when present.
//
// Detection fails closed: either the csi.vsphere.volume/guest-cluster-pvc annotation (even if its
// JSON is incomplete or unparseable) or any label key containing TKGService marks the PVC as
// VKS-backed so a guest-backed PVC is never mistaken for a direct Supervisor PVC.
func detectVKSBackedPVC(pvc *corev1.PersistentVolumeClaim) guestPVCInfo {
	if pvc == nil {
		return guestPVCInfo{}
	}
	var info guestPVCInfo

	if raw, ok := pvc.Annotations[common.AnnKeyGuestClusterPvc]; ok {
		info.isVKS = true
		var parsed map[string]string
		if err := json.Unmarshal([]byte(raw), &parsed); err == nil {
			if name := strings.TrimSpace(parsed[common.GuestClusterAnnotKeyClusterName]); name != "" &&
				len(validation.IsDNS1123Subdomain(name)) == 0 {
				info.guestCluster = name
			}
			if id := strings.TrimSpace(parsed[common.GuestClusterAnnotKeyClusterID]); id != "" &&
				len(content.IsLabelValue(id)) == 0 {
				info.guestClusterID = id
			}
			if ns := strings.TrimSpace(parsed[common.GuestClusterAnnotKeyNamespace]); ns != "" &&
				len(ns) <= maxGuestPVCNamespaceLen {
				info.guestPVCNamespace = ns
			}
			if name := strings.TrimSpace(parsed[common.GuestClusterAnnotKeyName]); name != "" &&
				len(name) <= maxGuestPVCNameLen {
				info.guestPVCName = name
			}
		}
	}

	if len(pvc.Labels) > 0 {
		keys := make([]string, 0, len(pvc.Labels))
		for k := range pvc.Labels {
			if strings.Contains(k, common.TKGServiceLabelMarker) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			info.isVKS = true
			if prefix, _, hasSlash := strings.Cut(k, "/"); hasSlash && prefix != "" && info.guestCluster == "" {
				info.guestCluster = prefix
			}
			if val := strings.TrimSpace(pvc.Labels[k]); val != "" && info.guestClusterID == "" {
				info.guestClusterID = val
			}
		}
	}

	return info
}

// isVKSNodeOrBootDiskPVC reports whether pvc is owned by a VirtualMachine or VSphereMachine
// (a VKS node disk or VM boot disk). Such PVCs are excluded from policy sync and are not counted
// as guest workload PVCs.
func isVKSNodeOrBootDiskPVC(pvc *corev1.PersistentVolumeClaim) bool {
	if pvc == nil {
		return false
	}
	for _, owner := range pvc.OwnerReferences {
		if owner.Kind == common.OwnerKindVirtualMachine || owner.Kind == common.OwnerKindVSphereMachine {
			return true
		}
	}
	return false
}
