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
	"slices"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterspiv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/clusterstoragepolicyinfo/v1alpha1"
	policysyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	storagepolicyv1alpha3 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagepolicy/v1alpha3"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

const (
	// encryptedStorageClassNamesConfigMap matches pkg/common/cns-lib/crypto/internal so the
	// scan checks encryption support using the same source of truth as validatePVCVACChangeCrypto
	// without issuing per-PVC API requests.
	encryptedStorageClassNamesConfigMap = "encrypted-storage-class-names"
	storageClassKind                    = "StorageClass"
	volumeAttributesClassKind           = "VolumeAttributesClass"
	hostLocalPolicySkipMessage          = "VolumeAttributesClass changes to or from a host-local " +
		"storage policy are unsupported"
)

// policySnapshot holds a point-in-time view of StorageClasses, VolumeAttributesClasses,
// ClusterStoragePolicyInfos, StoragePolicyQuotas, and encryption markings for one scan.
type policySnapshot struct {
	storageClasses         map[string]*storagev1.StorageClass
	vacs                   map[string]*storagev1.VolumeAttributesClass
	vacsByPolicyID         map[string][]string            // lowercase policyID -> sorted VAC names
	canonicalVACByPolicyID map[string]string              // lowercase policyID -> K8sCompliantName from ClusterSPI
	spqsByNamespace        map[string]map[string]struct{} // namespace -> set of lowercase storagePolicyId
	encryptedPolicyIDs     map[string]struct{}            // lowercase policyIDs supporting encryption
}

func newPolicySnapshot() *policySnapshot {
	return &policySnapshot{
		storageClasses:         make(map[string]*storagev1.StorageClass),
		vacs:                   make(map[string]*storagev1.VolumeAttributesClass),
		vacsByPolicyID:         make(map[string][]string),
		canonicalVACByPolicyID: make(map[string]string),
		spqsByNamespace:        make(map[string]map[string]struct{}),
		encryptedPolicyIDs:     make(map[string]struct{}),
	}
}

func canonicalPolicyID(id string) string {
	return strings.ToLower(strings.TrimSpace(id))
}

// loadPolicySnapshot builds a policySnapshot once per scan for the candidate namespaces.
func loadPolicySnapshot(
	ctx context.Context,
	reader client.Reader,
	csiNamespace string,
	namespaces []string,
) (*policySnapshot, error) {
	snap := newPolicySnapshot()

	scList := &storagev1.StorageClassList{}
	if err := reader.List(ctx, scList); err != nil {
		return nil, fmt.Errorf("failed to list StorageClasses: %w", err)
	}
	for i := range scList.Items {
		sc := scList.Items[i].DeepCopy()
		snap.storageClasses[sc.Name] = sc
	}

	vacList := &storagev1.VolumeAttributesClassList{}
	if err := reader.List(ctx, vacList); err != nil {
		return nil, fmt.Errorf("failed to list VolumeAttributesClasses: %w", err)
	}
	for i := range vacList.Items {
		vac := vacList.Items[i].DeepCopy()
		snap.vacs[vac.Name] = vac
		if vac.DriverName != common.VSphereCSIDriverName {
			continue
		}
		if policyID := canonicalPolicyID(crypto.GetStoragePolicyIDFromVAC(vac)); policyID != "" {
			snap.vacsByPolicyID[policyID] = append(snap.vacsByPolicyID[policyID], vac.Name)
		}
	}
	for policyID := range snap.vacsByPolicyID {
		sort.Strings(snap.vacsByPolicyID[policyID])
	}

	// Read ClusterStoragePolicyInfo to break ties when multiple VACs reference the same policy ID.
	// The CRD is optional (gated on SupportsExposingStoragePolicyAttributes), so treat missing CRD
	// as no preferred names.
	cspiList := &clusterspiv1alpha1.ClusterStoragePolicyInfoList{}
	if err := reader.List(ctx, cspiList); err != nil {
		if !meta.IsNoMatchError(err) && !apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("failed to list ClusterStoragePolicyInfos: %w", err)
		}
	} else {
		for i := range cspiList.Items {
			cspi := &cspiList.Items[i]
			volumeClassName := strings.TrimSpace(cspi.Status.VolumeClassName)
			if volumeClassName == "" {
				continue
			}
			// Match either the VAC named after the canonical VolumeClassName or the ClusterSPI's
			// own name (which may be a renamed alias whose Status.VolumeClassName points to the
			// canonical VAC).
			for _, candidateVACName := range []string{volumeClassName, cspi.Name} {
				vac, ok := snap.vacs[candidateVACName]
				if !ok || vac.DriverName != common.VSphereCSIDriverName {
					continue
				}
				if policyID := canonicalPolicyID(crypto.GetStoragePolicyIDFromVAC(vac)); policyID != "" {
					if slices.Contains(snap.vacsByPolicyID[policyID], volumeClassName) {
						snap.canonicalVACByPolicyID[policyID] = volumeClassName
					}
				}
			}
		}
	}

	// Load encryption markings once from the shared encrypted-storage-class-names ConfigMap.
	if csiNamespace != "" {
		cm := &corev1.ConfigMap{}
		err := reader.Get(ctx, client.ObjectKey{
			Namespace: csiNamespace,
			Name:      encryptedStorageClassNamesConfigMap,
		}, cm)
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return nil, fmt.Errorf("failed to get ConfigMap %s/%s: %w",
					csiNamespace, encryptedStorageClassNamesConfigMap, err)
			}
		} else {
			populateEncryptedPolicyIDs(snap, cm.OwnerReferences)
		}
	}

	// Load StoragePolicyQuotas per unique candidate namespace.
	seenNS := make(map[string]struct{}, len(namespaces))
	for _, ns := range namespaces {
		if ns == "" {
			continue
		}
		if _, dup := seenNS[ns]; dup {
			continue
		}
		seenNS[ns] = struct{}{}

		policySet, err := loadNamespacePolicyAssignments(ctx, reader, ns)
		if err != nil {
			return nil, err
		}
		snap.spqsByNamespace[ns] = policySet
	}

	return snap, nil
}

func loadNamespacePolicyAssignments(
	ctx context.Context, reader client.Reader, namespace string,
) (map[string]struct{}, error) {
	list := &storagepolicyv1alpha3.StoragePolicyQuotaList{}
	if err := reader.List(ctx, list, client.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("failed to list StoragePolicyQuotas in namespace %q: %w", namespace, err)
	}
	policies := make(map[string]struct{}, len(list.Items))
	for _, quota := range list.Items {
		if id := canonicalPolicyID(quota.Spec.StoragePolicyId); id != "" && quota.DeletionTimestamp.IsZero() {
			policies[id] = struct{}{}
		}
	}
	return policies, nil
}

func populateEncryptedPolicyIDs(snap *policySnapshot, ownerRefs []metav1.OwnerReference) {
	storageGV := storagev1.SchemeGroupVersion.String()
	for _, ref := range ownerRefs {
		if ref.APIVersion != storageGV {
			continue
		}
		switch ref.Kind {
		case storageClassKind:
			if sc, ok := snap.storageClasses[ref.Name]; ok && sc.UID == ref.UID {
				if pid := canonicalPolicyID(crypto.GetStoragePolicyID(sc)); pid != "" {
					snap.encryptedPolicyIDs[pid] = struct{}{}
				}
			}
		case volumeAttributesClassKind:
			if vac, ok := snap.vacs[ref.Name]; ok && vac.UID == ref.UID {
				if pid := canonicalPolicyID(crypto.GetStoragePolicyIDFromVAC(vac)); pid != "" {
					snap.encryptedPolicyIDs[pid] = struct{}{}
				}
			}
		}
	}
}

// effectivePolicyID returns the PVC's effective storage policy ID: the VAC's policy if
// spec.volumeAttributesClassName is set, otherwise the StorageClass's policy.
// Returns ("", false) when the StorageClass or VAC is missing or carries no storagePolicyID.
func (s *policySnapshot) effectivePolicyID(pvc *corev1.PersistentVolumeClaim) (string, bool) {
	if s == nil || pvc == nil {
		return "", false
	}
	if pvc.Spec.VolumeAttributesClassName != nil && *pvc.Spec.VolumeAttributesClassName != "" {
		vac, ok := s.vacs[*pvc.Spec.VolumeAttributesClassName]
		if !ok {
			return "", false
		}
		pid := strings.TrimSpace(crypto.GetStoragePolicyIDFromVAC(vac))
		return pid, pid != ""
	}
	if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName == "" {
		return "", false
	}
	sc, ok := s.storageClasses[*pvc.Spec.StorageClassName]
	if !ok {
		return "", false
	}
	pid := strings.TrimSpace(crypto.GetStoragePolicyID(sc))
	return pid, pid != ""
}

// isHostLocalVACChange follows admission's precedence for the source policy.
func (s *policySnapshot) isHostLocalVACChange(pvc *corev1.PersistentVolumeClaim, targetVAC string) bool {
	if target := s.vacs[targetVAC]; target != nil && target.Annotations[common.AnnHostLocalPolicy] == "true" {
		return true
	}
	if name := derefString(pvc.Spec.VolumeAttributesClassName); name != "" {
		vac := s.vacs[name]
		return vac != nil && vac.Annotations[common.AnnHostLocalPolicy] == "true"
	}
	sc := s.storageClasses[derefString(pvc.Spec.StorageClassName)]
	return sc != nil && sc.Annotations[common.AnnHostLocalPolicy] == "true"
}

// selectTargetVAC picks the VAC for cnsPolicyID. Prefer the VAC whose name matches the policy's
// ClusterStoragePolicyInfo.Status.VolumeClassName; otherwise require a single matching VAC.
func (s *policySnapshot) selectTargetVAC(cnsPolicyID string) (vacName, skipReason, msg string) {
	key := canonicalPolicyID(cnsPolicyID)
	if key == "" {
		return "", policysyncv1alpha1.ReasonNoVACForPolicy,
			"CNS volume has no storage policy ID"
	}
	candidates := s.vacsByPolicyID[key]
	if len(candidates) == 0 {
		return "", policysyncv1alpha1.ReasonNoVACForPolicy,
			fmt.Sprintf("no VolumeAttributesClass found for storage policy %s", cnsPolicyID)
	}
	if pref := s.canonicalVACByPolicyID[key]; pref != "" && slices.Contains(candidates, pref) {
		return pref, "", ""
	}
	if len(candidates) == 1 {
		return candidates[0], "", ""
	}
	return "", policysyncv1alpha1.ReasonAmbiguousVAC,
		fmt.Sprintf(
			"multiple VolumeAttributesClasses (%s) match storage policy %s "+
				"and none matches its canonical K8sCompliantName",
			strings.Join(candidates, ", "), cnsPolicyID)
}

// isPolicyAssignedToNamespace reports whether storagePolicyID has a StoragePolicyQuota in namespace.
func (s *policySnapshot) isPolicyAssignedToNamespace(namespace, storagePolicyID string) bool {
	if s == nil {
		return false
	}
	policies, ok := s.spqsByNamespace[namespace]
	if !ok {
		return false
	}
	_, assigned := policies[canonicalPolicyID(storagePolicyID)]
	return assigned
}

// isEncryptionPolicyMismatch reports whether patching pvc to targetVACName would be denied by
// validatePVCVACChangeCrypto: the PVC has an EncryptionClass annotation, its currently backing
// storage policy supports encryption, and targetVACName's policy does not support encryption.
func (s *policySnapshot) isEncryptionPolicyMismatch(pvc *corev1.PersistentVolumeClaim, targetVACName string) bool {
	if s == nil || pvc == nil || targetVACName == "" {
		return false
	}
	if crypto.GetEncryptionClassNameForPVC(pvc) == "" {
		return false
	}
	targetVAC, ok := s.vacs[targetVACName]
	if !ok {
		return false
	}
	targetPolicyID := canonicalPolicyID(crypto.GetStoragePolicyIDFromVAC(targetVAC))
	if targetPolicyID != "" {
		if _, encrypted := s.encryptedPolicyIDs[targetPolicyID]; encrypted {
			return false
		}
	}

	// Determine the policy currently backing the volume, matching crypto.IsEncryptedStoragePolicyForPVC:
	// status.currentVolumeAttributesClassName when set, else spec.storageClassName.
	var currentPolicyID string
	if pvc.Status.CurrentVolumeAttributesClassName != nil && *pvc.Status.CurrentVolumeAttributesClassName != "" {
		if currentVAC, found := s.vacs[*pvc.Status.CurrentVolumeAttributesClassName]; found {
			currentPolicyID = canonicalPolicyID(crypto.GetStoragePolicyIDFromVAC(currentVAC))
		}
	} else if pvc.Spec.StorageClassName != nil && *pvc.Spec.StorageClassName != "" {
		if sc, found := s.storageClasses[*pvc.Spec.StorageClassName]; found {
			currentPolicyID = canonicalPolicyID(crypto.GetStoragePolicyID(sc))
		}
	}
	if currentPolicyID == "" {
		return false
	}
	_, currentEncrypted := s.encryptedPolicyIDs[currentPolicyID]
	return currentEncrypted
}
