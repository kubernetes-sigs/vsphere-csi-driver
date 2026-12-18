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

package clusterstoragepolicyinfo

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/vmware/govmomi/property"
	"github.com/vmware/govmomi/vim25/mo"
	vimtypes "github.com/vmware/govmomi/vim25/types"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	clusterspiv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/clusterstoragepolicyinfo/v1alpha1"
	infraspiv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/infrastoragepolicyinfo/v1alpha1"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fault"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/vsphereinfra"
)

// ownerReferenceKey returns OwnerReference key which is concatenated from the APIVersion, Kind and Name.
func ownerReferenceKey(ref metav1.OwnerReference) string {
	return ref.APIVersion + "/" + ref.Kind + "/" + ref.Name
}

// mergeOwnerReference merges the OwnerReferences slice with the new OwnerReference.
func mergeOwnerReference(refs []metav1.OwnerReference, add metav1.OwnerReference) []metav1.OwnerReference {
	key := ownerReferenceKey(add)
	for i := range refs {
		if ownerReferenceKey(refs[i]) == key {
			if refs[i].UID == add.UID {
				return refs
			}
			out := make([]metav1.OwnerReference, len(refs))
			copy(out, refs)
			out[i] = add
			return out
		}
	}
	out := make([]metav1.OwnerReference, len(refs), len(refs)+1)
	copy(out, refs)
	return append(out, add)
}

// volumeAttributesClassAPIAvailable reports whether the apiserver exposes VolumeAttributesClass
// (storage.k8s.io/v1). VAC is supportted from K8s version 1.34 onwards.
func volumeAttributesClassAPIAvailable(mgr manager.Manager) (bool, error) {
	cfg := mgr.GetConfig()
	if cfg == nil {
		return false, fmt.Errorf("manager REST config is nil")
	}
	return volumeAttributesClassAPIAvailableFromRESTConfig(cfg)
}

// volumeAttributesClassAPIAvailableFromRESTConfig is the REST/discovery implementation used by
// volumeAttributesClassAPIAvailable (also exercised directly in unit tests).
func volumeAttributesClassAPIAvailableFromRESTConfig(cfg *rest.Config) (bool, error) {
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return false, err
	}
	_, lists, err := dc.ServerGroupsAndResources()
	if lists == nil && err != nil {
		return false, err
	}
	gv := storagev1.SchemeGroupVersion.String()
	for _, list := range lists {
		if list.GroupVersion != gv {
			continue
		}
		for i := range list.APIResources {
			if list.APIResources[i].Name == common.VolumeAttributesClassResourceName {
				return true, nil
			}
		}
	}
	return false, nil
}

// generateOwnerReference returns an OwnerReference for the given client.Object.
func generateOwnerReference(scheme *runtime.Scheme, owner client.Object) (metav1.OwnerReference, error) {
	gvk, err := apiutil.GVKForObject(owner, scheme)
	if err != nil {
		return metav1.OwnerReference{}, err
	}
	controller := false
	block := false
	return metav1.OwnerReference{
		APIVersion:         gvk.GroupVersion().String(),
		Kind:               gvk.Kind,
		Name:               owner.GetName(),
		UID:                owner.GetUID(),
		Controller:         &controller,
		BlockOwnerDeletion: &block,
	}, nil
}

// buildClusterSPIRef returns an InfraStoragePolicyInfoSpec ClusterStoragePolicyInfoReference
// pointing at the given ClusterStoragePolicyInfo.
func buildClusterSPIRef(scheme *runtime.Scheme,
	clusterSPI *clusterspiv1alpha1.ClusterStoragePolicyInfo) (infraspiv1alpha1.ClusterStoragePolicyInfoReference, error) {
	gvk, err := apiutil.GVKForObject(clusterSPI, scheme)
	if err != nil {
		return infraspiv1alpha1.ClusterStoragePolicyInfoReference{}, err
	}
	return infraspiv1alpha1.ClusterStoragePolicyInfoReference{
		Name:     clusterSPI.Name,
		Kind:     gvk.Kind,
		APIGroup: gvk.GroupVersion().String(),
	}, nil
}

// buildOwnerReferences builds owner references for StorageClass and VolumeAttributesClass if they exist.
func buildOwnerReferences(ctx context.Context, scheme *runtime.Scheme, name string,
	sc *storagev1.StorageClass, vac *storagev1.VolumeAttributesClass) []metav1.OwnerReference {
	log := logger.GetLogger(ctx)
	ownerRefs := make([]metav1.OwnerReference, 0)

	if sc != nil {
		ownerRef, err := generateOwnerReference(scheme, sc)
		if err != nil {
			log.Errorf("Failed to generate ownerReference for StorageClass %q: %v", name, err)
		} else {
			ownerRefs = append(ownerRefs, ownerRef)
		}
	}

	if vac != nil {
		ownerRef, err := generateOwnerReference(scheme, vac)
		if err != nil {
			log.Errorf("Failed to generate ownerReference for VolumeAttributesClass %q: %v", name, err)
		} else {
			ownerRefs = append(ownerRefs, ownerRef)
		}
	}

	return ownerRefs
}

// storageClassIsWaitForFirstConsumer indicates whether the StorageClass has a WaitForFirstConsumer volumeBindingMode.
func storageClassIsWaitForFirstConsumer(sc *storagev1.StorageClass) bool {
	return sc.VolumeBindingMode != nil &&
		*sc.VolumeBindingMode == storagev1.VolumeBindingWaitForFirstConsumer
}

// checkVsanEncryption checks if a storage policy has vSAN encryption enabled
// by examining policy rules for dataAtRestEncryption capability.
func checkVsanEncryption(policyContent []cnsvsphere.SpbmPolicyContent) bool {
	for _, policy := range policyContent {
		for _, subProfile := range policy.Profiles {
			for _, rule := range subProfile.Rules {
				if rule.Ns == vsanNs && rule.PropID == vsanEncryptionPropID {
					return true
				}
			}
		}
	}
	return false
}

// hasVmEncryptionRule reports whether any rule in policyContent signals VM encryption:
// namespace == vmwarevmcrypt and CapID == vmwarevmcrypt@ENCRYPTION.
func hasVmEncryptionRule(policyContent []cnsvsphere.SpbmPolicyContent) bool {
	for _, policy := range policyContent {
		for _, subProfile := range policy.Profiles {
			for _, rule := range subProfile.Rules {
				if rule.Ns == vmEncryptionNs && rule.CapID == vmEncryptionCapID {
					return true
				}
			}
		}
	}
	return false
}

// checkVmEncryption checks if a storage policy has VM encryption enabled.
//
// Two passes are performed:
//  1. Direct: looks for vmwarevmcrypt@ENCRYPTION capability in the vmwarevmcrypt namespace.
//  2. Indirect: collects the policy IDs referenced by any com.vmware.storageprofile.dataservice
//     rule and resolves them all in a single batched lookup, which is then re-checked for VM
//     encryption. Batching avoids one vCenter round trip per reference, and means a single
//     unresolvable reference can't shadow another reference that would have answered the check.
//
// retrieveContent abstracts the PbmRetrieveContent call so the function is testable
// without a live vCenter connection.
func checkVmEncryption(ctx context.Context,
	retrieveContent func(context.Context, []string) ([]cnsvsphere.SpbmPolicyContent, error),
	policyContent []cnsvsphere.SpbmPolicyContent) (bool, error) {
	log := logger.GetLogger(ctx)

	// Direct check: VM encryption rule present in the policy itself.
	if hasVmEncryptionRule(policyContent) {
		return true, nil
	}

	// Collect the distinct data-service-referenced policy IDs.
	seen := make(map[string]struct{})
	refIDs := make([]string, 0)
	for _, policy := range policyContent {
		for _, subProfile := range policy.Profiles {
			for _, rule := range subProfile.Rules {
				if rule.Ns != dataserviceNs || rule.CapID == "" {
					continue
				}
				if _, ok := seen[rule.CapID]; ok {
					continue
				}
				seen[rule.CapID] = struct{}{}
				refIDs = append(refIDs, rule.CapID)
			}
		}
	}
	if len(refIDs) == 0 {
		return false, nil
	}

	// Indirect check: resolve all referenced policies in one batched call and repeat the lookup.
	log.Infof("Checking referenced data service policies %v for VM encryption", refIDs)
	refContent, err := retrieveContent(ctx, refIDs)
	if err != nil {
		return false, fmt.Errorf("failed to retrieve referenced policies %v: %w", refIDs, err)
	}
	return hasVmEncryptionRule(refContent), nil
}

// extractIopsLimit searches the policy content for a vSAN IOPS limit rule and returns
// its value. Returns (nil, nil) if no IOPS limit rule is present, or an error if the
// rule value cannot be parsed as an integer.
func extractIopsLimit(policyContent []cnsvsphere.SpbmPolicyContent) (*int64, error) {
	for _, policy := range policyContent {
		for _, subProfile := range policy.Profiles {
			for _, rule := range subProfile.Rules {
				if rule.Ns == vsanNs && rule.PropID == vsanIopsLimitPropID {
					iops, err := strconv.ParseInt(rule.Value, 10, 64)
					if err != nil {
						return nil, fmt.Errorf("failed to parse IOPS limit value %q: %w", rule.Value, err)
					}
					return &iops, nil
				}
			}
		}
	}
	return nil, nil
}

// populatePerformanceCapabilities inspects the policy content for vSAN performance
// attributes and populates the Performance status in the ClusterStoragePolicyInfo.
// Returns an error if the IOPS limit value cannot be parsed.
func populatePerformanceCapabilities(ctx context.Context,
	instance *clusterspiv1alpha1.ClusterStoragePolicyInfo, profileID string,
	policyContent []cnsvsphere.SpbmPolicyContent) error {
	log := logger.GetLogger(ctx)

	iopsLimit, err := extractIopsLimit(policyContent)
	if err != nil {
		instance.Status.Performance = nil
		return fmt.Errorf("storage policy %s has invalid IOPS limit: %w", profileID, err)
	}
	if iopsLimit == nil {
		log.Infof("Storage policy %s has no IOPS limit", profileID)
		instance.Status.Performance = nil
		return nil
	}

	log.Infof("Storage policy %s has IOPS limit: %d", profileID, *iopsLimit)
	instance.Status.Performance = &clusterspiv1alpha1.Performance{
		IopsLimit: iopsLimit,
	}
	return nil
}

// populateEncryptionCapabilities analyzes the storage policy for all encryption
// capabilities (vSAN and VM) and populates the encryption status in the
// ClusterStoragePolicyInfo. Returns an error if the VM encryption check fails.
func populateEncryptionCapabilities(ctx context.Context,
	instance *clusterspiv1alpha1.ClusterStoragePolicyInfo, profileID string,
	vc *cnsvsphere.VirtualCenter,
	policyContent []cnsvsphere.SpbmPolicyContent) error {
	log := logger.GetLogger(ctx)

	encryptionStatus := &clusterspiv1alpha1.Encryption{
		SupportsEncryption: false,
		EncryptionTypes:    []clusterspiv1alpha1.EncryptionType{},
	}

	hasVsanEncryption := checkVsanEncryption(policyContent)
	if hasVsanEncryption {
		encryptionStatus.SupportsEncryption = true
		encryptionStatus.EncryptionTypes = append(encryptionStatus.EncryptionTypes,
			clusterspiv1alpha1.EncryptionTypeVSAN)
		log.Infof("Storage policy %s supports vSAN encryption", profileID)
	} else {
		log.Infof("Storage policy %s does not support vSAN encryption", profileID)
	}

	hasVmEncrypt, err := checkVmEncryption(ctx, vc.PbmRetrieveContent, policyContent)
	if err != nil {
		instance.Status.Encryption = encryptionStatus
		return fmt.Errorf("failed to check VM encryption for profile %s: %w", profileID, err)
	}
	if hasVmEncrypt {
		encryptionStatus.SupportsEncryption = true
		encryptionStatus.EncryptionTypes = append(encryptionStatus.EncryptionTypes,
			clusterspiv1alpha1.EncryptionTypeVM)
		log.Infof("Storage policy %s supports VM encryption", profileID)
	}

	if !hasVmEncrypt && !hasVsanEncryption {
		encryptionStatus.SupportsEncryption = false
		log.Infof("Storage policy %s does not support any encryption", profileID)
	}

	instance.Status.Encryption = encryptionStatus
	return nil
}

// getStorageClassForPolicy returns the canonical StorageClass that references the
// given storage policy ID and whose name matches the policy's authoritative
// K8s-compliant name. StorageClasses upgraded as aliases of the same policy ID
// are deliberately ignored.
// Returns (nil, nil) if the canonical StorageClass does not exist yet — this is
// expected for policies whose ClusterStoragePolicyInfo/InfraStoragePolicyInfo
// CRs were created ahead of any StorageClass (see full sync), and when only an
// upgraded alias exists.
func getStorageClassForPolicy(ctx context.Context, k8sClient client.Client,
	profileID, k8sCompliantName string) (*storagev1.StorageClass, error) {
	log := logger.GetLogger(ctx)

	// List all StorageClasses
	scList := &storagev1.StorageClassList{}
	err := k8sClient.List(ctx, scList)
	if err != nil {
		return nil, fmt.Errorf("failed to list StorageClasses: %w", err)
	}

	for i := range scList.Items {
		sc := &scList.Items[i]

		// Skip WFFC StorageClasses
		if storageClassIsWaitForFirstConsumer(sc) {
			log.Debugf("Skipping StorageClass %q with WaitForFirstConsumer volume binding mode", sc.Name)
			continue
		}

		if sc.Name != k8sCompliantName {
			continue
		}
		if storagePolicyIDFromParameters(sc.Parameters) == profileID {
			log.Infof("Found canonical StorageClass %q referencing storage policy ID %q",
				sc.Name, profileID)
			return sc, nil
		}
	}

	log.Debugf("No canonical StorageClass %q found referencing storage policy ID %q",
		k8sCompliantName, profileID)
	return nil, nil
}

// storagePolicyIDFromParameters returns storagepolicyID from a StorageClass or
// VolumeAttributesClass parameter map. Parameter keys are case-insensitive.
func storagePolicyIDFromParameters(parameters map[string]string) string {
	for key, value := range parameters {
		if strings.EqualFold(key, "storagepolicyid") {
			return value
		}
	}
	return ""
}

// storagePolicyIDFromBackingResources returns the policy ID carried by the
// same-named StorageClass/VolumeAttributesClass. If neither resource exists,
// return an empty ID so full-sync-created ClusterSPIs can resolve by name.
// Otherwise, at least one resource must provide an ID; when both do, they must agree.
func storagePolicyIDFromBackingResources(sc *storagev1.StorageClass,
	vac *storagev1.VolumeAttributesClass) (string, error) {
	if sc == nil && vac == nil {
		return "", nil
	}

	var scPolicyID, vacPolicyID string
	if sc != nil {
		scPolicyID = storagePolicyIDFromParameters(sc.Parameters)
	}
	if vac != nil {
		vacPolicyID = storagePolicyIDFromParameters(vac.Parameters)
	}
	if scPolicyID == "" && vacPolicyID == "" {
		var scName, vacName string
		if sc != nil {
			scName = sc.Name
		}
		if vac != nil {
			vacName = vac.Name
		}
		return "", fmt.Errorf("storage policy ID is not set on StorageClass %q or VolumeAttributesClass %q "+
			"(an empty name means that resource does not exist)",
			scName, vacName)
	}
	if scPolicyID != "" && vacPolicyID != "" && scPolicyID != vacPolicyID {
		return "", fmt.Errorf(
			"StorageClass %q and VolumeAttributesClass %q reference different storage policy IDs: %q and %q",
			sc.Name, vac.Name, scPolicyID, vacPolicyID)
	}
	if scPolicyID != "" {
		return scPolicyID, nil
	}
	return vacPolicyID, nil
}

// PBM capability that carries a storage policy's zone-availability topology, independent of any
// StorageClass. vSphere encodes this directly on the policy via the consumption-domain namespace;
// this mirrors the supervisor (wcpsvc) PolicyTopology helper so we can derive the topology type
// when no StorageClass references the policy yet.
const (
	pbmTopologyNamespace    = "com.vmware.storage.consumptiondomain"
	pbmTopologyCapabilityID = "StorageTopology"
	pbmTopologyPropertyID   = "StorageTopologyType"

	// PBM StorageTopologyType values. Both Zonal and CrossZonal are zone-aware and map to the
	// InfraStoragePolicyInfo "zonal" TopologyType; anything else (including HostLocal or an absent
	// capability) maps to the empty "no topology" value.
	pbmTopologyValueZonal      = "Zonal"
	pbmTopologyValueCrossZonal = "CrossZonal"
)

// getStorageTopologyTypeFromPolicy derives the topology type ("zonal" or "" for no topology)
// directly from the storage policy's PBM content, without requiring a StorageClass. It looks for
// the consumption-domain StorageTopology capability on any sub-profile and returns "zonal" when the
// policy declares Zonal or CrossZonal availability. This is the vCenter/PBM-native source of truth
// and is used when no StorageClass references the policy (e.g. CRs pre-created by full sync).
func getStorageTopologyTypeFromPolicy(ctx context.Context, policyContent []cnsvsphere.SpbmPolicyContent) string {
	log := logger.GetLogger(ctx)

	for _, content := range policyContent {
		for _, subProfile := range content.Profiles {
			for _, rule := range subProfile.Rules {
				if rule.Ns != pbmTopologyNamespace || rule.CapID != pbmTopologyCapabilityID ||
					rule.PropID != pbmTopologyPropertyID {
					continue
				}
				log.Debugf("Storage policy %s declares PBM StorageTopologyType %q", content.ID, rule.Value)
				// CrossZonal is not currently supported as a distinct topology; it is treated the
				// same as Zonal until cross-zonal provisioning is implemented.
				if strings.EqualFold(rule.Value, pbmTopologyValueZonal) ||
					strings.EqualFold(rule.Value, pbmTopologyValueCrossZonal) {
					return "zonal"
				}
				// Any other declared value (e.g. HostLocal) is not zone-aware.
				return ""
			}
		}
	}

	log.Debugf("No PBM StorageTopology capability found in policy content; defaulting to no topology")
	return ""
}

// isZonalTopologyPolicy checks if the StorageClass has zonal topology configured
func getStorageTopologyType(ctx context.Context, sc *storagev1.StorageClass) (string, error) {
	log := logger.GetLogger(ctx)

	if sc == nil {
		return "", fmt.Errorf("StorageClass is nil")
	}

	if sc.Parameters != nil {
		// Check for StorageTopologyType parameter with case-insensitive key comparison
		for paramKey, paramValue := range sc.Parameters {
			if strings.EqualFold(paramKey, common.AttributeStorageTopologyType) {
				log.Debugf("StorageClass %q has topology type: %q (key: %q)", sc.Name, paramValue, paramKey)

				// Validate that the parameter value is one of the allowed values
				normalizedValue := strings.ToLower(paramValue)
				if paramValue != "" && normalizedValue != "zonal" {
					return "", fmt.Errorf(
						"invalid StorageTopologyType value %q in StorageClass %q, must be an empty string or \"zonal\"",
						paramValue, sc.Name)
				}

				// Return the normalized value (empty string stays empty, others become lowercase)
				return normalizedValue, nil
			}
		}
	}

	// StorageTopologyType parameter not found, return empty string (no topology)
	log.Debugf("StorageTopologyType parameter not found in StorageClass %q, defaulting to no topology", sc.Name)
	return "", nil
}

// resolveStoragePolicyProfile resolves a ClusterStoragePolicyInfo by its expected
// backing SC/VAC policy ID, using name-only lookup when no backing ID exists. This
// distinguishes a deleted policy from an upgraded alias whose policy still exists
// under a different authoritative K8s-compliant name.
func resolveStoragePolicyProfile(ctx context.Context,
	instance *clusterspiv1alpha1.ClusterStoragePolicyInfo, backingPolicyID string,
	vc *cnsvsphere.VirtualCenter) (*cnsvsphere.ProfileDetail, bool, error) {
	log := logger.GetLogger(ctx)

	profile, faultType, err := vc.FindProfileByK8sCompliantNameAndID(ctx, instance.Name, backingPolicyID)
	if err != nil {
		if faultType == fault.CSINotFoundFault {
			log.Warnf("Storage policy with K8s compliant name %q or backing policy ID %q was not found in vCenter",
				instance.Name, backingPolicyID)
			instance.Status.StoragePolicyDeleted = true
			return nil, true, nil
		}
		return nil, false, fmt.Errorf("failed to query storage policy by K8s compliant name %q or ID %q: %w",
			instance.Name, backingPolicyID, err)
	}
	if profile.K8sCompliantName == "" {
		return nil, false, fmt.Errorf("storage policy %q has an empty K8s compliant name", profile.ID)
	}

	instance.Status.StoragePolicyDeleted = false
	return profile, false, nil
}

// populateVolumeCapabilities computes volume capabilities for the given storage policy and
// writes them into infraSPI.Status.VolumeCapabilities.
//
// SupportsVolumeModeFilesystem is always true.
//
// SupportsVolumeModeBlock is always true except when the policy is a marker policy
// (k8scompliantname is "vsan-file-service-policy").
// For marker policies, SupportsHostLocal is also false and no zone supports LinkedClone or
// HighPerformanceLinkedClone.
//
// ZonesSupportingLinkedClone lists every zone with compatible datastores in which every
// mounting host (in a cluster that is an active member of the zone) runs ESXi 9.1 or above.
// For host-local policies a single ESXi 9.1+ host is enough (see checkLinkedClone).
//
// ZonesSupportingHighPerformanceLinkedClone lists the subset of those zones that have at least one
// host in a cluster with vSAN-ESA enabled.
//
// SupportsHostLocal is passed in by the caller (isHostLocal), already derived from the same raw
// SPBM profile fetched for policyContent (via VirtualCenter.PbmRetrieveContentRaw and
// ProfilesContainHostLocal), so no separate PBM call is made here to determine it.
//
// The capabilities are all-or-nothing: infraSPI.Status.VolumeCapabilities is only assigned once every
// capability has been computed, because the zone lists are required in the CRD schema and a partial
// struct would be rejected by the API server (which would also prevent the error from being
// recorded in the status). If any check fails, the error is returned and the status is left unchanged.
//
// This function accepts an optional cache from topology calculation to avoid redundant vCenter calls.
func populateVolumeCapabilities(ctx context.Context,
	infraSPI *infraspiv1alpha1.InfraStoragePolicyInfo,
	vc *cnsvsphere.VirtualCenter, profileID string,
	zoneCompatibleDS map[string][]*cnsvsphere.DatastoreInfo,
	zoneClusters map[string][]string, isHostLocal bool) error {
	log := logger.GetLogger(ctx)

	// Check if this is a marker policy
	// A marker policy is one where k8scompliantname is "vsan-file-service-policy"
	k8sCompliantName := infraSPI.Name
	isMarkerPolicy := k8sCompliantName == common.StorageClassVsanFileServicePolicy

	// SupportsVolumeModeBlock is always true except when policy is marker policy, and marker
	// policies never carry the host-local capability.
	caps := &infraspiv1alpha1.VolumeCapabilities{
		SupportsVolumeModeFilesystem: true,
		SupportsVolumeModeBlock:      !isMarkerPolicy,
		SupportsHostLocal:            isHostLocal && !isMarkerPolicy,
		// Marker policies never support linked clones; a non-nil empty list means no zone does.
		ZonesSupportingLinkedClone:                []string{},
		ZonesSupportingHighPerformanceLinkedClone: []string{},
	}
	log.Infof("Storage policy %s SupportsVolumeModeBlock=%v (isMarkerPolicy=%v), SupportsHostLocal=%v",
		profileID, caps.SupportsVolumeModeBlock, isMarkerPolicy, caps.SupportsHostLocal)

	if isMarkerPolicy {
		log.Infof("Storage policy %s is a marker policy - no linked clone zones", profileID)
		infraSPI.Status.VolumeCapabilities = caps
		return nil
	}

	lcZones, esxi91HostsPerZone, err := checkLinkedClone(ctx, vc, profileID, zoneCompatibleDS, zoneClusters,
		!isHostLocal)
	if err != nil {
		log.Errorf("Failed to check LinkedClone zones for policy %s: %v", profileID, err)
		return err
	}
	caps.ZonesSupportingLinkedClone = append(caps.ZonesSupportingLinkedClone, lcZones...)

	// HighPerformanceLinkedClone is only evaluated for zones that support LinkedClone.
	if len(lcZones) > 0 {
		hplcZones, err := checkHighPerformanceLinkedClone(ctx, vc, esxi91HostsPerZone)
		if err != nil {
			log.Errorf("Failed to check HighPerformanceLinkedClone zones for policy %s: %v", profileID, err)
			return err
		}
		caps.ZonesSupportingHighPerformanceLinkedClone = append(caps.ZonesSupportingHighPerformanceLinkedClone,
			hplcZones...)
	}
	log.Infof("Storage policy %s ZonesSupportingLinkedClone=%v, ZonesSupportingHighPerformanceLinkedClone=%v",
		profileID, caps.ZonesSupportingLinkedClone, caps.ZonesSupportingHighPerformanceLinkedClone)

	infraSPI.Status.VolumeCapabilities = caps
	return nil
}

// checkLinkedClone returns the sorted zones that support LinkedClone and, for those zones, their
// ESXi 9.1+ hosts. Only hosts mounting the zone's compatible datastores and belonging to a cluster
// that is currently an active member of the zone are considered.
//
// With requireAllHosts, a zone supports LinkedClone only when every such host is ESXi 9.1+ (and
// there is at least one). Without it, one ESXi 9.1+ host is enough. Callers pass false for
// host-local policies: a host-local linked clone is pinned to the source volume's host, so only
// that host's version matters, and CSI falls back to a full clone on the same host when the host
// is too old. Requiring all hosts there would let one old host disable LinkedClone for every
// host-local volume in the zone.
//
// The result only drives what the CRs advertise. CSI does not read it at CreateVolume, and CNS
// applies its own check there, so the advertised zones are a stricter subset of the zones where a
// linked clone request can actually succeed: in a zone with mixed host versions that is not
// advertised, CNS may still create a linked clone rather than fault into the full-clone fallback.
func checkLinkedClone(ctx context.Context,
	vc *cnsvsphere.VirtualCenter, profileID string,
	zoneCompatibleDS map[string][]*cnsvsphere.DatastoreInfo,
	zoneClusters map[string][]string, requireAllHosts bool,
) ([]string, map[string]map[string]vimtypes.ManagedObjectReference, error) {
	log := logger.GetLogger(ctx)

	if vc == nil || vc.Client == nil {
		return nil, nil, fmt.Errorf("virtual center client is not available")
	}

	if len(zoneCompatibleDS) == 0 {
		log.Infof("Storage policy %s has no zones with compatible datastores; no LinkedClone zones", profileID)
		return nil, make(map[string]map[string]vimtypes.ManagedObjectReference), nil
	}
	pc := property.DefaultCollector(vc.Client.Client)
	// esxi91HostsPerZone holds, per zone with compatible datastores, the ESXi 9.1+ host refs found
	// via that zone's datastores.
	esxi91HostsPerZone := make(map[string]map[string]vimtypes.ManagedObjectReference)
	// nonESXi91Zones is the set of zones having at least one host below ESXi 9.1.
	nonESXi91Zones := make(map[string]bool)
	// checkedHosts caches each evaluated host's version eligibility and parent cluster; a nil
	// entry means the host has no ClusterComputeResource parent and so can't be attributed to a zone.
	// All evaluated hosts are stored so that a host mounting multiple datastores is only
	// queried from vCenter once.
	checkedHosts := make(map[string]*hostClusterRef)
	// datastoreHostsCache caches the hosts for a given datastore so that when
	// the same datastore appears in multiple zones we reuse the result.
	datastoreHostsCache := make(map[string][]hostClusterRef)

	// zoneClusterSets is zoneClusters converted to per-zone sets, built once upfront for O(1)
	// membership checks against each host's parent cluster.
	zoneClusterSets := make(map[string]map[string]bool, len(zoneClusters))
	for zone, clusters := range zoneClusters {
		zoneClusterSets[zone] = toClusterSet(clusters)
	}

	// Check each zone for ESXi 9.1+ hosts. Zones with no compatible datastores are skipped: the
	// policy cannot be provisioned there, so they can never support LC/HPLC.
	for zone, compatibleDatastores := range zoneCompatibleDS {
		if len(compatibleDatastores) == 0 {
			continue
		}

		esxi91HostsPerZone[zone] = make(map[string]vimtypes.ManagedObjectReference)
		activeClusters := zoneClusterSets[zone]

		for _, ds := range compatibleDatastores {
			dsHosts, err := getOrFetchHostsForDS(ctx, pc, ds, checkedHosts, datastoreHostsCache)
			if err != nil {
				return nil, nil, err
			}
			for _, hc := range dsHosts {
				if !activeClusters[hc.Cluster] {
					log.Infof("Skipping host %s for zone %s: parent cluster %s is not an active member of the zone",
						hc.Host.Value, zone, hc.Cluster)
					continue
				}
				if hc.IsESXi91 {
					esxi91HostsPerZone[zone][hc.Host.Value] = hc.Host
				} else {
					nonESXi91Zones[zone] = true
					log.Infof("Zone %s: host %s is below ESXi 9.1 (requireAllHosts=%v)",
						zone, hc.Host.Value, requireAllHosts)
				}
				log.Debugf("Attributed host %s (ESXi 9.1+=%v) to zone %s via datastore %s",
					hc.Host.Value, hc.IsESXi91, zone, ds.Reference().Value)
			}
		}
	}

	lcZones := make([]string, 0, len(esxi91HostsPerZone))
	lcHostsPerZone := make(map[string]map[string]vimtypes.ManagedObjectReference, len(esxi91HostsPerZone))
	for zone, hosts := range esxi91HostsPerZone {
		if len(hosts) > 0 && (!requireAllHosts || !nonESXi91Zones[zone]) {
			lcZones = append(lcZones, zone)
			lcHostsPerZone[zone] = hosts
		}
	}
	slices.Sort(lcZones)
	log.Infof("Storage policy %s supports LinkedClone in %d/%d zones with compatible datastores: %v",
		profileID, len(lcZones), len(esxi91HostsPerZone), lcZones)

	return lcZones, lcHostsPerZone, nil
}

// hostClusterRef pairs a host with the moref of its parent ClusterComputeResource and whether it
// runs ESXi 9.1 or above.
type hostClusterRef struct {
	Host     vimtypes.ManagedObjectReference
	Cluster  string
	IsESXi91 bool
}

// toClusterSet converts a slice of cluster morefs into a set for O(1) membership checks.
func toClusterSet(clusters []string) map[string]bool {
	set := make(map[string]bool, len(clusters))
	for _, c := range clusters {
		set[c] = true
	}
	return set
}

// getOrFetchHostsForDS returns the hosts (with their parent cluster and version eligibility) for a
// datastore, using cache when available. On a cache miss the hosts are fetched and stored. On
// error the result is not cached so the next zone can retry.
func getOrFetchHostsForDS(ctx context.Context, pc *property.Collector,
	ds *cnsvsphere.DatastoreInfo, checkedHosts map[string]*hostClusterRef,
	dsHostsCache map[string][]hostClusterRef,
) ([]hostClusterRef, error) {
	datastoreValue := ds.Reference().Value
	if _, fetched := dsHostsCache[datastoreValue]; fetched {
		return dsHostsCache[datastoreValue], nil
	}
	hosts, err := fetchHostsForDatastore(ctx, pc, ds, checkedHosts)
	if err != nil {
		return nil, fmt.Errorf("fetch hosts for datastore %s: %w", datastoreValue, err)
	}
	dsHostsCache[datastoreValue] = hosts
	return hosts, nil
}

// fetchHostsForDatastore returns all hosts that mount the given datastore and belong to a
// ClusterComputeResource, along with each host's parent cluster moref and whether it is ESXi 9.1+.
// checkedHosts is a shared cache (hostValue → *hostClusterRef, nil if the host has no cluster
// parent) storing all evaluated hosts to avoid redundant vCenter calls for hosts shared across
// datastores.
func fetchHostsForDatastore(ctx context.Context, pc *property.Collector,
	ds *cnsvsphere.DatastoreInfo, checkedHosts map[string]*hostClusterRef,
) ([]hostClusterRef, error) {
	datastoreValue := ds.Reference().Value

	var dsMO mo.Datastore
	if err := pc.RetrieveOne(ctx, ds.Reference(), []string{"host"}, &dsMO); err != nil {
		return nil, fmt.Errorf("retrieve host mounts for datastore %s: %w", datastoreValue, err)
	}

	hostRefs := make([]vimtypes.ManagedObjectReference, 0, len(dsMO.Host))
	for _, mount := range dsMO.Host {
		hostRefs = append(hostRefs, mount.Key)
	}
	if len(hostRefs) == 0 {
		return nil, nil
	}

	var hosts []hostClusterRef
	for _, ref := range hostRefs {
		if hc, checked := checkedHosts[ref.Value]; checked {
			if hc != nil {
				hosts = append(hosts, *hc)
			}
			continue
		}
		var hostMO mo.HostSystem
		// summary.config.product is the same property the inventory watcher caches for the
		// namespace-level path; unlike config.product it is normally still populated for a
		// disconnected / not-responding host, so a temporary outage doesn't change the result.
		if err := pc.RetrieveOne(ctx, ref, []string{"parent", "summary.config.product"}, &hostMO); err != nil {
			return nil, fmt.Errorf("retrieve properties for host %s: %w", ref.Value, err)
		}
		if hostMO.Parent == nil || hostMO.Parent.Type != "ClusterComputeResource" {
			checkedHosts[ref.Value] = nil
			continue
		}
		// A host whose version is genuinely unavailable is conservatively treated as not ESXi 9.1+,
		// matching the namespace-level path (hostSupportsLinkedClone returns false for a host whose
		// version isn't cached).
		is91 := false
		if product := hostMO.Summary.Config.Product; product != nil {
			var err error
			is91, err = cnsvsphere.IsvSphereVersion91orAbove(ctx, *product)
			if err != nil {
				return nil, fmt.Errorf("parse ESXi version for host %s: %w", ref.Value, err)
			}
		}
		hc := &hostClusterRef{Host: ref, Cluster: hostMO.Parent.Value, IsESXi91: is91}
		checkedHosts[ref.Value] = hc
		hosts = append(hosts, *hc)
	}
	return hosts, nil
}

// checkHighPerformanceLinkedClone returns the sorted zones in esxi91HostsPerZone that have at least
// one ESXi 9.1+ host in a vSAN-ESA enabled cluster. A shared checkedClusters cache avoids duplicate
// vCenter calls for clusters that span multiple zones.
func checkHighPerformanceLinkedClone(ctx context.Context,
	vc *cnsvsphere.VirtualCenter,
	esxi91HostsPerZone map[string]map[string]vimtypes.ManagedObjectReference,
) ([]string, error) {
	log := logger.GetLogger(ctx)

	// Zones with no ESXi 9.1+ hosts can never satisfy the ESA requirement.
	candidateZones := make([]string, 0, len(esxi91HostsPerZone))
	for zone, hosts := range esxi91HostsPerZone {
		if len(hosts) == 0 {
			log.Infof("Zone %s: no ESXi 9.1+ hosts; HighPerformanceLinkedClone not supported", zone)
			continue
		}
		candidateZones = append(candidateZones, zone)
	}
	if len(candidateZones) == 0 {
		return nil, nil
	}
	slices.Sort(candidateZones)

	if vc == nil || vc.Client == nil {
		return nil, fmt.Errorf("virtual center client is not available")
	}
	pc := property.DefaultCollector(vc.Client.Client)
	// checkedClusters caches vSAN-ESA state per cluster. A key present in the map (even false)
	// means the cluster was already fetched; absence means not yet fetched (retry allowed).
	checkedClusters := make(map[string]bool)
	// hostClusterCache caches the parent cluster ref for each host so that hosts appearing in
	// multiple zones are only fetched from vCenter once.
	hostClusterCache := make(map[string]vimtypes.ManagedObjectReference)

	hplcZones := make([]string, 0, len(candidateZones))
	for _, zone := range candidateZones {
		hplc, err := zoneHasHPLC(ctx, pc, zone, esxi91HostsPerZone[zone], checkedClusters, hostClusterCache)
		if err != nil {
			return nil, err
		}
		if !hplc {
			log.Infof("Zone %s: no ESXi 9.1+ host found in a vSAN-ESA enabled cluster; "+
				"HighPerformanceLinkedClone not supported", zone)
			continue
		}
		hplcZones = append(hplcZones, zone)
	}

	return hplcZones, nil
}

// zoneHasHPLC returns true when at least one ESXi 9.1+ host in the zone belongs to a
// vSAN-ESA enabled cluster. checkedClusters and hostClusterCache are shared caches across zones.
func zoneHasHPLC(ctx context.Context, pc *property.Collector, zone string,
	esxi91Hosts map[string]vimtypes.ManagedObjectReference,
	checkedClusters map[string]bool,
	hostClusterCache map[string]vimtypes.ManagedObjectReference,
) (bool, error) {
	log := logger.GetLogger(ctx)
	for _, hostRef := range esxi91Hosts {
		clusterRef, cached := hostClusterCache[hostRef.Value]
		if !cached {
			var hostMO mo.HostSystem
			if err := pc.RetrieveOne(ctx, hostRef, []string{"parent"}, &hostMO); err != nil {
				return false, fmt.Errorf("retrieve parent cluster for host %s: %w", hostRef.Value, err)
			}
			if hostMO.Parent == nil {
				log.Warnf("Host %s has no parent cluster", hostRef.Value)
				continue
			}
			clusterRef = *hostMO.Parent
			hostClusterCache[hostRef.Value] = clusterRef
		}
		esa, err := isClusterESAEnabled(ctx, pc, clusterRef, checkedClusters)
		if err != nil {
			return false, err
		}
		if esa {
			log.Infof("Zone %s: host %s in cluster %s has vSAN-ESA enabled",
				zone, hostRef.Value, clusterRef.Value)
			return true, nil
		}
	}
	return false, nil
}

// isClusterESAEnabled returns whether the given cluster has vSAN-ESA enabled, using
// checkedClusters as a cache. On a retrieval error the result is not cached so the next
// call can retry.
func isClusterESAEnabled(ctx context.Context, pc *property.Collector,
	clusterRef vimtypes.ManagedObjectReference, checkedClusters map[string]bool,
) (bool, error) {
	clusterValue := clusterRef.Value
	if _, fetched := checkedClusters[clusterValue]; fetched {
		return checkedClusters[clusterValue], nil
	}
	var clusterMO mo.ClusterComputeResource
	if err := pc.RetrieveOne(ctx, clusterRef, []string{"configurationEx"}, &clusterMO); err != nil {
		return false, fmt.Errorf("retrieve configurationEx for cluster %s: %w", clusterValue, err)
	}
	cfgEx, ok := clusterMO.ConfigurationEx.(*vimtypes.ClusterConfigInfoEx)
	esa := ok && cfgEx.VsanConfigInfo != nil &&
		cfgEx.VsanConfigInfo.VsanEsaEnabled != nil && *cfgEx.VsanConfigInfo.VsanEsaEnabled
	checkedClusters[clusterValue] = esa
	vsphereinfra.GetCache().SetClusterESAEnabled(clusterValue, esa)
	return esa, nil
}
