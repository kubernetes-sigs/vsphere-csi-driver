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

package vsphere

import (
	"context"
	"fmt"

	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/pbm"
	pbmmethods "github.com/vmware/govmomi/pbm/methods"
	pbmtypes "github.com/vmware/govmomi/pbm/types"
	vimtypes "github.com/vmware/govmomi/vim25/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fault"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// SpbmPolicyRule is an individual policy rule.
// Not all providers use Ns, CapID, PropID in the same way,
// so one needs to look at each one individually.
// Ns + CapID + PropID together are a unique key in all cases
type SpbmPolicyRule struct {
	Ns     string `json:"ns,omitempty"`
	CapID  string `json:"capId,omitempty"`
	PropID string `json:"propId,omitempty"`
	Value  string `json:"value,omitempty"`
}

// SpbmPolicySubProfile is a combination of rules, which are ANDed to form
// a sub profile.
type SpbmPolicySubProfile struct {
	Rules []SpbmPolicyRule `json:"rules"`
}

// ProfileDetail represents a storage profile with its basic information.
type ProfileDetail struct {
	ID               string `json:"id"`
	Name             string `json:"name"`
	K8sCompliantName string `json:"k8sCompliantName,omitempty"`
	Description      string `json:"description,omitempty"`
	Category         string `json:"category,omitempty"`
}

// SpbmPolicyContent corresponds to a single VC SPBM policy.
// The various sub profilles are ORed. For vSAN there should only
// be a single sub profile.
type SpbmPolicyContent struct {
	ID       string                 `json:"id,omitempty"`
	Profiles []SpbmPolicySubProfile `json:"profiles"`
}

// ConnectPbm creates a PBM client for the virtual center.
func (vc *VirtualCenter) ConnectPbm(ctx context.Context) error {
	log := logger.GetLogger(ctx)
	var err = vc.Connect(ctx)
	if err != nil {
		log.Errorf("failed to connect to Virtual Center %q with err: %v", vc.Config.Host, err)
		return err
	}
	if vc.PbmClient == nil {
		if vc.PbmClient, err = pbm.NewClient(ctx, vc.Client.Client); err != nil {
			log.Errorf("failed to create pbm client with err: %v", err)
			return err
		}
	}
	return nil
}

// ConnectPbmClient connects to vCenter and returns the PBM client, creating it if there is none. Make the PBM
// calls on the returned client, never on vc.PbmClient: a reload that replaces the instance logs it out and
// clears that field, so reading it after ConnectPbm returns can find it nil.
//
// The client is created outside ClientMutex, as ConnectCnsClient does, because pbm.NewClient makes a round
// trip to vCenter and every other caller of Connect queues behind the lock. If the connection changes while it
// is created, the client belongs to a session that is gone, so it is dropped and the build is retried once on
// the new connection.
func (vc *VirtualCenter) ConnectPbmClient(ctx context.Context) (*pbm.Client, error) {
	log := logger.GetLogger(ctx)
	for attempt := 0; attempt < 2; attempt++ {
		vimClient, pbmClient, err := vc.connectAndReadPbmClient(ctx)
		if err != nil {
			log.Errorf("failed to connect to Virtual Center %q with err: %v", vc.Config.Host, err)
			return nil, err
		}
		if pbmClient != nil {
			return pbmClient, nil
		}
		built, err := pbm.NewClient(ctx, vimClient.Client)
		if err != nil {
			log.Errorf("failed to create pbm client with err: %v", err)
			return nil, err
		}
		vc.ClientMutex.Lock()
		if vc.Client == vimClient {
			if vc.PbmClient == nil {
				vc.PbmClient = built
			}
			pbmClient = vc.PbmClient
			vc.ClientMutex.Unlock()
			return pbmClient, nil
		}
		vc.ClientMutex.Unlock()
	}
	return nil, ErrVCenterConnectionChanged
}

// connectAndReadPbmClient runs Connect and, in the same ClientMutex hold, reads the vim client it verified and
// the current PBM client, which is nil if none has been created yet.
func (vc *VirtualCenter) connectAndReadPbmClient(ctx context.Context) (*govmomi.Client, *pbm.Client, error) {
	vc.ClientMutex.Lock()
	defer vc.ClientMutex.Unlock()
	if err := vc.connectLocked(ctx); err != nil {
		return nil, nil, err
	}
	if vc.Client == nil {
		return nil, nil, fmt.Errorf("vCenter %q has no client after connecting", vc.Config.Host)
	}
	return vc.Client, vc.PbmClient, nil
}

// DisconnectPbm destroys the PBM client for the virtual center.
func (vc *VirtualCenter) DisconnectPbm(ctx context.Context) error {
	log := logger.GetLogger(ctx)
	if vc.PbmClient == nil {
		log.Info("PbmClient wasn't connected, ignoring")
	} else {
		vc.PbmClient = nil
	}
	return nil
}

// GetStoragePolicyIDByName gets storage policy ID by name.
func (vc *VirtualCenter) GetStoragePolicyIDByName(ctx context.Context, storagePolicyName string) (string, error) {
	log := logger.GetLogger(ctx)
	err := vc.ConnectPbm(ctx)
	if err != nil {
		log.Errorf("Error occurred while connecting to PBM, err: %+v", err)
		return "", err
	}
	storagePolicyID, err := vc.PbmClient.ProfileIDByName(ctx, storagePolicyName)
	if err != nil {
		log.Errorf("failed to get StoragePolicyID from StoragePolicyName %s with err: %v", storagePolicyName, err)
		return "", err
	}
	return storagePolicyID, nil
}

// PbmCheckCompatibility performs a compatibility check for the given profileID
// with the given datastores.
func (vc *VirtualCenter) PbmCheckCompatibility(ctx context.Context,
	datastores []vimtypes.ManagedObjectReference, profileID string) (pbm.PlacementCompatibilityResult, error) {

	log := logger.GetLogger(ctx)
	err := vc.ConnectPbm(ctx)
	if err != nil {
		log.Errorf("Error occurred while connecting to PBM, err: %+v", err)
		return nil, err
	}

	hubs := make([]pbmtypes.PbmPlacementHub, 0)
	for _, ds := range datastores {
		hubs = append(hubs, pbmtypes.PbmPlacementHub{
			HubType: ds.Type,
			HubId:   ds.Value,
		})
	}
	req := pbmtypes.PbmCheckCompatibility{
		This:         vc.PbmClient.ServiceContent.PlacementSolver,
		HubsToSearch: hubs,
		Profile: pbmtypes.PbmProfileId{
			UniqueId: profileID,
		},
	}

	res, err := pbmmethods.PbmCheckCompatibility(ctx, vc.PbmClient, &req)
	if err != nil {
		return nil, err
	}

	return res.Returnval, nil
}

// PbmQueryMatchingHub gets all datastores that are compatible with the given storage policy.
func (vc *VirtualCenter) PbmQueryMatchingHub(ctx context.Context,
	profileID string) ([]pbmtypes.PbmPlacementHub, error) {
	log := logger.GetLogger(ctx)
	err := vc.ConnectPbm(ctx)
	if err != nil {
		log.Errorf("Error occurred while connecting to PBM, err: %+v", err)
		return nil, err
	}

	req := pbmtypes.PbmQueryMatchingHub{
		This: vc.PbmClient.ServiceContent.PlacementSolver,
		Profile: pbmtypes.PbmProfileId{
			UniqueId: profileID,
		},
	}

	res, err := pbmmethods.PbmQueryMatchingHub(ctx, vc.PbmClient, &req)
	if err != nil {
		log.Errorf("failed to query matching hubs for profile %s: %v", profileID, err)
		return nil, err
	}

	log.Infof("Found %d compatible datastores for policy %s", len(res.Returnval), profileID)
	return res.Returnval, nil
}

// PbmCheckRequirementsForZoneTopology performs an SPBM placement compatibility check for
// profileID using a PbmPlacementZoneTopologyRequirement scoped to clusterMoIDs.
// For each datastore that is both policy-compatible and
// mounted on at least one of the clusterMoIDs, the result's
// HubInfo.ZoneClusters field indicates which of clusterMoIDs it is mounted on.
func (vc *VirtualCenter) PbmCheckRequirementsForZoneTopology(ctx context.Context,
	profileID string, clusterMoIDs []string) (pbm.PlacementCompatibilityResult, error) {
	log := logger.GetLogger(ctx)
	err := vc.ConnectPbm(ctx)
	if err != nil {
		log.Errorf("Error occurred while connecting to PBM, err: %+v", err)
		return nil, err
	}

	clusters := make([]pbmtypes.PbmServerObjectRef, 0, len(clusterMoIDs))
	for _, moID := range clusterMoIDs {
		clusters = append(clusters, pbmtypes.PbmServerObjectRef{
			ObjectType: string(pbmtypes.PbmObjectTypeCluster),
			Key:        moID,
		})
	}

	requirement := &pbmtypes.PbmPlacementZoneTopologyRequirement{
		PbmPlacementCapabilityProfileRequirement: pbmtypes.PbmPlacementCapabilityProfileRequirement{
			ProfileId: pbmtypes.PbmProfileId{UniqueId: profileID},
		},
		Clusters: clusters,
	}

	res, err := vc.PbmClient.CheckRequirements(ctx, nil, nil,
		[]pbmtypes.BasePbmPlacementRequirement{requirement})
	if err != nil {
		log.Errorf("failed to check zone topology placement requirements for profile %s: %v", profileID, err)
		return nil, err
	}

	log.Infof("Found %d placement results for profile %s across %d clusters", len(res), profileID, len(clusterMoIDs))
	return res, nil
}

// PbmRetrieveContent fetches the policy content of all given policies from SPBM.
func (vc *VirtualCenter) PbmRetrieveContent(ctx context.Context, policyIds []string) ([]SpbmPolicyContent, error) {
	profiles, err := vc.PbmRetrieveContentRaw(ctx, policyIds)
	return PbmSimplifyProfileContent(ctx, profiles), err
}

// PbmRetrieveContentRaw connects to PBM and fetches the raw SPBM profile content for the given
// policy IDs, with no post-processing.
func (vc *VirtualCenter) PbmRetrieveContentRaw(ctx context.Context,
	policyIds []string) ([]pbmtypes.BasePbmProfile, error) {
	log := logger.GetLogger(ctx)
	if err := vc.ConnectPbm(ctx); err != nil {
		log.Errorf("Error occurred while connecting to PBM, err: %+v", err)
		return nil, err
	}
	pbmPolicyIds := make([]pbmtypes.PbmProfileId, 0, len(policyIds))
	for _, policyID := range policyIds {
		pbmPolicyIds = append(pbmPolicyIds, pbmtypes.PbmProfileId{
			UniqueId: policyID,
		})
	}
	return vc.PbmClient.RetrieveContent(ctx, pbmPolicyIds)
}

// PbmSimplifyProfileContent converts raw PBM profiles (e.g. from PbmRetrieveContentRaw) into
// SpbmPolicyContent.
func PbmSimplifyProfileContent(ctx context.Context, profiles []pbmtypes.BasePbmProfile) []SpbmPolicyContent {
	return simplifyProfileStructs(ctx, profiles)
}

const (
	volumeAllocationNamespace = "com.vmware.storage.volumeallocation"
	// storageLocalityID is both the capability id and the property id in this schema.
	storageLocalityID        = "StorageLocality"
	storageLocalityHostLocal = "HostLocalStorage"
)

// IsHostLocalStorageCapabilityPolicy returns true if the policy contains the
// com.vmware.storage.volumeallocation/StorageLocality SPBM capability with its property value set
// to HostLocalStorage. The StorageLocality capability also allows the value None (its default),
// which means no locality preference must NOT be treated as host-local.
// This function does NOT match vSAN Direct or vSAN locality/SNA policies.
func IsHostLocalStorageCapabilityPolicy(subprofiles *pbmtypes.PbmCapabilitySubProfileConstraints) bool {
	if subprofiles == nil {
		return false
	}
	for _, subprofile := range subprofiles.SubProfiles {
		for _, capIns := range subprofile.Capability {
			if capIns.Id.Namespace != volumeAllocationNamespace || capIns.Id.Id != storageLocalityID {
				continue
			}
			for _, constraint := range capIns.Constraint {
				for _, propInstance := range constraint.PropertyInstance {
					if propInstance.Id == storageLocalityID && storageLocalityValueIsHostLocal(propInstance.Value) {
						return true
					}
				}
			}
		}
	}
	return false
}

// storageLocalityValueIsHostLocal reports whether an SPBM property instance value denotes
// HostLocalStorage. SPBM may encode a discrete-set-constrained string property either as a
// scalar or wrapped in a PbmCapabilityDiscreteSet.
func storageLocalityValueIsHostLocal(value vimtypes.AnyType) bool {
	switch v := value.(type) {
	case string:
		return v == storageLocalityHostLocal
	case pbmtypes.PbmCapabilityDiscreteSet:
		return discreteSetHasHostLocal(&v)
	case *pbmtypes.PbmCapabilityDiscreteSet:
		return discreteSetHasHostLocal(v)
	}
	return false
}

// discreteSetHasHostLocal reports whether any member of the set equals HostLocalStorage.
func discreteSetHasHostLocal(set *pbmtypes.PbmCapabilityDiscreteSet) bool {
	if set == nil {
		return false
	}
	for _, member := range set.Values {
		if s, ok := member.(string); ok && s == storageLocalityHostLocal {
			return true
		}
	}
	return false
}

// IsHostLocalStoragePolicy fetches the SPBM profile for the given policyID and reports whether
// it carries the host-local storage capability. An empty policyID returns (false, nil).
func (vc *VirtualCenter) IsHostLocalStoragePolicy(ctx context.Context, policyID string) (bool, error) {
	log := logger.GetLogger(ctx)
	if policyID == "" {
		return false, nil
	}
	profiles, err := vc.PbmRetrieveContentRaw(ctx, []string{policyID})
	if err != nil {
		log.Errorf("failed to retrieve SPBM profile for policy %q: %v", policyID, err)
		return false, err
	}
	isHostLocal := ProfilesContainHostLocal(profiles)
	if !isHostLocal {
		log.Infof("storage policy %q does not carry the host-local storage capability", policyID)
	}
	return isHostLocal, nil
}

// ProfilesContainHostLocal reports whether any profile in a raw PbmRetrieveContentRaw result
// carries the host-local storage capability. Callers that already hold raw profiles
// can use this directly instead of issuing a second PBM RetrieveContent call
// through IsHostLocalStoragePolicy.
func ProfilesContainHostLocal(profiles []pbmtypes.BasePbmProfile) bool {
	for _, baseProfile := range profiles {
		profile, ok := baseProfile.(*pbmtypes.PbmCapabilityProfile)
		if !ok {
			continue
		}
		constraints, ok := profile.Constraints.(*pbmtypes.PbmCapabilitySubProfileConstraints)
		if !ok {
			continue
		}
		if IsHostLocalStorageCapabilityPolicy(constraints) {
			return true
		}
	}
	return false
}

// QueryAllProfileDetails queries all profiles of a specific category from vCenter SPBM.
// This uses the queryProfileDetails API to get all profiles in the specified category.
func (vc *VirtualCenter) QueryAllProfileDetails(ctx context.Context, profileCategory string,
	fetchAllFields bool) ([]ProfileDetail, error) {
	log := logger.GetLogger(ctx)
	err := vc.ConnectPbm(ctx)
	if err != nil {
		log.Errorf("Error occurred while connecting to PBM, err: %+v", err)
		return nil, err
	}

	// Call the queryProfileDetails API
	req := pbmtypes.PbmQueryProfileDetails{
		This:            vc.PbmClient.ServiceContent.ProfileManager,
		ProfileCategory: profileCategory,
		FetchAllFields:  fetchAllFields,
	}

	res, err := pbmmethods.PbmQueryProfileDetails(ctx, vc.PbmClient, &req)
	if err != nil {
		log.Errorf("failed to query profile details for category %s: %v", profileCategory, err)
		return nil, err
	}

	// Convert response to our ProfileDetail structure
	profiles := make([]ProfileDetail, 0)
	if res.Returnval != nil {
		for _, profileDetail := range res.Returnval {
			if profileDetail.Profile != nil {
				// Cast to PbmCapabilityProfile to access fields
				if capProfile, ok := profileDetail.Profile.(*pbmtypes.PbmCapabilityProfile); ok {
					profile := ProfileDetail{
						ID:               capProfile.ProfileId.UniqueId,
						Name:             capProfile.Name,
						K8sCompliantName: capProfile.K8sCompliantName,
						Description:      capProfile.Description,
						Category:         capProfile.ProfileCategory,
					}
					profiles = append(profiles, profile)
				} else {
					log.Debugf("Failed to cast profile to PbmCapabilityProfile: %T", profileDetail.Profile)
				}
			}
		}
	}

	log.Debugf("Found %d profiles for category %s", len(profiles), profileCategory)
	return profiles, nil
}

// FindProfileByK8sCompliantName searches for a storage policy by its K8s compliant name.
// This is more flexible than ProfileIDByName as it searches through all profiles.
// Returns the matching profile, fault type, and error if not found.
func (vc *VirtualCenter) FindProfileByK8sCompliantName(ctx context.Context,
	k8sCompliantName string) (*ProfileDetail, string, error) {
	log := logger.GetLogger(ctx)

	// Query all REQUIREMENT profiles (fetchAllFields=false for better performance)
	profiles, err := vc.QueryAllProfileDetails(ctx, "REQUIREMENT", false)
	if err != nil {
		log.Errorf("failed to query profile details: %v", err)
		return nil, fault.CSIInternalFault, err
	}

	// Search for profile with matching K8s compliant name
	for _, profile := range profiles {
		if profile.K8sCompliantName == k8sCompliantName {
			log.Infof("Found storage policy with K8s compliant name %s: ID=%s, Name=%s",
				k8sCompliantName, profile.ID, profile.Name)
			return &profile, "", nil
		}
	}

	return nil, fault.CSINotFoundFault, fmt.Errorf("storage policy with K8s compliant name %s not found", k8sCompliantName)
}

// FindProfileByK8sCompliantNameAndID searches for a storage policy using one
// REQUIREMENT-profile query. Canonical matches require both name and backing ID
// when supplied; without a backing ID, only the name is checked.
func (vc *VirtualCenter) FindProfileByK8sCompliantNameAndID(ctx context.Context,
	k8sCompliantName, profileID string) (*ProfileDetail, string, error) {
	log := logger.GetLogger(ctx)

	profiles, err := vc.QueryAllProfileDetails(ctx, "REQUIREMENT", false)
	if err != nil {
		log.Errorf("failed to query profile details: %v", err)
		return nil, fault.CSIInternalFault, err
	}

	var profileByID *ProfileDetail
	for i := range profiles {
		profile := &profiles[i]
		// Currently this check ensures that both K8sCompliantName as well as policyID match for a given profile.
		// With multi-VC support, this check will need to be altered.
		if profile.K8sCompliantName == k8sCompliantName && (profileID == "" || profile.ID == profileID) {
			log.Infof("Found storage policy with K8s compliant name %s: ID=%s, Name=%s",
				k8sCompliantName, profile.ID, profile.Name)
			return profile, "", nil
		}
		if profileID != "" && profile.ID == profileID {
			profileByID = profile
			break
		}
	}
	if profileByID != nil {
		log.Infof("Storage policy ID %q has K8s compliant name %q instead of %q; resolved upgraded alias",
			profileID, profileByID.K8sCompliantName, k8sCompliantName)
		return profileByID, "", nil
	}
	return nil, fault.CSINotFoundFault, fmt.Errorf(
		"storage policy with K8s compliant name %q and backing policy ID %q not found", k8sCompliantName, profileID)
}

func simplifyProfileStructs(ctx context.Context, profiles []pbmtypes.BasePbmProfile) []SpbmPolicyContent {
	log := logger.GetLogger(ctx)
	out := make([]SpbmPolicyContent, 0)
	for _, _profile := range profiles {
		p, ok := _profile.(*pbmtypes.PbmCapabilityProfile)
		if !ok {
			log.Infof("Failed to cast PbmProfile: %T", _profile)
			continue
		}

		c, ok := p.Constraints.(*pbmtypes.PbmCapabilitySubProfileConstraints)
		if !ok {
			log.Infof("Failed to cast Pbm Constraints: %T", p.Constraints)
			continue
		}

		k8sPolicy := SpbmPolicyContent{
			Profiles: make([]SpbmPolicySubProfile, 0),
			ID:       p.ProfileId.UniqueId,
		}
		for _, s := range c.SubProfiles {
			k8sCap := SpbmPolicySubProfile{
				Rules: make([]SpbmPolicyRule, 0),
			}
			for _, cap := range s.Capability {
				for _, con := range cap.Constraint {
					for _, pi := range con.PropertyInstance {
						k8sCap.Rules = append(k8sCap.Rules, SpbmPolicyRule{
							Ns:     cap.Id.Namespace,
							CapID:  cap.Id.Id,
							PropID: pi.Id,
							Value:  fmt.Sprintf("%v", pi.Value),
						})
					}
				}
			}
			k8sPolicy.Profiles = append(k8sPolicy.Profiles, k8sCap)
		}
		out = append(out, k8sPolicy)
	}
	return out
}
