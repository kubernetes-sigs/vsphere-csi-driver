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

package common

import (
	"strings"

	storagev1 "k8s.io/api/storage/v1"
)

// PolicySyncVACMismatch is the Supervisor denial that pvCSI distinguishes
// from a temporary wait for the guest intent.
const PolicySyncVACMismatch = "Supervisor VolumeAttributesClass no longer matches the scanned policy"

// PolicySyncVACMatches checks the live Supervisor class against the scanned CNS
// policy. A class name can be reused after deletion.
func PolicySyncVACMatches(vac *storagev1.VolumeAttributesClass, policyID string) bool {
	policyID = strings.TrimSpace(policyID)
	if vac == nil || vac.DeletionTimestamp != nil || vac.DriverName != VSphereCSIDriverName ||
		vac.Annotations[AnnHostLocalPolicy] == "true" || policyID == "" {
		return false
	}
	found := false
	for key, value := range vac.Parameters {
		if strings.EqualFold(key, AttributeStoragePolicyID) {
			if !strings.EqualFold(strings.TrimSpace(value), policyID) {
				return false
			}
			found = true
		}
	}
	return found
}

// GuestSupervisorVAC resolves the Supervisor class only for an unambiguous vSphere guest class.
func GuestSupervisorVAC(vac *storagev1.VolumeAttributesClass) string {
	if vac == nil || vac.DriverName != VSphereCSIDriverName || vac.DeletionTimestamp != nil {
		return ""
	}
	return SupervisorVACFromParameters(vac.Parameters)
}

// SupervisorVACFromParameters resolves the mapping identically for the guest
// watcher and the resizer RPC, rejecting conflicting case variants.
func SupervisorVACFromParameters(parameters map[string]string) string {
	var target string
	found := false
	for key, value := range parameters {
		if strings.EqualFold(key, AttributeSupervisorVolumeAttributesClass) {
			if found && value != target {
				return ""
			}
			target, found = value, true
		}
	}
	return target
}
