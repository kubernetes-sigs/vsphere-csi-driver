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
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"

	policysyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

// The CNS batch relocate policy sync is gated on a WCP capability that is set when the
// Supervisor is built, so it can be enabled after CSI is upgraded, and on a paired pvCSI FSS.
func TestCNSBatchRelocatePolicySyncCapabilityWiring(t *testing.T) {
	assert.Equal(t, "supports_CNS_batch_relocate_policy_sync", CNSBatchRelocatePolicySync,
		"the name must match the capability WCP publishes in supervisor-capabilities")

	assert.Contains(t, WCPFeatureStates, CNSBatchRelocatePolicySync,
		"capabilities missing from WCPFeatureStates are never read from the Capabilities CR")
	// This only re-reads a cached false in IsFSSEnabled. The syncer also starts
	// HandleLateEnablementOfCapability for it (see the doc of the constant).
	assert.Contains(t, WCPFeatureStatesSupportsLateEnablement, CNSBatchRelocatePolicySync,
		"WCP can turn it on after CSI is upgraded, so a cached false must be re-read")
	assert.Equal(t, CNSBatchRelocatePolicySync, WCPFeatureStateAssociatedWithPVCSI[CNSBatchRelocatePolicySyncFSS],
		"the hint watcher in a VKS cluster is on only when its FSS and the capability are both on")
}

func TestPolicySyncKeysAreDistinctAndNamespaced(t *testing.T) {
	// Every key the feature uses on any object, including the item labels and the finalizer, so
	// that a PVC annotation never shares a key with an item label (a selector on one would
	// silently match nothing on the other).
	keys := []string{
		AnnVolumePolicySync, AnnVolumePolicySyncUID, AnnVolumePolicySyncPreviousVAC, LabelPolicySyncPending,
		AnnPolicySyncTarget, AnnPolicySyncResult, AnnPolicySyncOptOut,
		policysyncv1alpha1.LabelSync, policysyncv1alpha1.LabelSyncUID, policysyncv1alpha1.LabelState,
		policysyncv1alpha1.LabelGuestCluster, cnsoperatortypes.CNSVolumePolicySyncFinalizer,
	}
	seen := map[string]bool{}
	for _, k := range keys {
		assert.True(t, strings.HasPrefix(k, "cns.vmware.com/"), k)
		assert.False(t, seen[k], "%s is defined twice", k)
		seen[k] = true
		// A label key's name part is limited to 63 characters.
		assert.LessOrEqual(t, len(strings.TrimPrefix(k, "cns.vmware.com/")), 63, k)
	}
}

func TestIsStorageQuotaWebhookDenial(t *testing.T) {
	gr := schema.GroupResource{Resource: "persistentvolumeclaims"}
	assert.True(t, IsStorageQuotaWebhookDenial(apierrors.NewForbidden(gr, "pvc-1",
		errors.New(`admission webhook "validate-quota-on-update.k8s.io" denied the request: insufficient storage quota`))))
	assert.False(t, IsStorageQuotaWebhookDenial(apierrors.NewForbidden(gr, "pvc-1",
		errors.New(`admission webhook "validation.csi.vsphere.vmware.com" denied the request: forbidden`))))
	assert.False(t, IsStorageQuotaWebhookDenial(apierrors.NewBadRequest(
		`admission webhook "validate-quota-on-update.k8s.io" denied the request`)))
	assert.False(t, IsStorageQuotaWebhookDenial(nil))
}
