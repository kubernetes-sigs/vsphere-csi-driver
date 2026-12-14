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

package v1alpha1

import (
	"encoding/json"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The Supervisor PVC behind a VKS guest PVC is the channel between the Supervisor sweep and the
// pvCSI syncer of the VKS cluster. The sweep writes a hint (annotation
// common.AnnPolicySyncTarget, plus the label common.LabelPolicySyncPending so pvCSI can run one
// cheap filtered watch). pvCSI applies it to the guest PVC and writes a result (annotation
// common.AnnPolicySyncResult). The two payloads below are the JSON values of those annotations.

const (
	// PolicySyncPayloadVersion is the version of the hint and result payloads. A reader that
	// sees a version it does not know reports Failed / InvalidSupervisorHint.
	PolicySyncPayloadVersion = 1
)

// PolicySyncHint is the value of the policy-sync-target annotation: what the Supervisor asks pvCSI
// to do for the guest PVC behind this Supervisor PVC. It is written only by the Supervisor CSI
// service account.
//
// +kubebuilder:object:generate=false
type PolicySyncHint struct {
	Version int `json:"version"`
	// Sweep and SweepUID identify the CnsVolumePolicySync that wrote the hint. The UID tells
	// apart a sweep that was deleted and recreated with the same name, ties a result to this
	// hint, and scopes the finalizer cleanup.
	Sweep    string `json:"sweep"`
	SweepUID string `json:"sweepUID"`
	// TargetVAC is the Supervisor VAC the PVC has to end on. pvCSI resolves the guest VAC that
	// maps to it (the guest VAC whose svvolumeattributesclass parameter equals this name).
	TargetVAC string `json:"targetVAC"`
	// PreviousVAC is the Supervisor PVC's spec.volumeAttributesClassName when the hint was
	// written, empty if it had none. A Supervisor PVC whose VAC is PreviousVAC has not been
	// changed yet; pvCSI accepts that state as well as TargetVAC.
	PreviousVAC string `json:"previousVAC,omitempty"`
	// StoragePolicyID and FromStoragePolicyID are the real CNS policy and the policy the PVC
	// claimed before. For audit and logs only: the guest cannot check them.
	StoragePolicyID     string      `json:"storagePolicyID,omitempty"`
	FromStoragePolicyID string      `json:"fromStoragePolicyID,omitempty"`
	Time                metav1.Time `json:"time"`
}

// PolicySyncResultState is the state a pvCSI result reports.
type PolicySyncResultState string

const (
	// PolicySyncResultApplied means pvCSI set the target VAC on the guest PVC and the
	// paravirtual flow is running.
	PolicySyncResultApplied PolicySyncResultState = "Applied"
	// PolicySyncResultFailed means pvCSI could not apply the hint, or the guest PVC went
	// Infeasible after Applied. Reason says why.
	PolicySyncResultFailed PolicySyncResultState = "Failed"
)

// PolicySyncResult is the value of the policy-sync-result annotation: what pvCSI did with a hint.
// It is written only by the pvCSI service account of the VKS cluster that owns the PVC. There is
// no Succeeded state: the Supervisor decides success from the Supervisor PVC status.
//
// +kubebuilder:object:generate=false
type PolicySyncResult struct {
	Version  int                   `json:"version"`
	SweepUID string                `json:"sweepUID"`
	State    PolicySyncResultState `json:"state"`
	// GuestPVCNamespace and GuestPVCName are in every result: pvCSI always knows them from the
	// guest PV's claimRef.
	GuestPVCNamespace string      `json:"guestPVCNamespace,omitempty"`
	GuestPVCName      string      `json:"guestPVCName,omitempty"`
	Reason            string      `json:"reason,omitempty"`
	Message           string      `json:"message,omitempty"`
	Time              metav1.Time `json:"time"`
}

// MarshalPolicySyncHint returns the annotation value for a hint. The version is always set.
func MarshalPolicySyncHint(h PolicySyncHint) (string, error) {
	h.Version = PolicySyncPayloadVersion
	b, err := json.Marshal(h)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// ParsePolicySyncHint parses the policy-sync-target annotation value. A hint with an unknown
// version, no sweepUID or no targetVAC is rejected, because pvCSI acts only on targetVAC and
// ties its result to sweepUID.
func ParsePolicySyncHint(value string) (*PolicySyncHint, error) {
	h := &PolicySyncHint{}
	if err := json.Unmarshal([]byte(value), h); err != nil {
		return nil, fmt.Errorf("invalid policy sync hint: %w", err)
	}
	if h.Version != PolicySyncPayloadVersion {
		return nil, fmt.Errorf("unsupported policy sync hint version %d", h.Version)
	}
	if h.SweepUID == "" || h.TargetVAC == "" {
		return nil, fmt.Errorf("policy sync hint must carry sweepUID and targetVAC")
	}
	return h, nil
}

// MarshalPolicySyncResult returns the annotation value for a result. The version is always set.
func MarshalPolicySyncResult(r PolicySyncResult) (string, error) {
	r.Version = PolicySyncPayloadVersion
	b, err := json.Marshal(r)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// ParsePolicySyncResult parses the policy-sync-result annotation value.
func ParsePolicySyncResult(value string) (*PolicySyncResult, error) {
	r := &PolicySyncResult{}
	if err := json.Unmarshal([]byte(value), r); err != nil {
		return nil, fmt.Errorf("invalid policy sync result: %w", err)
	}
	if r.Version != PolicySyncPayloadVersion {
		return nil, fmt.Errorf("unsupported policy sync result version %d", r.Version)
	}
	if r.State != PolicySyncResultApplied && r.State != PolicySyncResultFailed {
		return nil, fmt.Errorf("unknown policy sync result state %q", r.State)
	}
	return r, nil
}
