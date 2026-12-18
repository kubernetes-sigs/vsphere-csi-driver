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
	"errors"
	"fmt"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

// The Supervisor PVC behind a VKS guest PVC is the channel between the Supervisor sweep and the
// pvCSI syncer of the VKS cluster. The sweep writes a hint (annotation
// common.AnnPolicySyncTarget, plus the label common.LabelPolicySyncPending so pvCSI can run one
// cheap filtered watch). pvCSI records its intent (common.AnnPolicySyncGuestIntent) before
// applying the hint to the guest PVC and reporting a result (common.AnnPolicySyncResult).

const (
	// PolicySyncPayloadVersion is the version of the hint, guest intent and result payloads. A pvCSI that
	// sees a hint version it does not know reports Failed / InvalidSupervisorHint if
	// ParsePolicySyncHint returns a sweepUID along with the error.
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
	// claimed before. When provided, the target policy must match the confirmed item.
	StoragePolicyID     string      `json:"storagePolicyID,omitempty"`
	FromStoragePolicyID string      `json:"fromStoragePolicyID,omitempty"`
	Time                metav1.Time `json:"time"`
}

// PolicySyncGuestIntent binds a hint to the guest objects seen before the first patch.
// Both VAC names are guest names. PreviousVAC equals TargetVAC when the guest already
// requested the target. The intent survives result updates and is never an acknowledgement.
//
// +kubebuilder:object:generate=false
type PolicySyncGuestIntent struct {
	Version                 int    `json:"version"`
	SweepUID                string `json:"sweepUID"`
	ItemUID                 string `json:"itemUID"`
	GuestClusterID          string `json:"guestClusterID"`
	GuestPVUID              string `json:"guestPVUID"`
	GuestPVCNamespace       string `json:"guestPVCNamespace"`
	GuestPVCName            string `json:"guestPVCName"`
	GuestPVCUID             string `json:"guestPVCUID"`
	GuestPVCResourceVersion string `json:"guestPVCResourceVersion"`
	PreviousVAC             string `json:"previousVAC,omitempty"`
	TargetVAC               string `json:"targetVAC"`
	TargetVACUID            string `json:"targetVACUID"`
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
	// pvCSI fills in GuestPVCNamespace and GuestPVCName from the guest PV's claimRef.
	// The parser also accepts results that omit these fields.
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
//
// On error a JSON object can still yield a partial hint with the fields that decoded.
// pvCSI reports Failed / InvalidSupervisorHint only if the returned hint has a non-empty
// SweepUID, which the Supervisor uses to match the result. Malformed JSON and non-object
// values yield a nil hint.
func ParsePolicySyncHint(value string) (*PolicySyncHint, error) {
	if !strings.HasPrefix(strings.TrimLeft(value, " \t\r\n"), "{") {
		return nil, errors.New("invalid policy sync hint: expected a JSON object")
	}
	if !json.Valid([]byte(value)) {
		return nil, errors.New("invalid policy sync hint: malformed JSON")
	}
	h := &PolicySyncHint{}
	if err := json.Unmarshal([]byte(value), h); err != nil {
		// The value is a well-formed JSON object, so a field that does not decode (a wrong type,
		// or a value such as time that its own unmarshaler rejects) still leaves a partial hint
		// whose sweepUID can be reported.
		return h, fmt.Errorf("invalid policy sync hint: %w", err)
	}
	if h.Version != PolicySyncPayloadVersion {
		return h, fmt.Errorf("unsupported policy sync hint version %d", h.Version)
	}
	if h.SweepUID == "" || h.TargetVAC == "" {
		return h, fmt.Errorf("policy sync hint must carry sweepUID and targetVAC")
	}
	return h, nil
}

func (i PolicySyncGuestIntent) validate() error {
	if i.Version != PolicySyncPayloadVersion {
		return fmt.Errorf("unsupported policy sync guest intent version %d", i.Version)
	}
	if i.SweepUID == "" || i.ItemUID == "" || i.GuestClusterID == "" || i.GuestPVUID == "" ||
		i.GuestPVCNamespace == "" || i.GuestPVCName == "" || i.GuestPVCUID == "" ||
		i.GuestPVCResourceVersion == "" || i.TargetVAC == "" || i.TargetVACUID == "" {
		return errors.New("incomplete policy sync guest intent")
	}
	return nil
}

// MarshalPolicySyncGuestIntent refuses to persist an intent without all patch preconditions.
func MarshalPolicySyncGuestIntent(i PolicySyncGuestIntent) (string, error) {
	i.Version = PolicySyncPayloadVersion
	if err := i.validate(); err != nil {
		return "", err
	}
	b, err := json.Marshal(i)
	return string(b), err
}

// ParsePolicySyncGuestIntent checks the payload. The caller must also match it against
// the live request, guest binding and target class before using it.
func ParsePolicySyncGuestIntent(value string) (*PolicySyncGuestIntent, error) {
	var i PolicySyncGuestIntent
	if err := json.Unmarshal([]byte(value), &i); err != nil {
		return nil, fmt.Errorf("invalid policy sync guest intent: %w", err)
	}
	if err := i.validate(); err != nil {
		return nil, err
	}
	return &i, nil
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

// ParsePolicySyncResult parses the policy-sync-result annotation value. The value is written by
// a VKS cluster, outside the Supervisor's trust boundary. A result must carry a sweepUID.
// Applied carries no reason and Failed carries one of GuestFailureReasons. Guest PVC
// namespaces and names are validated when present, and the message is cut to MaxMessageLength.
//
// The caller fails the item with Failed / InvalidGuestResult when a result that matches its
// sweep cannot be parsed, instead of copying it.
func ParsePolicySyncResult(value string) (*PolicySyncResult, error) {
	r := &PolicySyncResult{}
	if err := json.Unmarshal([]byte(value), r); err != nil {
		return nil, fmt.Errorf("invalid policy sync result: %w", err)
	}
	if r.Version != PolicySyncPayloadVersion {
		return nil, fmt.Errorf("unsupported policy sync result version %d", r.Version)
	}
	if r.SweepUID == "" {
		return nil, fmt.Errorf("policy sync result must carry sweepUID")
	}
	switch r.State {
	case PolicySyncResultApplied:
		if r.Reason != "" {
			return nil, fmt.Errorf("an Applied policy sync result carries no reason, got %q", r.Reason)
		}
	case PolicySyncResultFailed:
		if !slices.Contains(GuestFailureReasons, r.Reason) {
			return nil, fmt.Errorf("a Failed policy sync result needs a guest failure reason, got %q", r.Reason)
		}
	default:
		return nil, fmt.Errorf("unknown policy sync result state %q", r.State)
	}
	if r.GuestPVCNamespace != "" {
		if errs := validation.IsDNS1123Label(r.GuestPVCNamespace); len(errs) > 0 {
			return nil, fmt.Errorf("invalid policy sync result guestPVCNamespace: %s", strings.Join(errs, ", "))
		}
	}
	if r.GuestPVCName != "" {
		if errs := validation.IsDNS1123Subdomain(r.GuestPVCName); len(errs) > 0 {
			return nil, fmt.Errorf("invalid policy sync result guestPVCName: %s", strings.Join(errs, ", "))
		}
	}
	r.Message = TruncateMessage(r.Message)
	return r, nil
}
