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
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var allStates = []VolumeSyncState{
	VolumeSyncStatePlanned, VolumeSyncStateAwaitingGuest, VolumeSyncStateInProgress,
	VolumeSyncStateSucceeded, VolumeSyncStateFailed, VolumeSyncStateSkipped, VolumeSyncStateUnresolved,
}

func TestStateClassification(t *testing.T) {
	terminal := map[VolumeSyncState]bool{
		VolumeSyncStateSucceeded: true, VolumeSyncStateFailed: true,
		VolumeSyncStateSkipped: true, VolumeSyncStateUnresolved: true,
	}
	slot := map[VolumeSyncState]bool{VolumeSyncStateAwaitingGuest: true, VolumeSyncStateInProgress: true}
	for _, s := range allStates {
		assert.Equal(t, terminal[s], s.IsTerminal(), "IsTerminal(%s)", s)
		assert.Equal(t, slot[s], s.HoldsSlot(), "HoldsSlot(%s)", s)
		// A state that holds a slot is never terminal, or a finished item would block the window.
		assert.False(t, s.HoldsSlot() && s.IsTerminal())
	}
	assert.True(t, SyncPhaseCompleted.IsTerminal())
	assert.True(t, SyncPhaseFailed.IsTerminal())
	for _, p := range []SyncPhase{SyncPhasePending, SyncPhaseScanning, SyncPhaseModifying} {
		assert.False(t, p.IsTerminal(), p)
	}
}

func TestAllowedReasons(t *testing.T) {
	camelCase := regexp.MustCompile(`^[A-Z][A-Za-z0-9]*$`)
	for state, reasons := range AllowedReasons {
		seen := map[string]bool{}
		for _, r := range reasons {
			assert.Regexp(t, camelCase, r, "reason %q of %s must be one CamelCase word", r, state)
			assert.LessOrEqual(t, len(r), 64, "reason %q exceeds the CRD limit", r)
			assert.False(t, seen[r], "reason %q is listed twice under %s", r, state)
			seen[r] = true
		}
	}

	// Only these states carry reasons; the others must reject any.
	for _, s := range []VolumeSyncState{
		VolumeSyncStatePlanned, VolumeSyncStateAwaitingGuest, VolumeSyncStateInProgress, VolumeSyncStateSucceeded,
	} {
		assert.Empty(t, AllowedReasons[s], s)
		assert.True(t, IsAllowedReason(s, ""), "%s carries no reason", s)
		assert.False(t, IsAllowedReason(s, ReasonAttached), "%s must not carry a reason", s)
	}

	// Terminal failure-like states need a reason, so the empty one is not valid for them.
	for _, s := range []VolumeSyncState{VolumeSyncStateSkipped, VolumeSyncStateFailed, VolumeSyncStateUnresolved} {
		assert.False(t, IsAllowedReason(s, ""), "%s must say why", s)
	}

	// Attached and ModifyInProgress appear under both Skipped and Failed: Skipped means the
	// Supervisor found the condition, Failed means pvCSI found it in the guest.
	for _, r := range []string{ReasonAttached, ReasonModifyInProgress} {
		assert.True(t, IsAllowedReason(VolumeSyncStateSkipped, r), r)
		assert.True(t, IsAllowedReason(VolumeSyncStateFailed, r), r)
		assert.False(t, IsAllowedReason(VolumeSyncStateUnresolved, r), r)
	}

	// Reasons that mean "never attempted" must not be reported as failures, and the other way
	// around: Failed is for a change that was attempted.
	assert.True(t, IsAllowedReason(VolumeSyncStateSkipped, ReasonAlreadyInSync))
	assert.False(t, IsAllowedReason(VolumeSyncStateFailed, ReasonAlreadyInSync))
	assert.True(t, IsAllowedReason(VolumeSyncStateFailed, ReasonQuotaExceeded))
	assert.False(t, IsAllowedReason(VolumeSyncStateSkipped, ReasonQuotaExceeded))
	assert.True(t, IsAllowedReason(VolumeSyncStateUnresolved, ReasonStillWaiting))
	assert.True(t, IsAllowedReason(VolumeSyncStateUnresolved, ReasonOvertaken))
	assert.False(t, IsAllowedReason(VolumeSyncStateFailed, ReasonStillWaiting),
		"a sweep that stops waiting has not seen a failure")
	assert.False(t, IsAllowedReason(VolumeSyncStateSkipped, "NoSuchReason"))
}

func TestItemName(t *testing.T) {
	uid := "3c9e5a1d-7f2b-4c1e-9a0d-2b6f8e4c1a77"
	assert.Equal(t, "relocate-1-"+uid, ItemName("relocate-1", uid))
	// The parent name is limited to 63 characters by the CRD, so even the longest item name is
	// far below the 253 characters Kubernetes allows.
	longest := ItemName(strings.Repeat("a", 63), uid)
	assert.Len(t, longest, 63+1+36)
	assert.Equal(t, ItemName("s", uid), ItemName("s", uid), "the name must be deterministic")
}

func TestPolicySyncHintRoundTrip(t *testing.T) {
	when := metav1.NewTime(time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC))
	hint := PolicySyncHint{
		Sweep: "relocate-2026-12-09", SweepUID: "9b2f0c3e-1111-2222-3333-444455556666",
		TargetVAC: "vsan-gold", PreviousVAC: "vsan-silver",
		StoragePolicyID: "bbbb", FromStoragePolicyID: "aaaa", Time: when,
	}
	value, err := MarshalPolicySyncHint(hint)
	require.NoError(t, err)
	assert.Less(t, len(value), 1024, "the hint must stay small: it is an annotation")

	got, err := ParsePolicySyncHint(value)
	require.NoError(t, err)
	assert.Equal(t, PolicySyncPayloadVersion, got.Version, "the version is always written")
	assert.Equal(t, hint.Sweep, got.Sweep)
	assert.Equal(t, hint.SweepUID, got.SweepUID)
	assert.Equal(t, "vsan-gold", got.TargetVAC)
	assert.Equal(t, "vsan-silver", got.PreviousVAC, "pvCSI needs the previous VAC to recognise an unchanged PVC")
	assert.True(t, when.Equal(&got.Time))

	// A PVC that had no VAC yields a hint without the field, and parses back as empty.
	hint.PreviousVAC = ""
	value, err = MarshalPolicySyncHint(hint)
	require.NoError(t, err)
	assert.NotContains(t, value, "previousVAC")
	got, err = ParsePolicySyncHint(value)
	require.NoError(t, err)
	assert.Empty(t, got.PreviousVAC)
}

func TestParsePolicySyncHintRejectsUnusableHints(t *testing.T) {
	tests := map[string]string{
		"not json":         `not json`,
		"unknown version":  `{"version":2,"sweepUID":"u","targetVAC":"v"}`,
		"no version":       `{"sweepUID":"u","targetVAC":"v"}`,
		"no sweepUID":      `{"version":1,"targetVAC":"v"}`,
		"no targetVAC":     `{"version":1,"sweepUID":"u"}`,
		"empty":            ``,
		"wrong field type": `{"version":"1","sweepUID":"u","targetVAC":"v"}`,
	}
	for name, value := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := ParsePolicySyncHint(value)
			assert.Error(t, err)
		})
	}
}

func TestPolicySyncResultRoundTrip(t *testing.T) {
	result := PolicySyncResult{
		SweepUID: "9b2f0c3e", State: PolicySyncResultFailed, GuestPVCNamespace: "app-ns", GuestPVCName: "data-db-0",
		Reason: ReasonNoVACInGuest, Message: "no guest VAC maps to vsan-gold",
		Time: metav1.NewTime(time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)),
	}
	value, err := MarshalPolicySyncResult(result)
	require.NoError(t, err)
	assert.Less(t, len(value), 1024)

	got, err := ParsePolicySyncResult(value)
	require.NoError(t, err)
	assert.Equal(t, PolicySyncResultFailed, got.State)
	assert.Equal(t, "app-ns", got.GuestPVCNamespace)
	assert.Equal(t, "data-db-0", got.GuestPVCName)
	assert.Equal(t, ReasonNoVACInGuest, got.Reason)
	// pvCSI reports only reasons the item table knows for Failed.
	assert.True(t, IsAllowedReason(VolumeSyncStateFailed, got.Reason))

	for name, value := range map[string]string{
		"not json":        `{`,
		"unknown state":   `{"version":1,"sweepUID":"u","state":"Succeeded"}`,
		"unknown version": `{"version":9,"sweepUID":"u","state":"Applied"}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ParsePolicySyncResult(value)
			assert.Error(t, err)
		})
	}
	_, err = ParsePolicySyncResult(`{"version":1,"sweepUID":"u","state":"Applied"}`)
	assert.NoError(t, err)
}

func TestDeepCopy(t *testing.T) {
	ttl := int32(60)
	in := &CnsVolumePolicySync{
		Spec: CnsVolumePolicySyncSpec{VolumeIDs: []string{"a"}, TTLSecondsAfterFinished: &ttl},
		Status: CnsVolumePolicySyncStatus{
			GuestClusters:      []GuestClusterRef{{Name: "c", Namespace: "n"}},
			UnmatchedVolumeIDs: []string{"x"},
		},
	}
	out := in.DeepCopy()
	out.Spec.VolumeIDs[0] = "changed"
	*out.Spec.TTLSecondsAfterFinished = 1
	out.Status.GuestClusters[0].Name = "changed"
	out.Status.UnmatchedVolumeIDs[0] = "changed"
	assert.Equal(t, "a", in.Spec.VolumeIDs[0])
	assert.EqualValues(t, 60, *in.Spec.TTLSecondsAfterFinished)
	assert.Equal(t, "c", in.Status.GuestClusters[0].Name)
	assert.Equal(t, "x", in.Status.UnmatchedVolumeIDs[0])

	now := metav1.Now()
	item := &CnsVolumePolicySyncItem{Status: CnsVolumePolicySyncItemStatus{ModifyRequestedTime: &now}}
	cp := item.DeepCopy()
	cp.Status.ModifyRequestedTime.Time = cp.Status.ModifyRequestedTime.Add(time.Hour)
	assert.True(t, now.Time.Before(cp.Status.ModifyRequestedTime.Time))
	assert.NotNil(t, item.DeepCopyObject())
}
