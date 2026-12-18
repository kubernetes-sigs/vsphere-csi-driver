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
	"regexp"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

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
		assert.True(t, s.IsKnown(), s)
		// Outside a dry run an item is final exactly when it is terminal.
		assert.Equal(t, s.IsTerminal(), s.IsFinal(false), "IsFinal(%s, false)", s)
		// A dry run never changes a PVC, so Planned is final there; nothing else changes.
		assert.Equal(t, s.IsTerminal() || s == VolumeSyncStatePlanned, s.IsFinal(true), "IsFinal(%s, true)", s)
		assert.False(t, s.HoldsSlot() && s.IsFinal(true))
	}
	assert.False(t, VolumeSyncState("Done").IsKnown())
	assert.False(t, VolumeSyncState("").IsKnown())
	assert.True(t, SyncPhaseCompleted.IsTerminal())
	assert.True(t, SyncPhaseFailed.IsTerminal())
	for _, p := range []SyncPhase{SyncPhasePending, SyncPhaseScanning, SyncPhaseModifying} {
		assert.False(t, p.IsTerminal(), p)
	}
}

func TestAllowedReasons(t *testing.T) {
	camelCase := regexp.MustCompile(`^[A-Z][A-Za-z0-9]*$`)
	assert.Len(t, AllowedReasons, len(allStates), "AllowedReasons has a key for every state, and only those")
	for _, s := range allStates {
		assert.Contains(t, AllowedReasons, s)
	}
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

	// An unknown state accepts nothing, not even the empty reason.
	for _, r := range []string{"", ReasonAttached} {
		assert.False(t, IsAllowedReason(VolumeSyncState("Done"), r), "unknown state with %q", r)
		assert.False(t, IsAllowedReason(VolumeSyncState(""), r), "empty state with %q", r)
	}

	// Losing the PVC or aborting the sweep leaves the change skipped before a request
	// and unresolved afterwards. Neither tells us that the change failed.
	for _, r := range []string{ReasonPVCDeleted, ReasonPVCReplaced, ReasonSweepAborted} {
		assert.True(t, IsAllowedReason(VolumeSyncStateSkipped, r), r)
		assert.True(t, IsAllowedReason(VolumeSyncStateUnresolved, r), r)
		assert.False(t, IsAllowedReason(VolumeSyncStateFailed, r), r)
	}

	// Rejections of the patch come straight from Planned and are Failed.
	for _, r := range []string{ReasonQuotaExceeded, ReasonWebhookDenied, ReasonPatchFailed} {
		assert.True(t, IsAllowedReason(VolumeSyncStateFailed, r), r)
	}

	// pvCSI may only report Failed reasons the guest can detect, never the Supervisor's own.
	for _, r := range GuestFailureReasons {
		assert.True(t, IsAllowedReason(VolumeSyncStateFailed, r), "guest reason %s must be a Failed reason", r)
	}
	assert.NotContains(t, GuestFailureReasons, ReasonGuestNotResponding)
	assert.NotContains(t, GuestFailureReasons, ReasonInvalidGuestResult)
	assert.NotContains(t, GuestFailureReasons, ReasonQuotaExceeded)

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
	pvcUID := "3c9e5a1d-7f2b-4c1e-9a0d-2b6f8e4c1a77"
	syncUID := "9b2f0c3e-1111-2222-3333-444455556666"
	assert.Equal(t, syncUID+"-"+pvcUID, ItemName(syncUID, pvcUID))
	assert.Len(t, ItemName(syncUID, pvcUID), 36+1+36, "far below the 253 characters Kubernetes allows")
	assert.Equal(t, ItemName(syncUID, pvcUID), ItemName(syncUID, pvcUID), "the name must be deterministic")
	// A sweep deleted and recreated with the same name has a new UID, so its items never collide
	// with the old sweep's items while the garbage collector removes them.
	recreated := "0d1e2f3a-aaaa-bbbb-cccc-ddddeeeeffff"
	assert.NotEqual(t, ItemName(syncUID, pvcUID), ItemName(recreated, pvcUID))
}

func TestTruncateMessage(t *testing.T) {
	assert.Equal(t, "short", TruncateMessage("short"))
	exact := strings.Repeat("a", MaxMessageLength)
	assert.Equal(t, exact, TruncateMessage(exact))

	long := TruncateMessage(strings.Repeat("a", 2*MaxMessageLength))
	assert.Equal(t, MaxMessageLength, utf8.RuneCountInString(long))
	assert.True(t, strings.HasSuffix(long, "..."))

	// The API server counts characters, not bytes: a multi-byte message is cut at characters and
	// stays valid UTF-8.
	multi := TruncateMessage(strings.Repeat("é", 2*MaxMessageLength))
	assert.Equal(t, MaxMessageLength, utf8.RuneCountInString(multi))
	assert.True(t, utf8.ValidString(multi))
	assert.Equal(t, strings.Repeat("é", 1000), TruncateMessage(strings.Repeat("é", 1000)),
		"1000 two-byte characters are 2000 bytes but within the limit")
}

// spec.dryRun is always stored, so the DryRun printer column shows false rather than <none>.
func TestDryRunIsAlwaysSerialized(t *testing.T) {
	b, err := json.Marshal(CnsVolumePolicySyncSpec{AllVolumes: true})
	require.NoError(t, err)
	assert.Contains(t, string(b), `"dryRun":false`)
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

// A pvCSI that cannot use a hint reports Failed / InvalidSupervisorHint, and the Supervisor
// matches results only by sweepUID, so a rejected hint must still yield its sweepUID.
func TestParsePolicySyncHintKeepsSweepUIDOnError(t *testing.T) {
	for name, value := range map[string]string{
		"newer version":    `{"version":2,"sweepUID":"u","targetVAC":"v"}`,
		"no version":       `{"sweepUID":"u","targetVAC":"v"}`,
		"no targetVAC":     `{"version":1,"sweepUID":"u"}`,
		"wrong field type": " \n" + `{"version":"1","sweepUID":"u","targetVAC":"v"}`,
		"changed schema":   `{"version":2,"sweepUID":"u","targetVAC":{"name":"v"}}`,
		// time fails in metav1.Time's own unmarshaler with a *time.ParseError, not a type error.
		"unparsable time": `{"version":1,"sweepUID":"u","targetVAC":"v","time":"2026-12-09"}`,
		"numeric time":    `{"version":1,"sweepUID":"u","targetVAC":"v","time":5}`,
	} {
		t.Run(name, func(t *testing.T) {
			h, err := ParsePolicySyncHint(value)
			assert.Error(t, err)
			require.NotNil(t, h)
			assert.Equal(t, "u", h.SweepUID)
		})
	}
}

func TestParsePolicySyncHintRejectsNonObjects(t *testing.T) {
	for _, value := range []string{`not json`, `{`, `"x"`, `[1]`, `123`, `true`, " \nnull", ""} {
		t.Run(value, func(t *testing.T) {
			h, err := ParsePolicySyncHint(value)
			assert.Error(t, err)
			assert.Nil(t, h)
		})
	}
}

func TestParsePolicySyncHintRejectsUnusableHints(t *testing.T) {
	tests := map[string]string{
		"unknown version":  `{"version":2,"sweepUID":"u","targetVAC":"v"}`,
		"no version":       `{"sweepUID":"u","targetVAC":"v"}`,
		"no sweepUID":      `{"version":1,"targetVAC":"v"}`,
		"no targetVAC":     `{"version":1,"sweepUID":"u"}`,
		"wrong field type": `{"version":"1","sweepUID":"u","targetVAC":"v"}`,
	}
	for name, value := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := ParsePolicySyncHint(value)
			assert.Error(t, err)
		})
	}
}

func TestPolicySyncGuestIntent(t *testing.T) {
	intent := PolicySyncGuestIntent{
		SweepUID: "sweep", ItemUID: "item", GuestClusterID: "guest", GuestPVUID: "pv",
		GuestPVCNamespace: "ns", GuestPVCName: "data", GuestPVCUID: "claim",
		GuestPVCResourceVersion: "opaque", TargetVAC: "new", TargetVACUID: "class",
	}
	raw, err := MarshalPolicySyncGuestIntent(intent)
	require.NoError(t, err)
	got, err := ParsePolicySyncGuestIntent(raw)
	require.NoError(t, err)
	intent.Version = PolicySyncPayloadVersion
	assert.Equal(t, intent, *got)

	var fields map[string]any
	require.NoError(t, json.Unmarshal([]byte(raw), &fields))
	require.NotContains(t, fields, "previousVAC")
	for key, value := range fields {
		fields[key] = nil
		incomplete, err := json.Marshal(fields)
		require.NoError(t, err)
		_, err = ParsePolicySyncGuestIntent(string(incomplete))
		assert.Error(t, err, "missing %s", key)
		fields[key] = value
	}
	for _, invalid := range []string{"", "{", "null", strings.Replace(raw, `"version":1`, `"version":2`, 1)} {
		_, err := ParsePolicySyncGuestIntent(invalid)
		assert.Error(t, err)
	}
	intent.GuestPVCResourceVersion = ""
	_, err = MarshalPolicySyncGuestIntent(intent)
	assert.Error(t, err)
}

func TestPolicySyncResultRoundTrip(t *testing.T) {
	result := PolicySyncResult{
		SweepUID: "9b2f0c3e", State: PolicySyncResultFailed, GuestPVCNamespace: "app-ns", GuestPVCName: "data.db-0",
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
	assert.Equal(t, "data.db-0", got.GuestPVCName)
	assert.Equal(t, ReasonNoVACInGuest, got.Reason)
	// pvCSI reports only reasons the item table knows for Failed.
	assert.True(t, IsAllowedReason(VolumeSyncStateFailed, got.Reason))

	_, err = ParsePolicySyncResult(`{"version":1,"sweepUID":"u","state":"Applied"}`)
	assert.NoError(t, err)
	for _, r := range GuestFailureReasons {
		_, err = ParsePolicySyncResult(`{"version":1,"sweepUID":"u","state":"Failed","reason":"` + r + `"}`)
		assert.NoError(t, err, r)
	}
}

// The result is written by a VKS cluster, outside the Supervisor's trust boundary: anything the
// Supervisor would copy into an item must be valid for it.
func TestParsePolicySyncResultRejectsUntrustedValues(t *testing.T) {
	for name, value := range map[string]string{
		"not json":                `{`,
		"unknown state":           `{"version":1,"sweepUID":"u","state":"Succeeded"}`,
		"unknown version":         `{"version":9,"sweepUID":"u","state":"Applied"}`,
		"no sweepUID":             `{"version":1,"state":"Applied"}`,
		"Failed without reason":   `{"version":1,"sweepUID":"u","state":"Failed"}`,
		"Failed, Skipped reason":  `{"version":1,"sweepUID":"u","state":"Failed","reason":"AlreadyInSync"}`,
		"Failed, Supervisor-only": `{"version":1,"sweepUID":"u","state":"Failed","reason":"GuestNotResponding"}`,
		"Failed, unknown reason":  `{"version":1,"sweepUID":"u","state":"Failed","reason":"Whatever"}`,
		"Applied with a reason":   `{"version":1,"sweepUID":"u","state":"Applied","reason":"Attached"}`,
		"Failed, over-long reason": `{"version":1,"sweepUID":"u","state":"Failed","reason":"` +
			strings.Repeat("A", 65) + `"}`,
		"invalid namespace": `{"version":1,"sweepUID":"u","state":"Applied","guestPVCNamespace":"app.ns"}`,
		"over-long namespace": `{"version":1,"sweepUID":"u","state":"Applied","guestPVCNamespace":"` +
			strings.Repeat("a", 64) + `"}`,
		"invalid PVC name": `{"version":1,"sweepUID":"u","state":"Applied","guestPVCName":"Bad_Name"}`,
		"over-long PVC name": `{"version":1,"sweepUID":"u","state":"Applied","guestPVCName":"` +
			strings.Repeat(strings.Repeat("a", 63)+".", 3) + strings.Repeat("a", 62) + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ParsePolicySyncResult(value)
			assert.Error(t, err)
		})
	}

	// A long message is cut to the item's limit, so copying it never makes the item write fail.
	value, err := MarshalPolicySyncResult(PolicySyncResult{
		SweepUID: "u", State: PolicySyncResultFailed, Reason: ReasonGuestWebhookDenied,
		Message: strings.Repeat("é", 4*MaxMessageLength),
	})
	require.NoError(t, err)
	got, err := ParsePolicySyncResult(value)
	require.NoError(t, err)
	assert.Equal(t, MaxMessageLength, utf8.RuneCountInString(got.Message))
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
