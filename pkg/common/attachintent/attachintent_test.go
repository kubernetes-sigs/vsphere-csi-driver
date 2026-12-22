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

package attachintent

import (
	"strings"
	"testing"
)

func TestModeFromDiskMode(t *testing.T) {
	tests := []struct {
		in      string
		want    Mode
		wantErr bool
	}{
		{"persistent", DependentPersistent, false},
		{"nonpersistent", DependentNonPersistent, false},
		{"independent_persistent", IndependentPersistent, false},
		{"independent_nonpersistent", IndependentNonPersistent, false},
		{"", "", true},
		{"bogus", "", true},
		{"dependent_persistent", "", true},
	}
	for _, tc := range tests {
		got, err := ModeFromDiskMode(tc.in)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Errorf("ModeFromDiskMode(%q) = %q, %v; want %q, err=%v", tc.in, got, err, tc.want, tc.wantErr)
		}
	}
}

func TestIsVKSNode(t *testing.T) {
	tests := []struct {
		name   string
		labels map[string]string
		want   bool
	}{
		{"nil", nil, false},
		{"unrelated", map[string]string{"a": "b"}, false},
		{"capw", map[string]string{CAPWClusterRoleLabelKey: "worker"}, true},
		{"capv", map[string]string{CAPVClusterRoleLabelKey: ""}, true},
		{"both", map[string]string{CAPWClusterRoleLabelKey: "x", CAPVClusterRoleLabelKey: "y"}, true},
	}
	for _, tc := range tests {
		if got := IsVKSNode(tc.labels); got != tc.want {
			t.Errorf("%s: IsVKSNode = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestBuildValue(t *testing.T) {
	tests := []struct {
		mode    Mode
		vks     bool
		want    string
		wantErr bool
	}{
		{DependentPersistent, false, "dependent_persistent", false},
		{DependentPersistent, true, "dependent_persistent,vks-node", false},
		{DependentNonPersistent, false, "dependent_nonpersistent", false},
		{DependentNonPersistent, true, "dependent_nonpersistent", false},
		{IndependentPersistent, false, "independent_persistent", false},
		{IndependentPersistent, true, "independent_persistent", false},
		{IndependentNonPersistent, true, "independent_nonpersistent", false},
		{"", false, "", true},
		{"junk", true, "", true},
	}
	for _, tc := range tests {
		got, err := BuildValue(tc.mode, tc.vks)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Errorf("BuildValue(%q,%v) = %q, %v; want %q, err=%v", tc.mode, tc.vks, got, err, tc.want, tc.wantErr)
		}
	}
}

func TestBuildValueForDiskMode(t *testing.T) {
	vks := map[string]string{CAPVClusterRoleLabelKey: "worker"}
	got, err := BuildValueForDiskMode("persistent", vks)
	if err != nil || got != "dependent_persistent,vks-node" {
		t.Errorf("got %q, %v", got, err)
	}
	got, err = BuildValueForDiskMode("nonpersistent", vks)
	if err != nil || got != "dependent_nonpersistent" {
		t.Errorf("got %q, %v", got, err)
	}
	if _, err = BuildValueForDiskMode("bogus", nil); err == nil {
		t.Error("expected error for unknown diskMode")
	}
}

func TestParseValue(t *testing.T) {
	tests := []struct {
		in      string
		want    Value
		wantErr bool
	}{
		{"dependent_persistent", Value{DependentPersistent, false}, false},
		{"dependent_persistent,vks-node", Value{DependentPersistent, true}, false},
		{"dependent_nonpersistent", Value{DependentNonPersistent, false}, false},
		{"independent_persistent", Value{IndependentPersistent, false}, false},
		{"independent_nonpersistent", Value{IndependentNonPersistent, false}, false},
		{"", Value{}, true},
		{"bogus", Value{}, true},
		{"persistent", Value{}, true},
		{"dependent_persistent,", Value{}, true},
		{"dependent_persistent,other", Value{}, true},
		{"dependent_persistent,vks-node,x", Value{}, true},
		{"dependent_nonpersistent,vks-node", Value{}, true},
		{"independent_persistent,vks-node", Value{}, true},
		{",vks-node", Value{}, true},
	}
	for _, tc := range tests {
		got, err := ParseValue(tc.in)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Errorf("ParseValue(%q) = %+v, %v; want %+v, err=%v", tc.in, got, err, tc.want, tc.wantErr)
		}
	}
}

func TestIsBlockingAndIsUnknown(t *testing.T) {
	tests := []struct {
		in       string
		blocking bool
		unknown  bool
	}{
		{"dependent_persistent", true, false},
		{"dependent_nonpersistent", true, false},
		{"dependent_persistent,vks-node", false, false},
		{"independent_persistent", false, false},
		{"independent_nonpersistent", false, false},
		{"", false, true},
		{"bogus", false, false},
		{"dependent_nonpersistent,vks-node", false, false},
	}
	for _, tc := range tests {
		if got := IsBlocking(tc.in); got != tc.blocking {
			t.Errorf("IsBlocking(%q) = %v, want %v", tc.in, got, tc.blocking)
		}
		if got := IsUnknown(tc.in); got != tc.unknown {
			t.Errorf("IsUnknown(%q) = %v, want %v", tc.in, got, tc.unknown)
		}
	}
}

func TestDecide(t *testing.T) {
	vm := UsedByVMPrefix
	legacy := UsedByLegacyPrefix
	synced := map[string]string{AttachStateSyncedKey: AttachStateSyncedValue}
	with := func(base map[string]string, kv ...string) map[string]string {
		m := map[string]string{}
		for k, v := range base {
			m[k] = v
		}
		for i := 0; i < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return m
	}
	tests := []struct {
		name string
		ann  map[string]string
		done bool
		want Decision
	}{
		{"no annotations, backfill done", nil, true, Allow},
		{"no annotations, backfill not done", nil, false, Unavailable},
		{"no annotations, not done but synced", synced, false, Allow},
		{"synced key with wrong value", map[string]string{AttachStateSyncedKey: "false"}, false, Unavailable},
		{"dependent_persistent", map[string]string{vm + "a": "dependent_persistent"}, true, Reject},
		{"dependent_nonpersistent", map[string]string{vm + "a": "dependent_nonpersistent"}, true, Reject},
		{"dependent_persistent vks", map[string]string{vm + "a": "dependent_persistent,vks-node"}, true, Allow},
		{"independent_persistent", map[string]string{vm + "a": "independent_persistent"}, true, Allow},
		{"independent_nonpersistent", map[string]string{vm + "a": "independent_nonpersistent"}, true, Allow},
		{"legacy blocking", map[string]string{legacy + "b": "dependent_persistent"}, true, Reject},
		{"legacy vks", map[string]string{legacy + "b": "dependent_persistent,vks-node"}, true, Allow},
		{"empty usedby-vm", map[string]string{vm + "a": ""}, true, Unavailable},
		{"empty legacy", map[string]string{legacy + "b": ""}, true, Unavailable},
		{"unknown mode", map[string]string{vm + "a": "bogus"}, true, Unavailable},
		{"reject beats empty", map[string]string{vm + "a": "", vm + "b": "dependent_persistent"}, true, Reject},
		{"reject beats not-done", map[string]string{vm + "a": "dependent_persistent"}, false, Reject},
		{"empty beats synced", with(synced, vm+"a", ""), false, Unavailable},
		{"several VMs all vks/independent", map[string]string{
			vm + "a": "dependent_persistent,vks-node", vm + "b": "independent_persistent",
			legacy + "c": "dependent_persistent,vks-node"}, true, Allow},
		{"several VMs, one blocking", map[string]string{
			vm + "a": "dependent_persistent,vks-node", vm + "b": "independent_persistent",
			vm + "c": "dependent_nonpersistent"}, true, Reject},
		{"unrelated and snapshotting keys ignored", map[string]string{
			"foo": "dependent_persistent", SnapshottingPrefix + "x": ""}, true, Allow},
	}
	for _, tc := range tests {
		if got := Decide(tc.ann, tc.done); got != tc.want {
			t.Errorf("%s: Decide = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestKeys(t *testing.T) {
	const uuid = "4237a6b1-7a39-4f4e-9ad9-0123456789ab" // 36 chars
	k, err := UsedByVMKey(uuid)
	if err != nil || k != "cns.vmware.com/usedby-vm-"+uuid {
		t.Errorf("UsedByVMKey = %q, %v", k, err)
	}
	k, err = UsedByLegacyKey(uuid)
	if err != nil || k != "cns.vmware.com/usedby-legacy-"+uuid {
		t.Errorf("UsedByLegacyKey = %q, %v", k, err)
	}
	// snapcontent-<uid> is 12 + 36 = 48; "snapshotting-" is 13 -> 61.
	vsc := "snapcontent-" + uuid
	k, err = SnapshottingKey(vsc)
	if err != nil || k != "cns.vmware.com/snapshotting-"+vsc || len(k)-len("cns.vmware.com/") != 61 {
		t.Errorf("SnapshottingKey = %q, %v", k, err)
	}
}

func TestKeyLengthLimits(t *testing.T) {
	// Name-part overhead: usedby-vm- = 10, usedby-legacy- = 14, snapshotting- = 13.
	tests := []struct {
		name   string
		fn     func(string) (string, error)
		prefix int
	}{
		{"usedby-vm", UsedByVMKey, 10},
		{"usedby-legacy", UsedByLegacyKey, 14},
		{"snapshotting", SnapshottingKey, 13},
	}
	for _, tc := range tests {
		atLimit := strings.Repeat("a", MaxKeyNameLength-tc.prefix)
		if _, err := tc.fn(atLimit); err != nil {
			t.Errorf("%s: name of exactly %d chars rejected: %v", tc.name, MaxKeyNameLength, err)
		}
		if _, err := tc.fn(atLimit + "a"); err == nil {
			t.Errorf("%s: name of %d chars accepted", tc.name, MaxKeyNameLength+1)
		}
		if _, err := tc.fn(""); err == nil {
			t.Errorf("%s: empty id accepted", tc.name)
		}
	}
}

func TestIsPendingIndependentMode(t *testing.T) {
	const (
		vmKeyA    = UsedByVMPrefix + "uuid-a"
		vmKeyB    = UsedByVMPrefix + "uuid-b"
		legacyKey = UsedByLegacyPrefix + "bios-a"
	)
	tests := []struct {
		name        string
		annotations map[string]string
		want        bool
	}{
		{"no annotations", nil, false},
		{"vks node batch attach", map[string]string{vmKeyA: "dependent_persistent,vks-node"}, true},
		{"vks node legacy attach", map[string]string{legacyKey: "dependent_persistent,vks-node"}, true},
		{"already independent persistent", map[string]string{vmKeyA: "independent_persistent"}, false},
		{"dependent on a VM that is not a VKS node", map[string]string{vmKeyA: "dependent_persistent"}, false},
		{"dependent nonpersistent", map[string]string{vmKeyA: "dependent_nonpersistent"}, false},
		{"legacy attach on a VM that is not a VKS node", map[string]string{legacyKey: "dependent_persistent"}, false},
		{"empty value, mode unknown", map[string]string{vmKeyA: ""}, false},
		{"value that cannot be parsed", map[string]string{vmKeyA: "vks-node"}, false},
		{"vks-node on a mode that does not allow it", map[string]string{vmKeyA: "independent_persistent,vks-node"}, false},
		{"one independent and one vks node attach",
			map[string]string{vmKeyA: "independent_persistent", vmKeyB: "dependent_persistent,vks-node"}, true},
		{"vks-node value under another key", map[string]string{"example.com/note": "dependent_persistent,vks-node"}, false},
		{"snapshot marker", map[string]string{SnapshottingPrefix + "snapcontent-1": ""}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsPendingIndependentMode(tc.annotations); got != tc.want {
				t.Errorf("IsPendingIndependentMode(%v) = %v, want %v", tc.annotations, got, tc.want)
			}
		})
	}
}
