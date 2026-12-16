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

package syncer

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

func newTestVolumeHandleToPVs() *volumeHandleToPVs {
	return &volumeHandleToPVs{RWMutex: &sync.RWMutex{}, items: make(map[string][]string)}
}

// A PV listed twice (as before add skipped duplicates) is removed without a panic, and the
// volume's entry is deleted.
func TestVolumeHandleToPVsRemovePVListedTwice(t *testing.T) {
	m := newTestVolumeHandleToPVs()
	m.items["vol-1"] = []string{"pv1", "pv1"}

	assert.NotPanics(t, func() { m.remove("vol-1", "pv1") })
	_, found := m.items["vol-1"]
	assert.False(t, found, "the entry must be deleted once no PV is left")
}

// Removing one PV keeps the other PVs of the volume, in order.
func TestVolumeHandleToPVsRemoveKeepsOtherPVs(t *testing.T) {
	m := newTestVolumeHandleToPVs()
	m.items["vol-1"] = []string{"pv1", "pv2", "pv1", "pv3"}

	m.remove("vol-1", "pv1")
	assert.Equal(t, []string{"pv2", "pv3"}, m.get("vol-1"))

	m.remove("vol-1", "pv-unknown")
	assert.Equal(t, []string{"pv2", "pv3"}, m.get("vol-1"), "removing an unknown PV changes nothing")
}

// add keeps each PV once, so the List at startup and the informer can both add it.
func TestVolumeHandleToPVsAddSkipsDuplicates(t *testing.T) {
	m := newTestVolumeHandleToPVs()
	m.add("vol-1", "pv1")
	m.add("vol-1", "pv1")
	m.add("vol-1", "pv2")

	assert.Equal(t, []string{"pv1", "pv2"}, m.get("vol-1"))
}

// A list returned by get is not changed by a later remove.
func TestVolumeHandleToPVsRemoveDoesNotChangeListReturnedByGet(t *testing.T) {
	m := newTestVolumeHandleToPVs()
	m.add("vol-1", "pv1")
	m.add("vol-1", "pv2")
	got := m.get("vol-1")

	m.remove("vol-1", "pv1")
	assert.Equal(t, []string{"pv1", "pv2"}, got)
	assert.Equal(t, []string{"pv2"}, m.get("vol-1"))
}
