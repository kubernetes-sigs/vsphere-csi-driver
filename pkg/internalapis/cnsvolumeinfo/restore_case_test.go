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

package cnsvolumeinfo

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The CR of a volume is named after its lowercase ID, so a capital-letter spelling of the ID must
// resolve to the same name.
func TestGetCnsVolumeInfoCrNameIgnoresCase(t *testing.T) {
	upper := strings.ToUpper(testRestoreVolumeID)
	require.Equal(t, testRestoreVolumeID, GetCnsVolumeInfoCrName(upper))
	require.Equal(t, testRestoreVolumeID, GetCnsVolumeInfoCrName(testRestoreVolumeID))
	require.Equal(t, "file-"+testRestoreVolumeID, GetCnsVolumeInfoCrName("FILE:"+upper))
}

// A restore that names the volume in capital letters must find the CnsDeletedVolumeInfo recorded
// under the lowercase ID, and must not treat it as a record of a different volume.
func TestFindDeletedVolumeInfoIgnoresCase(t *testing.T) {
	h := newRestoreHarness(t, testRestoreDVI(testRestoreNamespace, 1<<30))

	lookup, err := h.service.findDeletedVolumeInfo(context.Background(),
		strings.ToUpper(testRestoreVolumeID), testRestoreNamespace)
	require.NoError(t, err)
	require.NotNil(t, lookup.dvi, "lookup reported no record: %s %s", lookup.reason, lookup.message)
	require.Equal(t, testRestoreVolumeID, lookup.dvi.Spec.VolumeID)
}
