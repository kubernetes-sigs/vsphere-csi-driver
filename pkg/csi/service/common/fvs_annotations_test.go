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
	"maps"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSyncFVSAnnotations(t *testing.T) {
	const (
		keyA      = "fvs.vcf.broadcom.com/a"
		keyB      = "fvs.vcf.broadcom.com/b"
		createdBy = "fvs.vcf.broadcom.com/created-by"
		record    = "csi.vsphere.volume/propagated-fvs-annotations"
	)
	type m = map[string]string
	tests := []struct {
		name           string
		source, target m
		want           m
		wantConflicts  []string
	}{
		{name: "nothing to propagate", source: nil, target: nil, want: m{}},
		{
			name:   "add, keeping other annotations of the target",
			source: m{keyB: "2", keyA: "1"},
			target: m{"other": "x"},
			want:   m{"other": "x", keyA: "1", keyB: "2", record: keyA + "," + keyB},
		},
		{
			name: "only the exact prefix is propagated",
			source: m{"other": "x", "fvs.vcf.broadcom.com": "x", "fvs.vcf.broadcom.com.example.com/a": "x",
				"x.fvs.vcf.broadcom.com/a": "x", record: keyA},
			want: m{},
		},
		{
			name:   "change",
			source: m{keyA: "2"},
			target: m{keyA: "1", record: keyA},
			want:   m{keyA: "2", record: keyA},
		},
		{
			name:   "change to an empty value",
			source: m{keyA: ""},
			target: m{keyA: "1", record: keyA},
			want:   m{keyA: "", record: keyA},
		},
		{
			name:   "remove one of two",
			source: m{keyB: "2"},
			target: m{keyA: "1", keyB: "2", record: keyA + "," + keyB},
			want:   m{keyB: "2", record: keyB},
		},
		{
			name:   "remove the last one, keeping a key the target has from elsewhere",
			source: nil,
			target: m{keyA: "1", keyB: "service", record: keyA},
			want:   m{keyB: "service"},
		},
		{
			name:   "restore a propagated key that was removed from the target",
			source: m{keyA: "1"},
			target: m{record: keyA},
			want:   m{keyA: "1", record: keyA},
		},
		{
			name:          "conflict with a key the target has from elsewhere",
			source:        m{keyA: "user", keyB: "2"},
			target:        m{keyA: "service"},
			want:          m{keyA: "service", keyB: "2", record: keyB},
			wantConflicts: []string{keyA},
		},
		{
			name:   "equal value from elsewhere is neither a conflict nor taken over",
			source: m{keyA: "1"},
			target: m{keyA: "1"},
			want:   m{keyA: "1"},
		},
		{
			name:   "created-by of the source does not reach the target",
			source: m{createdBy: "user"},
			target: m{createdBy: "csi"},
			want:   m{createdBy: "csi"},
		},
		{
			name:   "an edited record cannot remove created-by or unrelated annotations",
			source: nil,
			target: m{createdBy: "csi", "other": "x", record: createdBy + ",other"},
			want:   m{createdBy: "csi", "other": "x"},
		},
		{
			name:   "already in sync",
			source: m{keyA: "1"},
			target: m{keyA: "1", record: keyA},
			want:   m{keyA: "1", record: keyA},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source, target := maps.Clone(tt.source), maps.Clone(tt.target)
			got, changed, conflicts := SyncFVSAnnotations(tt.source, tt.target)
			require.Equal(t, tt.want, got)
			require.Equal(t, !maps.Equal(tt.want, tt.target), changed)
			require.Equal(t, tt.wantConflicts, conflicts)
			require.Equal(t, source, tt.source, "source must not be modified")
			require.Equal(t, target, tt.target, "target must not be modified")

			// A second pass must be a no-op, or full sync would patch forever.
			again, changed, _ := SyncFVSAnnotations(tt.source, got)
			require.False(t, changed)
			require.Equal(t, got, again)
		})
	}
}

func TestFVSAnnotationsEqual(t *testing.T) {
	type m = map[string]string
	require.True(t, FVSAnnotationsEqual(nil, m{"other": "x", "fvs.vcf.broadcom.com/created-by": "x"}))
	require.True(t, FVSAnnotationsEqual(m{"fvs.vcf.broadcom.com/a": "1"}, m{"fvs.vcf.broadcom.com/a": "1"}))
	require.False(t, FVSAnnotationsEqual(m{"fvs.vcf.broadcom.com/a": "1"}, m{"fvs.vcf.broadcom.com/a": "2"}))
	require.False(t, FVSAnnotationsEqual(m{"fvs.vcf.broadcom.com/a": "1"}, nil))
}
