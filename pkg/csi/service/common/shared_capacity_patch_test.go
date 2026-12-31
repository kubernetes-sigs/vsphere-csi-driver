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
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
)

// maxSharedCapacityMb is the largest value in MB whose size in bytes fits in an int64.
const maxSharedCapacityMb = math.MaxInt64 / MbInBytes

// storedSharedCapacity returns the value a patch leaves in spec.sharedcapacity, read back from JSON as the
// API server would.
func storedSharedCapacity(t require.TestingT, patch map[string]interface{}) resource.Quantity {
	raw, err := json.Marshal(patch)
	require.NoError(t, err)
	var decoded struct {
		Spec struct {
			SharedCapacity resource.Quantity `json:"sharedcapacity"`
		} `json:"spec"`
	}
	require.NoError(t, json.Unmarshal(raw, &decoded))
	return decoded.Spec.SharedCapacity
}

func TestGetSharedCapacityPatchBoundaries(t *testing.T) {
	tests := []struct {
		name   string
		mb     int64
		want   int64
		ignore bool
	}{
		{name: "one", mb: 1, want: MbInBytes},
		{name: "one TB", mb: 1 << 20, want: 1 << 40},
		{name: "largest", mb: maxSharedCapacityMb, want: maxSharedCapacityMb * MbInBytes},
		{name: "one more than fits in bytes", mb: maxSharedCapacityMb + 1, ignore: true},
		{name: "largest int64", mb: math.MaxInt64, ignore: true},
		{name: "other negative value", mb: -2, ignore: true},
		{name: "smallest int64", mb: math.MinInt64, ignore: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			patch := GetSharedCapacityPatch(&test.mb, resource.NewQuantity(5, resource.BinarySI))

			if test.ignore {
				assert.Nil(t, patch)
				return
			}
			require.NotNil(t, patch)
			got := storedSharedCapacity(t, patch)
			assert.Equal(t, test.want, got.Value())
		})
	}
}

// Whatever CNS reports and whatever is stored: nothing is ever negative, an unreported value changes
// nothing, and applying a patch leaves nothing more to do.
func FuzzGetSharedCapacityPatch(f *testing.F) {
	for _, mb := range []int64{math.MinInt64, -2, -1, 0, 1, 1024, maxSharedCapacityMb, maxSharedCapacityMb + 1,
		math.MaxInt64} {
		f.Add(mb, true, int64(0))
		f.Add(mb, false, int64(0))
		f.Add(mb, true, int64(6*MbInBytes))
	}
	f.Fuzz(func(t *testing.T, mb int64, hasCurrent bool, currentBytes int64) {
		var current *resource.Quantity
		if hasCurrent {
			current = resource.NewQuantity(currentBytes, resource.BinarySI)
		}
		assert.Nil(t, GetSharedCapacityPatch(nil, current))

		patch := GetSharedCapacityPatch(&mb, current)
		if patch == nil {
			return
		}
		stored := storedSharedCapacity(t, patch)
		assert.GreaterOrEqual(t, stored.Value(), int64(0))
		switch {
		case mb >= 0:
			assert.Equal(t, mb, stored.Value()/MbInBytes)
			assert.Zero(t, stored.Value()%MbInBytes)
		default:
			assert.Equal(t, int64(-1), mb, "only -1 may clear a value")
			assert.True(t, hasCurrent)
			assert.Zero(t, stored.Value())
		}
		assert.Nil(t, GetSharedCapacityPatch(&mb, &stored), "the patch is not applied twice")
	})
}
