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

package wcpguest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

// The legacy file expansion policy and its RBAC must ship in exactly the guest manifests with the flag.
func TestGuestLegacyFileExpansionPolicyShipsWithTheFlag(t *testing.T) {
	manifests, err := filepath.Glob(guestManifestsGlob)
	require.NoError(t, err)
	withFlag := 0
	for _, m := range manifests {
		raw, err := os.ReadFile(m)
		require.NoError(t, err)
		kinds := map[string]bool{}
		for _, doc := range strings.Split(templateAction.ReplaceAllString(string(raw), "placeholder"), "\n---") {
			var meta struct {
				Kind     string `json:"kind"`
				Metadata struct {
					Name string `json:"name"`
				} `json:"metadata"`
			}
			if yaml.Unmarshal([]byte(doc), &meta) == nil &&
				strings.HasPrefix(meta.Metadata.Name, "vsphere-csi-legacy-file-") {
				kinds[meta.Kind] = true
			}
		}
		if !strings.Contains(string(raw), `"`+common.LegacyVsanFileShareExpansion+`"`) {
			require.Empty(t, kinds, m)
			continue
		}
		withFlag++
		for _, kind := range []string{"ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding",
			"Role", "RoleBinding"} {
			require.True(t, kinds[kind], "%s has no %s", m, kind)
		}
	}
	require.NotZero(t, withFlag)
}
