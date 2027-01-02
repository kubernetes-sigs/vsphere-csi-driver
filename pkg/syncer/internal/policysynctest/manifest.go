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

// Package policysynctest loads shipped Supervisor resources for policy sync tests.
package policysynctest

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/yaml"
)

// ServerManifest selects the manifest for the running envtest API server.
func ServerManifest(t *testing.T, cfg *rest.Config, root string) string {
	t.Helper()
	d, err := discovery.NewDiscoveryClientForConfig(cfg)
	require.NoError(t, err)
	v, err := d.ServerVersionWithContext(t.Context())
	require.NoError(t, err)
	// Kubernetes builds between releases can report a minor version such as "34+".
	minor := strings.TrimSuffix(v.Minor, "+")
	t.Logf("Testing Supervisor %s.%s manifests with %s", v.Major, minor, v.GitVersion)
	return filepath.Join(root, "manifests", "supervisorcluster", v.Major+"."+minor, "cns-csi.yaml")
}

var separator = regexp.MustCompile(`(?m)^---\s*$`)

// Read populates the requested objects keyed by Kind/name.
func Read(t *testing.T, manifest string, objects map[string]any) {
	t.Helper()
	raw, err := os.ReadFile(manifest)
	require.NoError(t, err)
	for _, doc := range separator.Split(string(raw), -1) {
		var meta metav1.PartialObjectMetadata
		require.NoError(t, yaml.Unmarshal([]byte(doc), &meta))
		key := meta.Kind + "/" + meta.Name
		if dest, ok := objects[key]; ok {
			require.NoError(t, yaml.Unmarshal([]byte(doc), dest), key)
			delete(objects, key)
		}
	}
	for key := range objects {
		t.Fatalf("missing %s in %s", key, manifest)
	}
}
