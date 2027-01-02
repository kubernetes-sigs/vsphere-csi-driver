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
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"text/template"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/version"
	"k8s.io/apimachinery/pkg/util/yaml"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

func TestGuestPolicySyncManifest(t *testing.T) {
	root := filepath.Join("..", "..", "manifests", "guestcluster")
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	minimum := version.MustParseGeneric("1.34")
	tested := 0
	for _, entry := range entries {
		v, err := version.ParseGeneric(entry.Name())
		if !entry.IsDir() || err != nil || v.LessThan(minimum) {
			continue
		}
		tested++
		t.Run(entry.Name(), func(t *testing.T) {
			path := filepath.Join(root, entry.Name(), "pvcsi.yaml")
			tmpl, err := template.New("pvcsi.yaml").Option("missingkey=error").ParseFiles(path)
			require.NoError(t, err)
			var rendered bytes.Buffer
			require.NoError(t, tmpl.Execute(&rendered, map[string]string{
				"PVCSINamespace": "vmware-system-csi", "SupervisorMasterEndpointHostName": "supervisor.example.test",
				"SupervisorMasterPort": "6443", "TanzuKubernetesClusterName": "test", "TanzuKubernetesClusterUID": "test-uid",
			}))
			decoder := yaml.NewYAMLOrJSONDecoder(&rendered, 4096)
			expected := map[string][]string{
				"/namespaces":                            {"get"},
				"/persistentvolumes":                     {"get", "list", "watch"},
				"/persistentvolumeclaims":                {"get", "list", "watch", "patch"},
				"/events":                                {"create", "patch"},
				"storage.k8s.io/volumeattributesclasses": {"get", "list"},
				"storage.k8s.io/volumeattachments":       {"list"},
			}
			foundFeatureSwitch := false
			for {
				var obj struct {
					Kind     string              `json:"kind"`
					Metadata metav1.ObjectMeta   `json:"metadata"`
					Rules    []rbacv1.PolicyRule `json:"rules"`
					Data     map[string]string   `json:"data"`
				}
				err := decoder.Decode(&obj)
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				if obj.Kind == "ClusterRole" && obj.Metadata.Name == "vsphere-csi-controller-role" {
					for _, rule := range obj.Rules {
						for _, group := range rule.APIGroups {
							for _, resource := range rule.Resources {
								name := group + "/" + resource
								if verbs, ok := expected[name]; ok {
									assert.Subset(t, rule.Verbs, verbs, name)
									delete(expected, name)
								}
								if name == "/namespaces" {
									assert.Equal(t, []string{"get"}, rule.Verbs)
								}
							}
						}
					}
				}
				if obj.Kind == "ConfigMap" {
					if state, ok := obj.Data[common.CNSBatchRelocatePolicySyncFSS]; ok {
						assert.Equal(t, "false", state)
						assert.Equal(t, "false", obj.Data[common.VMPVCStoragePolicyMutabilityFSS])
						foundFeatureSwitch = true
					}
				}
			}
			assert.Empty(t, expected)
			assert.True(t, foundFeatureSwitch, "guest policy sync is explicitly disabled by default")
		})
	}
	require.Positive(t, tested)
}
