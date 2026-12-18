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
	"path/filepath"
	"slices"
	"testing"
	"text/template"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

func TestGuestPolicySyncManifest(t *testing.T) {
	for _, version := range []string{"1.34", "1.35", "1.36", "1.37", "1.38"} {
		t.Run(version, func(t *testing.T) {
			path := filepath.Join("..", "..", "manifests", "guestcluster", version, "pvcsi.yaml")
			tmpl, err := template.New("pvcsi.yaml").Option("missingkey=error").ParseFiles(path)
			require.NoError(t, err)
			var rendered bytes.Buffer
			require.NoError(t, tmpl.Execute(&rendered, map[string]string{
				"PVCSINamespace": "vmware-system-csi", "SupervisorMasterEndpointHostName": "supervisor.example.test",
				"SupervisorMasterPort": "6443", "TanzuKubernetesClusterName": "test", "TanzuKubernetesClusterUID": "test-uid",
			}))
			decoder := yaml.NewYAMLOrJSONDecoder(&rendered, 4096)
			foundNamespaceRule, foundFeatureSwitch, foundResizer := false, false, false
			foundPV, foundVAC := false, false
			for {
				var obj runtimeManifest
				err := decoder.Decode(&obj)
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				if obj.Kind == "ClusterRole" && obj.Metadata.Name == "vsphere-csi-controller-role" {
					for _, rule := range obj.Rules {
						if slices.Contains(rule.Resources, "persistentvolumes") {
							assert.Subset(t, rule.Verbs, []string{"get", "list", "patch"})
							foundPV = true
						}
						if slices.Contains(rule.Resources, "volumeattributesclasses") {
							assert.Subset(t, rule.Verbs, []string{"get", "list", "watch"})
							foundVAC = true
						}
						if !slices.Contains(rule.Resources, "namespaces") {
							continue
						}
						assert.Equal(t, []string{""}, rule.APIGroups)
						assert.Equal(t, []string{"get"}, rule.Verbs)
						foundNamespaceRule = true
					}
				}
				if obj.Kind == "Deployment" {
					for _, container := range obj.Spec.Template.Spec.Containers {
						if container.Name == "csi-resizer" {
							require.Equal(t, "registry.k8s.io/sig-storage/csi-resizer:v2.2.1", container.Image)
							require.Contains(t, container.Args, "--extra-modify-metadata")
							foundResizer = true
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
			assert.True(t, foundPV && foundVAC, "guest controller PV and VAC permissions")
			assert.True(t, foundResizer, "guest controller must include a VAC-capable resizer")
			assert.True(t, foundNamespaceRule, "guest controller namespace opt-out permissions")
			assert.True(t, foundFeatureSwitch, "guest policy sync is explicitly disabled by default")
		})
	}
}

type runtimeManifest struct {
	Spec struct {
		Template corev1.PodTemplateSpec `json:"template"`
	} `json:"spec"`
	Kind     string              `json:"kind"`
	Metadata metav1.ObjectMeta   `json:"metadata"`
	Rules    []rbacv1.PolicyRule `json:"rules"`
	Data     map[string]string   `json:"data"`
}
