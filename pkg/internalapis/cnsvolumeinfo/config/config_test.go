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

package config

import (
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiextensionsv1 "k8s.io/apiextensions-api/pkg/apis/apiextensions/v1"
	"sigs.k8s.io/yaml"

	cnsvolumeinfov1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo/v1alpha1"
)

func cnsVolumeInfoSpecSchema(t *testing.T) apiextensionsv1.JSONSchemaProps {
	t.Helper()
	data, err := EmbedCnsVolumeInfoFile.ReadFile(EmbedCnsVolumeInfoFileName)
	require.NoError(t, err)
	crd := &apiextensionsv1.CustomResourceDefinition{}
	require.NoError(t, yaml.Unmarshal(data, crd))
	require.Len(t, crd.Spec.Versions, 1)
	require.NotNil(t, crd.Spec.Versions[0].Schema)
	return crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"]
}

// The API server drops fields that the CRD does not declare, so every field of the Go type that CSI
// writes has to be in the shipped schema.
func TestCnsVolumeInfoCRDDeclaresEverySpecField(t *testing.T) {
	schema := cnsVolumeInfoSpecSchema(t)
	specType := reflect.TypeOf(cnsvolumeinfov1alpha1.CNSVolumeInfoSpec{})
	for i := 0; i < specType.NumField(); i++ {
		name, _, _ := strings.Cut(specType.Field(i).Tag.Get("json"), ",")
		assert.Contains(t, schema.Properties, name, "spec.%s is missing from the CRD", name)
	}
}

func TestCnsVolumeInfoCRDSharedCapacityIsOptionalQuantity(t *testing.T) {
	schema := cnsVolumeInfoSpecSchema(t)
	property, ok := schema.Properties["sharedcapacity"]
	require.True(t, ok)
	assert.True(t, property.XIntOrString)
	assert.Equal(t, schema.Properties["aggregatedsnapshotsize"].Pattern, property.Pattern)
	assert.NotContains(t, schema.Required, "sharedcapacity", "existing CRs do not have the field")
}
