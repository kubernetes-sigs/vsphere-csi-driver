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

package volume

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/util/validation"
)

// CnsVolumeOperationRequest names built from a volume or snapshot ID in capital letters are
// valid Kubernetes object names, and the name built from a lowercase ID is unchanged, so a
// request stored before this change is still found.
func TestOperationNameIDBuildsValidNames(t *testing.T) {
	const (
		volUpper  = "A1B2C3D4-0000-4000-8000-0123456789AB"
		volLower  = "a1b2c3d4-0000-4000-8000-0123456789ab"
		snapUpper = "0F9E8D7C-1111-4222-8333-444455556666"
	)
	names := map[string]string{
		"delete":         "delete-" + operationNameID(volUpper),
		"expand":         "expand-" + strings.ReplaceAll(operationNameID("file:"+volUpper), ":", "-"),
		"createsnapshot": "snapshot-1234-" + operationNameID(volUpper),
		"deletesnapshot": "deletesnapshot-" + operationNameID(volUpper) + "-" + operationNameID(snapUpper),
	}
	for op, name := range names {
		assert.Empty(t, validation.IsDNS1123Subdomain(name), "%s name %q", op, name)
	}

	assert.Equal(t, volLower, operationNameID(volLower), "lowercase IDs are unchanged")
	assert.Equal(t, volLower, operationNameID(volUpper))
	assert.Equal(t, "delete-"+volLower, "delete-"+operationNameID(volUpper),
		"both spellings of one volume share one request")
}
