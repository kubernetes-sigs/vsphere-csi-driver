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
	"testing"

	"github.com/stretchr/testify/assert"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

// TestIsLinkedCloneVolumePVC verifies that full sync records a volume as a linked clone only when its PVC asks for one,
// and CSI did not create a full clone for it instead.
func TestIsLinkedCloneVolumePVC(t *testing.T) {
	original := IsLinkedCloneSupportFSSEnabled
	t.Cleanup(func() { IsLinkedCloneSupportFSSEnabled = original })

	pvcWith := func(annotations map[string]string) *v1.PersistentVolumeClaim {
		return &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Annotations: annotations}}
	}
	linkedClone := map[string]string{common.AnnKeyLinkedClone: "true"}
	fellBack := map[string]string{common.AnnKeyLinkedClone: "true", common.AnnKeyLinkedCloneFallback: "true"}

	tests := []struct {
		name        string
		featureOn   bool
		annotations map[string]string
		want        bool
	}{
		{name: "a linked clone", featureOn: true, annotations: linkedClone, want: true},
		{name: "a linked clone, feature off", featureOn: false, annotations: linkedClone, want: false},
		{name: "not a linked clone request", featureOn: true, annotations: nil, want: false},
		{name: "CSI created a full clone instead", featureOn: true, annotations: fellBack, want: false},
		{name: "the fallback without a linked clone annotation", featureOn: true,
			annotations: map[string]string{common.AnnKeyLinkedCloneFallback: "true"}, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			IsLinkedCloneSupportFSSEnabled = tt.featureOn
			assert.Equal(t, tt.want, isLinkedCloneVolumePVC(pvcWith(tt.annotations)))
		})
	}
}
