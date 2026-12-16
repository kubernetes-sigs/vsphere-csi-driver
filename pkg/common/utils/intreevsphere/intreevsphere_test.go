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

package intreevsphere

import (
	"testing"

	"github.com/stretchr/testify/assert"
	v1 "k8s.io/api/core/v1"
)

func TestFromPV(t *testing.T) {
	source := &v1.VsphereVirtualDiskVolumeSource{VolumePath: "[ds] vol.vmdk"}

	t.Run("in-tree vSphere PV", func(t *testing.T) {
		pv := &v1.PersistentVolume{}
		//lint:ignore SA1019 the fixture is an in-tree vSphere PV on purpose.
		pv.Spec.VsphereVolume = source //nolint:staticcheck // SA1019
		assert.Same(t, source, FromPV(pv))
	})

	t.Run("CSI PV", func(t *testing.T) {
		pv := &v1.PersistentVolume{Spec: v1.PersistentVolumeSpec{
			PersistentVolumeSource: v1.PersistentVolumeSource{CSI: &v1.CSIPersistentVolumeSource{}},
		}}
		assert.Nil(t, FromPV(pv))
	})
}

func TestFromVolume(t *testing.T) {
	source := &v1.VsphereVirtualDiskVolumeSource{VolumePath: "[ds] vol.vmdk"}

	t.Run("in-tree vSphere volume", func(t *testing.T) {
		volume := &v1.Volume{}
		//lint:ignore SA1019 the fixture is an in-tree vSphere volume on purpose.
		volume.VsphereVolume = source //nolint:staticcheck // SA1019
		assert.Same(t, source, FromVolume(volume))
	})

	t.Run("other volume", func(t *testing.T) {
		volume := &v1.Volume{VolumeSource: v1.VolumeSource{EmptyDir: &v1.EmptyDirVolumeSource{}}}
		assert.Nil(t, FromVolume(volume))
	})
}
