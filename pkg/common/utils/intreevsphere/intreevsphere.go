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

// Package intreevsphere is the single place that reads the in-tree vSphere volume source.
//
// Kubernetes deprecated the in-tree vsphereVolume type (PersistentVolumeSource.VsphereVolume and
// Volume.VsphereVolume) in favor of the csi.vsphere.vmware.com driver, and staticcheck reports
// SA1019 for every use. The syncer and the orchestrator still have to recognize such volumes to
// migrate them to CSI, so the field cannot be dropped. Reading it only through these helpers keeps
// the deprecated access, and the lint suppression for it, in one place.
//
// Each suppression needs two directives because make check runs two tools that honor different
// ones: //lint:ignore for standalone staticcheck, //nolint for golangci-lint.
package intreevsphere

import (
	v1 "k8s.io/api/core/v1"
)

// FromPV returns the in-tree vSphere volume source of pv, or nil if pv does not use one.
func FromPV(pv *v1.PersistentVolume) *v1.VsphereVirtualDiskVolumeSource {
	//lint:ignore SA1019 in-tree vSphere volumes must still be recognized in order to migrate them to CSI.
	return pv.Spec.VsphereVolume //nolint:staticcheck // SA1019 see package doc
}

// FromVolume returns the in-tree vSphere volume source of the pod volume, or nil if it does not use one.
func FromVolume(volume *v1.Volume) *v1.VsphereVirtualDiskVolumeSource {
	//lint:ignore SA1019 in-tree vSphere volumes must still be recognized in order to migrate them to CSI.
	return volume.VsphereVolume //nolint:staticcheck // SA1019 see package doc
}
