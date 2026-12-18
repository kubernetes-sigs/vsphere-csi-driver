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

package wcp

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
)

func TestIsSnapshotProtectionOn(t *testing.T) {
	ctx := context.Background()
	original := commonco.ContainerOrchestratorUtility
	originalCapability := isAttachedDiskSnapshotProtectionEnabled
	t.Cleanup(func() {
		commonco.ContainerOrchestratorUtility = original
		isAttachedDiskSnapshotProtectionEnabled = originalCapability
	})

	for _, capability := range []bool{false, true} {
		for _, sharedDisk := range []bool{false, true} {
			orchestrator, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
			assert.NoError(t, err)
			commonco.ContainerOrchestratorUtility = orchestrator
			if sharedDisk {
				assert.NoError(t, orchestrator.EnableFSS(ctx, common.SharedDiskFss))
			}
			isAttachedDiskSnapshotProtectionEnabled = capability

			assert.Equal(t, capability && sharedDisk, isSnapshotProtectionOn(ctx),
				"capability=%t shared disk=%t", capability, sharedDisk)
		}
	}
}

func TestResolveSnapshotSourcePVC(t *testing.T) {
	ctx := context.Background()
	original := commonco.ContainerOrchestratorUtility
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = original })
	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	// The fake orchestrator maps every volume ID that does not contain "invalid" to this PVC.
	const (
		volumeID  = "snap-vol-a"
		pvcName   = "mock-pvc"
		namespace = "mock-namespace"
		pvName    = "pv-a"
		pvcUID    = types.UID("pvc-uid-1")
	)

	newPVC := func(volumeName string) *v1.PersistentVolumeClaim {
		return &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name: pvcName, Namespace: namespace, UID: pvcUID, ResourceVersion: "42",
			},
			Spec: v1.PersistentVolumeClaimSpec{VolumeName: volumeName},
		}
	}
	newPV := func(handle string, claim *v1.ObjectReference) *v1.PersistentVolume {
		return &v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: pvName},
			Spec: v1.PersistentVolumeSpec{
				PersistentVolumeSource: v1.PersistentVolumeSource{
					CSI: &v1.CSIPersistentVolumeSource{VolumeHandle: handle},
				},
				ClaimRef: claim,
			},
		}
	}
	ownClaim := func() *v1.ObjectReference {
		return &v1.ObjectReference{Namespace: namespace, Name: pvcName, UID: pvcUID}
	}

	tests := []struct {
		name     string
		volumeID string
		objects  []runtime.Object
		wantCode codes.Code
	}{
		{
			name:     "no PVC is mapped to the volume",
			volumeID: "invalid-vol",
			objects:  []runtime.Object{newPVC(pvName), newPV(volumeID, ownClaim())},
			wantCode: codes.Unavailable,
		},
		{
			name:     "the PVC is not found",
			volumeID: volumeID,
			objects:  []runtime.Object{newPV(volumeID, ownClaim())},
			wantCode: codes.Unavailable,
		},
		{
			name:     "the PVC is not bound yet",
			volumeID: volumeID,
			objects:  []runtime.Object{newPVC(""), newPV(volumeID, ownClaim())},
			wantCode: codes.Unavailable,
		},
		{
			name:     "the PV is not found",
			volumeID: volumeID,
			objects:  []runtime.Object{newPVC(pvName)},
			wantCode: codes.Unavailable,
		},
		{
			name:     "the PV has no CSI source",
			volumeID: volumeID,
			objects: []runtime.Object{newPVC(pvName), &v1.PersistentVolume{
				ObjectMeta: metav1.ObjectMeta{Name: pvName},
				Spec:       v1.PersistentVolumeSpec{ClaimRef: ownClaim()},
			}},
			wantCode: codes.Unavailable,
		},
		{
			name:     "the PV handle names another volume (reused PVC name)",
			volumeID: volumeID,
			objects:  []runtime.Object{newPVC(pvName), newPV("other-volume", ownClaim())},
			wantCode: codes.Unavailable,
		},
		{
			name:     "the PV has no claim",
			volumeID: volumeID,
			objects:  []runtime.Object{newPVC(pvName), newPV(volumeID, nil)},
			wantCode: codes.Unavailable,
		},
		{
			name:     "the PV claim has another UID",
			volumeID: volumeID,
			objects: []runtime.Object{newPVC(pvName), newPV(volumeID,
				&v1.ObjectReference{Namespace: namespace, Name: pvcName, UID: "other-uid"})},
			wantCode: codes.Unavailable,
		},
		{
			name:     "the volume belongs to the PVC",
			volumeID: volumeID,
			objects:  []runtime.Object{newPVC(pvName), newPV(volumeID, ownClaim())},
			wantCode: codes.OK,
		},
		{
			name:     "the PV handle differs from the volume ID only in case",
			volumeID: volumeID,
			objects:  []runtime.Object{newPVC(pvName), newPV("SNAP-VOL-A", ownClaim())},
			wantCode: codes.OK,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &controller{k8sClient: fake.NewClientset(tt.objects...)}

			pvc, err := c.resolveSnapshotSourcePVC(ctx, tt.volumeID)

			if tt.wantCode != codes.OK {
				assert.Nil(t, pvc)
				assert.Equal(t, tt.wantCode, status.Code(err), "err=%v", err)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, pvcName, pvc.Name)
			assert.Equal(t, namespace, pvc.Namespace)
			assert.Equal(t, "42", pvc.ResourceVersion)
		})
	}
}
