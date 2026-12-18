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
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cnstypes "github.com/vmware/govmomi/cns/types"
	pbmtypes "github.com/vmware/govmomi/pbm/types"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	fakekube "k8s.io/client-go/kubernetes/fake"

	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
)

const (
	healthCaseVolumeUpper = "A1B2C3D4-0000-4000-8000-0123456789AB"
	healthCaseVolumeLower = "a1b2c3d4-0000-4000-8000-0123456789ab"
)

// boundPVWithHandle returns a Bound CSI PV with the given handle and its PVC.
func boundPVWithHandle(handle string, pvcAnnotations map[string]string) (*v1.PersistentVolume,
	*v1.PersistentVolumeClaim) {
	pvc := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1", Namespace: "ns-1", Annotations: pvcAnnotations},
	}
	pv := &v1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-1", UID: "pv-uid-1"},
		Spec: v1.PersistentVolumeSpec{
			PersistentVolumeSource: v1.PersistentVolumeSource{
				CSI: &v1.CSIPersistentVolumeSource{Driver: csitypes.Name, VolumeHandle: handle},
			},
			ClaimRef: &v1.ObjectReference{Namespace: pvc.Namespace, Name: pvc.Name},
		},
		Status: v1.PersistentVolumeStatus{Phase: v1.VolumeBound},
	}
	return pv, pvc
}

// A static PV whose handle is in capital letters gets the health CNS reports for the
// lowercase ID. Before, it missed the map and was marked inaccessible.
func TestVolumeHealthMatchesPVHandleIgnoringCase(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	for _, handle := range []string{healthCaseVolumeLower, healthCaseVolumeUpper} {
		t.Run(handle, func(t *testing.T) {
			pv, pvc := boundPVWithHandle(handle, nil)
			pvLister, pvcLister, _ := newTestListers(t, pv, pvc)
			k8sclient := fakekube.NewSimpleClientset(pvc.DeepCopy())
			volMgr := &fakeVolMgr{queryResult: &cnstypes.CnsQueryResult{
				Volumes: []cnstypes.CnsVolume{{
					VolumeId:     cnstypes.CnsVolumeId{Id: healthCaseVolumeLower},
					HealthStatus: string(pbmtypes.PbmHealthStatusForEntityGreen),
				}},
			}}
			ms := &metadataSyncInformer{pvLister: pvLister, pvcLister: pvcLister, volumeManager: volMgr}

			csiGetVolumeHealthStatus(ctx, k8sclient, ms)

			got, err := k8sclient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(ctx, pvc.Name,
				metav1.GetOptions{})
			require.NoError(t, err)
			assert.Equal(t, common.VolHealthStatusAccessible, got.Annotations[annVolumeHealth])
		})
	}
}

// A static PV whose handle is in capital letters gets its PV to backing disk object ID
// mapping. Before, it was skipped as "not found on this VC".
func TestPVtoBackingDiskObjectIdMappingMatchesPVHandleIgnoringCase(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	for _, handle := range []string{healthCaseVolumeLower, healthCaseVolumeUpper} {
		t.Run(handle, func(t *testing.T) {
			pv, pvc := boundPVWithHandle(handle, nil)
			pvLister, pvcLister, _ := newTestListers(t, pv, pvc)
			k8sclient := fakekube.NewSimpleClientset(pvc.DeepCopy())
			volMgr := &fakeVolMgr{queryResult: &cnstypes.CnsQueryResult{
				Volumes: []cnstypes.CnsVolume{{
					VolumeId:   cnstypes.CnsVolumeId{Id: healthCaseVolumeLower},
					VolumeType: string(cnstypes.CnsVolumeTypeBlock),
					BackingObjectDetails: &cnstypes.CnsBlockBackingDetails{
						BackingDiskObjectId: "backing-object-1",
					},
				}},
			}}
			ms := &metadataSyncInformer{
				clusterFlavor: cnstypes.CnsClusterFlavorWorkload,
				pvLister:      pvLister,
				pvcLister:     pvcLister,
				volumeManager: volMgr,
			}

			csiGetPVtoBackingDiskObjectIdMapping(ctx, k8sclient, ms, commontypes.NewFQDN("vc-1"))

			got, err := k8sclient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(ctx, pvc.Name,
				metav1.GetOptions{})
			require.NoError(t, err)
			assert.Equal(t, "pv-uid-1:backing-object-1", got.Annotations[annPVtoBackingDiskObjectId])
		})
	}
}
