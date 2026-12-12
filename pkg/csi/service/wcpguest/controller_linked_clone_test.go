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

package wcpguest

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	testclient "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
)

// linkedCloneCO makes every guest PVC a linked clone request, with the linked clone feature on, and the FSS
// common.LinkedCloneFullCloneFallback on, unless fallbackOff.
type linkedCloneCO struct {
	commonco.COCommonInterface
	fallbackOff bool
}

func (c linkedCloneCO) IsFSSEnabled(ctx context.Context, featureName string) bool {
	if featureName == common.LinkedCloneFullCloneFallback {
		return !c.fallbackOff
	}
	return featureName == common.LinkedCloneSupportFSS || c.COCommonInterface.IsFSSEnabled(ctx, featureName)
}

func (linkedCloneCO) IsLinkedCloneRequest(context.Context, string, string) (bool, error) {
	return true, nil
}

func (linkedCloneCO) GetLinkedCloneVolumeSnapshotSourceUUID(context.Context, string, string) (string, error) {
	return "snapshot-uid", nil
}

const (
	testGuestPVCName      = "guest-pvc"
	testGuestPVCNamespace = "guest-namespace"
)

// TestCreateVolumeLinkedCloneFallback verifies that the PV of a linked clone request carries the linked clone
// attribute, unless the supervisor created a full clone for it instead, which it records on the supervisor PVC. The
// attribute blocks deleting the VolumeSnapshot that the volume was created from, and a full clone must not block it.
// It also verifies that the record is copied to the guest PVC, which the guest webhooks read.
func TestCreateVolumeLinkedCloneFallback(t *testing.T) {
	tests := []struct {
		name string
		// annotations are added to the supervisor PVC by the supervisor, when it binds the PVC.
		annotations   map[string]string
		wantAttribute bool
		// wantGuestRecord is whether the guest PVC has the record at the end.
		wantGuestRecord bool
		// updateErr fails the update of the guest PVC.
		updateErr error
		// conflicts is the number of updates of the guest PVC that fail with a conflict, before one goes through.
		conflicts int
		// noGuestPVC is when the guest PVC is deleted. guestPVCUID is the UID of the guest PVC when it is not the one of
		// the volume: it was deleted, and another PVC took its name.
		noGuestPVC  bool
		guestPVCUID string
		// fallbackOff turns the FSS off.
		fallbackOff bool
		wantCode    codes.Code
	}{
		{
			name:            "the supervisor created a linked clone",
			annotations:     map[string]string{common.AnnKeyLinkedClone: "true"},
			wantAttribute:   true,
			wantGuestRecord: false,
		},
		{
			name: "the supervisor created a full clone instead",
			annotations: map[string]string{
				common.AnnKeyLinkedClone:         "true",
				common.AnnKeyLinkedCloneFallback: "true",
			},
			wantAttribute:   false,
			wantGuestRecord: true,
		},
		{
			// pvCSI handles the full clone as a linked clone, as a pvCSI without the FSS does.
			name: "the supervisor created a full clone instead, with the FSS off",
			annotations: map[string]string{
				common.AnnKeyLinkedClone:         "true",
				common.AnnKeyLinkedCloneFallback: "true",
			},
			fallbackOff:     true,
			wantAttribute:   true,
			wantGuestRecord: false,
		},
		{
			name: "the record cannot be copied to the guest PVC",
			annotations: map[string]string{
				common.AnnKeyLinkedClone:         "true",
				common.AnnKeyLinkedCloneFallback: "true",
			},
			updateErr:       errors.New("webhook denied the request"),
			wantCode:        codes.Unavailable,
			wantGuestRecord: false,
		},
		{
			name: "the guest PVC changed while it was recorded",
			annotations: map[string]string{
				common.AnnKeyLinkedClone:         "true",
				common.AnnKeyLinkedCloneFallback: "true",
			},
			conflicts:       2,
			wantGuestRecord: true,
		},
		{
			name: "the guest PVC is deleted",
			annotations: map[string]string{
				common.AnnKeyLinkedClone:         "true",
				common.AnnKeyLinkedCloneFallback: "true",
			},
			noGuestPVC: true,
		},
		{
			name: "another guest PVC took the name of the PVC",
			annotations: map[string]string{
				common.AnnKeyLinkedClone:         "true",
				common.AnnKeyLinkedCloneFallback: "true",
			},
			guestPVCUID:     "another-uid",
			wantGuestRecord: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tCtx := context.Background()
			fakeCO, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
			require.NoError(t, err)
			original := commonco.ContainerOrchestratorUtility
			commonco.ContainerOrchestratorUtility = linkedCloneCO{COCommonInterface: fakeCO, fallbackOff: tt.fallbackOff}
			t.Cleanup(func() { commonco.ContainerOrchestratorUtility = original })

			supervisorClient := testclient.NewClientset()
			// The supervisor binds the PVC that CreateVolume creates, as soon as CreateVolume waits for it. The PVC is
			// read from the tracker: reading it through the client from a reactor would deadlock.
			supervisorClient.PrependWatchReactor("persistentvolumeclaims",
				func(ktesting.Action) (bool, watch.Interface, error) {
					obj, err := supervisorClient.Tracker().Get(v1.SchemeGroupVersion.WithResource("persistentvolumeclaims"),
						testNamespace, testSupervisorPVCName)
					if err != nil {
						return true, nil, err
					}
					pvc := obj.(*v1.PersistentVolumeClaim).DeepCopy()
					if pvc.Annotations == nil {
						pvc.Annotations = map[string]string{}
					}
					for key, value := range tt.annotations {
						pvc.Annotations[key] = value
					}
					pvc.Status.Phase = v1.ClaimBound
					bound := watch.NewFakeWithChanSize(1, false)
					bound.Modify(pvc)
					return true, bound, nil
				})
			guestPVCUID := types.UID(strings.TrimPrefix(testVolumeName, "pvc-"))
			if tt.guestPVCUID != "" {
				guestPVCUID = types.UID(tt.guestPVCUID)
			}
			guestClient := testclient.NewClientset()
			if !tt.noGuestPVC {
				guestClient = testclient.NewClientset(&v1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{Name: testGuestPVCName, Namespace: testGuestPVCNamespace,
						UID: guestPVCUID, Annotations: map[string]string{common.AnnKeyLinkedClone: "true"}},
				})
			}
			conflicts := tt.conflicts
			guestClient.PrependReactor("update", "persistentvolumeclaims",
				func(ktesting.Action) (bool, runtime.Object, error) {
					if conflicts > 0 {
						conflicts--
						return true, nil, apierrors.NewConflict(v1.Resource("persistentvolumeclaims"), testGuestPVCName,
							errors.New("the object has been modified"))
					}
					return tt.updateErr != nil, nil, tt.updateErr
				})
			// The ClusterRole of the pvCSI manifests before 1.34 does not allow to patch PVCs.
			guestClient.PrependReactor("patch", "persistentvolumeclaims",
				func(ktesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewForbidden(v1.Resource("persistentvolumeclaims"), testGuestPVCName,
						errors.New("patch is not allowed"))
				})
			c := &controller{supervisorClient: supervisorClient, guestClient: guestClient,
				supervisorNamespace: testNamespace}

			resp, err := c.CreateVolume(tCtx, &csi.CreateVolumeRequest{
				Name:          testVolumeName,
				CapacityRange: &csi.CapacityRange{RequiredBytes: 1 * common.GbInBytes},
				Parameters: map[string]string{
					common.AttributeSupervisorStorageClass: testStorageClass,
					common.AttributePvcName:                testGuestPVCName,
					common.AttributePvcNamespace:           testGuestPVCNamespace,
				},
				VolumeCapabilities: []*csi.VolumeCapability{{
					AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
				}},
			})

			if !tt.noGuestPVC {
				guestPVC, getErr := guestClient.CoreV1().PersistentVolumeClaims(testGuestPVCNamespace).Get(tCtx,
					testGuestPVCName, metav1.GetOptions{})
				require.NoError(t, getErr)
				assert.Equal(t, tt.wantGuestRecord, common.IsLinkedCloneFallback(guestPVC),
					"guest PVC annotations: %v", guestPVC.Annotations)
				// The linked clone annotation is left as it is.
				assert.Equal(t, "true", guestPVC.Annotations[common.AnnKeyLinkedClone])
			}

			if tt.wantCode != codes.OK {
				require.Error(t, err)
				assert.Equal(t, tt.wantCode, status.Code(err))
				return
			}
			require.NoError(t, err)
			attribute, ok := resp.Volume.VolumeContext[common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID]
			assert.Equal(t, tt.wantAttribute, ok, "volume context: %v", resp.Volume.VolumeContext)
			if tt.wantAttribute {
				assert.Equal(t, "snapshot-uid", attribute)
			}
		})
	}
}
