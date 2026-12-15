/*
Copyright 2019 The Kubernetes Authors.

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
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
)

func TestReconcileGuestLinkedCloneFallback(t *testing.T) {
	ctx := context.Background()
	const key = common.AnnKeyLinkedCloneFallback
	const sourceKey = common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID
	tests := []struct {
		name           string
		supervisorMark string
		guestMark      string
		pvMark         string
		missingLabel   bool
		missingRequest bool
		wrongLabel     bool
		replayFirst    bool
		readFailure    bool
		sharedSnapshot bool
		badUID         bool
		pending        bool
		conflict       bool
		denyUpdate     bool
		verified       bool
		wantGuestMark  string
		wantPVMark     string
		wantLabel      string
	}{
		{name: "historical fallback with false fast provisioning", supervisorMark: "true", conflict: true,
			sharedSnapshot: true, verified: true, wantGuestMark: "true", wantPVMark: "true"},
		{name: "normalize invalid guest marker", supervisorMark: "true", guestMark: "false",
			verified: true, wantGuestMark: "true", wantPVMark: "true"},
		{name: "clear a stale marker and restore protection", guestMark: "true", pvMark: "true", missingLabel: true,
			verified: true, wantLabel: "snapshot"},
		{name: "PV add preserves protection with a stale marker", guestMark: "true", pvMark: "true",
			replayFirst: true, verified: true, wantLabel: "snapshot"},
		{name: "PV add restores missing protection with stale markers", guestMark: "true", pvMark: "true",
			missingLabel: true, replayFirst: true, verified: true, wantLabel: "snapshot"},
		{name: "PV add corrects the dependency when verification fails", supervisorMark: "true",
			pvMark: "true", wrongLabel: true, replayFirst: true, readFailure: true,
			verified: true, wantGuestMark: "true", wantPVMark: "true"},
		{name: "PV add protects until the supervisor PVC binds", pvMark: "true", supervisorMark: "true",
			missingLabel: true, replayFirst: true, pending: true, wantPVMark: "true", wantLabel: "snapshot"},
		{name: "repair missing protection without fallback records", missingLabel: true,
			verified: true, wantLabel: "snapshot"},
		{name: "repair incorrect protection without fallback records", wrongLabel: true,
			verified: true, wantLabel: "snapshot"},
		{name: "backfill a verified fallback with missing request metadata", supervisorMark: "true", missingRequest: true,
			verified: true, wantGuestMark: "true", wantPVMark: "true"},
		{name: "same PVC name and different UID", supervisorMark: "true", badUID: true, wantLabel: "snapshot"},
		{name: "unbound supervisor PVC", guestMark: "true", pending: true, wantGuestMark: "true", wantLabel: "snapshot"},
		{name: "retry after PVC update failure", supervisorMark: "true", denyUpdate: true,
			wantGuestMark: "true", wantPVMark: "true"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pvc := &v1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "claim", Namespace: "guest", UID: "claim-uid",
					Annotations: map[string]string{common.AnnKeyLinkedClone: "false"}},
				Spec:   v1.PersistentVolumeClaimSpec{VolumeName: "pvc-claim-uid"},
				Status: v1.PersistentVolumeClaimStatus{Phase: v1.ClaimBound},
			}
			pv := &v1.PersistentVolume{
				ObjectMeta: metav1.ObjectMeta{Name: pvc.Spec.VolumeName, UID: "pv-uid",
					Labels: map[string]string{sourceKey: "snapshot"}},
				Spec: v1.PersistentVolumeSpec{
					ClaimRef: &v1.ObjectReference{Namespace: pvc.Namespace, Name: pvc.Name, UID: pvc.UID},
					PersistentVolumeSource: v1.PersistentVolumeSource{CSI: &v1.CSIPersistentVolumeSource{
						Driver: csitypes.Name, VolumeHandle: "old-cluster-claim-uid",
						VolumeAttributes: map[string]string{sourceKey: "snapshot",
							common.AttributeDiskType: common.DiskTypeBlockVolume},
					}},
				},
				Status: v1.PersistentVolumeStatus{Phase: v1.VolumeBound},
			}
			sv := &v1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: pv.Spec.CSI.VolumeHandle, Namespace: "supervisor"},
				Spec:       v1.PersistentVolumeClaimSpec{VolumeName: "supervisor-pv"},
				Status:     v1.PersistentVolumeClaimStatus{Phase: v1.ClaimBound},
			}
			if tt.supervisorMark != "" {
				sv.Annotations = map[string]string{key: tt.supervisorMark}
			}
			if tt.guestMark != "" {
				pvc.Annotations[key] = tt.guestMark
			}
			if tt.missingRequest {
				delete(pvc.Annotations, common.AnnKeyLinkedClone)
			}
			if tt.pvMark != "" {
				pv.Annotations = map[string]string{key: tt.pvMark}
			}
			if tt.missingLabel {
				delete(pv.Labels, sourceKey)
			}
			if tt.wrongLabel {
				pv.Labels[sourceKey] = "wrong-snapshot"
			}
			if tt.badUID {
				pvc.UID = "replacement-uid"
			}
			if tt.pending {
				sv.Status.Phase = v1.ClaimPending
			}
			client := fake.NewClientset(pvc, pv)
			supervisor := fake.NewClientset(sv)
			claims := client.CoreV1().PersistentVolumeClaims(pvc.Namespace)
			volumes := client.CoreV1().PersistentVolumes()
			if tt.sharedSnapshot {
				dependent := pv.DeepCopy()
				dependent.Name = "genuine-linked-clone"
				dependent.UID = "other-pv"
				_, err := volumes.Create(ctx, dependent, metav1.CreateOptions{})
				require.NoError(t, err)
			}
			if tt.replayFirst {
				if tt.readFailure {
					supervisor.PrependReactor("get", "persistentvolumeclaims", func(ktesting.Action) (bool, runtime.Object, error) {
						return true, nil, apierrors.NewTimeoutError("supervisor unavailable", 0)
					})
				}
				require.NoError(t, protectGuestLinkedCloneSnapshot(ctx, client, supervisor, sv.Namespace, pv))
				livePV, err := volumes.Get(ctx, pv.Name, metav1.GetOptions{})
				require.NoError(t, err)
				require.Equal(t, "snapshot", livePV.Labels[sourceKey])
			}
			if tt.conflict || tt.denyUpdate {
				conflict := tt.conflict
				denyUpdate := tt.denyUpdate
				client.PrependReactor("update", "persistentvolumeclaims", func(ktesting.Action) (bool, runtime.Object, error) {
					if conflict {
						conflict = false
						return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumeclaims"},
							pvc.Name, errors.New("concurrent update"))
					}
					if denyUpdate {
						denyUpdate = false
						return true, nil, errors.New("injected write failure")
					}
					return false, nil, nil
				})
			}

			verified, err := reconcileGuestLinkedCloneFallback(ctx, client, pvc, pv, sv)
			if tt.denyUpdate {
				require.Error(t, err)
				require.False(t, verified)
				verified, err = reconcileGuestLinkedCloneFallback(ctx, client, pvc, pv, sv)
				require.NoError(t, err)
				require.True(t, verified)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tt.verified || tt.denyUpdate, verified)
			livePVC, err := claims.Get(ctx, pvc.Name, metav1.GetOptions{})
			require.NoError(t, err)
			livePV, err := volumes.Get(ctx, pv.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, tt.wantGuestMark, livePVC.Annotations[key])
			require.Equal(t, tt.wantPVMark, livePV.Annotations[key])
			require.Equal(t, tt.wantLabel, livePV.Labels[sourceKey])
			require.Equal(t, "snapshot", livePV.Spec.CSI.VolumeAttributes[sourceKey])

			if tt.sharedSnapshot {
				dependents, err := volumes.List(ctx, metav1.ListOptions{LabelSelector: sourceKey + "=snapshot"})
				require.NoError(t, err)
				require.Len(t, dependents.Items, 1)
				require.Equal(t, "genuine-linked-clone", dependents.Items[0].Name)
			}

			if verified {
				client.ClearActions()
				// Replaying the add event from before the repair cannot restore the stale label.
				require.NoError(t, protectGuestLinkedCloneSnapshot(ctx, client, fake.NewClientset(sv), sv.Namespace, pv))
				_, err = reconcileGuestLinkedCloneFallback(ctx, client, livePVC, livePV, sv)
				require.NoError(t, err)
				for _, action := range client.Actions() {
					require.Equal(t, "get", action.GetVerb(), "%v", action)
				}
			}
		})
	}
}
