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
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	policysync "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

func (f *guestPolicySyncFixture) backingPVC(t *testing.T) *corev1.PersistentVolumeClaim {
	t.Helper()
	pvc, err := f.supervisor.CoreV1().PersistentVolumeClaims(f.backing.Namespace).
		Get(t.Context(), f.backing.Name, metav1.GetOptions{})
	require.NoError(t, err)
	return pvc
}

// Interrupt only the result delivery. A preceding intent write must reach the Supervisor.
func (f *guestPolicySyncFixture) loseFirstResult(t *testing.T) {
	t.Helper()
	lost := false
	f.supervisor.PrependReactor("patch", "persistentvolumeclaims",
		func(action clienttesting.Action) (bool, runtime.Object, error) {
			var patch corev1.PersistentVolumeClaim
			require.NoError(t, json.Unmarshal(action.(clienttesting.PatchAction).GetPatch(), &patch))
			if lost || patch.Annotations[common.AnnPolicySyncResult] == "" {
				return false, nil, nil
			}
			lost = true
			return true, nil, apierrors.NewTimeoutError("result never committed", 0)
		})
	require.True(t, apierrors.IsTimeout(f.w.reconcile(t.Context(), f.backing.Name)))
	require.Nil(t, f.result(t))
	require.Equal(t, policySyncTestGuestVAC, ptr.Deref(f.guestPVC(t).Spec.VolumeAttributesClassName, ""))
}

func TestGuestPolicySyncPinsPendingTargetBeforeApplied(t *testing.T) {
	ctx := t.Context()
	f := newGuestPolicySyncFixture(t)
	f.pvc.Spec.VolumeAttributesClassName = ptr.To(policySyncTestGuestVAC)
	updatePolicySyncGuestClaim(t, f, f.pvc)

	require.NoError(t, f.w.reconcile(ctx, f.backing.Name))
	require.Equal(t, policysync.PolicySyncResultApplied, f.result(t).State)
	require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
	pv, err := f.guest.CoreV1().PersistentVolumes().Get(ctx, f.pv.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.True(t, common.HasGuestModification(pv, string(f.sweep.UID)))

	// The first resizer RPC can arrive after the Supervisor removes the hint
	// and intent. It supplies neither the sweep UID nor the scanned policy.
	backing := f.backingPVC(t)
	delete(backing.Labels, common.LabelPolicySyncPending)
	delete(backing.Annotations, common.AnnPolicySyncTarget)
	delete(backing.Annotations, common.AnnPolicySyncGuestIntent)
	delete(backing.Annotations, common.AnnPolicySyncResult)
	replacement := backing.DeepCopy()
	replacement.UID = "replacement"
	_, err = common.PinGuestModification(ctx, f.guest, pv, replacement, f.item.Spec.TargetVAC, "", "")
	require.ErrorIs(t, err, common.ErrGuestModifySuperseded)
	pin, err := common.PinGuestModification(ctx, f.guest, pv, backing, f.item.Spec.TargetVAC, "", "")
	require.NoError(t, err)
	require.Equal(t, f.item.Spec.ToStoragePolicyID, pin.PolicyID())
}

func TestGuestPolicySyncPendingTargetPinFailure(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		err          error
	}{
		{"transient", "", apierrors.NewTimeoutError("PV patch timed out", 0)},
		{"permanent", policysync.ReasonPatchFailed, apierrors.NewBadRequest("invalid PV patch")},
		{"superseded", policysync.ReasonStaleSupervisorHint, common.ErrGuestModifySuperseded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			f.pvc.Spec.VolumeAttributesClassName = ptr.To(policySyncTestGuestVAC)
			updatePolicySyncGuestClaim(t, f, f.pvc)
			f.guest.PrependReactor("patch", "persistentvolumes", func(clienttesting.Action) (bool, runtime.Object, error) {
				return true, nil, tc.err
			})
			err := f.w.reconcile(t.Context(), f.backing.Name)
			require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
			if tc.reason == "" {
				require.ErrorIs(t, err, tc.err)
				require.Nil(t, f.result(t))
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.reason, f.result(t).Reason)
		})
	}
}

func TestGuestPolicySyncLostResultDoesNotReplay(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		rebind, alreadyRequested bool
	}{
		{name: "tenant restored previous VAC and removed all guest markers"},
		{name: "retained volume rebound to a same-name guest claim", rebind: true},
		{name: "tenant reverted an already requested target", alreadyRequested: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			f.pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
			_, err := f.guest.CoreV1().PersistentVolumes().Update(t.Context(), f.pv, metav1.UpdateOptions{})
			require.NoError(t, err)
			if tc.alreadyRequested {
				live := f.pvc.DeepCopy()
				live.Spec.VolumeAttributesClassName = ptr.To(policySyncTestGuestVAC)
				updatePolicySyncGuestClaim(t, f, live)
			}
			f.loseFirstResult(t)
			before := countPolicySyncPVCPatches(f.guest.Actions())
			restored := f.pvc.DeepCopy()
			restored.ResourceVersion = "14"
			if tc.rebind {
				claims := f.guest.CoreV1().PersistentVolumeClaims(restored.Namespace)
				require.NoError(t, claims.Delete(t.Context(), restored.Name, metav1.DeleteOptions{}))
				restored.UID = "replacement"
				_, err = claims.Create(t.Context(), restored, metav1.CreateOptions{})
				require.NoError(t, err)
				f.pv.Spec.ClaimRef.UID = restored.UID
				_, err = f.guest.CoreV1().PersistentVolumes().Update(t.Context(), f.pv, metav1.UpdateOptions{})
				require.NoError(t, err)

				// Retain cleanup can leave only the cluster identity on the backing PVC.
				f.backing = f.backingPVC(t)
				delete(f.backing.Labels, "vks/TKGService")
				f.backing.Annotations[common.AnnKeyGuestClusterPvc] = `{"clusterId":"vks-uid","clusterName":"vks"}`
				updatePolicySyncBackingClaim(t, f)
			} else {
				updatePolicySyncGuestClaim(t, f, restored)
			}

			require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
			require.Equal(t, before, countPolicySyncPVCPatches(f.guest.Actions()))
			require.Equal(t, policySyncTestOldVAC, ptr.Deref(f.guestPVC(t).Spec.VolumeAttributesClassName, ""))
			result := f.result(t)
			require.NotNil(t, result)
			require.Equal(t, policysync.ReasonStaleSupervisorHint, result.Reason)
		})
	}
}

// The fake client does not advance resource versions. Commit the intent explicitly
// so that a subsequent result patch must use a fresh Supervisor precondition.
func (f *guestPolicySyncFixture) loseIntentResponse(t *testing.T) string {
	t.Helper()
	var raw string
	f.supervisor.PrependReactor("patch", "persistentvolumeclaims",
		func(action clienttesting.Action) (bool, runtime.Object, error) {
			var patch corev1.PersistentVolumeClaim
			require.NoError(t, json.Unmarshal(action.(clienttesting.PatchAction).GetPatch(), &patch))
			require.Equal(t, f.backing.UID, patch.UID)
			require.Empty(t, patch.Spec)
			require.Len(t, patch.Annotations, 1)
			if raw != "" {
				require.Equal(t, "43", patch.ResourceVersion)
				require.Contains(t, patch.Annotations, common.AnnPolicySyncResult)
				return false, nil, nil
			}
			require.Equal(t, f.backing.ResourceVersion, patch.ResourceVersion)
			raw = patch.Annotations[common.AnnPolicySyncGuestIntent]
			require.NotEmpty(t, raw)
			live := f.backing.DeepCopy()
			live.ResourceVersion = "43"
			live.Annotations[common.AnnPolicySyncGuestIntent] = raw
			require.NoError(t, f.supervisor.Tracker().Update(
				corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), live, live.Namespace))
			return true, nil, apierrors.NewTimeoutError("lost intent response", 0)
		})
	require.True(t, apierrors.IsTimeout(f.w.reconcile(t.Context(), f.backing.Name)))
	require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
	require.Nil(t, f.result(t))
	return raw
}

func TestGuestPolicySyncRecoversAfterLostIntentResponse(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	raw := f.loseIntentResponse(t)
	intent, err := policysync.ParsePolicySyncGuestIntent(raw)
	require.NoError(t, err)
	require.Equal(t, string(f.item.UID), intent.ItemUID)
	require.Equal(t, string(f.sweep.UID), intent.SweepUID)
	require.Equal(t, string(f.pv.UID), intent.GuestPVUID)
	require.Equal(t, string(f.pvc.UID), intent.GuestPVCUID)
	require.Equal(t, f.pvc.ResourceVersion, intent.GuestPVCResourceVersion)
	require.Equal(t, policySyncTestOldVAC, intent.PreviousVAC)
	require.Equal(t, policySyncTestGuestVAC, intent.TargetVAC)
	require.Equal(t, policySyncTestGuestVAC+"-uid", intent.TargetVACUID)

	restarted := &guestPolicySyncWatcher{
		guest: f.guest, supervisor: f.supervisor, sweeps: f.cns, namespace: f.backing.Namespace,
		clusterName: f.w.clusterName, clusterUID: f.w.clusterUID, distribution: f.w.distribution,
		pvIndexer: f.w.pvIndexer,
	}
	require.NoError(t, restarted.reconcile(t.Context(), f.backing.Name))
	require.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
	require.Equal(t, policysync.PolicySyncResultApplied, f.result(t).State)
	require.Equal(t, raw, f.backingPVC(t).Annotations[common.AnnPolicySyncGuestIntent])
}

func TestGuestPolicySyncIntentDoesNotFollowChanges(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*testing.T, *guestPolicySyncFixture)
	}{
		{"metadata-only guest edit", func(t *testing.T, f *guestPolicySyncFixture) {
			pvc := f.guestPVC(t)
			pvc.ResourceVersion = "13"
			pvc.Annotations["keep"] = "edited"
			updatePolicySyncGuestClaim(t, f, pvc)
		}},
		{"replaced guest PV", func(t *testing.T, f *guestPolicySyncFixture) {
			f.pv.UID = "replacement"
			_, err := f.guest.CoreV1().PersistentVolumes().Update(t.Context(), f.pv, metav1.UpdateOptions{})
			require.NoError(t, err)
		}},
		{"replaced target with same mapping", func(t *testing.T, f *guestPolicySyncFixture) {
			vacs := f.guest.StorageV1().VolumeAttributesClasses()
			require.NoError(t, vacs.Delete(t.Context(), policySyncTestGuestVAC, metav1.DeleteOptions{}))
			replacement := testPolicySyncVAC(policySyncTestGuestVAC, "new")
			replacement.UID = "replacement"
			_, err := vacs.Create(t.Context(), replacement, metav1.CreateOptions{})
			require.NoError(t, err)
		}},
		{"recreated sweep item", func(t *testing.T, f *guestPolicySyncFixture) {
			require.NoError(t, f.cns.Delete(t.Context(), f.item))
			f.item.UID, f.item.ResourceVersion = "new-item", ""
			require.NoError(t, f.cns.Create(t.Context(), f.item))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			raw := f.loseIntentResponse(t)
			tc.change(t, f)
			require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
			require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
			require.Equal(t, policysync.ReasonStaleSupervisorHint, f.result(t).Reason)
			require.Equal(t, raw, f.backingPVC(t).Annotations[common.AnnPolicySyncGuestIntent])
		})
	}
}

func TestGuestPolicySyncIntentConflict(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	f.supervisor.PrependReactor("patch", "persistentvolumeclaims",
		func(action clienttesting.Action) (bool, runtime.Object, error) {
			var patch corev1.PersistentVolumeClaim
			require.NoError(t, json.Unmarshal(action.(clienttesting.PatchAction).GetPatch(), &patch))
			if _, exists := patch.Annotations[common.AnnPolicySyncResult]; exists {
				return false, nil, nil
			}
			live := f.backing.DeepCopy()
			live.ResourceVersion = "43"
			// An empty value is a present, malformed record. It must not be overwritten.
			live.Annotations[common.AnnPolicySyncGuestIntent] = ""
			require.NoError(t, f.supervisor.Tracker().Update(
				corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), live, live.Namespace))
			return true, nil, apierrors.NewConflict(corev1.Resource("persistentvolumeclaims"), live.Name,
				errors.New("competing intent"))
		})
	require.True(t, apierrors.IsConflict(f.w.reconcile(t.Context(), f.backing.Name)))
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
	require.Equal(t, policysync.ReasonStaleSupervisorHint, f.result(t).Reason)
	require.Contains(t, f.backingPVC(t).Annotations, common.AnnPolicySyncGuestIntent)
	require.Empty(t, f.backingPVC(t).Annotations[common.AnnPolicySyncGuestIntent])
}

func TestGuestPolicySyncChecksIntentBeforeWrites(t *testing.T) {
	for _, tc := range []struct {
		verb, resource   string
		alreadyRequested bool
		guestPatches     int
	}{
		{"list", "volumeattachments", false, 0},
		{"patch", "persistentvolumes", false, 0},
		{"patch", "persistentvolumes", true, 0},
		{"patch", "persistentvolumeclaims", false, 1},
	} {
		name := tc.resource
		if tc.alreadyRequested {
			name += "/already requested"
		}
		t.Run(name, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			if tc.alreadyRequested {
				f.pvc.Spec.VolumeAttributesClassName = ptr.To(policySyncTestGuestVAC)
				updatePolicySyncGuestClaim(t, f, f.pvc)
			}
			f.guest.PrependReactor(tc.verb, tc.resource, func(clienttesting.Action) (bool, runtime.Object, error) {
				f.backing = f.backingPVC(t)
				require.NotEmpty(t, f.backing.Annotations[common.AnnPolicySyncGuestIntent])
				delete(f.backing.Annotations, common.AnnPolicySyncGuestIntent)
				updatePolicySyncBackingClaim(t, f)
				return false, nil, nil
			})
			require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
			require.Equal(t, tc.guestPatches, countPolicySyncPVCPatches(f.guest.Actions()))
			require.Nil(t, f.result(t))
		})
	}
}

func TestGuestPolicySyncIntentSurvivesResultUpdates(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	f.loseFirstResult(t)
	raw := f.backingPVC(t).Annotations[common.AnnPolicySyncGuestIntent]
	require.NotEmpty(t, raw)

	// A new version is safe to observe if the same binding still requests the
	// pinned target, even when all guest attribution has been removed.
	live := f.guestPVC(t)
	live.Annotations = nil
	live.ResourceVersion = "14"
	updatePolicySyncGuestClaim(t, f, live)
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	require.Equal(t, policysync.PolicySyncResultApplied, f.result(t).State)
	require.Equal(t, raw, f.backingPVC(t).Annotations[common.AnnPolicySyncGuestIntent])

	// A same-name replacement with the same target cannot supply a late
	// Infeasible for the original claim.
	f.item.Status.State = policysync.VolumeSyncStateInProgress
	require.NoError(t, f.cns.Update(t.Context(), f.item))
	claims := f.guest.CoreV1().PersistentVolumeClaims(live.Namespace)
	require.NoError(t, claims.Delete(t.Context(), live.Name, metav1.DeleteOptions{}))
	live.UID, live.ResourceVersion = "replacement", "15"
	live.Status.ModifyVolumeStatus = &corev1.ModifyVolumeStatus{
		TargetVolumeAttributesClassName: policySyncTestGuestVAC,
		Status:                          corev1.PersistentVolumeClaimModifyVolumeInfeasible,
	}
	_, err := claims.Create(t.Context(), live, metav1.CreateOptions{})
	require.NoError(t, err)
	f.pv.Spec.ClaimRef.UID = live.UID
	_, err = f.guest.CoreV1().PersistentVolumes().Update(t.Context(), f.pv, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	require.Equal(t, policysync.ReasonStaleSupervisorHint, f.result(t).Reason)
	require.Equal(t, raw, f.backingPVC(t).Annotations[common.AnnPolicySyncGuestIntent])
	require.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
}

func TestGuestPolicySyncLostIntentAfterLostResult(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	f.loseFirstResult(t)
	// Simulate a Supervisor that has not yet installed the admission check.
	f.backing = f.backingPVC(t)
	delete(f.backing.Annotations, common.AnnPolicySyncGuestIntent)
	updatePolicySyncBackingClaim(t, f)
	restored := f.pvc.DeepCopy()
	restored.ResourceVersion = "14"
	updatePolicySyncGuestClaim(t, f, restored)
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	require.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
	require.Equal(t, policysync.ReasonStaleSupervisorHint, f.result(t).Reason)
}
