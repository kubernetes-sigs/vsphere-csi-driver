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

package common

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

func TestGuestModificationFinishConflict(t *testing.T) {
	for _, change := range []string{"unrelated edit", "new attempt at same VAC", "sweep"} {
		t.Run(change, func(t *testing.T) {
			ctx := t.Context()
			pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv", UID: "pv-uid", ResourceVersion: "10"}}
			pv.Spec.ClaimRef = &corev1.ObjectReference{UID: "guest-uid"}
			backing := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{UID: "supervisor-uid"}}
			backing.Spec.VolumeAttributesClassName = ptr.To("A")
			guest := fake.NewClientset(pv)
			first, err := PinGuestModification(ctx, guest, pv, backing, "B", "", "")
			require.NoError(t, err)

			// The fake client doesn't advance resource versions or enforce them on merge patches.
			// Simulate a PV change while the first RPC was waiting for the Supervisor.
			volumes := guest.CoreV1().PersistentVolumes()
			live, err := volumes.Get(ctx, pv.Name, metav1.GetOptions{})
			require.NoError(t, err)
			live.ResourceVersion = "20"
			live.Annotations["keep"] = "edited"
			if change == "new attempt at same VAC" {
				// A concurrent completion already retired the old attempt.
				live.Annotations[annGuestModifyVolume] = `{"supervisorPVCUID":"supervisor-uid"}`
			}
			live, err = volumes.Update(ctx, live, metav1.UpdateOptions{})
			require.NoError(t, err)
			switch change {
			case "new attempt at same VAC":
				_, err = PinGuestModification(ctx, guest, live, backing, "B", "", "")
			case "sweep":
				_, err = PinGuestModification(ctx, guest, live, backing, "B", "sweep", "policy-b")
			}
			require.NoError(t, err)
			before, err := volumes.Get(ctx, pv.Name, metav1.GetOptions{})
			require.NoError(t, err)
			guest.PrependReactor("patch", "persistentvolumes", func(action clienttesting.Action) (bool, runtime.Object, error) {
				var patch corev1.PersistentVolume
				require.NoError(t, json.Unmarshal(action.(clienttesting.PatchAction).GetPatch(), &patch))
				require.Equal(t, pv.UID, patch.UID)
				if patch.ResourceVersion != before.ResourceVersion {
					return true, nil, apierrors.NewConflict(corev1.Resource("persistentvolumes"), pv.Name, errors.New("stale"))
				}
				return false, nil, nil
			})

			require.NoError(t, first.Finish(ctx, guest))
			after, err := volumes.Get(ctx, pv.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, "edited", after.Annotations["keep"])
			if change == "unrelated edit" {
				require.JSONEq(t, `{"supervisorPVCUID":"supervisor-uid"}`, after.Annotations[annGuestModifyVolume])
			} else {
				require.Equal(t, before.Annotations, after.Annotations)
			}
		})
	}
}
