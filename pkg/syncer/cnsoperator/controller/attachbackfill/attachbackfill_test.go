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

package attachbackfill

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cnstypes "github.com/vmware/govmomi/cns/types"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

type fakeDone bool

func (f fakeDone) IsDone(context.Context) bool { return bool(f) }

func TestShouldRegisterIndexes(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	tests := []struct {
		name         string
		flavor       cnstypes.CnsClusterFlavor
		capabilityOn bool
		done         doneChecker
		want         bool
	}{
		{"vanilla", cnstypes.CnsClusterFlavorVanilla, true, fakeDone(false), false},
		{"guest", cnstypes.CnsClusterFlavorGuest, true, fakeDone(false), false},
		{"capability off", cnstypes.CnsClusterFlavorWorkload, false, nil, false},
		{"backfill done", cnstypes.CnsClusterFlavorWorkload, true, fakeDone(true), false},
		{"backfill not done", cnstypes.CnsClusterFlavorWorkload, true, fakeDone(false), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, shouldRegisterIndexes(ctx, tt.flavor, tt.capabilityOn, tt.done))
		})
	}
}

// TestShouldRegisterIndexesWithConfigMap runs the gate against the real done reader.
func TestShouldRegisterIndexesWithConfigMap(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	const ns = "vmware-system-csi"
	doneCM := &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: attachintent.BackfillDoneConfigMapName, Namespace: ns},
		Data:       map[string]string{attachintent.BackfillDoneKey: attachintent.BackfillDoneValue},
	}
	notDoneCM := doneCM.DeepCopy()
	notDoneCM.Data = map[string]string{}

	gate := func(t *testing.T, cs *k8sfake.Clientset) bool {
		t.Helper()
		return shouldRegisterIndexes(ctx, cnstypes.CnsClusterFlavorWorkload, true,
			attachintent.NewBackfillDoneReader(cs, ns))
	}

	t.Run("ConfigMap absent registers", func(t *testing.T) {
		assert.True(t, gate(t, k8sfake.NewSimpleClientset()))
	})
	t.Run("ConfigMap not marked done registers", func(t *testing.T) {
		assert.True(t, gate(t, k8sfake.NewSimpleClientset(notDoneCM)))
	})
	t.Run("ConfigMap marked done skips", func(t *testing.T) {
		assert.False(t, gate(t, k8sfake.NewSimpleClientset(doneCM)))
	})
	t.Run("API error registers", func(t *testing.T) {
		cs := k8sfake.NewSimpleClientset()
		cs.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewInternalError(assert.AnError)
		})
		require.True(t, gate(t, cs))
	})
}
