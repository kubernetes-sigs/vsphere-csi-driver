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

package storageclass

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	pbmsim "github.com/vmware/govmomi/pbm/simulator"
	"go.uber.org/zap"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
	ctrlcommon "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/byokoperator/controller/common"
)

// markerClient records the StorageClasses the reconciler marks. It embeds the interface, so any other call
// panics: the reconciler must call nothing else.
type markerClient struct {
	crypto.Client
	marked int
}

func (c *markerClient) MarkEncryptedStorageClass(context.Context, *storagev1.StorageClass, bool) error {
	c.marked++
	return nil
}

func encryptedStorageClass() *storagev1.StorageClass {
	return &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "encrypted"},
		Provisioner: csitypes.Name,
		Parameters:  map[string]string{"storagePolicyID": pbmsim.DefaultEncryptionProfileID},
	}
}

// A reload replaces the registered vCenter instance and logs the previous one out. The reconciler must use the
// instance that is registered when it reconciles: connecting the one it got at start would log in again on an
// instance that nothing tracks, and that session would stay open until the process exits.
func TestReconcileUsesTheInstanceRegisteredAfterAReload(t *testing.T) {
	ctx := context.Background()
	configInfo := unittestcommon.SimulatedVCenterConfig(t)

	// The instance the process has at start.
	atStart, err := vsphere.GetCurrentVirtualCenterInstance(ctx, configInfo)
	require.NoError(t, err)

	cryptoClient := &markerClient{}
	r := &reconciler{
		logger:       zap.NewNop().Sugar(),
		cryptoClient: cryptoClient,
		getVC: func(ctx context.Context) (*vsphere.VirtualCenter, error) {
			return vsphere.GetCurrentVirtualCenterInstance(ctx, configInfo)
		},
	}

	// Reconcile before the reload, to see the setup works.
	require.NoError(t, r.reconcileNormal(ctx, encryptedStorageClass()))
	require.Equal(t, 1, cryptoClient.marked)

	previous, current := unittestcommon.ReloadSimulatedVirtualCenter(ctx, t, configInfo)
	require.Same(t, atStart, previous)
	require.Nil(t, previous.Client, "the reload logs the previous instance out")

	require.NoError(t, r.reconcileNormal(ctx, encryptedStorageClass()))
	require.Equal(t, 2, cryptoClient.marked)

	require.Nil(t, previous.Client,
		"the reconcile must not log in again on the instance the reload replaced: nothing would log it out")
	require.NotNil(t, current.Client, "the reconcile uses the new instance")
	require.NotNil(t, current.PbmClient, "the reconcile connects PBM on the new instance")
}

// If the registry cannot give the current instance, the reconcile fails, so that controller-runtime requeues it,
// and marks nothing.
func TestReconcileFailsWhenTheCurrentInstanceCannotBeFetched(t *testing.T) {
	cryptoClient := &markerClient{}
	r := &reconciler{
		logger:       zap.NewNop().Sugar(),
		cryptoClient: cryptoClient,
		getVC: func(context.Context) (*vsphere.VirtualCenter, error) {
			return nil, errors.New("no instance")
		},
	}
	require.Error(t, r.reconcileNormal(context.Background(), encryptedStorageClass()))
	require.Zero(t, cryptoClient.marked)
}

func TestAddToManagerRequiresGetVirtualCenter(t *testing.T) {
	require.Error(t, AddToManager(context.Background(), nil, ctrlcommon.Options{}))
}
