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

package vsphere

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	pbmsim "github.com/vmware/govmomi/pbm/simulator"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
)

func TestConnectPbmClientReturnsAUsableClient(t *testing.T) {
	ctx := context.Background()
	host, port := vcsimFor(t)
	vc := &VirtualCenter{
		Config: &VirtualCenterConfig{
			Host: types.NewFQDN(host), Port: port, Insecure: true, Username: "user", Password: "pass",
		},
		ClientMutex: &sync.Mutex{},
	}

	first, err := vc.ConnectPbmClient(ctx)
	require.NoError(t, err)
	supported, err := first.SupportsEncryption(ctx, pbmsim.DefaultEncryptionProfileID)
	require.NoError(t, err)
	require.True(t, supported)

	second, err := vc.ConnectPbmClient(ctx)
	require.NoError(t, err)
	require.Same(t, first, second, "a later call must reuse the PBM client")

	// After a logout the next call connects again and builds a client on the new session.
	require.NoError(t, vc.Disconnect(ctx))
	third, err := vc.ConnectPbmClient(ctx)
	require.NoError(t, err)
	require.NotSame(t, first, third)
	_, err = third.SupportsEncryption(ctx, pbmsim.DefaultEncryptionProfileID)
	require.NoError(t, err)
}

// A reload can log the instance out between ConnectPbmClient's steps. The caller must get a client or an error,
// never a nil client, and never a panic: that is what reading vc.PbmClient after ConnectPbm allowed.
func TestConnectPbmClientIsSafeAgainstConcurrentDisconnect(t *testing.T) {
	ctx := context.Background()
	host, port := vcsimFor(t)
	vc := &VirtualCenter{
		Config: &VirtualCenterConfig{
			Host: types.NewFQDN(host), Port: port, Insecure: true, Username: "user", Password: "pass",
		},
		ClientMutex: &sync.Mutex{},
	}
	require.NoError(t, vc.Connect(ctx))

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				pbmClient, err := vc.ConnectPbmClient(ctx)
				if err == nil {
					require.NotNil(t, pbmClient)
				}
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_ = vc.Disconnect(ctx)
			}
		}()
	}
	wg.Wait()
	require.NoError(t, vc.Disconnect(ctx))
}
