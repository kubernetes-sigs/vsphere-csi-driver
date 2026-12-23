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

package unittestcommon

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
)

// A reload replaces the registered instance and logs the previous one out. GetCurrentVirtualCenterInstance
// must hand out the new one, and must not log the previous one in again.
func TestGetCurrentVirtualCenterInstanceFollowsAReload(t *testing.T) {
	ctx := context.Background()
	configInfo := SimulatedVCenterConfig(t)

	first, err := vsphere.GetCurrentVirtualCenterInstance(ctx, configInfo)
	require.NoError(t, err)
	require.NotNil(t, first.Client, "the instance is connected when it is first registered")
	again, err := vsphere.GetCurrentVirtualCenterInstance(ctx, configInfo)
	require.NoError(t, err)
	require.Same(t, first, again, "without a reload the same instance is returned")

	previous, current := ReloadSimulatedVirtualCenter(ctx, t, configInfo)
	require.Same(t, first, previous)
	require.NotSame(t, first, current)
	require.Nil(t, previous.Client, "a reload logs the previous instance out")

	got, err := vsphere.GetCurrentVirtualCenterInstance(ctx, configInfo)
	require.NoError(t, err)
	require.Same(t, current, got, "after a reload the registered instance is the new one")
	require.Nil(t, previous.Client, "looking the instance up does not log the previous one in again")
}
