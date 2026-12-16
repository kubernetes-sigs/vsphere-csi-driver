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
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/cns"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/soap"

	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
)

func vcenterWithVersion(version string) *cnsvsphere.VirtualCenter {
	return &cnsvsphere.VirtualCenter{ClientMutex: &sync.Mutex{},
		Client: &govmomi.Client{Client: &vim25.Client{Client: &soap.Client{Version: version}}}}
}

// UBMCNS-2877: a configuration reload disconnects the vCenter instance a full sync cycle is still
// holding. The cycle must stop instead of continuing with an unknown version.
func TestFullSyncVCenterVersionFailsWhenTheClientIsGone(t *testing.T) {
	vc := commontypes.NewFQDN("vc-1")

	version, err := fullSyncVCenterVersion(vcenterWithVersion("7.0.3"), vc)
	require.NoError(t, err)
	assert.Equal(t, "7.0.3", version)

	disconnected := &cnsvsphere.VirtualCenter{ClientMutex: &sync.Mutex{}}
	assert.NotPanics(t, func() { version, err = fullSyncVCenterVersion(disconnected, vc) })
	assert.ErrorContains(t, err, "no active client")
	assert.Equal(t, "", version)
}

// Why the version must not be passed on as "": isUpdateRequired reads it as a vCenter newer than
// 7.0u1 and asks for an update of every volume that has no ClusterDistribution, which a 7.0 or
// 6.7u3 vCenter does not support. With the real version the same volume needs no update.
func TestUnknownVersionWouldMarkEveryVolumeForUpdate(t *testing.T) {
	ctx := context.Background()
	vc := commontypes.NewFQDN("vc-1")

	assert.False(t, isUpdateRequired(ctx, cns.ReleaseVSAN70, nil, nil, false, vc))
	assert.False(t, isUpdateRequired(ctx, cns.ReleaseVSAN67u3, nil, nil, false, vc))
	assert.True(t, isUpdateRequired(ctx, "", nil, nil, false, vc),
		"an empty version is read as a modern vCenter")
}
