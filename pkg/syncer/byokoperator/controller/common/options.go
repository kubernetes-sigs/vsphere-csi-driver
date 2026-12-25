/*
Copyright 2024 The Kubernetes Authors.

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
	"context"

	cnstypes "github.com/vmware/govmomi/cns/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
)

type Options struct {
	CryptoClient  crypto.Client
	VolumeManager volume.Manager
	// GetVirtualCenter returns the VirtualCenter instance that is current at the time of the call. A
	// configuration reload replaces the instance and logs the previous one out, so a reconciler must call this on
	// each use and must not keep the result.
	GetVirtualCenter func(ctx context.Context) (*vsphere.VirtualCenter, error)
	ClusterFlavor    cnstypes.CnsClusterFlavor
}
