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
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/session"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vapi/rest"
	"github.com/vmware/govmomi/vim25"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
)

func NewSimulatedVirtualCenter(t testing.TB, ctx context.Context, client *vim25.Client,
	host commontypes.FQDN) *vsphere.VirtualCenter {
	t.Helper()
	configPath := filepath.Join(t.TempDir(), "vsphere.conf")
	config := "[Global]\ncluster-id = \"attachment-test\"\n[VirtualCenter \"vc.example\"]\n" +
		"user = \"user@vsphere.local\"\npassword = \"pass\"\n"
	if err := os.WriteFile(configPath, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("VSPHERE_CSI_CONFIG", configPath)
	t.Setenv("CLUSTER_FLAVOR", "")
	restClient := rest.NewClient(client)
	if err := restClient.Login(ctx, simulator.DefaultLogin); err != nil {
		t.Fatal(err)
	}
	return &vsphere.VirtualCenter{
		Client:     &govmomi.Client{Client: client, SessionManager: session.NewManager(client)},
		RestClient: restClient, ClientMutex: &sync.Mutex{},
		Config: &vsphere.VirtualCenterConfig{Host: host},
	}
}
