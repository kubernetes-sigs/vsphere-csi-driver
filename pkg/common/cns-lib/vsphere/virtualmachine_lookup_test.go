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
	"errors"
	"sync"
	"testing"

	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vapi/rest"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/methods"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"

	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

type uuidLookupTransport struct {
	soap.RoundTripper
	results []error
	foundAt int
	calls   int
}

func (rt *uuidLookupTransport) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	if _, ok := req.(*methods.FindByUuidBody); !ok {
		return rt.RoundTripper.RoundTrip(ctx, req, res)
	}
	i := rt.calls
	rt.calls++
	if i < len(rt.results) && rt.results[i] != nil {
		return rt.results[i]
	}
	result := &types.FindByUuidResponse{}
	if rt.calls == rt.foundAt {
		result.Returnval = &types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-123"}
	}
	res.(*methods.FindByUuidBody).Res = result
	return nil
}

func TestUUIDLookupDoesNotHideErrors(t *testing.T) {
	writeSessionTestConfig(t)
	model := simulator.VPX()
	model.Datacenter = 2
	err := model.Run(func(ctx context.Context, client *vim25.Client) error {
		restClient := rest.NewClient(client)
		if err := restClient.Login(ctx, simulator.DefaultLogin); err != nil {
			return err
		}
		GetVirtualCenterManager(ctx)
		previous := vcManagerInst
		defer func() { vcManagerInst = previous }()
		vcManagerInst = &defaultVirtualCenterManager{}
		host := commontypes.NewFQDN("vc.example")
		vcManagerInst.virtualCenters.Store(host, &VirtualCenter{
			Config: &VirtualCenterConfig{Host: host}, Client: &govmomi.Client{Client: client},
			RestClient: restClient, ClientMutex: &sync.Mutex{},
		})
		lookupFailure := errors.New("UUID index unavailable")
		original := client.RoundTripper
		defer func() { client.RoundTripper = original }()
		for _, tc := range []struct {
			name      string
			results   []error
			foundAt   int
			wantErr   error
			wantCalls int
		}{
			{"all absent", nil, 0, ErrVMNotFound, 2},
			{"error then absent", []error{lookupFailure}, 0, lookupFailure, 2},
			{"absent then error", []error{nil, lookupFailure}, 0, lookupFailure, 2},
			{"error then found", []error{lookupFailure}, 2, nil, 2},
			{"found immediately", nil, 1, nil, 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rt := &uuidLookupTransport{RoundTripper: original, results: tc.results, foundAt: tc.foundAt}
				client.RoundTripper = rt
				vm, err := GetVirtualMachineByUUID(ctx, "node-uuid", false)
				if !errors.Is(err, tc.wantErr) || rt.calls != tc.wantCalls {
					logger.GetLogger(t.Context()).Errorw("Unexpected UUID lookup result", "test", t.Name(),
						"vm", vm, "error", err, "calls", rt.calls, "expectedError", tc.wantErr, "expectedCalls", tc.wantCalls)
					t.FailNow()
				}
				if (vm != nil) != (tc.foundAt != 0) {
					logger.GetLogger(t.Context()).Errorw("Unexpected VM result", "test", t.Name(), "vm", vm)
					t.FailNow()
				}
			})
		}
		return nil
	})
	if err != nil {
		logger.GetLogger(t.Context()).Errorw("Test operation failed", "test", t.Name(), "error", err)
		t.FailNow()
	}
}
