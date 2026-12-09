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
	"sync/atomic"

	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/methods"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"
)

type uuidLookupHider struct {
	soap.RoundTripper
	uuids  map[string]bool
	hidden atomic.Bool
}

func (h *uuidLookupHider) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	if body, ok := req.(*methods.FindByUuidBody); ok && h.hidden.Load() && h.uuids[body.Req.Uuid] {
		res.(*methods.FindByUuidBody).Res = &types.FindByUuidResponse{}
		return nil
	}
	return h.RoundTripper.RoundTrip(ctx, req, res)
}

func MakeSimulatedVMInaccessible(ctx context.Context, client *vim25.Client,
	vm types.ManagedObjectReference) (restore func()) {
	simVM := simulator.Map(ctx).Get(vm).(*simulator.VirtualMachine)
	config, state := simVM.Config, simVM.Runtime.ConnectionState
	hider := &uuidLookupHider{
		RoundTripper: client.RoundTripper,
		uuids:        map[string]bool{config.Uuid: true, config.InstanceUuid: true},
	}
	hider.hidden.Store(true)
	client.RoundTripper = hider
	simVM.Runtime.ConnectionState = types.VirtualMachineConnectionStateInaccessible
	simVM.Config = nil

	return func() {
		simVM.Config, simVM.Runtime.ConnectionState = config, state
		hider.hidden.Store(false)
		client.RoundTripper = hider.RoundTripper
	}
}
