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
	"strings"
	"sync"

	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/methods"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"
)

type uuidLookupHider struct {
	soap.RoundTripper
	mu     sync.RWMutex
	hidden map[string]struct{}
}

func (h *uuidLookupHider) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	if body, ok := req.(*methods.FindByUuidBody); ok && body.Req != nil && h.isHidden(body.Req.Uuid) {
		res.(*methods.FindByUuidBody).Res = &types.FindByUuidResponse{}
		return nil
	}
	return h.RoundTripper.RoundTrip(ctx, req, res)
}

func (h *uuidLookupHider) isHidden(uuid string) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	_, hidden := h.hidden[strings.ToLower(uuid)]
	return hidden
}

func (h *uuidLookupHider) hide(uuids ...string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, uuid := range uuids {
		h.hidden[strings.ToLower(uuid)] = struct{}{}
	}
}

func (h *uuidLookupHider) unhide(uuids ...string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, uuid := range uuids {
		delete(h.hidden, strings.ToLower(uuid))
	}
}

func MakeSimulatedVMInaccessible(ctx context.Context, client *vim25.Client,
	vm types.ManagedObjectReference) (restore func()) {
	simVM := simulator.Map(ctx).Get(vm).(*simulator.VirtualMachine)
	uuids := []string{simVM.Config.Uuid, simVM.Config.InstanceUuid}
	savedConfig := simVM.Config
	savedState := simVM.Runtime.ConnectionState

	hider, ok := client.RoundTripper.(*uuidLookupHider)
	if !ok {
		hider = &uuidLookupHider{RoundTripper: client.RoundTripper, hidden: map[string]struct{}{}}
		client.RoundTripper = hider
	}
	hider.hide(uuids...)
	simVM.Runtime.ConnectionState = types.VirtualMachineConnectionStateInaccessible
	simVM.Config = nil

	return func() {
		simVM.Config = savedConfig
		simVM.Runtime.ConnectionState = savedState
		hider.unhide(uuids...)
	}
}
