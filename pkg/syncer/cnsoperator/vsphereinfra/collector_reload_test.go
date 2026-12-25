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

package vsphereinfra

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/vim25/methods"
	"github.com/vmware/govmomi/vim25/soap"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
)

// endableWaits lets a test end the long-poll requests a vim25 client has in flight. A real vCenter ends the
// WaitForUpdatesEx of a session that is logged out; the simulator does not, so the test does it.
type endableWaits struct {
	soap.RoundTripper
	mu      sync.Mutex
	cancels []context.CancelFunc
}

func (e *endableWaits) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	if _, ok := req.(*methods.WaitForUpdatesExBody); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		e.mu.Lock()
		e.cancels = append(e.cancels, cancel)
		e.mu.Unlock()
	}
	return e.RoundTripper.RoundTrip(ctx, req, res)
}

func (e *endableWaits) endAll() {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, cancel := range e.cancels {
		cancel()
	}
}

func (e *endableWaits) waiting() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.cancels) > 0
}

// A reload replaces the registered vCenter instance and logs the previous one out, which ends the watcher's
// PropertyCollector session. The watcher must then continue on the instance that is registered, and must not
// log in again on the one the reload replaced: nothing would ever log that session out.
func TestWatcherContinuesOnTheInstanceRegisteredAfterAReload(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	configInfo := unittestcommon.SimulatedVCenterConfig(t)

	// Every instance the watcher asks for, in order.
	var mu sync.Mutex
	var asked []*vsphere.VirtualCenter
	getVC := func(ctx context.Context) (*vsphere.VirtualCenter, error) {
		vc, err := vsphere.GetCurrentVirtualCenterInstance(ctx, configInfo)
		if err == nil {
			mu.Lock()
			asked = append(asked, vc)
			mu.Unlock()
		}
		return vc, err
	}
	askedOf := func(want *vsphere.VirtualCenter) bool {
		mu.Lock()
		defer mu.Unlock()
		for _, vc := range asked {
			if vc == want {
				return true
			}
		}
		return false
	}

	// The instance the process has at start. Wrap its transport before the watcher starts.
	atStart, err := vsphere.GetCurrentVirtualCenterInstance(ctx, configInfo)
	require.NoError(t, err)
	waits := &endableWaits{RoundTripper: atStart.Client.Client.RoundTripper}
	atStart.Client.Client.RoundTripper = waits

	done := make(chan struct{})
	go func() {
		defer close(done)
		runWatcherSession(ctx, getVC)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Error("the watcher did not stop")
		}
	})

	// The watcher is waiting for updates on the instance the process has at start.
	require.Eventually(t, waits.waiting, 10*time.Second, 50*time.Millisecond)

	previous, current := unittestcommon.ReloadSimulatedVirtualCenter(ctx, t, configInfo)
	require.Same(t, atStart, previous)
	waits.endAll() // vCenter ends the long poll of the session the reload logged out

	require.Eventually(t, func() bool { return askedOf(current) }, 30*time.Second, 50*time.Millisecond,
		"the watcher must pick up the instance that is registered after the reload")
	// Give a wrong login on the replaced instance time to happen.
	time.Sleep(time.Second)
	require.Nil(t, previous.Client,
		"the watcher must not log in again on the instance the reload replaced: nothing would log it out")
	require.NotNil(t, current.Client)
}

// afterCreatePropertyCollector runs hook once, right after the first CreatePropertyCollector request returns.
type afterCreatePropertyCollector struct {
	soap.RoundTripper
	once sync.Once
	hook func()
}

func (a *afterCreatePropertyCollector) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	err := a.RoundTripper.RoundTrip(ctx, req, res)
	if _, ok := req.(*methods.CreatePropertyCollectorBody); ok {
		a.once.Do(a.hook)
	}
	return err
}

// A reload can land while the watcher is setting up its session. It logs the instance out, which sets its client
// fields to nil, so the setup must not read them again after connecting: that panics, the watcher stops, and it
// reports nothing until its next start. Instead the setup must fail on the logged-out session and the watcher must
// resume on the instance that is registered.
func TestWatcherSurvivesAReloadDuringSessionSetup(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	configInfo := unittestcommon.SimulatedVCenterConfig(t)

	var mu sync.Mutex
	var asked []*vsphere.VirtualCenter
	getVC := func(ctx context.Context) (*vsphere.VirtualCenter, error) {
		vc, err := vsphere.GetCurrentVirtualCenterInstance(ctx, configInfo)
		if err == nil {
			mu.Lock()
			asked = append(asked, vc)
			mu.Unlock()
		}
		return vc, err
	}
	askedOf := func(want *vsphere.VirtualCenter) bool {
		mu.Lock()
		defer mu.Unlock()
		for _, vc := range asked {
			if vc == want {
				return true
			}
		}
		return false
	}

	atStart, err := vsphere.GetCurrentVirtualCenterInstance(ctx, configInfo)
	require.NoError(t, err)
	var previous, current *vsphere.VirtualCenter
	reloaded := make(chan struct{})
	atStart.Client.Client.RoundTripper = &afterCreatePropertyCollector{
		RoundTripper: atStart.Client.Client.RoundTripper,
		hook: func() {
			previous, current = unittestcommon.ReloadSimulatedVirtualCenter(ctx, t, configInfo)
			close(reloaded)
		},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		runWatcherSession(ctx, getVC)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Error("the watcher did not stop")
		}
	})

	select {
	case <-reloaded:
	case <-time.After(30 * time.Second):
		t.Fatal("the reload did not run during the session setup")
	}
	require.Same(t, atStart, previous)

	require.Eventually(t, func() bool { return askedOf(current) }, 30*time.Second, 50*time.Millisecond,
		"the watcher must resume on the instance that is registered after the reload")
	select {
	case <-done:
		t.Fatal("the watcher stopped: it must survive a reload during the session setup")
	default:
	}
	require.Nil(t, previous.Client, "the watcher must not log in again on the replaced instance")
}
