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
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/cns"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/vim25"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// countingTransport counts the HTTP requests a client sends to vCenter.
type countingTransport struct {
	next     http.RoundTripper
	requests atomic.Int64
}

func (c *countingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	c.requests.Add(1)
	return c.next.RoundTrip(req)
}

func connectedCnsVC(t testing.TB) (context.Context, *VirtualCenter) {
	t.Helper()
	// A context that already carries a logger, as every CSI request has, so goroutines below do not
	// race on building the package logger lazily.
	ctx := logger.NewContextWithLogger(context.Background())
	host, port := vcsimFor(t)
	return ctx, connectedVC(t, ctx, host, port)
}

// TestConnectCnsClientSurvivesADisconnectBeforeTheCall covers the crash in #4516. Disconnect runs
// on a configuration reload and sets vc.CnsClient to nil. A caller that connected and then read
// vc.CnsClient again crashed on the nil client. The client ConnectCnsClient returned stays
// usable as a value: the call fails or succeeds, but does not dereference nil.
func TestConnectCnsClientSurvivesADisconnectBeforeTheCall(t *testing.T) {
	ctx, vc := connectedCnsVC(t)

	cnsClient, err := vc.ConnectCnsClient(ctx)
	require.NoError(t, err)
	require.NotNil(t, cnsClient)
	require.Same(t, vc.CnsClient, cnsClient, "the client is installed for later callers")

	require.NoError(t, vc.Disconnect(ctx))
	require.Nil(t, vc.CnsClient, "Disconnect clears the field between connecting and the call")

	filter := &cnstypes.CnsQueryFilter{}
	require.Panics(t, func() { _, _ = vc.CnsClient.QueryVolume(ctx, filter) },
		"the old pattern, reading the field again after connecting, dereferences nil")
	require.NotPanics(t, func() { _, _ = cnsClient.QueryVolume(ctx, filter) },
		"the returned client is a value the caller holds, so the call cannot hit nil")
}

// TestConnectCnsClientBuildsANewClientAfterDisconnect checks the client is rebuilt for the new
// session after a Disconnect, rather than the old one being reused.
func TestConnectCnsClientBuildsANewClientAfterDisconnect(t *testing.T) {
	ctx, vc := connectedCnsVC(t)

	first, err := vc.ConnectCnsClient(ctx)
	require.NoError(t, err)
	require.NoError(t, vc.Disconnect(ctx))

	second, err := vc.ConnectCnsClient(ctx)
	require.NoError(t, err)
	require.NotNil(t, second)
	assert.NotSame(t, first, second, "a client built on the logged-out session must not be reused")
	assert.Same(t, vc.CnsClient, second)

	_, err = second.QueryVolume(ctx, &cnstypes.CnsQueryFilter{})
	assert.NoError(t, err, "the new client works")
}

// countCnsClientBuilds replaces the CNS client build for the test, counting builds and holding each
// one for delay, to stand in for a slow vCenter.
func countCnsClientBuilds(t *testing.T, delay time.Duration) *atomic.Int64 {
	t.Helper()
	builds := &atomic.Int64{}
	saved := newCnsClientForConnect
	newCnsClientForConnect = func(ctx context.Context, c *vim25.Client) (*cns.Client, error) {
		builds.Add(1)
		time.Sleep(delay)
		return NewCnsClient(ctx, c)
	}
	t.Cleanup(func() { newCnsClientForConnect = saved })
	return builds
}

// TestConnectCnsClientConcurrentCallersShareOneBuild covers the first operations after a reload.
// They all find no CNS client at once; they must share one build, which is one request to vCenter,
// rather than each sending its own and dropping all but one result.
func TestConnectCnsClientConcurrentCallersShareOneBuild(t *testing.T) {
	ctx, vc := connectedCnsVC(t)
	require.NoError(t, vc.Disconnect(ctx))
	require.NoError(t, vc.Connect(ctx), "a new session, with no CNS client yet")
	require.Nil(t, vc.CnsClient)
	builds := countCnsClientBuilds(t, 200*time.Millisecond)

	const callers = 50
	clients := make([]*cns.Client, callers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			c, err := vc.ConnectCnsClient(ctx)
			assert.NoError(t, err)
			clients[i] = c
		}(i)
	}
	close(start)
	wg.Wait()

	assert.EqualValues(t, 1, builds.Load(), "concurrent callers share one CNS client build")
	for i := range clients {
		assert.Same(t, vc.CnsClient, clients[i], "every caller gets the installed client")
	}
}

// TestConnectVimClientReturnsTheVerifiedClient checks ConnectVimClient returns the client Connect
// verified, which stays usable after a Disconnect clears the field.
func TestConnectVimClientReturnsTheVerifiedClient(t *testing.T) {
	ctx, vc := connectedCnsVC(t)
	vimClient, err := vc.ConnectVimClient(ctx)
	require.NoError(t, err)
	require.Same(t, vc.Client.Client, vimClient)

	require.NoError(t, vc.Disconnect(ctx))
	require.Nil(t, vc.Client)
	require.NotPanics(t, func() { _ = vimClient.ServiceContent.About.Version })
}

// TestConnectCnsClientFastPathMakesNoVCenterCalls guards the throughput from the Connect
// session-trust change. Building a CNS client is an HTTP request to vCenter (cns.NewClient fetches
// the vSAN service version). Once a client exists and the session is trusted, ConnectCnsClient must
// not send anything to vCenter, so it cannot slow the operation down or hold ClientMutex across a
// round trip.
func TestConnectCnsClientFastPathMakesNoVCenterCalls(t *testing.T) {
	ctx, vc := connectedCnsVC(t)
	first, err := vc.ConnectCnsClient(ctx)
	require.NoError(t, err)
	builds := countCnsClientBuilds(t, 0)

	counter := &countingTransport{next: vc.Client.Client.Client.Transport}
	if counter.next == nil {
		counter.next = http.DefaultTransport
	}
	vc.Client.Client.Client.Transport = counter

	for i := 0; i < 100; i++ {
		got, err := vc.ConnectCnsClient(ctx)
		require.NoError(t, err)
		require.Same(t, first, got, "every caller shares the one installed client")
	}
	assert.Zero(t, counter.requests.Load(), "the fast path must not check the session with vCenter")
	assert.Zero(t, builds.Load(), "the fast path must not build a CNS client, which is a vCenter request")
}

// TestConnectCnsClientRacesWithDisconnect runs operations while configuration reloads keep
// disconnecting the vCenter. Under -race it fails if any read of the CNS client or the vim client is
// not synchronized with Disconnect, and without -race it fails if an operation ever calls into a nil
// client. Errors are expected: a call can land on a session that was just logged out. The reloads
// are spaced out so operations also succeed between them. With the pre-fix pattern (Connect, then
// read vc.CnsClient) this setup reports the race on some runs; the crash itself is shown
// deterministically by TestConnectCnsClientSurvivesADisconnectBeforeTheCall.
func TestConnectCnsClientRacesWithDisconnect(t *testing.T) {
	ctx, vc := connectedCnsVC(t)

	const iterations = 200
	var done atomic.Bool
	var succeeded atomic.Int64
	var ops sync.WaitGroup
	ops.Add(2)
	go func() { // CNS operations
		defer ops.Done()
		for i := 0; i < iterations; i++ {
			if cnsClient, err := vc.ConnectCnsClient(ctx); err == nil {
				succeeded.Add(1)
				_, _ = cnsClient.QueryVolume(ctx, &cnstypes.CnsQueryFilter{})
			}
		}
	}()
	go func() { // a create, which also reads the session through the vim client
		defer ops.Done()
		for i := 0; i < iterations; i++ {
			if vimClient, _, err := vc.ConnectCnsClients(ctx); err == nil {
				succeeded.Add(1)
				_, _ = vimClient.SessionManager.UserSession(ctx)
			}
		}
	}()
	reloads := make(chan struct{})
	go func() { // configuration reloads, until the operations finish
		defer close(reloads)
		for !done.Load() {
			_ = vc.Disconnect(ctx)
			vc.DisconnectCns(ctx)
			time.Sleep(20 * time.Millisecond)
		}
	}()
	ops.Wait()
	done.Store(true)
	<-reloads
	assert.Positive(t, succeeded.Load(), "operations must get a client between reloads, or nothing was exercised")
}

// BenchmarkConnectCnsClientFastPath measures what each CNS operation pays to get its client once
// a session and a CNS client exist: one ClientMutex hold, the same one Connect takes, and no call to
// vCenter.
func BenchmarkConnectCnsClientFastPath(b *testing.B) {
	ctx, vc := connectedCnsVC(b)
	if _, err := vc.ConnectCnsClient(ctx); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := vc.ConnectCnsClient(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkConnectFastPath is the baseline: Connect alone, which every operation called before this
// change. ConnectCnsClient should cost the same.
func BenchmarkConnectFastPath(b *testing.B) {
	ctx, vc := connectedCnsVC(b)
	if _, err := vc.ConnectCnsClient(ctx); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := vc.Connect(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})
}
