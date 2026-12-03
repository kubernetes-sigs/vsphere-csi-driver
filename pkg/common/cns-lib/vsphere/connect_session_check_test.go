package vsphere

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/fault"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"
)

// withSessionCheckInterval sets sessionCheckInterval for the duration of a test.
func withSessionCheckInterval(t testing.TB, d time.Duration) {
	t.Helper()
	old := sessionCheckInterval
	sessionCheckInterval = d
	t.Cleanup(func() { sessionCheckInterval = old })
}

// countingRoundTripper counts the SOAP requests that pass through it.
type countingRoundTripper struct {
	next  soap.RoundTripper
	calls atomic.Int64
}

func (c *countingRoundTripper) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	c.calls.Add(1)
	return c.next.RoundTrip(ctx, req, res)
}

// countSOAPCalls routes vc's SOAP traffic through a counter. The session check
// in connect() builds its session manager on vc.Client.Client, so it is counted
// too.
func countSOAPCalls(vc *VirtualCenter) *countingRoundTripper {
	counter := &countingRoundTripper{next: vc.Client.Client.RoundTripper}
	vc.Client.Client.RoundTripper = counter
	return counter
}

// TestConnectTrustsRecentlyVerifiedSession covers the reason the check is
// rate-limited at all. Connect runs before nearly every vCenter operation, under
// one process-wide lock, and verifying the session there took two round trips:
// under load that capped the process at a few vCenter operations a second. Once a
// session has been verified, Connect calls within sessionCheckInterval must not
// go to vCenter at all, however many arrive at once.
func TestConnectTrustsRecentlyVerifiedSession(t *testing.T) {
	withSessionCheckInterval(t, time.Hour)
	ctx := context.Background()
	host, port := vcsimFor(t)
	vc := connectedVC(t, ctx, host, port)
	client, restClient := vc.Client, vc.RestClient
	counter := countSOAPCalls(vc)

	var wg sync.WaitGroup
	errs := make([]error, 40)
	for i := range errs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = vc.Connect(ctx)
		}(i)
	}
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}

	assert.Zero(t, counter.calls.Load(), "Connect within the interval should not call vCenter")
	assert.Same(t, client, vc.Client, "the verified client should be kept")
	assert.Same(t, restClient, vc.RestClient, "the verified rest client should be kept")
}

// BenchmarkConnectTrustedParallel measures Connect on a session verified
// within sessionCheckInterval, from many goroutines at once: the common call
// the CSI process makes before nearly every vCenter operation. It must not
// reach vCenter, so it reports any SOAP request it sees.
func BenchmarkConnectTrustedParallel(b *testing.B) {
	withSessionCheckInterval(b, time.Hour)
	ctx := context.Background()
	host, port := vcsimFor(b)
	vc := connectedVC(b, ctx, host, port)
	counter := countSOAPCalls(vc)

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := vc.Connect(ctx); err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.StopTimer()
	if n := counter.calls.Load(); n != 0 {
		b.Fatalf("Connect within the interval made %d SOAP calls", n)
	}
}

// TestConnectReverifiesAfterInterval covers the other side: trust expires, and
// the next Connect after that goes back to vCenter to check the session.
func TestConnectReverifiesAfterInterval(t *testing.T) {
	withSessionCheckInterval(t, time.Hour)
	ctx := context.Background()
	host, port := vcsimFor(t)
	vc := connectedVC(t, ctx, host, port)
	counter := countSOAPCalls(vc)

	// Backdate the verification past the interval.
	backdateSessionTrust(vc, 2*time.Hour)

	require.NoError(t, vc.Connect(ctx))
	assert.NotZero(t, counter.calls.Load(), "Connect after the interval should check the session")
	assert.True(t, vc.sessionRecentlyVerified(), "a successful check should be trusted again")

	calls := counter.calls.Load()
	require.NoError(t, vc.Connect(ctx))
	assert.Equal(t, calls, counter.calls.Load(), "the fresh verification should be trusted")
}

// TestNotAuthenticatedFaultWithdrawsTrust covers what keeps the interval from
// hiding a lost session. A SOAP call that fails with NotAuthenticated must
// withdraw the trust right away, so the next Connect checks the session, finds
// it gone, and logs in again rather than handing callers a dead client until the
// interval runs out.
func TestNotAuthenticatedFaultWithdrawsTrust(t *testing.T) {
	withSessionCheckInterval(t, time.Hour)
	ctx := context.Background()
	host, port := vcsimFor(t)
	vc := connectedVC(t, ctx, host, port)
	require.True(t, vc.sessionRecentlyVerified(), "precondition: the initial connect is trusted")

	staleClient := vc.Client
	// Log out behind Connect's back, as an expired or terminated session would.
	require.NoError(t, staleClient.Logout(ctx))

	// A SOAP call on the dead session now fails NotAuthenticated. (vcsim reports
	// it inside a property collector result's missing set rather than as a SOAP
	// fault, so a SearchIndex call stands in for the property reads here.)
	_, err := object.NewSearchIndex(staleClient.Client).FindByInventoryPath(ctx, "/DC0")
	require.Error(t, err)
	require.True(t, fault.Is(err, &types.NotAuthenticated{}), "precondition: expected NotAuthenticated, got %v", err)

	assert.False(t, vc.sessionRecentlyVerified(), "a NotAuthenticated fault should withdraw the trust")

	require.NoError(t, vc.Connect(ctx))
	assert.NotSame(t, staleClient, vc.Client, "Connect should log in again after the session was lost")
	userSession, err := vc.Client.SessionManager.UserSession(ctx)
	require.NoError(t, err)
	assert.NotNil(t, userSession, "the new client should have a live session")
}

// TestFailedConnectWithdrawsTrust covers a Connect that fails: nothing it leaves
// behind may be trusted by the next one.
func TestFailedConnectWithdrawsTrust(t *testing.T) {
	withSessionCheckInterval(t, time.Hour)
	ctx := context.Background()
	host, port := vcsimFor(t)
	vc := connectedVC(t, ctx, host, port)

	// Force a live check, and make it fail.
	vc.invalidateSessionCheck()
	pointAtUnreachable(t, vc)
	require.NoError(t, vc.Client.Logout(ctx))
	require.Error(t, vc.Connect(ctx))

	assert.False(t, vc.sessionRecentlyVerified(), "a failed Connect should not leave the session trusted")
}

// TestDisconnectWithdrawsTrust covers Disconnect: the session it logs out of
// must not be trusted by the next Connect.
func TestDisconnectWithdrawsTrust(t *testing.T) {
	withSessionCheckInterval(t, time.Hour)
	ctx := context.Background()
	host, port := vcsimFor(t)
	vc := connectedVC(t, ctx, host, port)
	require.True(t, vc.sessionRecentlyVerified())

	require.NoError(t, vc.Disconnect(ctx))
	assert.False(t, vc.sessionRecentlyVerified(), "Disconnect should withdraw the trust")

	require.NoError(t, vc.Connect(ctx), "Connect after Disconnect should log in again")
	assert.True(t, vc.sessionRecentlyVerified())
}

// TestInvalidationDuringCheckIsNotOverwritten covers an invalidation that lands
// while connect() is verifying the session. It may be about the session that
// connect() has just found healthy, so the verification must not be recorded
// over it.
func TestInvalidationDuringCheckIsNotOverwritten(t *testing.T) {
	withSessionCheckInterval(t, time.Hour)
	trust := &sessionTrust{}
	client := &govmomi.Client{}

	gen := trust.generation()
	trust.invalidate()
	trust.markVerified(gen, client)
	assert.False(t, trust.trusted(client), "a verification that raced an invalidation should not be trusted")

	trust.markVerified(trust.generation(), client)
	assert.True(t, trust.trusted(client))
	assert.False(t, trust.trusted(&govmomi.Client{}), "the trust should apply only to the client verified")
	assert.False(t, trust.trusted(nil))
}

// TestSnapshotSharesSessionTrust covers copies of a VirtualCenter, which the
// storagepool package takes so a concurrent Disconnect cannot clear the client
// fields under it. A NotAuthenticated fault seen through the original's client
// must withdraw the trust for the copy too, or the copy would hand out a dead
// session until the interval ran out.
func TestSnapshotSharesSessionTrust(t *testing.T) {
	withSessionCheckInterval(t, time.Hour)
	ctx := context.Background()
	host, port := vcsimFor(t)
	vc := connectedVC(t, ctx, host, port)

	snap := vc.Snapshot()
	require.Same(t, vc.sessionTrust, snap.sessionTrust, "a snapshot should share the session trust")
	require.True(t, snap.sessionRecentlyVerified(), "precondition: the snapshot starts out trusted")

	require.NoError(t, vc.Client.Logout(ctx))
	_, err := object.NewSearchIndex(vc.Client.Client).FindByInventoryPath(ctx, "/DC0")
	require.True(t, fault.Is(err, &types.NotAuthenticated{}), "precondition: expected NotAuthenticated, got %v", err)

	assert.False(t, snap.sessionRecentlyVerified(),
		"a NotAuthenticated fault through the original should withdraw the snapshot's trust")
	require.NoError(t, snap.Connect(ctx))
	userSession, err := snap.Client.SessionManager.UserSession(ctx)
	require.NoError(t, err)
	assert.NotNil(t, userSession, "the snapshot should have logged in again")
}

// TestTrustIsBoundToVerifiedClient covers a copy that logs in again on its own.
// Its new client is not the original's, so the original must not trust its own,
// still dead, session on the strength of the copy's verification.
func TestTrustIsBoundToVerifiedClient(t *testing.T) {
	withSessionCheckInterval(t, time.Hour)
	ctx := context.Background()
	host, port := vcsimFor(t)
	vc := connectedVC(t, ctx, host, port)
	staleClient := vc.Client

	// The session is lost without any SOAP call noticing, and the trust has
	// run out, so the next Connect on the copy verifies and logs in again.
	require.NoError(t, staleClient.Logout(ctx))
	backdateSessionTrust(vc, 2*time.Hour)
	snap := vc.Snapshot()
	require.NoError(t, snap.Connect(ctx))
	require.NotSame(t, staleClient, snap.Client, "precondition: the copy should have logged in again")
	// Logging out the dead session during that re-login fails NotAuthenticated,
	// which conservatively withholds the trust, so verify the new session once.
	require.NoError(t, snap.Connect(ctx))
	require.True(t, snap.sessionRecentlyVerified(), "precondition: the copy's new session is trusted")

	require.Same(t, staleClient, vc.Client)
	assert.False(t, vc.sessionRecentlyVerified(), "the original should not trust a session it never verified")
	require.NoError(t, vc.Connect(ctx))
	assert.NotSame(t, staleClient, vc.Client, "the original should log in again rather than keep the dead client")
	userSession, err := vc.Client.SessionManager.UserSession(ctx)
	require.NoError(t, err)
	assert.NotNil(t, userSession)
}

// TestInvalidateDoesNotWaitOnClientMutex covers the NotAuthenticated hook,
// which runs on whichever goroutine made the SOAP call, including connect()
// itself while it holds ClientMutex. Withdrawing the trust must never wait on
// that lock.
func TestInvalidateDoesNotWaitOnClientMutex(t *testing.T) {
	withSessionCheckInterval(t, time.Hour)
	ctx := context.Background()
	host, port := vcsimFor(t)
	vc := connectedVC(t, ctx, host, port)
	mrt, ok := vc.Client.Client.RoundTripper.(*MetricRoundTripper)
	require.True(t, ok, "precondition: the soap client should use MetricRoundTripper")

	vc.ClientMutex.Lock()
	done := make(chan struct{})
	go func() {
		mrt.onNotAuthenticated()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("invalidating the session trust waited on ClientMutex")
	}
	assert.False(t, vc.sessionRecentlyVerified())
	vc.ClientMutex.Unlock()
}

// TestConcurrentSnapshotsAndInvalidations is for -race: snapshots, Connects on
// the original and on snapshots, and NotAuthenticated invalidations, all at
// once.
func TestConcurrentSnapshotsAndInvalidations(t *testing.T) {
	withSessionCheckInterval(t, time.Hour)
	ctx := context.Background()
	host, port := vcsimFor(t)
	vc := connectedVC(t, ctx, host, port)
	mrt, ok := vc.Client.Client.RoundTripper.(*MetricRoundTripper)
	require.True(t, ok)

	var wg sync.WaitGroup
	errs := make(chan error, 60)
	for i := 0; i < 20; i++ {
		wg.Add(3)
		go func() {
			defer wg.Done()
			snap := vc.Snapshot()
			errs <- snap.Connect(ctx)
		}()
		go func() {
			defer wg.Done()
			errs <- vc.Connect(ctx)
		}()
		go func() {
			defer wg.Done()
			mrt.onNotAuthenticated()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

// backdateSessionTrust moves the last verification d into the past.
func backdateSessionTrust(vc *VirtualCenter, d time.Duration) {
	trust := vc.sessionTrust
	trust.mu.Lock()
	defer trust.mu.Unlock()
	trust.verifiedAt = trust.verifiedAt.Add(-d)
}
