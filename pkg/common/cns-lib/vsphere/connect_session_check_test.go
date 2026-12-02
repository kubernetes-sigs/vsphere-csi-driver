package vsphere

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/fault"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"
)

// withSessionCheckInterval sets sessionCheckInterval for the duration of a test.
func withSessionCheckInterval(t *testing.T, d time.Duration) {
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

// TestConnectReverifiesAfterInterval covers the other side: trust expires, and
// the next Connect after that goes back to vCenter to check the session.
func TestConnectReverifiesAfterInterval(t *testing.T) {
	withSessionCheckInterval(t, time.Hour)
	ctx := context.Background()
	host, port := vcsimFor(t)
	vc := connectedVC(t, ctx, host, port)
	counter := countSOAPCalls(vc)

	// Backdate the verification past the interval.
	atomic.StoreInt64(&vc.sessionVerifiedAt, time.Now().Add(-2*time.Hour).UnixNano())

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
	vc := &VirtualCenter{ClientMutex: &sync.Mutex{}}
	before := atomic.LoadUint64(&vc.sessionInvalidations)
	vc.invalidateSessionCheck()
	vc.markSessionVerified(before)
	assert.False(t, vc.sessionRecentlyVerified(),
		"a verification that raced an invalidation should not be trusted")

	vc.markSessionVerified(atomic.LoadUint64(&vc.sessionInvalidations))
	assert.True(t, vc.sessionRecentlyVerified())
}
