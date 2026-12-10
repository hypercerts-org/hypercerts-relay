package jetstreamd

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/obs"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/identity"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/jcalabro/gt"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
)

// The verifier's resync budget is wired exactly as Build wires it
// (TECH-1011): rate.Every(DefaultResyncInterval) with burst 1. A DID whose
// resyncs fail must draw at most one full-repo download per interval; the
// second attempt is refused before it reaches the network. This pins the
// atmos contract the runtime's wiring and throttled-error classification
// rely on.
func TestVerifierResyncBudget_RefusesSecondWithinInterval(t *testing.T) {
	t.Parallel()

	var fetches atomic.Int32
	pds := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fetches.Add(1)
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	t.Cleanup(pds.Close)

	xc := &xrpc.Client{Host: pds.URL, Retry: gt.Some(xrpc.RetryPolicy{MaxAttempts: gt.Some(1)})}
	verifier, err := atmossync.NewVerifier(atmossync.VerifierOptions{
		Directory:   &identity.Directory{SkipHandleVerification: true},
		StateStore:  atmossync.NewMemStateStore(),
		SyncClient:  gt.Some(atmossync.NewClient(atmossync.Options{Client: xc})),
		ResyncLimit: gt.Some(rate.Every(DefaultResyncInterval)),
		ResyncBurst: gt.Some(1),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = verifier.Close() })

	did := atmos.DID("did:plc:r4qm2f33x7rwpnvio7ltljtv")
	_, err = verifier.Resync(context.Background(), did)
	_, failed := errors.AsType[*atmossync.ResyncFailedError](err)
	require.True(t, failed, "first resync reaches the PDS: %v", err)

	_, err = verifier.Resync(context.Background(), did)
	_, throttled := errors.AsType[*atmossync.ResyncRateLimitedError](err)
	require.True(t, throttled, "second resync within the interval is throttled: %v", err)
	require.Equal(t, int32(1), fetches.Load())
}

// The oracle's budget lift (Options.UnlimitedResyncs → rate.Inf) lets every
// resync through.
func TestVerifierResyncBudget_UnlimitedResyncs(t *testing.T) {
	t.Parallel()

	var fetches atomic.Int32
	pds := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fetches.Add(1)
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	t.Cleanup(pds.Close)

	xc := &xrpc.Client{Host: pds.URL, Retry: gt.Some(xrpc.RetryPolicy{MaxAttempts: gt.Some(1)})}
	verifier, err := atmossync.NewVerifier(atmossync.VerifierOptions{
		Directory:   &identity.Directory{SkipHandleVerification: true},
		StateStore:  atmossync.NewMemStateStore(),
		SyncClient:  gt.Some(atmossync.NewClient(atmossync.Options{Client: xc})),
		ResyncLimit: gt.Some(rate.Inf),
		ResyncBurst: gt.Some(1),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = verifier.Close() })

	did := atmos.DID("did:plc:r4qm2f33x7rwpnvio7ltljtv")
	for range 2 {
		_, err = verifier.Resync(context.Background(), did)
		_, failed := errors.AsType[*atmossync.ResyncFailedError](err)
		require.True(t, failed, "every resync reaches the PDS: %v", err)
	}
	require.Equal(t, int32(2), fetches.Load())
}

// The throttled counter the async-error drain increments is registered as
// jetstream_verifier_resyncs_throttled_total.
func TestVerifierMetrics_ResyncsThrottled(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	m := obs.NewVerifierMetrics(reg)
	require.Equal(t, 0.0, testutil.ToFloat64(m.ResyncsThrottled))
	m.IncResyncThrottled()
	m.IncResyncThrottled()
	require.Equal(t, 2.0, testutil.ToFloat64(m.ResyncsThrottled))

	families, err := reg.Gather()
	require.NoError(t, err)
	var names []string
	for _, f := range families {
		names = append(names, f.GetName())
	}
	require.Contains(t, names, "jetstream_verifier_resyncs_throttled_total")

	// nil-safe, like the other metric methods.
	var nilMetrics *obs.VerifierMetrics
	nilMetrics.IncResyncThrottled()
}

// effectiveResyncInterval: zero is the production default, a configured
// interval wins, and Build rejects negative values.
func TestResyncInterval_Resolution(t *testing.T) {
	t.Parallel()

	require.Equal(t, 10*time.Minute, DefaultResyncInterval)
	require.Equal(t, DefaultResyncInterval, (Options{}).effectiveResyncInterval())
	require.Equal(t, 25*time.Minute, (Options{ResyncInterval: 25 * time.Minute}).effectiveResyncInterval())
}

// Build rejects a negative resync interval before constructing anything.
func TestBuild_RejectsNegativeResyncInterval(t *testing.T) {
	t.Parallel()

	_, err := Build(context.Background(), Options{ResyncInterval: -time.Second})
	require.Error(t, err)
	require.Contains(t, err.Error(), "--resync-interval must be >= 0")
}

// The async-error drain classifies ResyncRateLimitedError by type and
// increments the counter instead of logging; this pins the errors.AsType
// contract the drain loop uses.
func TestResyncRateLimitedError_Classification(t *testing.T) {
	t.Parallel()

	err := error(&atmossync.ResyncRateLimitedError{DID: "did:plc:r4qm2f33x7rwpnvio7ltljtv"})
	_, throttled := errors.AsType[*atmossync.ResyncRateLimitedError](err)
	require.True(t, throttled)
	_, failed := errors.AsType[*atmossync.ResyncFailedError](err)
	require.False(t, failed, "a throttled resync is not a failed one")
}
