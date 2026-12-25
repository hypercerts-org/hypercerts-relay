package repair

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/cbor"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/stretchr/testify/require"
)

type syncRoundTripFunc func(*http.Request) (*http.Response, error)

func (f syncRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func openSyncInterceptFixture(t *testing.T, storeOpts ...store.Option) (*Coordinator, *syncstate.PebbleStateStore) {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "meta"), nil, storeOpts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	state := syncstate.New(st)
	coord, err := Open(Config{
		Store: st, DataDir: dir, SyncStateStore: state,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	return coord, state
}

func getRepoRequest(t *testing.T, ctx context.Context, did string) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://relay.invalid/xrpc/com.atproto.sync.getRepo?did="+did, nil)
	require.NoError(t, err)
	return req
}

func TestSyncInterceptTransportBooksWithoutNetwork(t *testing.T) {
	t.Parallel()

	coord, state := openSyncInterceptFixture(t)
	const did = "did:plc:syncintercept"
	require.NoError(t, state.SaveChain(t.Context(), atmos.DID(did), atmossync.ChainState{
		Rev: "3mmoojp7vgo2g", Data: cbor.ComputeCID(cbor.CodecDagCBOR, []byte("state")),
	}))
	var baseCalls atomic.Int64
	base := syncRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		baseCalls.Add(1)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("ok")), Request: r}, nil
	})
	transport := NewSyncInterceptTransport(base, coord)

	resp, err := transport.RoundTrip(getRepoRequest(t, t.Context(), did))
	require.Nil(t, resp)
	var bookingErr *SyncBookingError
	require.ErrorAs(t, err, &bookingErr)
	var regression *atmossync.RevRegressionError
	require.ErrorAs(t, err, &regression, "sentinel unwrap must make atmos resyncRetryable false")
	require.True(t, IsBookedFailure(&atmossync.ResyncFailedError{Cause: err}))
	require.Zero(t, baseCalls.Load(), "unmarked getRepo must do no network I/O")
	need, ok := coord.Need(did)
	require.True(t, ok)
	require.Equal(t, "sync_event", need.Reason)
	require.Equal(t, "3mmoojp7vgo2g", need.AfterRev)
	require.Empty(t, need.RequiredRev)
	require.NotZero(t, need.Token)

	// A second #sync for the same DID stays one note but bumps the token
	// durably even though afterRev is unchanged.
	_, err = transport.RoundTrip(getRepoRequest(t, t.Context(), did))
	require.ErrorAs(t, err, &bookingErr)
	need2, ok := coord.Need(did)
	require.True(t, ok)
	require.Equal(t, 1, coord.NeedCount())
	require.Greater(t, need2.Token, need.Token)
	require.Equal(t, need.AfterRev, need2.AfterRev)
	require.Zero(t, baseCalls.Load())

	// Other paths pass through to the network.
	resp, err = transport.RoundTrip(mustRequest(t, http.MethodGet, "http://relay.invalid/xrpc/com.atproto.sync.listRepos"))
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, int64(1), baseCalls.Load())

	// No chain state means afterRev is empty, not guessed.
	noStateDID := "did:plc:syncinterceptnostate"
	_, err = transport.RoundTrip(getRepoRequest(t, t.Context(), noStateDID))
	require.ErrorAs(t, err, &bookingErr)
	noState, ok := coord.Need(noStateDID)
	require.True(t, ok)
	require.Empty(t, noState.AfterRev)
	require.True(t, IsBookedFailure(err))
}

func mustRequest(t *testing.T, method, url string) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, nil)
	require.NoError(t, err)
	return req
}

func TestSyncInterceptTransportBookingFailureLatches(t *testing.T) {
	t.Parallel()

	injected := errors.New("injected: sync need write failed")
	coord, state := openSyncInterceptFixture(t, store.WithFaultInjector(&store.KeyPrefixFault{
		Prefix: []byte(needKeyPrefix), Op: store.WriteOpSet, Ordinal: 1, Err: injected,
	}))
	const did = "did:plc:syncinterceptfail"
	require.NoError(t, state.SaveChain(t.Context(), atmos.DID(did), atmossync.ChainState{
		Rev: "3mmoojp7vgo2g", Data: cbor.ComputeCID(cbor.CodecDagCBOR, []byte("state")),
	}))
	var baseCalls atomic.Int64
	transport := NewSyncInterceptTransport(syncRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		baseCalls.Add(1)
		return nil, errors.New("unexpected")
	}), coord)

	_, err := transport.RoundTrip(getRepoRequest(t, t.Context(), did))
	var bookingErr *SyncBookingError
	require.ErrorAs(t, err, &bookingErr)
	require.ErrorIs(t, bookingErr.BookingErr, injected)
	require.ErrorIs(t, coord.BookingFailed(), injected)
	require.Zero(t, baseCalls.Load())
	require.Zero(t, coord.NeedCount())
}
