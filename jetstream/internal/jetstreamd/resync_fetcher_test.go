package jetstreamd

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/crypto"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/stretchr/testify/require"
)

func serveResyncCAR(t *testing.T, carBytes []byte, hits *atomic.Int64) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/com.atproto.sync.getRepo" {
			http.NotFound(w, r)
			return
		}
		if hits != nil {
			hits.Add(1)
		}
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		_, _ = w.Write(carBytes)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func serveResyncError(t *testing.T, status int, name, message string, hits *atomic.Int64) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/com.atproto.sync.getRepo" {
			http.NotFound(w, r)
			return
		}
		if hits != nil {
			hits.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": name, "message": message})
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestResyncNoteFetcherRealFetchAndProjection(t *testing.T) {
	t.Parallel()

	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:vrresyncfetch")
	repo := newVRRepo(t, did, key)
	commit, root, carBytes := repo.commit(vrRev1,
		vrRec{"app.bsky.feed.post", "selected"},
		vrRec{"app.bsky.feed.like", "unselected"},
	)
	require.NotNil(t, commit)
	var hits atomic.Int64
	srv := serveResyncCAR(t, carBytes, &hits)
	h := newVRHarness(t, vrHarnessOpts{withCoordinator: true, host: srv.URL})
	h.addKey(t, did, key.PublicKey())
	fetcher := h.fetcher(t, []string{"app.bsky.feed.post"}, 0)

	outcome, err := fetcher.Fetch(t.Context(), repair.Need{
		DID: string(did), RequiredRev: vrRev1,
	}, 42)
	require.NoError(t, err)
	require.Empty(t, outcome.Code)
	require.NotNil(t, outcome.Fetched)
	require.Equal(t, vrRev1, outcome.Fetched.Rev)
	require.Equal(t, root.String(), outcome.Fetched.DataCID)
	require.Len(t, outcome.Fetched.Ops, 2)
	require.Len(t, outcome.Fetched.Rows, 1)
	require.Equal(t, "app.bsky.feed.post", outcome.Fetched.Rows[0].Collection)
	require.Equal(t, "selected", outcome.Fetched.Rows[0].Rkey)
	require.Equal(t, vrRev1, outcome.Fetched.Rows[0].Rev)
	require.NotEmpty(t, outcome.Fetched.Rows[0].Payload)
	require.Empty(t, outcome.Fetched.Projection.Dropped)
	require.Equal(t, int64(1), hits.Load())
	state, err := h.state.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.Nil(t, state, "repair fetch must not write verifier chain state")
}

func TestResyncNoteFetcherNilCollectionsValidatesAndRetainsOps(t *testing.T) {
	t.Parallel()

	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:vrresyncnilcollections")
	repo := newVRRepo(t, did, key)
	_, _, carBytes := repo.commit(vrRev1,
		vrRec{"app.bsky.feed.post", "selected"},
		vrRec{"app.bsky.feed.like", "unselected"},
	)
	var hits atomic.Int64
	srv := serveResyncCAR(t, carBytes, &hits)
	h := newVRHarness(t, vrHarnessOpts{withCoordinator: true, host: srv.URL})
	h.addKey(t, did, key.PublicKey())
	fetcher := h.fetcher(t, nil, 0)
	outcome, err := fetcher.Fetch(t.Context(), repair.Need{DID: string(did), RequiredRev: vrRev1}, 1)
	require.NoError(t, err)
	require.NotNil(t, outcome.Fetched)
	require.Equal(t, vrRev1, outcome.Fetched.Rev)
	require.Len(t, outcome.Fetched.Ops, 2, "nil collections must retain every fetched op for staging re-projection")
	require.Empty(t, outcome.Fetched.Rows, "fetch-time pre-check emits no rows without collections")
	require.Equal(t, int64(1), hits.Load())
}

func TestResyncNoteFetcherEmptyRepoIsSuccessful(t *testing.T) {
	t.Parallel()

	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:vrresyncempty")
	repo := newVRRepo(t, did, key)
	_, root, carBytes := repo.commit(vrRev1)
	var hits atomic.Int64
	srv := serveResyncCAR(t, carBytes, &hits)
	h := newVRHarness(t, vrHarnessOpts{withCoordinator: true, host: srv.URL})
	h.addKey(t, did, key.PublicKey())
	fetcher := h.fetcher(t, []string{"app.bsky.feed.post"}, 0)
	outcome, err := fetcher.Fetch(t.Context(), repair.Need{DID: string(did), RequiredRev: vrRev1}, 1)
	require.NoError(t, err)
	require.NotNil(t, outcome.Fetched)
	require.Equal(t, vrRev1, outcome.Fetched.Rev)
	require.Equal(t, root.String(), outcome.Fetched.DataCID)
	require.NotNil(t, outcome.Fetched.Ops, "empty repo must keep a non-nil empty op slice")
	require.Empty(t, outcome.Fetched.Ops)
	require.Empty(t, outcome.Fetched.Rows)
	state, err := h.state.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.Nil(t, state, "repair fetch must not write verifier chain state")
}

func TestResyncNoteFetcherFetchesWhenChainPromotionBlocked(t *testing.T) {
	t.Parallel()

	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:vrresyncblocked")
	repo := newVRRepo(t, did, key)
	_, root, carBytes := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", "rec1"})
	var hits atomic.Int64
	srv := serveResyncCAR(t, carBytes, &hits)
	h := newVRHarness(t, vrHarnessOpts{withCoordinator: true, host: srv.URL})
	h.addKey(t, did, key.PublicKey())
	h.state.BlockChainPromotion(did)
	fetcher := h.fetcher(t, []string{"app.bsky.feed.post"}, 0)
	outcome, err := fetcher.Fetch(t.Context(), repair.Need{DID: string(did), RequiredRev: vrRev1}, 1)
	require.NoError(t, err, "a blocked DID is exactly what a repair fetch must handle")
	require.NotNil(t, outcome.Fetched)
	require.Equal(t, vrRev1, outcome.Fetched.Rev)
	require.Equal(t, root.String(), outcome.Fetched.DataCID)
	require.Len(t, outcome.Fetched.Rows, 1)
	require.Equal(t, int64(1), hits.Load())
}

func TestResyncNoteFetcherRevChecksIgnoreLiveChainState(t *testing.T) {
	t.Parallel()

	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:vrresyncrevcheck")
	repo := newVRRepo(t, did, key)
	_, _, car1 := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", "rec1"})
	var hits atomic.Int64
	var served atomic.Pointer[[]byte]
	served.Store(&car1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		_, _ = w.Write(*served.Load())
	}))
	t.Cleanup(srv.Close)
	h := newVRHarness(t, vrHarnessOpts{withCoordinator: true, host: srv.URL})
	h.addKey(t, did, key.PublicKey())
	fetcher := h.fetcher(t, []string{"app.bsky.feed.post"}, 0)

	t.Run("required rev newer than fetched", func(t *testing.T) {
		outcome, err := fetcher.Fetch(t.Context(), repair.Need{DID: string(did), RequiredRev: vrRev2}, 1)
		require.Error(t, err)
		require.Equal(t, "rev_too_old", outcome.Code)
		require.Nil(t, outcome.Fetched)
	})
	t.Run("afterRev not older than fetched", func(t *testing.T) {
		outcome, err := fetcher.Fetch(t.Context(), repair.Need{DID: string(did), AfterRev: vrRev1}, 1)
		require.Error(t, err)
		require.Equal(t, "rev_too_old", outcome.Code)
		require.Nil(t, outcome.Fetched)
	})

	require.NoError(t, h.state.SaveChain(t.Context(), did, atmossync.ChainState{
		Rev: vrRev2, Data: cbor.ComputeCID(cbor.CodecDagCBOR, []byte("newer-chain")),
	}))
	outcome, err := fetcher.Fetch(t.Context(), repair.Need{DID: string(did), RequiredRev: vrRev1}, 1)
	require.NoError(t, err)
	require.NotNil(t, outcome.Fetched)
	require.Equal(t, vrRev1, outcome.Fetched.Rev)
	require.Equal(t, int64(3), hits.Load(), "two rev_too_old fetches plus the chain-ahead fetch")
	state, err := h.state.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Equal(t, vrRev2, state.Rev, "fetch must not regress or rewrite verifier chain state")

	_, _, car3 := repo.commit(vrRev3, vrRec{"app.bsky.feed.post", "rec3"})
	served.Store(&car3)
	outcome, err = fetcher.Fetch(t.Context(), repair.Need{DID: string(did), RequiredRev: vrRev1}, 1)
	require.NoError(t, err)
	require.NotNil(t, outcome.Fetched)
	require.Equal(t, vrRev3, outcome.Fetched.Rev)
	state, err = h.state.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Equal(t, vrRev2, state.Rev, "fetch still leaves chain state to publish")
}

func TestResyncNoteFetcherErrorClassification(t *testing.T) {
	t.Parallel()

	hardCases := []struct {
		name     string
		errName  string
		message  string
		wantCode string
	}{
		{"deactivated", "RepoDeactivated", "repo deactivated", "repo_deactivated"},
		{"takendown", "RepoTakendown", "repo taken down", "repo_takendown"},
		{"suspended", "RepoSuspended", "repo suspended", "repo_suspended"},
		{"not found", "RepoNotFound", "repo not found", "repo_not_found"},
		{"generic not found", "NotFound", "Repo not found", "repo_not_found"},
	}
	for _, tc := range hardCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var hits atomic.Int64
			srv := serveResyncError(t, http.StatusBadRequest, tc.errName, tc.message, &hits)
			h := newVRHarness(t, vrHarnessOpts{withCoordinator: true, host: srv.URL})
			fetcher := h.fetcher(t, []string{"app.bsky.feed.post"}, 0)
			outcome, err := fetcher.Fetch(t.Context(), repair.Need{DID: "did:plc:vrresyncerr"}, 1)
			require.Error(t, err)
			require.Equal(t, tc.wantCode, outcome.Code)
			require.Equal(t, repair.FetchHardDelay, outcome.FixedDelay)
			require.Nil(t, outcome.Fetched)
			require.Equal(t, int64(1), hits.Load())
		})
	}

	t.Run("transport error", func(t *testing.T) {
		t.Parallel()
		h := newVRHarness(t, vrHarnessOpts{
			withCoordinator: true,
			transport: vrRoundTripFunc(func(*http.Request) (*http.Response, error) {
				return nil, errors.New("connection refused")
			}),
		})
		fetcher := h.fetcher(t, []string{"app.bsky.feed.post"}, 0)
		outcome, err := fetcher.Fetch(t.Context(), repair.Need{DID: "did:plc:vrresynctransport"}, 1)
		require.Error(t, err)
		require.Equal(t, "resync_failed", outcome.Code)
		require.Zero(t, outcome.FixedDelay)
	})

	t.Run("http 503", func(t *testing.T) {
		t.Parallel()
		var hits atomic.Int64
		srv := serveResyncError(t, http.StatusServiceUnavailable, "ServiceUnavailable", "busy", &hits)
		h := newVRHarness(t, vrHarnessOpts{withCoordinator: true, host: srv.URL})
		fetcher := h.fetcher(t, []string{"app.bsky.feed.post"}, 0)
		outcome, err := fetcher.Fetch(t.Context(), repair.Need{DID: "did:plc:vrresync503"}, 1)
		require.Error(t, err)
		require.Equal(t, "resync_failed", outcome.Code)
		require.Zero(t, outcome.FixedDelay)
	})

	t.Run("rate limited", func(t *testing.T) {
		t.Parallel()
		var hits atomic.Int64
		srv := serveResyncError(t, http.StatusTooManyRequests, "RateLimitExceeded", "slow down", &hits)
		h := newVRHarness(t, vrHarnessOpts{withCoordinator: true, host: srv.URL})
		fetcher := h.fetcher(t, []string{"app.bsky.feed.post"}, 0)
		outcome, err := fetcher.Fetch(t.Context(), repair.Need{DID: "did:plc:vrresync429"}, 1)
		require.Error(t, err)
		require.Equal(t, "rate_limited", outcome.Code)
		require.Zero(t, outcome.FixedDelay)
	})

	t.Run("timeout", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
		}))
		t.Cleanup(srv.Close)
		h := newVRHarness(t, vrHarnessOpts{
			withCoordinator: true, host: srv.URL, resyncTimeout: 50 * time.Millisecond,
		})
		fetcher := h.fetcher(t, []string{"app.bsky.feed.post"}, 50*time.Millisecond)
		outcome, err := fetcher.Fetch(t.Context(), repair.Need{DID: "did:plc:vrresynctimeout"}, 1)
		require.Error(t, err)
		require.Equal(t, "timeout", outcome.Code)
		require.Zero(t, outcome.FixedDelay)
	})
}

func TestResyncNoteFetcherPlainClientBypassesVerifierIntercept(t *testing.T) {
	t.Parallel()

	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:vrresyncmarker")
	repo := newVRRepo(t, did, key)
	_, _, carBytes := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", "rec1"})
	var hits atomic.Int64
	srv := serveResyncCAR(t, carBytes, &hits)
	h := newVRHarness(t, vrHarnessOpts{withCoordinator: true, host: srv.URL})
	h.addKey(t, did, key.PublicKey())
	fetcher := h.fetcher(t, []string{"app.bsky.feed.post"}, 0)
	outcome, err := fetcher.Fetch(t.Context(), repair.Need{DID: string(did), RequiredRev: vrRev1}, 1)
	require.NoError(t, err)
	require.NotNil(t, outcome.Fetched)
	require.Equal(t, int64(1), hits.Load(), "repair fetcher's plain client must reach getRepo")

	// The verifier's own #sync interception remains intact: a verifier Resync
	// does no network I/O and books a durable #sync need instead.
	_, err = h.verifier.Resync(t.Context(), did)
	var failed *atmossync.ResyncFailedError
	require.ErrorAs(t, err, &failed)
	var booked *repair.SyncBookingError
	require.ErrorAs(t, err, &booked)
	require.Equal(t, int64(1), hits.Load(), "verifier Resync must not reach getRepo")
	need, ok := h.coord.Need(string(did))
	require.True(t, ok, "verifier Resync must book a durable #sync need")
	require.Equal(t, "sync_event", need.Reason)
	require.Empty(t, need.AfterRev, "repair fetch must not have written chain state")
	require.Equal(t, 1, h.coord.NeedCount())
}

func TestResyncNoteFetcherRejectsWrongSignature(t *testing.T) {
	t.Parallel()

	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	wrongKey, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:vrresyncbadsig")
	repo := newVRRepo(t, did, key)
	_, _, carBytes := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", "rec1"})
	var hits atomic.Int64
	srv := serveResyncCAR(t, carBytes, &hits)
	h := newVRHarness(t, vrHarnessOpts{withCoordinator: true, host: srv.URL})
	h.addKey(t, did, wrongKey.PublicKey())
	fetcher := h.fetcher(t, []string{"app.bsky.feed.post"}, 0)
	outcome, err := fetcher.Fetch(t.Context(), repair.Need{DID: string(did), RequiredRev: vrRev1}, 1)
	require.Error(t, err)
	require.Equal(t, "signature", outcome.Code)
	require.Equal(t, repair.FetchHardDelay, outcome.FixedDelay)
	require.Nil(t, outcome.Fetched)
	require.Equal(t, int64(1), hits.Load())
}
