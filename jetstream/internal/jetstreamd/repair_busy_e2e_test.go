package jetstreamd

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/crypto"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/stretchr/testify/require"
)

// A busy repo keeps verifying live commits while repair downloads are in
// flight. Under PolicyError those commits advance the live chain state ahead
// of the snapshot. Repair fetches must check only the note's rev bounds, not
// the live chain state, so consecutive downloads succeed and the repair
// publishes and clears the note without regressing chain state.
func TestNeedRepairBusyRepoLiveCommitsDuringTwoDownloads(t *testing.T) {
	t.Parallel()

	env := newNeedE2EEnv(t, nil)
	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:needbusyrepo")
	repo := newVRRepo(t, did, key)
	_, _, _ = repo.commit(vrRev1, vrRec{"app.bsky.feed.post", "a"})
	broken, _, car2 := repo.commit(vrRev2, vrRec{"app.bsky.feed.post", "b"})
	liveDuringFirst, _, car3 := repo.commit(vrRev3, vrRec{"app.bsky.feed.post", "c"})
	liveDuringSecond, _, _ := repo.commit("3mmoojp7vgo2j", vrRec{"app.bsky.feed.post", "d"})
	env.addKey(t, did, key)
	require.NoError(t, env.state.SaveChain(t.Context(), did, atmossync.ChainState{
		Rev: vrRevOld, Data: cbor.ComputeCID(cbor.CodecDagCBOR, []byte("busy-stale-chain")),
	}))

	verifier := env.verifier(t, "http://relay.invalid")
	var requests atomic.Int64
	liveErrs := make(chan error, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/com.atproto.sync.getRepo" {
			http.NotFound(w, r)
			return
		}
		var body []byte
		var live *comatproto.SyncSubscribeRepos_Commit
		switch requests.Add(1) {
		case 1:
			body, live = car2, liveDuringFirst
		case 2:
			body, live = car3, liveDuringSecond
		default:
			http.Error(w, "unexpected extra download", http.StatusTooManyRequests)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		// A live commit verifies while the client is still reading this body.
		_, verifyErr := verifier.VerifyCommit(r.Context(), live)
		liveErrs <- verifyErr
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)

	// The stale chain breaks on the first live commit and books a note.
	_, err = verifier.VerifyCommit(t.Context(), broken)
	var chainBreak *atmossync.ChainBreakError
	require.ErrorAs(t, err, &chainBreak)
	note, ok := env.coord.Need(string(did))
	require.True(t, ok)
	require.Equal(t, vrRev2, note.RequiredRev)

	// Download 1: fetch-only, with live commit rev3 arriving during it.
	fetchOnly := env.fetcherFor(t, srv.URL, []string{"app.bsky.feed.post"}, nil)
	outcome, err := fetchOnly.Fetch(t.Context(), *note, note.Token)
	require.NoError(t, err)
	require.NotNil(t, outcome.Fetched)
	require.Equal(t, vrRev2, outcome.Fetched.Rev)
	require.NoError(t, <-liveErrs)
	state, err := env.state.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Equal(t, vrRev3, state.Rev, "live commit during first download advanced chain state")

	// Download 2: coordinator-backed fetch, with live commit rev4 arriving
	// during it. It still succeeds and stages rev3 even though live chain
	// state is already rev4.
	fetcher := env.fetcher(t, srv.URL, []string{"app.bsky.feed.post"})
	outcome, err = fetcher.Fetch(t.Context(), *note, note.Token)
	require.NoError(t, err)
	require.NotNil(t, outcome.Fetched)
	require.Equal(t, vrRev3, outcome.Fetched.Rev)
	require.NoError(t, <-liveErrs)
	state, err = env.state.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Equal(t, "3mmoojp7vgo2j", state.Rev, "live commit during second download advanced chain state")
	require.Equal(t, int64(2), requests.Load())

	env.waitJobPhase(t, string(did), repair.PhaseStaged)
	stop := env.startWorker(t)
	env.waitJobPhase(t, string(did), repair.PhaseComplete)
	stop()

	_, ok = env.coord.Need(string(did))
	require.False(t, ok, "repair must clear the note after publishing the snapshot")
	state, err = env.state.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Equal(t, "3mmoojp7vgo2j", state.Rev, "publish must not regress chain state past newer live commits")
}
