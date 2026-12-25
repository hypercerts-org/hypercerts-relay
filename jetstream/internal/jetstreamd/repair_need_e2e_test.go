package jetstreamd

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/obs"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/crypto"
	"github.com/jcalabro/atmos/identity"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/jcalabro/gt"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

type needE2EEnv struct {
	dir      string
	store    *store.Store
	state    *syncstate.PebbleStateStore
	policy   *selection.Manager
	history  *attribution.Manager
	writer   *ingest.Writer
	gate     *policygate.Gate
	coord    *repair.Coordinator
	resolver *vrResolver
	stopOnce sync.Once
	stopFn   func()
}

func newNeedE2EEnv(t *testing.T, mutate func(*repair.Config)) *needE2EEnv {
	t.Helper()
	return newNeedE2EEnvWithPolicy(t, []string{"app.bsky.feed.post"}, mutate)
}

func newNeedE2EEnvWithPolicy(t *testing.T, collections []string, mutate func(*repair.Config)) *needE2EEnv {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "meta"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	policy, err := selection.Open(st, collections)
	require.NoError(t, err)
	history, err := attribution.Open(st, "stream", "need-e2e-"+t.Name())
	require.NoError(t, err)
	require.NoError(t, history.EnsureInitialPolicyHistory(attribution.Policy{
		Revision: 1, Collections: collections,
	}, nil))
	state := syncstate.New(st)
	writer, err := ingest.Open(ingest.Config{
		CollectionPolicy:      policy,
		Attribution:           history,
		AttributionDomain:     "need-e2e-" + t.Name(),
		SegmentsDir:           filepath.Join(dir, "segments"),
		DataDir:               dir,
		Store:                 st,
		Logger:                slog.New(slog.NewTextHandler(io.Discard, nil)),
		ReadLogRetentionBytes: 1 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	gate := policygate.New(policy, writer, "need-e2e-"+t.Name())
	cfg := repair.Config{
		Store: st, DataDir: dir, Policy: policy,
		PolicyGate:  func() *policygate.Gate { return gate },
		Writer:      func() *ingest.Writer { return writer },
		Attribution: history, StreamID: "stream", SyncStateStore: state,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		Workers: 1, ChunkRows: 2, MaxStageBytes: 1 << 20, MaxInboxRows: 64, MaxInboxBytes: 1 << 20,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	coord, err := repair.Open(cfg)
	require.NoError(t, err)
	return &needE2EEnv{
		dir: dir, store: st, state: state, policy: policy, history: history,
		writer: writer, gate: gate, coord: coord,
		resolver: &vrResolver{docs: map[atmos.DID]*identity.DIDDocument{}},
	}
}

func (e *needE2EEnv) addKey(t *testing.T, did atmos.DID, key crypto.PrivateKey) {
	e.resolver.mu.Lock()
	e.resolver.docs[did] = vrDIDDoc(did, key.PublicKey())
	e.resolver.mu.Unlock()
}

func (e *needE2EEnv) verifier(t *testing.T, host string) *atmossync.Verifier {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	relayClient := &xrpc.Client{
		Host: host, HTTPClient: gt.Some(&http.Client{}), Retry: gt.Some(repairRetryPolicy1()),
	}
	verifier, err := newRuntimeVerifier(verifierBuildConfig{
		opts:            Options{ResyncTimeout: 2 * time.Second},
		directory:       &identity.Directory{Resolver: e.resolver},
		stateStore:      e.state,
		relayClient:     relayClient,
		repair:          e.coord,
		verifierMetrics: obs.NewVerifierMetrics(prometheus.NewRegistry()),
		verifyFailures:  newVerifyFailureLog(logger),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = verifier.Close() })
	return verifier
}

func (e *needE2EEnv) fetcher(t *testing.T, host string, collections []string) *repair.ResyncNoteFetcher {
	t.Helper()
	return e.fetcherFor(t, host, collections, e.coord)
}

func (e *needE2EEnv) fetcherFor(t *testing.T, host string, collections []string, coord *repair.Coordinator) *repair.ResyncNoteFetcher {
	t.Helper()
	syncClient := atmossync.NewClient(atmossync.Options{Client: &xrpc.Client{
		Host: host, HTTPClient: gt.Some(&http.Client{}), Retry: gt.Some(repairRetryPolicy1()),
	}})
	fetcher, err := repair.NewResyncNoteFetcher(repair.ResyncNoteFetcherConfig{
		Directory:   &identity.Directory{Resolver: e.resolver},
		SyncClient:  syncClient,
		Collections: collections,
		Coordinator: coord,
		Timeout:     2 * time.Second,
	})
	require.NoError(t, err)
	return fetcher
}

func (e *needE2EEnv) startWorker(t *testing.T) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- e.coord.Run(ctx) }()
	stop := func() {
		e.stopOnce.Do(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("coordinator worker did not stop")
			}
		})
	}
	e.stopFn = stop
	t.Cleanup(stop)
	return stop
}

func (e *needE2EEnv) waitJobPhase(t *testing.T, did string, phase repair.Phase) {
	t.Helper()
	require.Eventually(t, func() bool {
		for _, st := range e.coord.Status() {
			if st.DID == did && st.Phase == phase {
				return true
			}
		}
		return false
	}, 5*time.Second, 5*time.Millisecond)
}

func TestNeedRepairEndToEndRealFetchPublishAndClear(t *testing.T) {
	t.Parallel()

	env := newNeedE2EEnv(t, nil)
	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:needendtoend")
	repo := newVRRepo(t, did, key)
	_, root, carBytes := repo.commit(vrRev1,
		vrRec{"app.bsky.feed.post", "fresh-selected"},
		vrRec{"app.bsky.feed.like", "secret-unselected"},
	)
	srv := serveResyncCAR(t, carBytes, nil)
	env.addKey(t, did, key)
	fetcher := env.fetcher(t, srv.URL, []string{"app.bsky.feed.post"})

	require.NoError(t, env.coord.RequireRepair(string(did), "chain_break", vrRev1))
	need, ok := env.coord.Need(string(did))
	require.True(t, ok)
	outcome, err := fetcher.Fetch(t.Context(), *need, need.Token)
	require.NoError(t, err)
	require.NotNil(t, outcome.Fetched)
	env.waitJobPhase(t, string(did), repair.PhaseStaged)

	// Staging used the current policy collections: unselected rows never enter
	// the stage blob.
	stageFiles, err := filepath.Glob(filepath.Join(env.dir, "repair", "stage", "*.bin"))
	require.NoError(t, err)
	require.Len(t, stageFiles, 1)
	stageBytes, err := os.ReadFile(stageFiles[0])
	require.NoError(t, err)
	require.Contains(t, string(stageBytes), "fresh-selected")
	require.NotContains(t, string(stageBytes), "secret-unselected")
	require.NotContains(t, string(stageBytes), "app.bsky.feed.like")

	stop := env.startWorker(t)
	env.waitJobPhase(t, string(did), repair.PhaseComplete)
	stop()

	_, ok = env.coord.Need(string(did))
	require.False(t, ok, "completed repair must clear the note")
	require.NoError(t, env.writer.Flush(t.Context()))
	entries, _, ok, _ := env.writer.ReadLog().ReadFrom(1, 50)
	require.True(t, ok)
	var sawFresh, sawUnselected, sawMarker bool
	for _, entry := range entries {
		ev := entry.Event()
		if ev.DID != string(did) {
			continue
		}
		if ev.Kind.IsMaterialization() && ev.Rkey == "fresh-selected" {
			sawFresh = true
		}
		if ev.Collection == "app.bsky.feed.like" || ev.Rkey == "secret-unselected" {
			sawUnselected = true
		}
		if ev.Kind == segment.KindSync {
			sawMarker = true
		}
	}
	require.True(t, sawFresh)
	require.False(t, sawUnselected, "unselected collection must never be archived")
	require.True(t, sawMarker)
	state, err := env.state.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Equal(t, vrRev1, state.Rev)
	require.True(t, root.Equal(state.Data))
}

func TestNeedRepairBlockedDIDLiftsBlockAndNextCommitVerifies(t *testing.T) {
	t.Parallel()

	env := newNeedE2EEnv(t, nil)
	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:needunblocke2e")
	repo := newVRRepo(t, did, key)
	_, root1, car1 := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", "first"})
	nextCommit, _, _ := repo.commit(vrRev2, vrRec{"app.bsky.feed.post", "second"})
	srv := serveResyncCAR(t, car1, nil)
	env.addKey(t, did, key)
	verifier := env.verifier(t, srv.URL)
	fetcher := env.fetcher(t, srv.URL, []string{"app.bsky.feed.post"})

	env.state.BlockChainPromotion(did)
	require.True(t, env.state.IsChainPromotionBlocked(did))
	require.NoError(t, env.coord.RequireRepair(string(did), "chain_break", vrRev1))
	need, _ := env.coord.Need(string(did))
	outcome, err := fetcher.Fetch(t.Context(), *need, need.Token)
	require.NoError(t, err)
	require.NotNil(t, outcome.Fetched)
	env.waitJobPhase(t, string(did), repair.PhaseStaged)
	stop := env.startWorker(t)
	env.waitJobPhase(t, string(did), repair.PhaseComplete)
	stop()

	require.False(t, env.state.IsChainPromotionBlocked(did), "durable publish must lift the promotion block")
	state, err := env.state.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Equal(t, vrRev1, state.Rev)
	require.True(t, root1.Equal(state.Data))
	_, ok := env.coord.Need(string(did))
	require.False(t, ok)

	// The next live commit chains on the published state and verifies without
	// a chain break.
	ops, err := verifier.VerifyCommit(t.Context(), nextCommit)
	require.NoError(t, err)
	require.Len(t, ops, 1)
	require.Equal(t, "second", string(ops[0].RKey))
	require.Zero(t, verifier.Stats().ChainBreaks)
}

func TestNeedRepairFetcherExistingGateDropsDataAndKeepsNote(t *testing.T) {
	t.Parallel()

	env := newNeedE2EEnv(t, nil)
	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:needexistinggate")
	repo := newVRRepo(t, did, key)
	_, _, carBytes := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", "fresh"})
	srv := serveResyncCAR(t, carBytes, nil)
	env.addKey(t, did, key)
	fetcher := env.fetcher(t, srv.URL, []string{"app.bsky.feed.post"})

	require.NoError(t, env.coord.RequireRepair(string(did), "chain_break", vrRev1))
	note, _ := env.coord.Need(string(did))
	marker, err := (&comatproto.SyncSubscribeRepos_Sync{DID: string(did), Rev: vrRev1, Time: "2026-05-21T00:00:00Z"}).MarshalCBOR()
	require.NoError(t, err)
	handled, err := env.coord.InterceptRepairNeed(t.Context(), repair.ResyncRequest{
		DID: string(did), Rev: vrRev1, EnvelopePayload: marker,
		Source: "test", Reason: "existing", UnblockChain: true,
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{Kind: segment.KindCreateResync, DID: string(did), Rev: vrRev1, Collection: "app.bsky.feed.post", Rkey: "first", Payload: []byte(`{"v":0}`)})
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
	before := env.coord.Status()[0]

	outcome, err := fetcher.Fetch(t.Context(), *note, note.Token)
	require.NoError(t, err, "existing gate must return success so the note is rescheduled")
	require.Nil(t, outcome.Fetched, "fetched data must be dropped when a gate already exists")
	status := env.coord.Status()
	require.Len(t, status, 1)
	require.Equal(t, before.Generation, status[0].Generation, "must not stage a second job")
	require.Equal(t, 0, status[0].InboxRows, "must not enter the MarkerCursor-0 inbox path")
	kept, ok := env.coord.Need(string(did))
	require.True(t, ok)
	require.Equal(t, note.Token, kept.Token)
}
