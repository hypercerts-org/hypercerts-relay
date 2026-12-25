package jetstreamd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/ingest/live"
	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/lifecycle"
	"github.com/bluesky-social/jetstream/internal/obs"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/coder/websocket"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/api/lextypes"
	"github.com/jcalabro/atmos/car"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/crypto"
	"github.com/jcalabro/atmos/identity"
	"github.com/jcalabro/atmos/mst"
	atmosrepo "github.com/jcalabro/atmos/repo"
	"github.com/jcalabro/atmos/streaming"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/jcalabro/gt"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

const (
	vrRevOld = "3mmoojp7vgo2a"
	vrRev1   = "3mmoojp7vgo2g"
	vrRev2   = "3mmoojp7vgo2h"
	vrRev3   = "3mmoojp7vgo2i"
)

type vrResolver struct {
	mu   sync.Mutex
	docs map[atmos.DID]*identity.DIDDocument
}

func (r *vrResolver) ResolveDID(_ context.Context, did atmos.DID) (*identity.DIDDocument, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	doc, ok := r.docs[did]
	if !ok {
		return nil, fmt.Errorf("vrResolver: not found: %s", did)
	}
	return doc, nil
}

func (r *vrResolver) ResolveHandle(context.Context, atmos.Handle) (atmos.DID, error) {
	return "", fmt.Errorf("vrResolver: ResolveHandle not implemented")
}

func vrDIDDoc(did atmos.DID, key crypto.PublicKey) *identity.DIDDocument {
	return &identity.DIDDocument{
		ID: string(did),
		VerificationMethod: []identity.VerificationMethod{{
			ID:                 string(did) + "#atproto",
			Type:               "Multikey",
			Controller:         string(did),
			PublicKeyMultibase: key.Multibase(),
		}},
	}
}

type vrRec struct{ Coll, Rkey string }

type vrRepo struct {
	t    *testing.T
	did  atmos.DID
	key  crypto.PrivateKey
	mem  *mst.MemBlockStore
	repo *atmosrepo.Repo
	root cbor.CID
}

func newVRRepo(t *testing.T, did atmos.DID, key crypto.PrivateKey) *vrRepo {
	t.Helper()
	mem := mst.NewMemBlockStore()
	repo := &atmosrepo.Repo{DID: did, Clock: atmos.NewTIDClock(0), Store: mem, Tree: mst.NewTree(mem)}
	root, err := repo.Tree.WriteBlocks(repo.Store)
	require.NoError(t, err)
	return &vrRepo{t: t, did: did, key: key, mem: mem, repo: repo, root: root}
}

func (r *vrRepo) commit(rev string, recs ...vrRec) (*comatproto.SyncSubscribeRepos_Commit, cbor.CID, []byte) {
	r.t.Helper()
	prev := r.root
	ops := make([]comatproto.SyncSubscribeRepos_RepoOp, 0, len(recs))
	for i, rec := range recs {
		require.NoError(r.t, r.repo.Create(rec.Coll, rec.Rkey, map[string]any{"v": i}))
		cid, _, err := r.repo.Get(rec.Coll, rec.Rkey)
		require.NoError(r.t, err)
		ops = append(ops, comatproto.SyncSubscribeRepos_RepoOp{
			Action: "create", Path: rec.Coll + "/" + rec.Rkey,
			CID: gt.Some(lextypes.LexCIDLink{Link: cid.String()}),
		})
	}
	root, err := r.repo.Tree.WriteBlocks(r.repo.Store)
	require.NoError(r.t, err)
	r.root = root

	inner := &atmosrepo.Commit{DID: string(r.did), Version: atmossync.CommitVersion, Data: root, Rev: rev, Prev: &prev}
	require.NoError(r.t, inner.Sign(r.key))
	commitBytes, err := inner.EncodeCBOR()
	require.NoError(r.t, err)
	commitCID := cbor.ComputeCID(cbor.CodecDagCBOR, commitBytes)
	require.NoError(r.t, r.repo.Store.PutBlock(commitCID, commitBytes))

	var carBuf bytes.Buffer
	cw, err := car.NewWriter(&carBuf, []cbor.CID{commitCID})
	require.NoError(r.t, err)
	for cid, data := range r.mem.All() {
		require.NoError(r.t, cw.WriteBlock(cid, data))
	}
	carBytes := carBuf.Bytes()
	ev := &comatproto.SyncSubscribeRepos_Commit{
		Repo:     string(r.did),
		Rev:      rev,
		Commit:   lextypes.LexCIDLink{Link: commitCID.String()},
		PrevData: gt.Some(lextypes.LexCIDLink{Link: prev.String()}),
		Blocks:   carBytes,
		Ops:      ops,
		Time:     "2026-05-21T00:00:00Z",
	}
	return ev, root, carBytes
}

type vrHarness struct {
	store      *store.Store
	state      *syncstate.PebbleStateStore
	coord      *repair.Coordinator
	verifier   *atmossync.Verifier
	resolver   *vrResolver
	xrpcClient *xrpc.Client
}

type vrHarnessOpts struct {
	withCoordinator bool
	transport       http.RoundTripper
	host            string
	resyncTimeout   time.Duration
	resyncWorkers   int
}

func newVRHarness(t *testing.T, opts vrHarnessOpts) *vrHarness {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "meta"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	state := syncstate.New(st)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	httpClient := &http.Client{Transport: opts.transport}
	if opts.transport == nil {
		httpClient = &http.Client{}
	}
	host := opts.host
	if host == "" {
		host = "http://relay.invalid"
	}
	xrpcClient := &xrpc.Client{
		Host:       host,
		HTTPClient: gt.Some(httpClient),
		Retry:      gt.Some(repairRetryPolicy1()),
	}

	var coord *repair.Coordinator
	if opts.withCoordinator {
		coord, err = repair.Open(repair.Config{
			Store: st, DataDir: dir, SyncStateStore: state,
			Logger: logger,
		})
		require.NoError(t, err)
	}
	resolver := &vrResolver{docs: map[atmos.DID]*identity.DIDDocument{}}
	verifier, err := newRuntimeVerifier(verifierBuildConfig{
		opts:            Options{ResyncTimeout: opts.resyncTimeout, ResyncWorkers: opts.resyncWorkers},
		directory:       &identity.Directory{Resolver: resolver},
		stateStore:      state,
		relayClient:     xrpcClient,
		repair:          coord,
		verifierMetrics: obs.NewVerifierMetrics(prometheus.NewRegistry()),
		verifyFailures:  newVerifyFailureLog(logger),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = verifier.Close() })
	return &vrHarness{store: st, state: state, coord: coord, verifier: verifier, resolver: resolver, xrpcClient: xrpcClient}
}

func (h *vrHarness) fetcher(t *testing.T, collections []string, timeout time.Duration) *repair.ResyncNoteFetcher {
	t.Helper()
	fetcher, err := repair.NewResyncNoteFetcher(repair.ResyncNoteFetcherConfig{
		Directory:   &identity.Directory{Resolver: h.resolver},
		SyncClient:  atmossync.NewClient(atmossync.Options{Client: h.xrpcClient}),
		Collections: collections,
		Timeout:     timeout,
	})
	require.NoError(t, err)
	return fetcher
}

func (h *vrHarness) addKey(t *testing.T, did atmos.DID, key crypto.PublicKey) {
	h.resolver.mu.Lock()
	h.resolver.docs[did] = vrDIDDoc(did, key)
	h.resolver.mu.Unlock()
}

func (h *vrHarness) seedStale(t *testing.T, did atmos.DID) {
	t.Helper()
	stale := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("stale-state"))
	require.NoError(t, h.state.SaveChain(t.Context(), did, atmossync.ChainState{Rev: vrRevOld, Data: stale}))
}

func repairRetryPolicy1() xrpc.RetryPolicy {
	return xrpc.RetryPolicy{MaxAttempts: gt.Some(1)}
}

type vrRoundTripFunc func(*http.Request) (*http.Response, error)

func (f vrRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestRuntimeVerifierCoordinatorBooksAndMergesChainBreaks(t *testing.T) {
	t.Parallel()

	h := newVRHarness(t, vrHarnessOpts{withCoordinator: true})
	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:vrbookrepeat")
	h.addKey(t, did, key.PublicKey())
	h.seedStale(t, did)

	repo := newVRRepo(t, did, key)
	first, _, _ := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", "rec1"})
	_, err = h.verifier.VerifyCommit(t.Context(), first)
	var cbErr *atmossync.ChainBreakError
	require.ErrorAs(t, err, &cbErr)

	need, ok := h.coord.Need(string(did))
	require.True(t, ok)
	require.Equal(t, "chain_break", need.Reason)
	require.Equal(t, vrRev1, need.RequiredRev)
	require.NotZero(t, need.Token)
	require.Equal(t, 1, h.coord.NeedCount())
	firstToken := need.Token

	// A second chain break for the same DID merges into the same note.
	otherRepo := newVRRepo(t, did, key)
	second, _, _ := otherRepo.commit(vrRev2, vrRec{"app.bsky.feed.post", "rec2"})
	_, err = h.verifier.VerifyCommit(t.Context(), second)
	require.ErrorAs(t, err, &cbErr)

	merged, ok := h.coord.Need(string(did))
	require.True(t, ok)
	require.Equal(t, 1, h.coord.NeedCount(), "repeated breaks for one DID must merge into one note")
	require.Equal(t, "chain_break", merged.Reason)
	require.Equal(t, vrRev2, merged.RequiredRev)
	require.Greater(t, merged.Token, firstToken)
	require.Equal(t, need.CreatedAt, merged.CreatedAt)
	require.EqualValues(t, 2, h.verifier.Stats().ChainBreaks)
}

func TestRuntimeVerifierCoordinatorBooksNothingForIneligibleErrors(t *testing.T) {
	t.Parallel()

	h := newVRHarness(t, vrHarnessOpts{withCoordinator: true})

	t.Run("future rev", func(t *testing.T) {
		did := atmos.DID("did:plc:vrfuture")
		futureRev := string(atmos.NewTIDFromTime(time.Now().Add(time.Hour), 0))
		_, err := h.verifier.VerifyCommit(t.Context(), &comatproto.SyncSubscribeRepos_Commit{Repo: string(did), Rev: futureRev})
		var frErr *atmossync.FutureRevError
		require.ErrorAs(t, err, &frErr)
		_, ok := h.coord.Need(string(did))
		require.False(t, ok)
	})

	t.Run("invalid rev", func(t *testing.T) {
		did := atmos.DID("did:plc:vrinvalidrev")
		_, err := h.verifier.VerifyCommit(t.Context(), &comatproto.SyncSubscribeRepos_Commit{Repo: string(did), Rev: "not-a-tid"})
		var irErr *atmossync.InvalidRevError
		require.ErrorAs(t, err, &irErr)
		_, ok := h.coord.Need(string(did))
		require.False(t, ok)
	})

	t.Run("signature", func(t *testing.T) {
		did := atmos.DID("did:plc:vrsignature")
		signingKey, err := crypto.GenerateP256()
		require.NoError(t, err)
		wrongKey, err := crypto.GenerateP256()
		require.NoError(t, err)
		h.addKey(t, did, wrongKey.PublicKey())
		repo := newVRRepo(t, did, signingKey)
		commit, _, _ := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", "rec1"})
		_, err = h.verifier.VerifyCommit(t.Context(), commit)
		var sigErr *atmossync.SignatureError
		require.ErrorAs(t, err, &sigErr)
		_, ok := h.coord.Need(string(did))
		require.False(t, ok)
	})

	require.Zero(t, h.coord.NeedCount(), "ineligible failures must never book notes")
	require.NoError(t, h.coord.BookingFailed())
}

func TestRuntimeVerifierSelectionOffKeepsPolicyResync(t *testing.T) {
	t.Parallel()

	var getRepoCalls atomic.Int64
	transport := vrRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/xrpc/com.atproto.sync.getRepo" {
			getRepoCalls.Add(1)
		}
		return nil, fmt.Errorf("fixture network error for %s", r.URL)
	})
	h := newVRHarness(t, vrHarnessOpts{withCoordinator: false, transport: transport})
	require.Nil(t, h.coord)
	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:vrselectionoff")
	h.addKey(t, did, key.PublicKey())
	h.seedStale(t, did)
	repo := newVRRepo(t, did, key)
	broken, _, _ := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", "rec1"})
	ops, err := h.verifier.VerifyCommit(t.Context(), broken)
	require.NoError(t, err, "PolicyResync queues a transparent resync instead of returning the chain break")
	require.Nil(t, ops)
	require.Eventually(t, func() bool { return getRepoCalls.Load() >= 1 }, 3*time.Second, 5*time.Millisecond,
		"selection-off verifier must keep atmos PolicyResync and attempt the getRepo fetch")
}

func TestRuntimeVerifierSelectionOffKeepsAtmos32WorkersRegardlessOfOption(t *testing.T) {
	t.Parallel()

	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseAll)
	started := make(chan struct{}, 8)
	var startedCount atomic.Int64
	transport := vrRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/xrpc/com.atproto.sync.getRepo" {
			startedCount.Add(1)
			select {
			case started <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}
		return nil, fmt.Errorf("fixture blocked getRepo")
	})
	h := newVRHarness(t, vrHarnessOpts{withCoordinator: false, transport: transport, resyncWorkers: 4})
	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	for i := 0; i < 5; i++ {
		did := atmos.DID(fmt.Sprintf("did:plc:vrselectionpool%02d", i))
		h.addKey(t, did, key.PublicKey())
		h.seedStale(t, did)
		repo := newVRRepo(t, did, key)
		broken, _, _ := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", fmt.Sprintf("rec%d", i)})
		ops, verifyErr := h.verifier.VerifyCommit(t.Context(), broken)
		require.NoError(t, verifyErr)
		require.Nil(t, ops)
	}
	for i := 0; i < 5; i++ {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d concurrent getRepo calls started with --resync-workers=4; selection-off must keep atmos's 32-worker pool", startedCount.Load())
		}
	}
	releaseAll()
}

func TestRuntimeVerifierCoordinatorPolicyErrorSkipsAsyncFetch(t *testing.T) {
	t.Parallel()

	var getRepoCalls atomic.Int64
	transport := vrRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		getRepoCalls.Add(1)
		return nil, fmt.Errorf("unexpected fetch %s", r.URL)
	})
	h := newVRHarness(t, vrHarnessOpts{withCoordinator: true, transport: transport})
	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:vrpolicyerror")
	h.addKey(t, did, key.PublicKey())
	h.seedStale(t, did)
	repo := newVRRepo(t, did, key)
	broken, _, _ := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", "rec1"})
	_, err = h.verifier.VerifyCommit(t.Context(), broken)
	var cbErr *atmossync.ChainBreakError
	require.ErrorAs(t, err, &cbErr)
	time.Sleep(30 * time.Millisecond)
	require.Zero(t, getRepoCalls.Load(), "coordinator mode must not enqueue atmos async resync")
}

func TestRuntimeVerifierSyncInterceptBooksWithoutNetwork(t *testing.T) {
	t.Parallel()

	var networkCalls atomic.Int64
	h := newVRHarness(t, vrHarnessOpts{
		withCoordinator: true,
		transport: vrRoundTripFunc(func(r *http.Request) (*http.Response, error) {
			networkCalls.Add(1)
			return nil, fmt.Errorf("unexpected network fetch %s", r.URL)
		}),
	})
	did := atmos.DID("did:plc:vrsyncintercept")
	require.NoError(t, h.state.SaveChain(t.Context(), did, atmossync.ChainState{
		Rev: vrRev1, Data: cbor.ComputeCID(cbor.CodecDagCBOR, []byte("sync-state")),
	}))
	syncEvt := &comatproto.SyncSubscribeRepos_Sync{
		DID: string(did), Rev: vrRev2, Seq: 42, Time: "2026-05-21T00:00:00Z",
	}

	_, err := h.verifier.VerifySync(t.Context(), syncEvt)
	var failed *atmossync.ResyncFailedError
	require.ErrorAs(t, err, &failed)
	var booked *repair.SyncBookingError
	require.ErrorAs(t, err, &booked)
	var regression *atmossync.RevRegressionError
	require.ErrorAs(t, err, &regression)

	need, ok := h.coord.Need(string(did))
	require.True(t, ok)
	require.Equal(t, "sync_event", need.Reason)
	require.Equal(t, vrRev1, need.AfterRev)
	require.Empty(t, need.RequiredRev)
	require.NotZero(t, need.Token)
	require.Equal(t, 1, h.coord.NeedCount())
	require.Zero(t, networkCalls.Load(), "#sync interception must not perform a network fetch")

	_, err = h.verifier.VerifySync(t.Context(), syncEvt)
	require.ErrorAs(t, err, &failed)
	need2, ok := h.coord.Need(string(did))
	require.True(t, ok)
	require.Equal(t, 1, h.coord.NeedCount(), "repeated #sync keeps one note per DID")
	require.Greater(t, need2.Token, need.Token, "each #sync booking must bump the token")
	require.Equal(t, vrRev1, need2.AfterRev)

	time.Sleep(30 * time.Millisecond)
	require.Zero(t, networkCalls.Load(), "atmos async queue must not fetch behind the intercept")
	select {
	case asyncErr := <-h.verifier.AsyncErrors():
		t.Fatalf("unexpected async verifier error: %v", asyncErr)
	default:
	}
}

func vrEncodeFrame(t *testing.T, typ string, body []byte) []byte {
	t.Helper()
	hdr := cbor.AppendMapHeader(nil, 2)
	hdr = append(hdr, cbor.AppendTextKey(nil, "op")...)
	hdr = cbor.AppendInt(hdr, 1)
	hdr = append(hdr, cbor.AppendTextKey(nil, "t")...)
	hdr = cbor.AppendText(hdr, typ)
	return append(hdr, body...)
}

func vrCommitFrame(t *testing.T, commit *comatproto.SyncSubscribeRepos_Commit) []byte {
	t.Helper()
	body, err := commit.MarshalCBOR()
	require.NoError(t, err)
	return vrEncodeFrame(t, "#commit", body)
}

func vrIdentityFrame(t *testing.T, did string, seq int64) []byte {
	t.Helper()
	body, err := (&comatproto.SyncSubscribeRepos_Identity{
		DID: did, Handle: gt.Some("h.test"), Seq: seq, Time: "2026-05-21T00:00:00Z",
	}).MarshalCBOR()
	require.NoError(t, err)
	return vrEncodeFrame(t, "#identity", body)
}

type vrConn struct {
	frames chan []byte
	closed chan struct{}
	once   sync.Once
}

func newVRConn(frames ...[]byte) *vrConn {
	c := &vrConn{frames: make(chan []byte, len(frames)), closed: make(chan struct{})}
	for _, f := range frames {
		c.frames <- f
	}
	return c
}

func (c *vrConn) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	select {
	case f := <-c.frames:
		return websocket.MessageBinary, f, nil
	case <-c.closed:
		return 0, nil, io.EOF
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	}
}

func (c *vrConn) Close(websocket.StatusCode, string) error { c.closeOnce(); return nil }
func (c *vrConn) CloseNow() error                          { c.closeOnce(); return nil }
func (c *vrConn) SetReadLimit(int64)                       {}
func (c *vrConn) Subprotocol() string                      { return "" }
func (c *vrConn) closeOnce()                               { c.once.Do(func() { close(c.closed) }) }

func prepareSteadyDataDir(t *testing.T, dataDir string, seed func(*store.Store)) {
	t.Helper()
	st, err := store.Open(dataDir, nil)
	require.NoError(t, err)
	require.NoError(t, lifecycle.WritePhase(st, lifecycle.PhaseSteadyState, time.Now().UTC()))
	if seed != nil {
		seed(st)
	}
	require.NoError(t, st.Close())
}

func steadyCollectionOptions(t *testing.T, dataDir string, frames ...[]byte) Options {
	t.Helper()
	conn := newVRConn(frames...)
	opts := testOptions(t)
	opts.DataDir = dataDir
	opts.Headless = true
	opts.RelayURL = "http://relay.invalid"
	opts.CollectionSelection = true
	opts.InitialCollections = []string{"app.bsky.feed.post"}
	opts.LogOutput = io.Discard
	opts.LiveDial = func(context.Context, string, streaming.DialConfig) (streaming.Conn, *http.Response, error) {
		return conn, nil, nil
	}
	return opts
}

func TestRuntimeLiveRepairBookingStorm500(t *testing.T) {
	t.Parallel()

	const didCount = 500
	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	dataDir := t.TempDir()
	stale := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("stale-state"))
	dids := make([]string, didCount)
	for i := range dids {
		dids[i] = fmt.Sprintf("did:plc:vrstom%04d", i)
	}
	prepareSteadyDataDir(t, dataDir, func(st *store.Store) {
		ss := syncstate.New(st)
		for _, did := range dids {
			require.NoError(t, ss.SaveChain(t.Context(), atmos.DID(did), atmossync.ChainState{Rev: vrRevOld, Data: stale}))
			ss.PromoteChain(atmos.DID(did), vrRevOld)
		}
		require.NoError(t, ss.Flush())
	})

	frames := make([][]byte, 0, didCount+1)
	for i, did := range dids {
		repo := newVRRepo(t, atmos.DID(did), key)
		commit, _, _ := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", fmt.Sprintf("rec%d", i)})
		commit.Seq = int64(i + 1)
		frames = append(frames, vrCommitFrame(t, commit))
	}
	const healthyDID = "did:plc:vrhealthy"
	const healthySeq = int64(didCount + 1)
	frames = append(frames, vrIdentityFrame(t, healthyDID, healthySeq))

	var dialNS atomic.Int64
	conn := newVRConn(frames...)
	opts := testOptions(t)
	opts.DataDir = dataDir
	opts.Headless = true
	opts.RelayURL = "http://relay.invalid"
	opts.CollectionSelection = true
	opts.InitialCollections = []string{"app.bsky.feed.post"}
	opts.LogOutput = io.Discard
	opts.LiveDial = func(context.Context, string, streaming.DialConfig) (streaming.Conn, *http.Response, error) {
		dialNS.CompareAndSwap(0, time.Now().UnixNano())
		return conn, nil, nil
	}
	healthyCh := make(chan struct{})
	var healthyOnce sync.Once
	opts.OnSteadyStateEvent = func(ev *segment.Event) {
		if ev.Kind == segment.KindIdentity && ev.DID == healthyDID {
			healthyOnce.Do(func() { close(healthyCh) })
		}
	}

	rt, err := Build(t.Context(), opts)
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- rt.Run(runCtx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Errorf("runtime did not stop during cleanup")
		}
		_ = rt.Close(context.Background())
	})
	readyCtx, cancelReady := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancelReady()
	require.NoError(t, rt.WaitSteadyState(readyCtx))

	var healthyAt time.Time
	select {
	case <-healthyCh:
		healthyAt = time.Now()
	case err := <-done:
		t.Fatalf("runtime exited before healthy event: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("healthy event not delivered quickly behind 500 broken repos")
	}
	require.Eventually(t, func() bool { return rt.repair.NeedCount() == didCount }, 5*time.Second, 5*time.Millisecond,
		"all 500 broken repos must be booked; got %d", rt.repair.NeedCount())
	allAt := time.Now()
	dialAt := time.Unix(0, dialNS.Load())
	healthyDelay := healthyAt.Sub(dialAt)
	bookedAll := allAt.Sub(dialAt)
	require.Less(t, healthyDelay, 5*time.Second)
	require.Less(t, bookedAll, 5*time.Second)
	for _, did := range dids {
		need, ok := rt.repair.Need(string(did2DID(did)))
		require.True(t, ok, "missing need for %s", did)
		require.Equal(t, vrRev1, need.RequiredRev)
		require.Equal(t, "chain_break", need.Reason)
	}
	t.Logf("on-disk Pebble store %s: 500 broken repos booked in %s (avg %s/record); healthy event delivered after %s",
		filepath.Join(dataDir, "meta.pebble"), bookedAll.Round(time.Millisecond),
		(bookedAll / didCount).Round(time.Microsecond), healthyDelay.Round(time.Millisecond))
}

func did2DID(s string) atmos.DID { return atmos.DID(s) }

func TestRuntimeLiveRepairBookingFailureStopsAndKeepsCursor(t *testing.T) {
	t.Parallel()

	injected := errors.New("injected: runtime repair need write failed")
	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:vrbookingfail")
	dataDir := t.TempDir()
	stale := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("stale-state"))
	prepareSteadyDataDir(t, dataDir, func(st *store.Store) {
		require.NoError(t, live.SaveUpstreamCursor(st, live.CursorKey, 5))
		ss := syncstate.New(st)
		require.NoError(t, ss.SaveChain(t.Context(), did, atmossync.ChainState{Rev: vrRevOld, Data: stale}))
		ss.PromoteChain(did, vrRevOld)
		require.NoError(t, ss.Flush())
	})
	repo := newVRRepo(t, did, key)
	broken, _, _ := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", "rec1"})
	broken.Seq = 6
	opts := steadyCollectionOptions(t, dataDir, vrCommitFrame(t, broken))
	opts.StoreFaultInjector = &store.KeyPrefixFault{
		Prefix: []byte("hypercerts/repair/need/"), Op: store.WriteOpSet, Ordinal: 1, Err: injected,
	}

	rt, err := Build(t.Context(), opts)
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- rt.Run(runCtx) }()
	select {
	case runErr := <-done:
		require.Error(t, runErr)
		require.ErrorContains(t, runErr, injected.Error())
		require.ErrorContains(t, runErr, "book durable repair note")
		// Verify before Close: the cursor stayed at the last safe value even
		// though a healthy stream-stop path ran on an otherwise idle stream.
		cursor, err := live.LoadUpstreamCursor(rt.metaStore, live.CursorKey)
		require.NoError(t, err)
		require.Equal(t, int64(5), cursor, "cursor must not pass the failed event")
		require.ErrorIs(t, rt.repair.BookingFailed(), injected)
		require.Zero(t, rt.repair.NeedCount())
		require.NoError(t, rt.Close(context.Background()))
	case <-time.After(5 * time.Second):
		cancel()
		<-done
		_ = rt.Close(context.Background())
		t.Fatal("runtime did not stop on an idle stream after booking failure")
	}
}

type vrSwitchFault struct {
	armed atomic.Bool
	err   error
}

func (f *vrSwitchFault) BeforeWrite(op store.WriteOp, keys [][]byte) error {
	if !f.armed.Load() || op != store.WriteOpSet {
		return nil
	}
	for _, key := range keys {
		if strings.HasPrefix(string(key), "hypercerts/repair/need/") {
			return f.err
		}
	}
	return nil
}

func TestRuntimeLiveRepairFailedBookingKeepsChainBehindReplayedEvent(t *testing.T) {
	t.Parallel()

	injected := errors.New("injected: failed booking at R")
	fault := &vrSwitchFault{err: injected}
	fault.armed.Store(true)
	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:vrchainleak")
	stale := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("stale-state"))
	dataDir := t.TempDir()
	st, err := store.Open(dataDir, nil, store.WithFaultInjector(fault))
	require.NoError(t, err)
	state := syncstate.New(st)
	require.NoError(t, live.SaveUpstreamCursor(st, live.CursorKey, 5))
	require.NoError(t, state.SaveChain(t.Context(), did, atmossync.ChainState{Rev: vrRevOld, Data: stale}))
	state.PromoteChain(did, vrRevOld)
	require.NoError(t, state.Flush())

	coord, err := repair.Open(repair.Config{
		Store: st, DataDir: dataDir, SyncStateStore: state,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	resolver := &vrResolver{docs: map[atmos.DID]*identity.DIDDocument{}}
	resolver.docs[did] = vrDIDDoc(did, key.PublicKey())
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	makeVerifier := func() *atmossync.Verifier {
		v, buildErr := newRuntimeVerifier(verifierBuildConfig{
			opts:            Options{},
			directory:       &identity.Directory{Resolver: resolver},
			stateStore:      state,
			relayClient:     &xrpc.Client{Host: "http://relay.invalid", HTTPClient: gt.Some(&http.Client{}), Retry: gt.Some(repairRetryPolicy1())},
			repair:          coord,
			verifierMetrics: obs.NewVerifierMetrics(prometheus.NewRegistry()),
			verifyFailures:  newVerifyFailureLog(logger),
		})
		require.NoError(t, buildErr)
		return v
	}
	verifier := makeVerifier()
	defer func() { _ = verifier.Close() }()

	consumer, err := live.Open(live.Config{
		SegmentsDir: filepath.Join(dataDir, "segments"), Store: st,
		SeqKey: live.SteadySeqKey, CursorKey: live.CursorKey,
		RelayURL: "https://example.invalid", DataDir: dataDir,
		Logger: logger, Verifier: verifier, Repair: coord, SyncStateStore: state,
	})
	require.NoError(t, err)

	repo := newVRRepo(t, did, key)
	brokenR, rootR, _ := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", "rec1"})
	brokenR.Seq = 6
	goodR2, _, _ := repo.commit(vrRev2, vrRec{"app.bsky.feed.post", "rec2"})
	goodR2.Seq = 7

	// Booking at R fails and latches.
	_, err = verifier.VerifyCommit(t.Context(), brokenR)
	var cbErr *atmossync.ChainBreakError
	require.ErrorAs(t, err, &cbErr)
	require.ErrorIs(t, coord.BookingFailed(), injected)
	require.NotNil(t, rootR)

	// Without BlockChainPromotion, the verifier would verify R2 on top of the
	// pending R state and the consumer would archive it, promoting chain state
	// R2. With the fix R2 must chain-break instead and never be promoted.
	r2Ops, r2Err := verifier.VerifyCommit(t.Context(), goodR2)
	if r2Err == nil {
		// Reproduce the pre-fix leak: R2 verified on top of pending R and gets
		// archived/promoted through the consumer's real writer before Close.
		require.NotEmpty(t, r2Ops)
		row := segment.Event{Kind: segment.KindCreate, DID: string(did), Rev: vrRev2, Collection: "app.bsky.feed.post", Rkey: "rec2", Payload: []byte(`{"v":0}`)}
		require.NoError(t, consumer.Writer().Append(t.Context(), &row))
		state.PromoteChain(did, vrRev2)
	} else {
		var r2Break *atmossync.ChainBreakError
		require.ErrorAs(t, r2Err, &r2Break, "chain state must not advance past the failed booking")
	}
	require.NoError(t, consumer.Close())
	require.NoError(t, st.Close())

	// Reopen the same store without the booking fault: the persisted cursor is
	// still 5, so the failed event at seq 6 is replayed and must break again
	// and book a note (instead of being dropped as a rev replay).
	reopened, err := store.Open(dataDir, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	cursor, err := live.LoadUpstreamCursor(reopened, live.CursorKey)
	require.NoError(t, err)
	require.Equal(t, int64(5), cursor)
	reopenedState := syncstate.New(reopened)
	fault.armed.Store(false)
	reopenedCoord, err := repair.Open(repair.Config{
		Store: reopened, DataDir: dataDir, SyncStateStore: reopenedState,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	reopenedVerifier, err := newRuntimeVerifier(verifierBuildConfig{
		opts:            Options{},
		directory:       &identity.Directory{Resolver: resolver},
		stateStore:      reopenedState,
		relayClient:     &xrpc.Client{Host: "http://relay.invalid", HTTPClient: gt.Some(&http.Client{}), Retry: gt.Some(repairRetryPolicy1())},
		repair:          reopenedCoord,
		verifierMetrics: obs.NewVerifierMetrics(prometheus.NewRegistry()),
		verifyFailures:  newVerifyFailureLog(logger),
	})
	require.NoError(t, err)
	defer func() { _ = reopenedVerifier.Close() }()

	_, err = reopenedVerifier.VerifyCommit(t.Context(), brokenR)
	var replayBreak *atmossync.ChainBreakError
	require.ErrorAs(t, err, &replayBreak, "replayed failed rev must break again, not replay-drop")
	need, ok := reopenedCoord.Need(string(did))
	require.True(t, ok, "replayed break must book a note after restart")
	require.Equal(t, vrRev1, need.RequiredRev)
}

func TestRuntimeBootstrapBookingFailureReplaysAndSurvivesMerge(t *testing.T) {
	t.Parallel()

	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:vrbootstrapbooking")
	stale := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("stale-state"))
	dataDir := t.TempDir()
	st, err := store.Open(dataDir, nil)
	require.NoError(t, err)
	require.NoError(t, live.SaveUpstreamCursor(st, live.CursorKey, 5))
	ss := syncstate.New(st)
	require.NoError(t, ss.SaveChain(t.Context(), did, atmossync.ChainState{Rev: vrRevOld, Data: stale}))
	ss.PromoteChain(did, vrRevOld)
	require.NoError(t, ss.Flush())
	require.NoError(t, st.Close())

	repo := newVRRepo(t, did, key)
	broken, _, _ := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", "rec1"})
	broken.Seq = 6
	frame := vrCommitFrame(t, broken)

	makeRelay := func(gate <-chan struct{}) *httptest.Server {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasSuffix(r.URL.Path, "/com.atproto.sync.listRepos"):
				select {
				case <-gate:
					_, _ = io.WriteString(w, `{"repos":[]}`)
				case <-r.Context().Done():
				}
			case strings.HasSuffix(r.URL.Path, "/com.atproto.sync.listHosts"):
				_, _ = io.WriteString(w, `{"hosts":[]}`)
			default:
				http.NotFound(w, r)
			}
		}))
		t.Cleanup(srv.Close)
		return srv
	}

	bootstrapOpts := func(relayURL string, fault store.FaultInjector) Options {
		conn := newVRConn(frame)
		opts := testOptions(t)
		opts.DataDir = dataDir
		opts.Headless = true
		opts.RelayURL = relayURL
		opts.CollectionSelection = true
		opts.InitialCollections = []string{"app.bsky.feed.post"}
		opts.LogOutput = io.Discard
		opts.StoreFaultInjector = fault
		opts.LiveDial = func(context.Context, string, streaming.DialConfig) (streaming.Conn, *http.Response, error) {
			return conn, nil, nil
		}
		return opts
	}

	injected := errors.New("injected: bootstrap need write failed")
	fault := &store.KeyPrefixFault{
		Prefix: []byte("hypercerts/repair/need/"), Op: store.WriteOpSet, Ordinal: 1, Err: injected,
	}
	firstGate := make(chan struct{})
	firstRelay := makeRelay(firstGate)
	rt, err := Build(t.Context(), bootstrapOpts(firstRelay.URL, fault))
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- rt.Run(runCtx) }()
	select {
	case runErr := <-done:
		require.Error(t, runErr)
		require.ErrorContains(t, runErr, injected.Error())
		cursor, err := live.LoadUpstreamCursor(rt.metaStore, live.CursorKey)
		require.NoError(t, err)
		require.Equal(t, int64(5), cursor, "bootstrap booking failure must leave the cursor behind")
		require.ErrorIs(t, rt.repair.BookingFailed(), injected)
		require.Zero(t, rt.repair.NeedCount())
	case <-time.After(10 * time.Second):
		cancel()
		<-done
		_ = rt.Close(context.Background())
		t.Fatal("runtime did not stop on bootstrap booking failure")
	}
	close(firstGate)
	cancel()
	require.NoError(t, rt.Close(context.Background()))

	// Restart without the fault: the persisted cursor still replays seq 6, the
	// break books a note during bootstrap, and the note survives the merge into
	// steady state. Hold the empty listRepos response until the note exists so
	// the bootstrap consumer actually books it before cutover.
	secondGate := make(chan struct{})
	secondRelay := makeRelay(secondGate)
	rt2, err := Build(t.Context(), bootstrapOpts(secondRelay.URL, nil))
	require.NoError(t, err)
	runCtx2, cancel2 := context.WithCancel(t.Context())
	done2 := make(chan error, 1)
	go func() { done2 <- rt2.Run(runCtx2) }()
	require.Eventually(t, func() bool {
		_, ok := rt2.repair.Need(string(did))
		return ok
	}, 5*time.Second, 5*time.Millisecond, "bootstrap did not book the replayed break")
	close(secondGate)
	readyCtx, cancelReady := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancelReady()
	if err := rt2.WaitSteadyState(readyCtx); err != nil {
		cancel2()
		<-done2
		_ = rt2.Close(context.Background())
		t.Fatalf("restarted bootstrap did not reach steady state: %v", err)
	}
	need, ok := rt2.repair.Need(string(did))
	require.True(t, ok, "bootstrap-booked note must survive merge into steady state")
	require.Equal(t, vrRev1, need.RequiredRev)
	require.Equal(t, 1, rt2.repair.NeedCount())
	cancel2()
	select {
	case runErr := <-done2:
		require.True(t, runErr == nil || errors.Is(runErr, context.Canceled), "unexpected restart run error: %v", runErr)
	case <-time.After(10 * time.Second):
		t.Fatal("restarted runtime did not stop")
	}
	require.NoError(t, rt2.Close(context.Background()))

	// The note is durable in the store after the merge/cutover.
	reopened, err := store.Open(dataDir, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	notes, err := repair.OpenNeedStore(reopened, nil)
	require.NoError(t, err)
	persisted, ok := notes.Get(string(did))
	require.True(t, ok, "note must remain in the durable store after merge")
	require.Equal(t, vrRev1, persisted.RequiredRev)
}
