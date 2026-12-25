package live

// hypercerts: Contract tests for the atmos streaming client and verifier that
// the live repair pipeline relies on. They use the real atmos client over a
// real decoded stream and the real verifier; a behaviour change in the pinned
// atmos version must fail here before the repair code is affected.

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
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
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
)

// Fixed TIDs in the past relative to the test clock: valid, increasing, and
// never rejected by the verifier's future-rev gate.
const (
	acRevOld = "3mmoojp7vgo2a"
	acRev1   = "3mmoojp7vgo2g"
	acRev2   = "3mmoojp7vgo2h"
	acRev3   = "3mmoojp7vgo2i"
)

type acRec struct{ Coll, Rkey string }

// acRepo is a real signed repository whose commits can be built at chosen
// revs. Each commit's CAR holds the full repo (MST, records, commit), and its
// envelope ops list only the ops added by that commit.
type acRepo struct {
	t    *testing.T
	did  atmos.DID
	key  crypto.PrivateKey
	mem  *mst.MemBlockStore
	repo *atmosrepo.Repo
	root cbor.CID
}

func newACRepo(t *testing.T, did atmos.DID, key crypto.PrivateKey) *acRepo {
	t.Helper()
	mem := mst.NewMemBlockStore()
	repo := &atmosrepo.Repo{
		DID:   did,
		Clock: atmos.NewTIDClock(0),
		Store: mem,
		Tree:  mst.NewTree(mem),
	}
	root, err := repo.Tree.WriteBlocks(repo.Store)
	require.NoError(t, err)
	return &acRepo{t: t, did: did, key: key, mem: mem, repo: repo, root: root}
}

func (r *acRepo) commit(rev string, recs ...acRec) (*comatproto.SyncSubscribeRepos_Commit, cbor.CID, []byte) {
	r.t.Helper()
	prev := r.root
	ops := make([]comatproto.SyncSubscribeRepos_RepoOp, 0, len(recs))
	for i, rc := range recs {
		require.NoError(r.t, r.repo.Create(rc.Coll, rc.Rkey, map[string]any{"v": i}))
		cid, _, err := r.repo.Get(rc.Coll, rc.Rkey)
		require.NoError(r.t, err)
		ops = append(ops, comatproto.SyncSubscribeRepos_RepoOp{
			Action: "create",
			Path:   rc.Coll + "/" + rc.Rkey,
			CID:    gt.Some(lextypes.LexCIDLink{Link: cid.String()}),
		})
	}
	root, err := r.repo.Tree.WriteBlocks(r.repo.Store)
	require.NoError(r.t, err)
	r.root = root

	inner := &atmosrepo.Commit{
		DID:     string(r.did),
		Version: atmossync.CommitVersion,
		Data:    root,
		Rev:     rev,
		Prev:    &prev,
	}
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

func acCommitFrame(t *testing.T, commit *comatproto.SyncSubscribeRepos_Commit) []byte {
	t.Helper()
	body, err := commit.MarshalCBOR()
	require.NoError(t, err)
	return encodeFrame(t, "#commit", body)
}

func acSyncFrame(t *testing.T, did, rev string, seq int64) []byte {
	t.Helper()
	syncEvt := &comatproto.SyncSubscribeRepos_Sync{
		DID:  did,
		Rev:  rev,
		Seq:  seq,
		Time: "2026-05-21T00:00:00Z",
	}
	body, err := syncEvt.MarshalCBOR()
	require.NoError(t, err)
	return encodeFrame(t, "#sync", body)
}

// acInterceptError models the error a booking interceptor returns: wrapping a
// *RevRegressionError makes atmos's resyncRetryable return false so its async
// resync queue is never used.
type acInterceptError struct {
	cause *atmossync.RevRegressionError
}

func (e *acInterceptError) Error() string {
	return "test sync transport interception: repair note booked"
}

func (e *acInterceptError) Unwrap() error { return e.cause }

type acRoundTripFunc func(*http.Request) (*http.Response, error)

func (f acRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func acStreamEndpoint(t *testing.T, frames [][]byte) string {
	t.Helper()
	f := &fakeFirehose{t: t, frames: frames}
	srv := httptest.NewServer(f.handler())
	t.Cleanup(srv.Close)
	return "ws" + srv.URL[len("http"):] + "/xrpc/com.atproto.sync.subscribeRepos"
}

func acStreamClient(t *testing.T, wsURL string, verifier *atmossync.Verifier, syncClient *atmossync.Client, parallelism int) *streaming.Client {
	t.Helper()
	opts := streaming.Options{
		URL:         wsURL,
		Verifier:    gt.Some(verifier),
		BatchSize:   gt.Some(1),
		Parallelism: gt.Some(parallelism),
	}
	if syncClient != nil {
		opts.SyncClient = gt.Some(syncClient)
	}
	client, err := streaming.NewClient(opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func acStreamClientOverConn(t *testing.T, conn streaming.Conn, verifier *atmossync.Verifier, syncClient *atmossync.Client, parallelism int) *streaming.Client {
	t.Helper()
	opts := streaming.Options{
		URL:         "ws://relay.invalid/xrpc/com.atproto.sync.subscribeRepos",
		Verifier:    gt.Some(verifier),
		BatchSize:   gt.Some(1),
		Parallelism: gt.Some(parallelism),
		Dial: gt.Some[streaming.DialFunc](func(context.Context, string, streaming.DialConfig) (streaming.Conn, *http.Response, error) {
			return conn, nil, nil
		}),
	}
	if syncClient != nil {
		opts.SyncClient = gt.Some(syncClient)
	}
	client, err := streaming.NewClient(opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

type acStreamItem struct {
	batch []streaming.Event
	err   error
}

func acStartStreamItems(ctx context.Context, client *streaming.Client, capacity int) <-chan acStreamItem {
	items := make(chan acStreamItem, capacity)
	go func() {
		defer close(items)
		for batch, iterErr := range client.Events(ctx) {
			select {
			case items <- acStreamItem{batch: batch, err: iterErr}:
			case <-ctx.Done():
				return
			}
		}
	}()
	return items
}

func acDrainIdentitySeqs(t *testing.T, items <-chan acStreamItem, wantCount int, timeout time.Duration, endedMsg, timeoutMsg string) map[int64]bool {
	t.Helper()
	delivered := make(map[int64]bool, wantCount)
	deadline := time.After(timeout)
	for len(delivered) < wantCount {
		select {
		case item, ok := <-items:
			require.True(t, ok, endedMsg)
			if item.err != nil {
				continue
			}
			for _, evt := range item.batch {
				if evt.Identity != nil {
					delivered[evt.Identity.Seq] = true
				}
			}
		case <-deadline:
			t.Fatalf(timeoutMsg, delivered)
		}
	}
	return delivered
}

func acEventOperations(t *testing.T, evt streaming.Event) []streaming.Operation {
	t.Helper()
	var ops []streaming.Operation
	for op, opErr := range evt.Operations() {
		require.NoError(t, opErr)
		ops = append(ops, op)
	}
	return ops
}

func acCollectCommitOps(t *testing.T, items <-chan acStreamItem, wantCommits int, timeout time.Duration) map[int64][]streaming.Operation {
	t.Helper()
	gotCommits := make(map[int64][]streaming.Operation)
	deadline := time.After(timeout)
	for len(gotCommits) < wantCommits {
		select {
		case item, ok := <-items:
			require.True(t, ok, "stream ended before commits after the failed #sync were delivered")
			if item.err != nil {
				continue
			}
			for _, evt := range item.batch {
				if evt.Commit == nil {
					continue
				}
				gotCommits[evt.Commit.Seq] = acEventOperations(t, evt)
			}
		case <-deadline:
			t.Fatalf("commits for the DID after the failed #sync were not delivered: %v", gotCommits)
		}
	}
	return gotCommits
}

func acWaitForIdentitySeqOnItems(t *testing.T, items <-chan acStreamItem, sent int64, deadline <-chan time.Time, client *streaming.Client) {
	t.Helper()
	for {
		select {
		case item, ok := <-items:
			require.True(t, ok, "stream ended before the post-release event")
			if item.err != nil {
				continue
			}
			for _, evt := range item.batch {
				if evt.Identity != nil && evt.Identity.Seq == sent {
					return
				}
			}
		case <-deadline:
			t.Fatalf("post-release event %d was not delivered (cursor=%d)", sent, client.Cursor())
		}
	}
}

func acAdvanceCursorPastBlockedSeq(t *testing.T, conn *memConn, items <-chan acStreamItem, client *streaming.Client, brokenSeq, afterSeq int64) {
	t.Helper()
	nextSeq := afterSeq
	deadline := time.After(3 * time.Second)
	for client.Cursor() < brokenSeq {
		sent := nextSeq
		nextSeq++
		conn.frames <- encodeIdentityFrame(t, fmt.Sprintf("did:plc:atmosafter%d", sent), sent)
		acWaitForIdentitySeqOnItems(t, items, sent, deadline, client)
		if nextSeq > afterSeq+64 {
			t.Fatalf("cursor did not pass blocked seq %d after %d post-release events", brokenSeq, nextSeq-afterSeq)
		}
	}
}

type acBrokenStorm struct {
	state  *syncstate.PebbleStateStore
	docs   map[atmos.DID]*identity.DIDDocument
	frames [][]byte
}

func acBuildBrokenStorm(t *testing.T, key crypto.PrivateKey, count int) acBrokenStorm {
	t.Helper()
	state := syncstate.New(newTestStore(t))
	stale := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("stale-state"))
	docs := make(map[atmos.DID]*identity.DIDDocument, count)
	frames := make([][]byte, 0, count+1)
	for i := range count {
		did := atmos.DID(fmt.Sprintf("did:plc:atmosstorm%03d", i))
		docs[did] = buildDIDDoc(did, key.PublicKey())
		require.NoError(t, state.SaveChain(t.Context(), did, atmossync.ChainState{Rev: acRevOld, Data: stale}))
		repo := newACRepo(t, did, key)
		commit, _, _ := repo.commit(acRev1, acRec{"app.bsky.feed.post", fmt.Sprintf("rec%d", i)})
		commit.Seq = int64(i + 1)
		frames = append(frames, acCommitFrame(t, commit))
	}
	return acBrokenStorm{state: state, docs: docs, frames: frames}
}

func acHangingGetRepoServer(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	hang := make(chan struct{})
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/com.atproto.sync.getRepo" {
			http.NotFound(w, r)
			return
		}
		calls.Add(1)
		select {
		case <-hang:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() {
		close(hang)
		srv.Close()
	})
	return srv, &calls
}

func acWaitForIdentity(ctx context.Context, client *streaming.Client, seq int64) bool {
	for batch, iterErr := range client.Events(ctx) {
		if iterErr != nil {
			continue
		}
		for _, evt := range batch {
			if evt.Identity != nil && evt.Identity.Seq == seq {
				return true
			}
		}
	}
	return false
}

func acRunPolicyErrorStorm(t *testing.T, parallelism int) {
	t.Helper()
	const brokenCount = 300
	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	storm := acBuildBrokenStorm(t, key, brokenCount)
	syncSrv, getRepoCalls := acHangingGetRepoServer(t)
	syncClient := atmossync.NewClient(atmossync.Options{Client: &xrpc.Client{Host: syncSrv.URL}})

	const identitySeq = int64(brokenCount + 1)
	storm.frames = append(storm.frames, encodeIdentityFrame(t, "did:plc:atmoshealthy", identitySeq))
	wsURL := acStreamEndpoint(t, storm.frames)

	verifier, err := atmossync.NewVerifier(atmossync.VerifierOptions{
		Directory:  &identity.Directory{Resolver: &stubResolver{docs: storm.docs}},
		StateStore: storm.state,
		Policy:     gt.Some(atmossync.PolicyError),
		SyncClient: gt.Some(syncClient),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = verifier.Close() })

	client := acStreamClient(t, wsURL, verifier, syncClient, parallelism)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	start := time.Now()
	gotIdentity := acWaitForIdentity(ctx, client, identitySeq)
	elapsed := time.Since(start)
	require.True(t, gotIdentity, "healthy event was not delivered behind the broken-repo storm")
	require.Eventually(t, func() bool {
		return verifier.Stats().ChainBreaks == brokenCount
	}, 2*time.Second, 5*time.Millisecond, "all broken repos must be processed")
	t.Logf("parallelism=%d healthy identity delivered after %s; chain_breaks=%d getRepo_calls=%d",
		parallelism, elapsed.Round(time.Millisecond), verifier.Stats().ChainBreaks, getRepoCalls.Load())
	require.Less(t, elapsed, 2*time.Second, "healthy event was stalled by the broken-repo storm")
	require.EqualValues(t, 0, getRepoCalls.Load(), "PolicyError must never call getRepo")
}

func acAppendDeliveredCommit(t *testing.T, evt streaming.Event, delivered *[]int64, goodOps *[]streaming.Operation) {
	t.Helper()
	if evt.Commit == nil {
		return
	}
	*delivered = append(*delivered, evt.Commit.Seq)
	if evt.Commit.Seq == 2 {
		*goodOps = append(*goodOps, acEventOperations(t, evt)...)
	}
}

func acWaitForFirstCommitDelivery(t *testing.T, items <-chan acStreamItem, timeout time.Duration) ([]int64, []streaming.Operation) {
	t.Helper()
	delivered := make([]int64, 0, 2)
	var goodOps []streaming.Operation
	deadline := time.After(timeout)
	for len(delivered) == 0 {
		select {
		case item, ok := <-items:
			require.True(t, ok, "stream ended before the good commit was delivered")
			if item.err != nil {
				continue
			}
			for _, evt := range item.batch {
				acAppendDeliveredCommit(t, evt, &delivered, &goodOps)
			}
		case <-deadline:
			t.Fatal("good commit after the chain break was not delivered")
		}
	}
	return delivered, goodOps
}

// TestAtmosContractPolicyErrorStormKeepsHealthyEventsFlowing pins the reason
// the coordinator mode uses PolicyError: 300 distinct repos with broken chains
// and a getRepo endpoint that never answers must not queue behind atmos's
// async resync workers. A healthy identity event behind them still arrives.
func TestAtmosContractPolicyErrorStormKeepsHealthyEventsFlowing(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name        string
		parallelism int
	}{
		{name: "serial", parallelism: 1},
		{name: "production", parallelism: DefaultVerifyParallelism},
	} {
		t.Run(tc.name, func(t *testing.T) {
			acRunPolicyErrorStorm(t, tc.parallelism)
		})
	}
}

// TestAtmosContractOnVerificationFailureBlocksCursor pins the booking window:
// OnVerificationFailure runs synchronously inside the verify worker, so while
// the hook for one event is blocked, events for other DIDs overtake it and are
// delivered, but the cursor cannot pass the blocked event's seq. Once the hook
// returns, later events are sent with rising seqs until the cursor passes the
// blocked seq (atmos only advances the cursor on a non-empty batch flush).
func TestAtmosContractOnVerificationFailureBlocksCursor(t *testing.T) {
	t.Parallel()

	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:atmosblocking")
	state := syncstate.New(newTestStore(t))
	stale := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("stale-state"))
	require.NoError(t, state.SaveChain(t.Context(), did, atmossync.ChainState{Rev: acRevOld, Data: stale}))

	repo := newACRepo(t, did, key)
	broken, _, _ := repo.commit(acRev1, acRec{"app.bsky.feed.post", "rec1"})
	broken.Seq = 1

	const healthyCount = 4
	const afterSeq = int64(1 + healthyCount + 1)
	frames := make([][]byte, 0, healthyCount+2)
	frames = append(frames, acCommitFrame(t, broken))
	for i := range healthyCount {
		frames = append(frames, encodeIdentityFrame(t, fmt.Sprintf("did:plc:atmoshealthy%d", i), int64(2+i)))
	}
	conn := newMemConn(frames...)

	entered := make(chan struct{})
	release := make(chan struct{})
	hookErr := make(chan error, 1)
	var once sync.Once
	verifier, err := atmossync.NewVerifier(atmossync.VerifierOptions{
		Directory: &identity.Directory{Resolver: &stubResolver{docs: map[atmos.DID]*identity.DIDDocument{
			did: buildDIDDoc(did, key.PublicKey()),
		}}},
		StateStore: state,
		Policy:     gt.Some(atmossync.PolicyError),
		SyncClient: gt.Some(atmossync.NewClient(atmossync.Options{
			Client: &xrpc.Client{Host: "http://example.invalid"},
		})),
		OnVerificationFailure: gt.Some(func(_ atmos.DID, err error) {
			once.Do(func() { close(entered) })
			<-release
			hookErr <- err
		}),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = verifier.Close() })

	client := acStreamClientOverConn(t, conn, verifier, nil, DefaultVerifyParallelism)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	items := acStartStreamItems(ctx, client, 32)

	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("OnVerificationFailure hook was never entered")
	}

	// Healthy events for other DIDs must overtake the blocked event while its
	// verify worker is parked in the hook.
	acDrainIdentitySeqs(t, items, healthyCount, 3*time.Second,
		"stream ended before healthy events overtook the blocked hook",
		"healthy events did not overtake blocked hook; delivered=%v")
	require.Less(t, client.Cursor(), int64(broken.Seq),
		"cursor passed the blocked event seq even though later DIDs overtook it")

	close(release)

	select {
	case err := <-hookErr:
		var cbErr *atmossync.ChainBreakError
		require.ErrorAs(t, err, &cbErr)
	case <-time.After(2 * time.Second):
		t.Fatal("OnVerificationFailure did not return")
	}

	// atmos advances the cursor only when a non-empty batch flushes, and a
	// post-release event can flush before the blocked event's result is
	// collected. Keep sending healthy events with rising seqs and draining
	// their deliveries until the cursor clears the previously blocked seq.
	acAdvanceCursorPastBlockedSeq(t, conn, items, client, int64(broken.Seq), afterSeq)
	require.Eventually(t, func() bool {
		return client.Cursor() >= int64(broken.Seq)
	}, 2*time.Second, 5*time.Millisecond, "cursor did not advance past the event after the hook returned")
	require.Eventually(t, func() bool {
		return client.Cursor() >= afterSeq
	}, 2*time.Second, 5*time.Millisecond, "cursor did not advance to the post-release event")
}

// TestAtmosContractSyncInterceptSkipsQueueAndBlocksCursor pins the #sync
// interception contract: while the intercepting transport holds the getRepo
// request, healthy events for other DIDs are delivered but the cursor stays
// below the #sync seq. Returned through an error chain wrapping a
// *RevRegressionError, atmos neither retries nor uses its async resync queue:
// the getRepo transport runs once, and commits for the DID afterwards verify
// and are delivered instead of being buffered or dropped.
func TestAtmosContractSyncInterceptSkipsQueueAndBlocksCursor(t *testing.T) {
	t.Parallel()

	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:atmossyncintercept")
	state := syncstate.New(newTestStore(t))
	repo := newACRepo(t, did, key)
	commit1, _, _ := repo.commit(acRev2, acRec{"app.bsky.feed.post", "rec1"})
	commit1.Seq = 6
	commit2, _, _ := repo.commit(acRev3, acRec{"app.bsky.feed.post", "rec2"})
	commit2.Seq = 7

	const healthyCount = 4
	frames := make([][]byte, 0, healthyCount+3)
	frames = append(frames, acSyncFrame(t, string(did), acRev1, 1))
	for i := range healthyCount {
		frames = append(frames, encodeIdentityFrame(t, fmt.Sprintf("did:plc:atmoshealthy%d", i), int64(2+i)))
	}
	frames = append(frames, acCommitFrame(t, commit1), acCommitFrame(t, commit2))
	wsURL := acStreamEndpoint(t, frames)

	entered := make(chan struct{})
	release := make(chan struct{})
	var interceptCalls atomic.Int64
	var networkCalls atomic.Int64
	base := acRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		networkCalls.Add(1)
		return nil, fmt.Errorf("unexpected network call to %s", r.URL)
	})
	transport := acRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/xrpc/com.atproto.sync.getRepo" {
			return base.RoundTrip(r)
		}
		if interceptCalls.Add(1) == 1 {
			close(entered)
			<-release
		}
		return nil, &acInterceptError{cause: &atmossync.RevRegressionError{DID: did, GotRev: acRev1}}
	})
	syncClient := atmossync.NewClient(atmossync.Options{Client: &xrpc.Client{
		Host:       "http://sync.invalid",
		HTTPClient: gt.Some(&http.Client{Transport: transport}),
		Retry:      gt.Some(xrpc.RetryPolicy{MaxAttempts: gt.Some(1)}),
	}})
	verifier, err := atmossync.NewVerifier(atmossync.VerifierOptions{
		Directory: &identity.Directory{Resolver: &stubResolver{docs: map[atmos.DID]*identity.DIDDocument{
			did: buildDIDDoc(did, key.PublicKey()),
		}}},
		StateStore:  state,
		Policy:      gt.Some(atmossync.PolicyError),
		SyncClient:  gt.Some(syncClient),
		ResyncLimit: gt.Some(rate.Inf),
		ResyncBurst: gt.Some(1),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = verifier.Close() })

	client := acStreamClient(t, wsURL, verifier, syncClient, DefaultVerifyParallelism)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	items := acStartStreamItems(ctx, client, 32)

	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("getRepo interception was never reached for #sync")
	}

	acDrainIdentitySeqs(t, items, healthyCount, 3*time.Second,
		"stream ended before healthy events overtook the blocked #sync",
		"healthy events did not overtake blocked #sync; delivered=%v")
	require.Less(t, client.Cursor(), int64(1),
		"cursor passed the blocked #sync seq even though later DIDs were delivered")
	require.EqualValues(t, 1, interceptCalls.Load(), "interception must run exactly once")
	require.EqualValues(t, 0, networkCalls.Load(), "interception must not reach the network")

	close(release)

	gotCommits := acCollectCommitOps(t, items, 2, 3*time.Second)
	require.Len(t, gotCommits[6], 1)
	require.Equal(t, "rec1", string(gotCommits[6][0].RKey))
	require.Len(t, gotCommits[7], 1)
	require.Equal(t, "rec2", string(gotCommits[7][0].RKey))
	require.Eventually(t, func() bool {
		return client.Cursor() >= 7
	}, 2*time.Second, 5*time.Millisecond, "cursor did not advance past the delivered commits")

	// The async resync queue, if it had been used, would fetch a second time
	// and report an async error. Neither may happen.
	time.Sleep(50 * time.Millisecond)
	require.EqualValues(t, 1, interceptCalls.Load(), "getRepo interception retried through the async queue")
	require.EqualValues(t, 0, networkCalls.Load(), "getRepo reached the network")
	require.EqualValues(t, 1, verifier.Stats().ResyncFailures)
	select {
	case asyncErr := <-verifier.AsyncErrors():
		t.Fatalf("async queue produced an error: %v", asyncErr)
	default:
	}
}

func acServeGetRepo(t *testing.T, carBytes []byte) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/com.atproto.sync.getRepo" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		_, _ = w.Write(carBytes)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func acNewResyncVerifier(
	t *testing.T,
	did atmos.DID,
	key crypto.PrivateKey,
	state atmossync.StateStore,
	syncClient *atmossync.Client,
	onResync func(atmos.DID, string, string, atmossync.ResyncReason),
) *atmossync.Verifier {
	t.Helper()
	opts := atmossync.VerifierOptions{
		Directory: &identity.Directory{Resolver: &stubResolver{docs: map[atmos.DID]*identity.DIDDocument{
			did: buildDIDDoc(did, key.PublicKey()),
		}}},
		StateStore:  state,
		Policy:      gt.Some(atmossync.PolicyError),
		SyncClient:  gt.Some(syncClient),
		ResyncLimit: gt.Some(rate.Inf),
		ResyncBurst: gt.Some(1),
	}
	if onResync != nil {
		opts.OnResync = gt.Some(func(d atmos.DID, oldRev, newRev string, reason atmossync.ResyncReason) {
			onResync(d, oldRev, newRev, reason)
		})
	}
	verifier, err := atmossync.NewVerifier(opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = verifier.Close() })
	return verifier
}

// TestAtmosContractResyncAfterPolicyErrorChainBreak covers Verifier.Resync
// after PolicyError advanced chain state to the failing commit's rev R:
// a fetched repo at the same rev R still returns its full record set (not an
// empty replacement), an empty repo returns a non-nil empty set, and a
// fetched rev older than chain state is rejected as a regression.
func TestAtmosContractResyncAfterPolicyErrorChainBreak(t *testing.T) {
	t.Parallel()
	stale := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("stale-state"))

	t.Run("same_rev_full_records", func(t *testing.T) {
		t.Parallel()
		key, err := crypto.GenerateP256()
		require.NoError(t, err)
		did := atmos.DID("did:plc:atmosresyncfull")
		repo := newACRepo(t, did, key)
		commit, root, carBytes := repo.commit(acRev1,
			acRec{"app.bsky.feed.post", "rec1"},
			acRec{"app.bsky.feed.post", "rec2"},
		)
		state := syncstate.New(newTestStore(t))
		require.NoError(t, state.SaveChain(t.Context(), did, atmossync.ChainState{Rev: acRevOld, Data: stale}))
		srv := acServeGetRepo(t, carBytes)
		syncClient := atmossync.NewClient(atmossync.Options{Client: &xrpc.Client{Host: srv.URL, Retry: gt.Some(xrpc.RetryPolicy{MaxAttempts: gt.Some(1)})}})

		var resyncCalls int
		var oldRev, newRev string
		var reason atmossync.ResyncReason
		verifier := acNewResyncVerifier(t, did, key, state, syncClient, func(_ atmos.DID, old, nw string, r atmossync.ResyncReason) {
			resyncCalls++
			oldRev, newRev, reason = old, nw, r
		})

		_, err = verifier.VerifyCommit(t.Context(), commit)
		var cbErr *atmossync.ChainBreakError
		require.ErrorAs(t, err, &cbErr)
		afterBreak, err := state.LoadChain(t.Context(), did)
		require.NoError(t, err)
		require.NotNil(t, afterBreak)
		require.Equal(t, acRev1, afterBreak.Rev)
		require.True(t, root.Equal(afterBreak.Data))

		ops, err := verifier.Resync(t.Context(), did)
		require.NoError(t, err)
		require.Len(t, ops, 2)
		got := make(map[string]bool, len(ops))
		for _, op := range ops {
			require.Equal(t, atmos.ActionResync, op.Action)
			require.Equal(t, did, op.Repo)
			require.Equal(t, acRev1, string(op.Rev))
			got[string(op.Collection)+"/"+string(op.RKey)] = true
		}
		require.Equal(t, map[string]bool{
			"app.bsky.feed.post/rec1": true,
			"app.bsky.feed.post/rec2": true,
		}, got)
		require.Equal(t, 1, resyncCalls)
		require.Equal(t, acRev1, oldRev)
		require.Equal(t, acRev1, newRev)
		require.Equal(t, atmossync.ReasonSyncEvent, reason)
	})

	t.Run("same_rev_empty_repo", func(t *testing.T) {
		t.Parallel()
		key, err := crypto.GenerateP256()
		require.NoError(t, err)
		did := atmos.DID("did:plc:atmosresyncempty")
		repo := newACRepo(t, did, key)
		commit, root, carBytes := repo.commit(acRev1)
		emptyRoot, err := emptyRepoRoot()
		require.NoError(t, err)
		require.True(t, emptyRoot.Equal(root), "empty repo must have the canonical empty MST root")
		state := syncstate.New(newTestStore(t))
		require.NoError(t, state.SaveChain(t.Context(), did, atmossync.ChainState{Rev: acRevOld, Data: stale}))
		srv := acServeGetRepo(t, carBytes)
		syncClient := atmossync.NewClient(atmossync.Options{Client: &xrpc.Client{Host: srv.URL, Retry: gt.Some(xrpc.RetryPolicy{MaxAttempts: gt.Some(1)})}})

		var resyncCalls int
		var oldRev, newRev string
		verifier := acNewResyncVerifier(t, did, key, state, syncClient, func(_ atmos.DID, old, nw string, _ atmossync.ResyncReason) {
			resyncCalls++
			oldRev, newRev = old, nw
		})

		_, err = verifier.VerifyCommit(t.Context(), commit)
		var cbErr *atmossync.ChainBreakError
		require.ErrorAs(t, err, &cbErr)
		afterBreak, err := state.LoadChain(t.Context(), did)
		require.NoError(t, err)
		require.NotNil(t, afterBreak)
		require.Equal(t, acRev1, afterBreak.Rev)
		require.True(t, root.Equal(afterBreak.Data))

		ops, err := verifier.Resync(t.Context(), did)
		require.NoError(t, err)
		require.NotNil(t, ops, "an empty repo resync must return a non-nil empty set")
		require.Empty(t, ops)
		require.Equal(t, 1, resyncCalls)
		require.Equal(t, acRev1, oldRev)
		require.Equal(t, acRev1, newRev)
		finalState, err := state.LoadChain(t.Context(), did)
		require.NoError(t, err)
		require.NotNil(t, finalState)
		require.Equal(t, acRev1, finalState.Rev)
		require.True(t, root.Equal(finalState.Data))
	})

	t.Run("older_rev_rejected", func(t *testing.T) {
		t.Parallel()
		key, err := crypto.GenerateP256()
		require.NoError(t, err)
		did := atmos.DID("did:plc:atmosresyncolder")
		repo := newACRepo(t, did, key)
		commit, root, _ := repo.commit(acRev1, acRec{"app.bsky.feed.post", "rec1"})
		oldRepo := newACRepo(t, did, key)
		_, _, oldCAR := oldRepo.commit(acRevOld, acRec{"app.bsky.feed.post", "old"})
		state := syncstate.New(newTestStore(t))
		require.NoError(t, state.SaveChain(t.Context(), did, atmossync.ChainState{Rev: acRevOld, Data: stale}))
		srv := acServeGetRepo(t, oldCAR)
		syncClient := atmossync.NewClient(atmossync.Options{Client: &xrpc.Client{Host: srv.URL, Retry: gt.Some(xrpc.RetryPolicy{MaxAttempts: gt.Some(1)})}})

		var resyncCalls int
		verifier := acNewResyncVerifier(t, did, key, state, syncClient, func(atmos.DID, string, string, atmossync.ResyncReason) {
			resyncCalls++
		})

		_, err = verifier.VerifyCommit(t.Context(), commit)
		var cbErr *atmossync.ChainBreakError
		require.ErrorAs(t, err, &cbErr)
		afterBreak, err := state.LoadChain(t.Context(), did)
		require.NoError(t, err)
		require.NotNil(t, afterBreak)
		require.Equal(t, acRev1, afterBreak.Rev)
		require.True(t, root.Equal(afterBreak.Data))

		ops, err := verifier.Resync(t.Context(), did)
		require.Error(t, err)
		require.Nil(t, ops)
		var rfe *atmossync.ResyncFailedError
		require.ErrorAs(t, err, &rfe)
		var rre *atmossync.RevRegressionError
		require.ErrorAs(t, rfe.Cause, &rre)
		require.Equal(t, acRev1, rre.SeenRev)
		require.Equal(t, acRevOld, rre.GotRev)
		require.Equal(t, 0, resyncCalls)
		finalState, err := state.LoadChain(t.Context(), did)
		require.NoError(t, err)
		require.NotNil(t, finalState)
		require.Equal(t, acRev1, finalState.Rev)
		require.True(t, root.Equal(finalState.Data))
	})
}

// TestAtmosContractNextGoodCommitAfterChainBreakDelivered pins that PolicyError
// advances chain state to the failing commit, so the DID's next commit chained
// off that failing state verifies and flows to the consumer after the break.
func TestAtmosContractNextGoodCommitAfterChainBreakDelivered(t *testing.T) {
	t.Parallel()

	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:atmosafterbreak")
	state := syncstate.New(newTestStore(t))
	stale := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("stale-state"))
	require.NoError(t, state.SaveChain(t.Context(), did, atmossync.ChainState{Rev: acRevOld, Data: stale}))

	repo := newACRepo(t, did, key)
	broken, _, _ := repo.commit(acRev1, acRec{"app.bsky.feed.post", "rec1"})
	broken.Seq = 1
	good, root2, _ := repo.commit(acRev2, acRec{"app.bsky.feed.post", "rec2"})
	good.Seq = 2
	frames := [][]byte{acCommitFrame(t, broken), acCommitFrame(t, good)}
	wsURL := acStreamEndpoint(t, frames)

	verifier, err := atmossync.NewVerifier(atmossync.VerifierOptions{
		Directory: &identity.Directory{Resolver: &stubResolver{docs: map[atmos.DID]*identity.DIDDocument{
			did: buildDIDDoc(did, key.PublicKey()),
		}}},
		StateStore: state,
		Policy:     gt.Some(atmossync.PolicyError),
		SyncClient: gt.Some(atmossync.NewClient(atmossync.Options{
			Client: &xrpc.Client{Host: "http://example.invalid"},
		})),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = verifier.Close() })

	client := acStreamClient(t, wsURL, verifier, nil, DefaultVerifyParallelism)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	items := acStartStreamItems(ctx, client, 16)
	delivered, goodOps := acWaitForFirstCommitDelivery(t, items, 4*time.Second)
	require.Equal(t, []int64{2}, delivered, "only the post-break good commit may be delivered")
	require.Len(t, goodOps, 1)
	require.Equal(t, streaming.ActionCreate, goodOps[0].Action)
	require.Equal(t, "app.bsky.feed.post", string(goodOps[0].Collection))
	require.Equal(t, "rec2", string(goodOps[0].RKey))
	require.EqualValues(t, 1, verifier.Stats().ChainBreaks)
	require.EqualValues(t, 1, verifier.Stats().EventsVerified)

	finalState, err := state.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.NotNil(t, finalState)
	require.Equal(t, acRev2, finalState.Rev)
	require.True(t, root2.Equal(finalState.Data))
	require.Eventually(t, func() bool {
		return client.Cursor() >= 2
	}, 2*time.Second, 5*time.Millisecond, "cursor did not advance past the delivered good commit")
}
