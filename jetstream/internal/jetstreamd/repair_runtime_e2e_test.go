package jetstreamd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/live"
	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/lifecycle"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/crypto"
	"github.com/jcalabro/atmos/streaming"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/stretchr/testify/require"
)

type runtimeRepairServer struct {
	relay   *httptest.Server
	plc     *httptest.Server
	key     crypto.PublicKey
	mu      sync.RWMutex
	cars    map[string][]byte
	release chan struct{}
	once    sync.Once
	hang    atomic.Bool
	hits    atomic.Int64
}

func newRuntimeRepairServer(t *testing.T, key crypto.PublicKey, cars map[string][]byte, hang bool) *runtimeRepairServer {
	t.Helper()
	s := &runtimeRepairServer{
		key:     key,
		cars:    map[string][]byte{},
		release: make(chan struct{}),
	}
	for did, car := range cars {
		s.cars[did] = append([]byte(nil), car...)
	}
	s.hang.Store(hang)
	if !hang {
		s.releaseNow()
	}
	s.relay = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/xrpc/com.atproto.sync.getRepo":
			did := r.URL.Query().Get("did")
			s.hits.Add(1)
			if s.hang.Load() {
				select {
				case <-s.release:
				case <-r.Context().Done():
					return
				}
			}
			s.mu.RLock()
			car, ok := s.cars[did]
			s.mu.RUnlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/vnd.ipld.car")
			_, _ = w.Write(car)
		case "/xrpc/com.atproto.sync.listRepos":
			_, _ = io.WriteString(w, `{"repos":[]}`)
		case "/xrpc/com.atproto.sync.listHosts":
			_, _ = io.WriteString(w, `{"hosts":[]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(s.relay.Close)
	s.plc = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		did := strings.TrimPrefix(r.URL.Path, "/")
		if !strings.HasPrefix(did, "did:plc:") {
			http.NotFound(w, r)
			return
		}
		doc := vrDIDDoc(atmos.DID(did), s.key)
		body, err := json.Marshal(doc)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(s.plc.Close)
	return s
}

func (s *runtimeRepairServer) releaseNow() {
	s.once.Do(func() {
		s.hang.Store(false)
		close(s.release)
	})
}

func runtimeRepairOptions(t *testing.T, dataDir string, s *runtimeRepairServer, frames ...[]byte) Options {
	t.Helper()
	conn := newVRConn(frames...)
	opts := testOptions(t)
	opts.DataDir = dataDir
	opts.Headless = true
	opts.RelayURL = s.relay.URL
	opts.PLCURL = s.plc.URL
	opts.HTTPTransport = http.DefaultTransport
	opts.CollectionSelection = true
	opts.InitialCollections = []string{"app.bsky.feed.post"}
	opts.LogOutput = io.Discard
	opts.UnlimitedResyncs = true
	opts.LiveDial = func(context.Context, string, streaming.DialConfig) (streaming.Conn, *http.Response, error) {
		return conn, nil, nil
	}
	return opts
}

func startRuntime(t *testing.T, opts Options) (*Runtime, context.CancelFunc, <-chan error) {
	t.Helper()
	rt, err := Build(t.Context(), opts)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	stopped := make(chan struct{})
	go func() {
		done <- rt.Run(ctx)
		close(stopped)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-stopped:
		case <-time.After(10 * time.Second):
			t.Errorf("runtime did not stop during cleanup")
		}
		_ = rt.Close(context.Background())
	})
	return rt, cancel, done
}

func stopRuntime(t *testing.T, rt *Runtime, cancel context.CancelFunc, done <-chan error) {
	t.Helper()
	cancel()
	select {
	case runErr := <-done:
		require.True(t, runErr == nil || errors.Is(runErr, context.Canceled), "unexpected runtime shutdown error: %v", runErr)
	case <-time.After(10 * time.Second):
		t.Fatal("runtime did not stop")
	}
	require.NoError(t, rt.Close(context.Background()))
}

func waitRuntimeSteady(t *testing.T, rt *Runtime) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, rt.WaitSteadyState(ctx))
}

func prepareRuntimeRepairDataDir(t *testing.T, dataDir string, seed func(*store.Store)) {
	t.Helper()
	prepareRuntimeRepairDataDirWithPhase(t, dataDir, lifecycle.PhaseSteadyState, seed)
}

func prepareRuntimeRepairDataDirWithPhase(t *testing.T, dataDir string, phase lifecycle.Phase, seed func(*store.Store)) {
	t.Helper()
	st, err := store.Open(dataDir, nil)
	require.NoError(t, err)
	require.NoError(t, lifecycle.WritePhase(st, phase, time.Now().UTC()))
	seed(st)
	require.NoError(t, st.Close())
}

func seedRuntimeBrokenState(t *testing.T, st *store.Store, did atmos.DID, stale cbor.CID) {
	t.Helper()
	ss := syncstate.New(st)
	require.NoError(t, ss.SaveChain(t.Context(), did, atmossync.ChainState{Rev: vrRevOld, Data: stale}))
	ss.PromoteChain(did, vrRevOld)
	require.NoError(t, ss.Flush())
}

func seedRuntimeNote(t *testing.T, st *store.Store, did atmos.DID, rev string) {
	t.Helper()
	needs, err := repair.OpenNeedStore(st, nil)
	require.NoError(t, err)
	require.NoError(t, needs.RequireRepair(string(did), "chain_break", rev))
}

// blockingStoreFault blocks the first matching metadata-store write until
// released, then returns the injected error. This gives runtime crash tests a
// deterministic durable boundary without racing the worker.
type blockingStoreFault struct {
	prefix  []byte
	op      store.WriteOp
	fired   chan struct{}
	release chan struct{}
	err     error
	once    sync.Once
}

func newBlockingStoreFault(prefix string, op store.WriteOp, err error) *blockingStoreFault {
	return &blockingStoreFault{
		prefix:  []byte(prefix),
		op:      op,
		fired:   make(chan struct{}),
		release: make(chan struct{}),
		err:     err,
	}
}

func (f *blockingStoreFault) BeforeWrite(op store.WriteOp, keys [][]byte) error {
	if f.op != "" && op != f.op {
		return nil
	}
	matched := false
	for _, key := range keys {
		if strings.HasPrefix(string(key), string(f.prefix)) {
			matched = true
			break
		}
	}
	if !matched {
		return nil
	}
	hit := false
	f.once.Do(func() {
		hit = true
		close(f.fired)
	})
	if !hit {
		return nil
	}
	<-f.release
	return f.err
}

func (f *blockingStoreFault) waitFired(t *testing.T) {
	t.Helper()
	select {
	case <-f.fired:
	case <-time.After(10 * time.Second):
		t.Fatal("injected store fault did not fire")
	}
}

func (f *blockingStoreFault) unblock() {
	select {
	case <-f.release:
	default:
		close(f.release)
	}
}

type runtimeStormFixture struct {
	didCount    int
	healthyDID  atmos.DID
	emptyRoot   cbor.CID
	brokenDIDs  []string
	brokenRoots map[string]cbor.CID
	frames      [][]byte
	cars        map[string][]byte
}

func newRuntimeStormFixture(t *testing.T, key crypto.PrivateKey, didCount int) runtimeStormFixture {
	t.Helper()
	healthyDID := atmos.DID("did:plc:stormhealthy")
	healthyRepo := newVRRepo(t, healthyDID, key)
	emptyRoot := healthyRepo.root
	healthy1, _, _ := healthyRepo.commit(vrRev1, vrRec{"app.bsky.feed.post", "healthy1"})
	healthy2, _, _ := healthyRepo.commit(vrRev2, vrRec{"app.bsky.feed.post", "healthy2"})
	healthy1.Seq = int64(didCount + 1)
	healthy2.Seq = int64(didCount + 2)

	cars := map[string][]byte{}
	frames := make([][]byte, 0, didCount+2)
	brokenDIDs := make([]string, didCount)
	brokenRoots := make(map[string]cbor.CID, didCount)
	for i := 0; i < didCount; i++ {
		did := atmos.DID(fmt.Sprintf("did:plc:storm%04d", i))
		brokenDIDs[i] = string(did)
		repo := newVRRepo(t, did, key)
		commit, root, carBytes := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", fmt.Sprintf("rec%d", i)})
		commit.Seq = int64(i + 1)
		cars[string(did)] = carBytes
		brokenRoots[string(did)] = root
		frames = append(frames, vrCommitFrame(t, commit))
	}
	frames = append(frames, vrCommitFrame(t, healthy1), vrCommitFrame(t, healthy2))
	return runtimeStormFixture{
		didCount: didCount, healthyDID: healthyDID, emptyRoot: emptyRoot,
		brokenDIDs: brokenDIDs, brokenRoots: brokenRoots, frames: frames, cars: cars,
	}
}

func waitRuntimeHealthyEvents(t *testing.T, healthyCh <-chan *segment.Event, done <-chan error, healthyDID atmos.DID) {
	t.Helper()
	for i := 0; i < 2; i++ {
		select {
		case ev := <-healthyCh:
			require.Equal(t, string(healthyDID), ev.DID)
		case runErr := <-done:
			t.Fatalf("runtime exited before healthy commit archived: %v", runErr)
		case <-time.After(15 * time.Second):
			t.Fatal("healthy commit not archived behind 500 broken repos")
		}
	}
}

func assertStormNotes(t *testing.T, rt *Runtime, brokenDIDs []string) {
	t.Helper()
	for _, did := range brokenDIDs {
		need, ok := rt.repair.Need(did)
		require.True(t, ok, "missing note for %s", did)
		require.Equal(t, vrRev1, need.RequiredRev)
	}
	require.Equal(t, len(brokenDIDs), rt.repair.NeedCount())
}

func waitStormCursor(t *testing.T, writer *ingest.Writer, rt *Runtime, didCount int) {
	t.Helper()
	require.Eventually(t, func() bool {
		if flushErr := writer.Flush(t.Context()); flushErr != nil {
			return false
		}
		cursor, loadErr := live.LoadUpstreamCursor(rt.metaStore, live.CursorKey)
		return loadErr == nil && cursor >= int64(didCount+2)
	}, 10*time.Second, 10*time.Millisecond, "persisted cursor must advance past healthy commits while repairs are pending")
}

func assertStormArchive(t *testing.T, rt *Runtime, writer *ingest.Writer, fixture runtimeStormFixture) {
	t.Helper()
	entries, _, ok, _ := writer.ReadLog().ReadFrom(1, 2000)
	require.True(t, ok)
	archived := map[string]bool{}
	markers := map[string]int{}
	for _, entry := range entries {
		ev := entry.Event()
		if ev.DID == string(fixture.healthyDID) && ev.Kind.IsMaterialization() {
			archived["healthy:"+ev.Rkey] = true
		}
		if ev.Kind == segment.KindSync {
			markers[ev.DID]++
		}
		if ev.Kind.IsMaterialization() && strings.HasPrefix(ev.Rkey, "rec") {
			archived[ev.DID+":"+ev.Rkey] = true
		}
	}
	require.True(t, archived["healthy:healthy1"])
	require.True(t, archived["healthy:healthy2"])
	durableState := syncstate.New(rt.metaStore)
	for i, did := range fixture.brokenDIDs {
		rkey := fmt.Sprintf("rec%d", i)
		require.True(t, archived[did+":"+rkey], "missing repaired record %s for %s", rkey, did)
		require.Equal(t, 1, markers[did], "expected one scoped sync marker for %s", did)
		state, loadErr := durableState.LoadChain(t.Context(), atmos.DID(did))
		require.NoError(t, loadErr)
		require.NotNil(t, state)
		require.Equal(t, vrRev1, state.Rev)
		require.True(t, fixture.brokenRoots[did].Equal(state.Data), "chain data root mismatch for %s", did)
	}
}

func TestRuntimeLiveRepairStorm500HangingFetchThenDrain(t *testing.T) {
	const didCount = 500
	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	dataDir := t.TempDir()
	stale := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("storm-stale-state"))
	fixture := newRuntimeStormFixture(t, key, didCount)
	srv := newRuntimeRepairServer(t, key.PublicKey(), fixture.cars, true)

	prepareRuntimeRepairDataDir(t, dataDir, func(st *store.Store) {
		ss := syncstate.New(st)
		for _, did := range fixture.brokenDIDs {
			require.NoError(t, ss.SaveChain(t.Context(), atmos.DID(did), atmossync.ChainState{Rev: vrRevOld, Data: stale}))
			ss.PromoteChain(atmos.DID(did), vrRevOld)
		}
		require.NoError(t, ss.SaveChain(t.Context(), fixture.healthyDID, atmossync.ChainState{Rev: vrRevOld, Data: fixture.emptyRoot}))
		ss.PromoteChain(fixture.healthyDID, vrRevOld)
		require.NoError(t, ss.Flush())
	})

	opts := runtimeRepairOptions(t, dataDir, srv, fixture.frames...)
	// Serial verification keeps the 500 booked failures ahead of the healthy
	// commits so the persisted cursor reflects healthy progress deterministically.
	opts.LiveVerifyParallelism = 1
	writerCh := make(chan *ingest.Writer, 1)
	opts.OnSteadyStateWriter = func(w *ingest.Writer) { writerCh <- w }
	healthyCh := make(chan *segment.Event, 2)
	opts.OnSteadyStateEvent = func(ev *segment.Event) {
		if ev.DID == string(fixture.healthyDID) && ev.Kind.IsMaterialization() {
			healthyCh <- ev
		}
	}
	dialAt := time.Now()
	rt, cancel, done := startRuntime(t, opts)
	waitRuntimeSteady(t, rt)
	writer := <-writerCh
	dialAt = time.Now()

	waitRuntimeHealthyEvents(t, healthyCh, done, fixture.healthyDID)
	healthyAt := time.Now()
	require.Eventually(t, func() bool { return rt.repair.NeedCount() == didCount }, 15*time.Second, 5*time.Millisecond,
		"all 500 broken repos must be noted; got %d", rt.repair.NeedCount())
	bookedAt := time.Now()
	require.Eventually(t, func() bool { return srv.hits.Load() > 0 }, 5*time.Second, 5*time.Millisecond,
		"repair fetch workers should be attempting hanging getRepo downloads")
	hangingHits := srv.hits.Load()

	waitStormCursor(t, writer, rt, didCount)
	assertStormNotes(t, rt, fixture.brokenDIDs)
	require.Zero(t, srv.hits.Load()-hangingHits, "hanging getRepo must not complete before release")

	releaseAt := time.Now()
	srv.releaseNow()
	require.Eventually(t, func() bool { return rt.repair.NeedCount() == 0 }, 90*time.Second, 10*time.Millisecond,
		"all 500 repair notes must drain after getRepo is released; remaining %d", rt.repair.NeedCount())
	drainedAt := time.Now()
	require.NoError(t, writer.Flush(t.Context()))
	assertStormArchive(t, rt, writer, fixture)

	stopRuntime(t, rt, cancel, done)
	t.Logf("storm500: notes booked in %s, healthy archived after %s, drain took %s",
		bookedAt.Sub(dialAt).Round(time.Millisecond), healthyAt.Sub(dialAt).Round(time.Millisecond), drainedAt.Sub(releaseAt).Round(time.Millisecond))
}

func TestRuntimeRepairCrashReopenPhases(t *testing.T) {
	t.Parallel()

	key, err := crypto.GenerateP256()
	require.NoError(t, err)

	makeFixture := func(t *testing.T, did atmos.DID) (*runtimeRepairServer, []byte, cbor.CID, string) {
		t.Helper()
		repo := newVRRepo(t, did, key)
		_, root, carBytes := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", "repaired"})
		srv := newRuntimeRepairServer(t, key.PublicKey(), map[string][]byte{string(did): carBytes}, false)
		return srv, carBytes, root, string(did)
	}

	verifyRecovered := func(t *testing.T, dataDir string, did atmos.DID, root cbor.CID, srv *runtimeRepairServer) {
		t.Helper()
		opts := runtimeRepairOptions(t, dataDir, srv)
		rt, cancel, done := startRuntime(t, opts)
		waitRuntimeSteady(t, rt)
		require.Eventually(t, func() bool { return rt.repair.NeedCount() == 0 }, 30*time.Second, 10*time.Millisecond,
			"reopened runtime did not clear the note")
		require.Eventually(t, func() bool {
			state, loadErr := syncstate.New(rt.metaStore).LoadChain(t.Context(), did)
			return loadErr == nil && state != nil && state.Rev == vrRev1 && root.Equal(state.Data)
		}, 10*time.Second, 10*time.Millisecond, "reopened runtime did not repair chain state")
		stopRuntime(t, rt, cancel, done)

		verifyStoreHasRepairedRow(t, dataDir, did)
	}

	t.Run("after booking before any fetch", func(t *testing.T) {
		t.Parallel()
		did := atmos.DID("did:plc:runtimecrashbook")
		srv, _, root, _ := makeFixture(t, did)
		dataDir := t.TempDir()
		stale := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("crash-book-stale"))
		prepareRuntimeRepairDataDirWithPhase(t, dataDir, lifecycle.PhaseMerging, func(st *store.Store) {
			seedRuntimeBrokenState(t, st, did, stale)
			seedRuntimeNote(t, st, did, vrRev1)
		})
		// Hold before the steady-state writer opens so the scheduler cannot start.
		barrier := make(chan struct{})
		opts := runtimeRepairOptions(t, dataDir, srv)
		opts.BarrierAfterMerge = func(ctx context.Context) error {
			close(barrier)
			<-ctx.Done()
			return ctx.Err()
		}
		rt, cancel, done := startRuntime(t, opts)
		select {
		case <-barrier:
		case <-time.After(10 * time.Second):
			t.Fatal("runtime did not reach pre-steady barrier")
		}
		require.Zero(t, srv.hits.Load(), "no fetch may start before steady state")
		need, ok := rt.repair.Need(string(did))
		require.True(t, ok)
		require.Equal(t, vrRev1, need.RequiredRev)
		stopRuntime(t, rt, cancel, done)

		verifyRecovered(t, dataDir, did, root, srv)
		require.Equal(t, int64(1), srv.hits.Load(), "reopen should fetch the surviving note")
	})

	t.Run("after fetch before staging", func(t *testing.T) {
		t.Parallel()
		did := atmos.DID("did:plc:runtimecrashstagewrite")
		srv, _, root, _ := makeFixture(t, did)
		dataDir := t.TempDir()
		stale := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("crash-stage-stale"))
		prepareRuntimeRepairDataDir(t, dataDir, func(st *store.Store) {
			seedRuntimeBrokenState(t, st, did, stale)
			seedRuntimeNote(t, st, did, vrRev1)
		})
		fault := newBlockingStoreFault("hypercerts/repair/job/", store.WriteOpSet, errors.New("injected stage metadata crash"))
		opts := runtimeRepairOptions(t, dataDir, srv)
		opts.StoreFaultInjector = fault
		rt, cancel, done := startRuntime(t, opts)
		waitRuntimeSteady(t, rt)
		fault.waitFired(t)
		cancel()
		fault.unblock()
		select {
		case runErr := <-done:
			require.True(t, runErr == nil || errors.Is(runErr, context.Canceled), "unexpected run error: %v", runErr)
		case <-time.After(10 * time.Second):
			t.Fatal("runtime did not stop after stage metadata crash")
		}
		require.NoError(t, rt.Close(context.Background()))
		require.Equal(t, int64(1), srv.hits.Load())
		need, ok := rt.repair.Need(string(did))
		require.True(t, ok, "fetch completed but failed staging must leave the note")
		require.Equal(t, vrRev1, need.RequiredRev)
		require.Empty(t, rt.repair.Status(), "no staged job should have been persisted")

		// Reopen without the fault: the untouched note is due and re-fetches.
		opts = runtimeRepairOptions(t, dataDir, srv)
		rt2, cancel2, done2 := startRuntime(t, opts)
		waitRuntimeSteady(t, rt2)
		require.Eventually(t, func() bool { return rt2.repair.NeedCount() == 0 }, 30*time.Second, 10*time.Millisecond)
		require.Eventually(t, func() bool {
			state, loadErr := syncstate.New(rt2.metaStore).LoadChain(t.Context(), did)
			return loadErr == nil && state != nil && state.Rev == vrRev1 && root.Equal(state.Data)
		}, 10*time.Second, 10*time.Millisecond)
		stopRuntime(t, rt2, cancel2, done2)
		require.GreaterOrEqual(t, srv.hits.Load(), int64(2), "reopen must re-fetch after staging failed")
		verifyStoreHasRepairedRow(t, dataDir, did)
	})

	t.Run("after staging before publish", func(t *testing.T) {
		t.Parallel()
		did := atmos.DID("did:plc:runtimecrashstaged")
		srv, _, root, _ := makeFixture(t, did)
		dataDir := t.TempDir()
		stale := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("crash-staged-stale"))
		prepareRuntimeRepairDataDir(t, dataDir, func(st *store.Store) {
			seedRuntimeBrokenState(t, st, did, stale)
			seedRuntimeNote(t, st, did, vrRev1)
		})
		fault := newBlockingStoreFault("hypercerts/snapshot/", store.WriteOpBatchCommit, errors.New("injected snapshot commit crash"))
		opts := runtimeRepairOptions(t, dataDir, srv)
		opts.StoreFaultInjector = fault
		rt, cancel, done := startRuntime(t, opts)
		waitRuntimeSteady(t, rt)
		fault.waitFired(t)
		cancel()
		fault.unblock()
		select {
		case runErr := <-done:
			require.True(t, runErr == nil || errors.Is(runErr, context.Canceled), "unexpected run error: %v", runErr)
		case <-time.After(10 * time.Second):
			t.Fatal("runtime did not stop after publish crash")
		}
		require.NoError(t, rt.Close(context.Background()))
		need, ok := rt.repair.Need(string(did))
		require.True(t, ok)
		require.Equal(t, vrRev1, need.RequiredRev)
		require.Equal(t, int64(1), srv.hits.Load())

		// Reopen without the fault: the recovered staged job publishes directly.
		opts = runtimeRepairOptions(t, dataDir, srv)
		rt2, cancel2, done2 := startRuntime(t, opts)
		waitRuntimeSteady(t, rt2)
		require.Eventually(t, func() bool { return rt2.repair.NeedCount() == 0 }, 30*time.Second, 10*time.Millisecond)
		require.Eventually(t, func() bool {
			state, loadErr := syncstate.New(rt2.metaStore).LoadChain(t.Context(), did)
			return loadErr == nil && state != nil && state.Rev == vrRev1 && root.Equal(state.Data)
		}, 10*time.Second, 10*time.Millisecond)
		stopRuntime(t, rt2, cancel2, done2)
		require.Equal(t, int64(1), srv.hits.Load(), "recovered staged job must not re-fetch")
		verifyStoreHasRepairedRow(t, dataDir, did)
	})

	t.Run("after final publish before note delete", func(t *testing.T) {
		t.Parallel()
		did := atmos.DID("did:plc:runtimecrashatclear")
		srv, _, root, _ := makeFixture(t, did)
		dataDir := t.TempDir()
		stale := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("crash-clear-stale"))
		prepareRuntimeRepairDataDir(t, dataDir, func(st *store.Store) {
			seedRuntimeBrokenState(t, st, did, stale)
			seedRuntimeNote(t, st, did, vrRev1)
		})
		fault := newBlockingStoreFault("hypercerts/repair/need/", store.WriteOpDelete, errors.New("injected note delete crash"))
		opts := runtimeRepairOptions(t, dataDir, srv)
		opts.StoreFaultInjector = fault
		rt, cancel, done := startRuntime(t, opts)
		waitRuntimeSteady(t, rt)
		fault.waitFired(t)
		cancel()
		fault.unblock()
		select {
		case runErr := <-done:
			require.True(t, runErr == nil || errors.Is(runErr, context.Canceled), "unexpected run error: %v", runErr)
		case <-time.After(10 * time.Second):
			t.Fatal("runtime did not stop after note delete crash")
		}
		require.NoError(t, rt.Close(context.Background()))
		_, ok := rt.repair.Need(string(did))
		require.True(t, ok, "note must still exist after crash before delete")
		require.Equal(t, int64(1), srv.hits.Load())

		// Reopen without the fault: recover clears the note for the durable
		// PhaseComplete job without fetching again.
		opts = runtimeRepairOptions(t, dataDir, srv)
		rt2, cancel2, done2 := startRuntime(t, opts)
		waitRuntimeSteady(t, rt2)
		require.Eventually(t, func() bool { return rt2.repair.NeedCount() == 0 }, 30*time.Second, 10*time.Millisecond)
		require.Eventually(t, func() bool {
			state, loadErr := syncstate.New(rt2.metaStore).LoadChain(t.Context(), did)
			return loadErr == nil && state != nil && state.Rev == vrRev1 && root.Equal(state.Data)
		}, 10*time.Second, 10*time.Millisecond)
		stopRuntime(t, rt2, cancel2, done2)
		require.Equal(t, int64(1), srv.hits.Load(), "recovered completed job must not re-fetch")
		verifyStoreHasRepairedRow(t, dataDir, did)
	})
}

func verifyStoreHasRepairedRow(t *testing.T, dataDir string, did atmos.DID) {
	t.Helper()
	st, err := store.Open(dataDir, nil)
	require.NoError(t, err)
	defer func() { _ = st.Close() }()
	state, err := syncstate.New(st).LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Equal(t, vrRev1, state.Rev)

	files, err := ingest.SegmentFilesFS(nil, filepath.Join(dataDir, "segments"))
	require.NoError(t, err)
	var rows []segment.Event
	for _, file := range files {
		r, openErr := segment.Open(segment.ReaderConfig{Path: file.Path, SkipChecksum: true})
		if errors.Is(openErr, segment.ErrActiveSegment) {
			require.NoError(t, segment.WalkActiveFS(vfs.Default, file.Path, func(events []segment.Event) error {
				rows = append(rows, events...)
				return nil
			}))
			continue
		}
		require.NoError(t, openErr)
		for i := range r.Blocks() {
			events, decodeErr := r.DecodeBlock(i)
			require.NoError(t, decodeErr)
			rows = append(rows, events...)
		}
		require.NoError(t, r.Close())
	}
	for _, row := range rows {
		if row.DID == string(did) && row.Kind.IsMaterialization() && row.Rkey == "repaired" && row.Rev == vrRev1 {
			return
		}
	}
	t.Fatalf("repaired archive row for %s not found in segments", did)
}

func TestRuntimeRepairSchedulerPersistenceFailureStopsRuntime(t *testing.T) {
	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:schedulerpersistfail")
	repo := newVRRepo(t, did, key)
	_, _, carBytes := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", "repaired"})
	srv := newRuntimeRepairServer(t, key.PublicKey(), map[string][]byte{string(did): carBytes}, false)
	dataDir := t.TempDir()
	stale := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("sched-persist-stale"))
	prepareRuntimeRepairDataDir(t, dataDir, func(st *store.Store) {
		seedRuntimeBrokenState(t, st, did, stale)
		seedRuntimeNote(t, st, did, vrRev1)
	})
	injected := errors.New("injected need schedule persistence failure")
	opts := runtimeRepairOptions(t, dataDir, srv)
	opts.StoreFaultInjector = &store.KeyPrefixFault{
		Prefix: []byte("hypercerts/repair/need/"), Op: store.WriteOpSet, Ordinal: 1, Err: injected,
	}
	rt, _, done := startRuntime(t, opts)
	waitRuntimeSteady(t, rt)
	select {
	case runErr := <-done:
		require.Error(t, runErr)
		require.ErrorContains(t, runErr, injected.Error())
	case <-time.After(15 * time.Second):
		t.Fatal("runtime did not stop on fetch-scheduler persistence failure")
	}
}

func TestRuntimeRepairShutdownWithPendingNotesAndReopen(t *testing.T) {
	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	dataDir := t.TempDir()
	stale := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("shutdown-stale"))
	cars := map[string][]byte{}
	frames := make([][]byte, 0, 3)
	dids := make([]string, 3)
	roots := make(map[string]cbor.CID, 3)
	for i := range 3 {
		did := atmos.DID(fmt.Sprintf("did:plc:shutdown%02d", i))
		dids[i] = string(did)
		repo := newVRRepo(t, did, key)
		commit, root, carBytes := repo.commit(vrRev1, vrRec{"app.bsky.feed.post", fmt.Sprintf("rec%d", i)})
		commit.Seq = int64(i + 1)
		cars[string(did)] = carBytes
		roots[string(did)] = root
		frames = append(frames, vrCommitFrame(t, commit))
	}
	srv := newRuntimeRepairServer(t, key.PublicKey(), cars, true)
	prepareRuntimeRepairDataDir(t, dataDir, func(st *store.Store) {
		ss := syncstate.New(st)
		for _, did := range dids {
			require.NoError(t, ss.SaveChain(t.Context(), atmos.DID(did), atmossync.ChainState{Rev: vrRevOld, Data: stale}))
			ss.PromoteChain(atmos.DID(did), vrRevOld)
		}
		require.NoError(t, ss.Flush())
	})

	opts := runtimeRepairOptions(t, dataDir, srv, frames...)
	rt, cancel, done := startRuntime(t, opts)
	waitRuntimeSteady(t, rt)
	require.Eventually(t, func() bool { return rt.repair.NeedCount() == len(dids) }, 15*time.Second, 5*time.Millisecond)
	// Cancel while fetches are hanging and notes are pending.
	cancel()
	select {
	case runErr := <-done:
		require.True(t, runErr == nil || errors.Is(runErr, context.Canceled), "shutdown error: %v", runErr)
	case <-time.After(10 * time.Second):
		t.Fatal("runtime did not stop with pending fetches")
	}
	require.Equal(t, len(dids), rt.repair.NeedCount(), "pending notes must survive shutdown")
	cursor, err := live.LoadUpstreamCursor(rt.metaStore, live.CursorKey)
	require.NoError(t, err)
	require.GreaterOrEqual(t, cursor, int64(0))
	require.NoError(t, rt.Close(context.Background()))
	persisted, err := store.Open(dataDir, nil)
	require.NoError(t, err)
	persistedNeeds, err := repair.OpenNeedStore(persisted, nil)
	require.NoError(t, err)
	require.Equal(t, len(dids), persistedNeeds.Count(), "pending notes must be durable after shutdown")
	require.NoError(t, persisted.Close())

	// Reopen with the server released: all notes drain and records/chain are correct.
	srv.releaseNow()
	opts = runtimeRepairOptions(t, dataDir, srv)
	rt2, cancel2, done2 := startRuntime(t, opts)
	waitRuntimeSteady(t, rt2)
	require.Eventually(t, func() bool { return rt2.repair.NeedCount() == 0 }, 30*time.Second, 10*time.Millisecond)
	for _, did := range dids {
		state, loadErr := syncstate.New(rt2.metaStore).LoadChain(t.Context(), atmos.DID(did))
		require.NoError(t, loadErr)
		require.NotNil(t, state)
		require.Equal(t, vrRev1, state.Rev)
		require.True(t, roots[did].Equal(state.Data))
	}
	stopRuntime(t, rt2, cancel2, done2)
}
