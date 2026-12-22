package ingest

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"
)

type blockingSnapshotSelector struct {
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
	once    sync.Once
	after   func() ([]SnapshotBlockSelection, error)
}

func newBlockingSnapshotSelector(after func() ([]SnapshotBlockSelection, error)) *blockingSnapshotSelector {
	return &blockingSnapshotSelector{started: make(chan struct{}), release: make(chan struct{}), after: after}
}

func (s *blockingSnapshotSelector) SelectBlocksForDID(ctx context.Context, _ string) ([]SnapshotBlockSelection, error) {
	if s.calls.Add(1) == 1 {
		s.once.Do(func() { close(s.started) })
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if s.after != nil {
		return s.after()
	}
	return nil, nil
}

func (s *blockingSnapshotSelector) ActiveSegmentPaths(context.Context) ([]string, error) {
	return nil, nil
}

func snapshotTestWriter(t *testing.T, cfg Config) *Writer {
	t.Helper()
	if cfg.SegmentsDir == "" {
		cfg.SegmentsDir = filepath.Join(t.TempDir(), "segments")
	}
	if cfg.Store == nil {
		cfg.Store = newTestStore(t)
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if cfg.MaxEventsPerBlock == 0 {
		cfg.MaxEventsPerBlock = 4
	}
	if cfg.MaxSegmentBytes == 0 {
		cfg.MaxSegmentBytes = 1 << 30
	}
	if cfg.ReadLogRetentionBytes == 0 {
		cfg.ReadLogRetentionBytes = 1 << 20
	}
	w, err := Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	return w
}

func (w *Writer) rowReader(t *testing.T, path string, rows *[]segment.Event) {
	t.Helper()
	r, err := segment.Open(segment.ReaderConfig{Path: path, FS: w.cfg.FS, SkipChecksum: true})
	if errors.Is(err, segment.ErrActiveSegment) {
		require.NoError(t, segment.WalkActiveFS(w.cfg.FS, path, func(events []segment.Event) error {
			*rows = append(*rows, events...)
			return nil
		}), path)
		return
	}
	require.NoError(t, err, path)
	defer func() { _ = r.Close() }()
	for i := range r.Blocks() {
		events, decodeErr := r.DecodeBlock(i)
		require.NoError(t, decodeErr, path)
		*rows = append(*rows, events...)
	}
}

func requireCompletes(t *testing.T, timeout time.Duration, fn func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- fn() }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(timeout):
		t.Fatal("operation blocked behind snapshot preparation")
	}
}

func TestSlowSnapshotPrepareDoesNotBlockLiveAppendOrDrain(t *testing.T) {
	selector := newBlockingSnapshotSelector(nil)
	w := snapshotTestWriter(t, Config{SnapshotSelector: selector})
	initial := segment.Event{Kind: segment.KindCreate, DID: "did:plc:seeded", Collection: "org.example.record", Rkey: "seed", Rev: "rev1", Payload: []byte(`{"seed":true}`)}
	require.NoError(t, w.Append(t.Context(), &initial))
	require.NoError(t, w.ForceRotate(t.Context()))

	snapshot := Snapshot{DID: "did:plc:slowprepare", Rev: "rev2", Collections: []string{"org.example.record"}, Records: []segment.Event{{Kind: segment.KindCreateResync, DID: "did:plc:slowprepare", Rev: "rev2", Collection: "org.example.record", Rkey: "present", Payload: []byte(`{"present":true}`)}}}
	done := make(chan error, 1)
	go func() { done <- w.ReconcileSnapshot(t.Context(), snapshot) }()
	select {
	case <-selector.started:
	case <-time.After(2 * time.Second):
		t.Fatal("snapshot prepare did not reach selector wait")
	}
	// Both live append and durability drain must make progress while prepare is blocked.
	live := segment.Event{Kind: segment.KindCreate, DID: "did:plc:live", Collection: "org.example.record", Rkey: "live", Rev: "rev3", Payload: []byte(`{"live":true}`)}
	requireCompletes(t, 2*time.Second, func() error {
		if err := w.Append(t.Context(), &live); err != nil {
			return err
		}
		return w.DrainDurability(t.Context())
	})
	require.NotZero(t, live.Seq)
	close(selector.release)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("snapshot reconciliation did not finish after release")
	}
	boundary, closer, err := w.cfg.Store.Get(w.snapshotKey(snapshot.DID))
	require.NoError(t, err)
	require.Contains(t, string(boundary), `"org.example.record":"rev2"`)
	_ = closer.Close()
}

func TestSnapshotCommitMergesConcurrentSameDIDWritesNewerLiveWins(t *testing.T) {
	const (
		did        = "did:plc:concurrentsnapshot"
		collection = "app.bsky.feed.post"
		revOld     = "3l3qo2vutsw2a"
		revSnap    = "3l3qo2vutsw2c"
		revNew     = "3l3qo2vutsw2d"
	)
	selector := newBlockingSnapshotSelector(func() ([]SnapshotBlockSelection, error) {
		return nil, ErrSnapshotSelectorUnavailable
	})
	w := snapshotTestWriter(t, Config{SnapshotSelector: selector})
	for _, ev := range []segment.Event{
		{Kind: segment.KindCreate, DID: did, Collection: collection, Rkey: "a", Rev: revOld, Payload: []byte(`{"a":"old"}`)},
		{Kind: segment.KindCreate, DID: did, Collection: collection, Rkey: "b", Rev: revOld, Payload: []byte(`{"b":"old"}`)},
		{Kind: segment.KindCreate, DID: did, Collection: collection, Rkey: "dropped", Rev: revOld, Payload: []byte(`{"d":"old"}`)},
	} {
		require.NoError(t, w.Append(t.Context(), &ev))
	}
	require.NoError(t, w.ForceRotate(t.Context()))

	snapshot := Snapshot{
		DID: did, Rev: revSnap, Collections: []string{collection},
		Records: []segment.Event{
			{Kind: segment.KindCreateResync, DID: did, Rev: revSnap, Collection: collection, Rkey: "a", Payload: []byte(`{"a":"snapshot"}`)},
			{Kind: segment.KindCreateResync, DID: did, Rev: revSnap, Collection: collection, Rkey: "fresh", Payload: []byte(`{"fresh":"snapshot"}`)},
		},
	}
	done := make(chan error, 1)
	go func() { done <- w.ReconcileSnapshot(t.Context(), snapshot) }()
	select {
	case <-selector.started:
	case <-time.After(2 * time.Second):
		t.Fatal("snapshot prepare did not reach selector wait")
	}
	// Concurrent writes after the prepare cut: a and b are newer than the
	// snapshot; c is stale (absent from the snapshot, so it must be deleted);
	// e is newer and absent from the snapshot (must be preserved).
	for _, ev := range []segment.Event{
		{Kind: segment.KindUpdate, DID: did, Collection: collection, Rkey: "a", Rev: revNew, Payload: []byte(`{"a":"newer"}`)},
		{Kind: segment.KindUpdate, DID: did, Collection: collection, Rkey: "b", Rev: revNew, Payload: []byte(`{"b":"newer"}`)},
		{Kind: segment.KindCreate, DID: did, Collection: collection, Rkey: "c", Rev: revOld, Payload: []byte(`{"c":"stale"}`)},
		{Kind: segment.KindCreate, DID: did, Collection: collection, Rkey: "e", Rev: revNew, Payload: []byte(`{"e":"newer"}`)},
	} {
		require.NoError(t, w.Append(t.Context(), &ev))
		require.NotZero(t, ev.Seq)
	}
	close(selector.release)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("snapshot reconciliation did not finish after release")
	}
	require.NoError(t, w.Flush(t.Context()))

	var rows []segment.Event
	files, err := SegmentFiles(w.cfg.SegmentsDir)
	require.NoError(t, err)
	for _, file := range files {
		w.rowReader(t, file.Path, &rows)
	}
	seenSnapshot := map[string]segment.Kind{}
	seenNewer := map[string]bool{}
	for _, row := range rows {
		if row.DID != did {
			continue
		}
		switch row.Rev {
		case revSnap:
			seenSnapshot[row.Rkey] = row.Kind
		case revNew:
			seenNewer[row.Rkey] = true
		}
	}
	require.Equal(t, map[string]segment.Kind{
		"fresh":   segment.KindUpdate,
		"dropped": segment.KindDelete,
		"c":       segment.KindDelete,
	}, seenSnapshot, "snapshot must replace fresh rows and delete only rows still stale at commit")
	require.True(t, seenNewer["a"])
	require.True(t, seenNewer["b"])
	require.True(t, seenNewer["e"])
	require.NotContains(t, seenSnapshot, "a", "newer live a must not be overwritten by snapshot")
	require.NotContains(t, seenSnapshot, "b", "newer live b must not be deleted")
	require.NotContains(t, seenSnapshot, "e", "newer live e must not be deleted")
}

type blockingReadFS struct {
	vfs.FS
	mu      sync.Mutex
	path    string
	armed   bool
	started chan struct{}
	release chan struct{}
	once    *sync.Once
}

func (f *blockingReadFS) arm(path string, started, release chan struct{}, once *sync.Once) {
	f.mu.Lock()
	f.path, f.armed, f.started, f.release, f.once = path, true, started, release, once
	f.mu.Unlock()
}

func (f *blockingReadFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	file, err := f.FS.Open(name, opts...)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	armed := f.armed && name == f.path
	started, release, once := f.started, f.release, f.once
	f.mu.Unlock()
	if !armed {
		return file, nil
	}
	return &blockingReadFile{File: file, started: started, release: release, once: once}, nil
}

type blockingReadFile struct {
	vfs.File
	started chan struct{}
	release chan struct{}
	once    *sync.Once
}

func (f *blockingReadFile) ReadAt(p []byte, off int64) (int, error) {
	if off >= int64(segment.ReservedHeaderBytes) {
		f.once.Do(func() {
			close(f.started)
			<-f.release
		})
	}
	return f.File.ReadAt(p, off)
}

func TestLargeActiveSegmentScanRunsOffWriterLocks(t *testing.T) {
	baseFS := vfs.NewMem()
	fs := &blockingReadFS{FS: baseFS}
	w := snapshotTestWriter(t, Config{FS: fs})
	payload := []byte(strings.Repeat("x", 1024))
	for i := range 64 {
		ev := segment.Event{Kind: segment.KindCreate, DID: "did:plc:activebulk", Collection: "org.example.record", Rkey: "key" + string(rune('a'+i%26)), Rev: "rev1", Payload: payload}
		require.NoError(t, w.Append(t.Context(), &ev))
	}
	require.NoError(t, w.Flush(t.Context()))
	activePath := filepath.Join(w.cfg.SegmentsDir, SegmentFilename(w.ActiveIndex()))
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	fs.arm(activePath, started, release, &once)

	snapshot := Snapshot{DID: "did:plc:activebulk", Rev: "rev2", Collections: []string{"org.example.record"}, Records: []segment.Event{{Kind: segment.KindCreateResync, DID: "did:plc:activebulk", Rev: "rev2", Collection: "org.example.record", Rkey: "fresh", Payload: []byte(`{"fresh":true}`)}}}
	done := make(chan error, 1)
	go func() { done <- w.ReconcileSnapshot(t.Context(), snapshot) }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("snapshot active scan did not reach read wait")
	}
	live := segment.Event{Kind: segment.KindCreate, DID: "did:plc:liveduringactive", Collection: "org.example.record", Rkey: "live", Rev: "rev3", Payload: []byte(`{"live":true}`)}
	requireCompletes(t, 2*time.Second, func() error {
		if err := w.Append(t.Context(), &live); err != nil {
			return err
		}
		return w.DrainDurability(t.Context())
	})
	close(release)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("large active snapshot reconciliation did not finish")
	}
}

type testRewriteGuard struct {
	epoch       atomic.Uint64
	lockEntered chan struct{}
	releaseLock chan struct{}
	enteredOnce sync.Once
}

func (g *testRewriteGuard) RewriteEpoch() uint64 { return g.epoch.Load() }
func (g *testRewriteGuard) bump()                { g.epoch.Add(1) }
func (g *testRewriteGuard) WithSnapshotCommitLock(fn func() error) error {
	if g.lockEntered != nil {
		g.enteredOnce.Do(func() { close(g.lockEntered) })
		<-g.releaseLock
	}
	return fn()
}

func TestSnapshotPlanRewritesEpochRetriesBeforeCommit(t *testing.T) {
	selector := newBlockingSnapshotSelector(func() ([]SnapshotBlockSelection, error) {
		return nil, ErrSnapshotSelectorUnavailable
	})
	guard := &testRewriteGuard{}
	w := snapshotTestWriter(t, Config{SnapshotSelector: selector, SnapshotRewriteGuard: guard})
	seed := segment.Event{Kind: segment.KindCreate, DID: "did:plc:seed", Collection: "org.example.record", Rkey: "seed", Rev: "rev1", Payload: []byte(`{"seed":true}`)}
	require.NoError(t, w.Append(t.Context(), &seed))
	require.NoError(t, w.ForceRotate(t.Context()))

	snapshot := Snapshot{DID: "did:plc:rewrite", Rev: "rev2", Collections: []string{"org.example.record"}, Records: []segment.Event{{Kind: segment.KindCreateResync, DID: "did:plc:rewrite", Rev: "rev2", Collection: "org.example.record", Rkey: "present", Payload: []byte(`{"present":true}`)}}}
	done := make(chan error, 1)
	go func() { done <- w.ReconcileSnapshot(t.Context(), snapshot) }()
	select {
	case <-selector.started:
	case <-time.After(2 * time.Second):
		t.Fatal("snapshot prepare did not start")
	}
	guard.bump()
	close(selector.release)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("snapshot reconciliation did not retry after rewrite epoch change")
	}
	require.GreaterOrEqual(t, selector.calls.Load(), int32(2), "stale plan must be discarded and prepared again")
	_, closer, err := w.cfg.Store.Get(w.snapshotKey(snapshot.DID))
	require.NoError(t, err)
	_ = closer.Close()
}

func TestPolicyChangeDuringSnapshotPrepareAbortsPlanWithoutWrites(t *testing.T) {
	db := newTestStore(t)
	policy, err := selection.Open(db, []string{"org.example.record"})
	require.NoError(t, err)
	history, err := attribution.Open(db, "stream", "policy-mid-prepare")
	require.NoError(t, err)
	selector := newBlockingSnapshotSelector(func() ([]SnapshotBlockSelection, error) {
		return nil, ErrSnapshotSelectorUnavailable
	})
	w := snapshotTestWriter(t, Config{Store: db, CollectionPolicy: policy, Attribution: history, AttributionDomain: "policy-mid-prepare", SnapshotSelector: selector})
	gate := policygate.New(policy, w, "policy-mid-prepare")
	lease, err := gate.Lease(t.Context())
	require.NoError(t, err)
	metadata := &AttributionMetadata{
		StreamID: "stream", Policy: attribution.Policy{Revision: 1, Collections: []string{"org.example.record"}},
		Provenance: attribution.ProvenanceReconciliation,
	}
	snapshot := Snapshot{DID: "did:plc:policymid", Rev: "rev2", Collections: []string{"org.example.record"}, Records: []segment.Event{{Kind: segment.KindCreateResync, DID: "did:plc:policymid", Rev: "rev2", Collection: "org.example.record", Rkey: "present", Payload: []byte(`{"present":true}`)}}, AppendMetadata: metadata}
	planDone := make(chan *SnapshotPlan, 1)
	planErr := make(chan error, 1)
	go func() {
		plan, err := w.PrepareSnapshot(t.Context(), snapshot)
		if err != nil {
			planErr <- err
			return
		}
		planDone <- plan
	}()
	select {
	case <-selector.started:
	case <-time.After(2 * time.Second):
		t.Fatal("prepare did not start")
	}
	requireCompletes(t, 2*time.Second, func() error {
		return gate.Adopt(t.Context(), "policy-mid-prepare", func(*uint64) error {
			_, err := policy.Update(1, []string{"org.example.other", "org.example.record"}, nil)
			return err
		})
	})
	close(selector.release)
	var plan *SnapshotPlan
	select {
	case err := <-planErr:
		require.NoError(t, err)
	case plan = <-planDone:
	case <-time.After(2 * time.Second):
		t.Fatal("prepare did not finish")
	}
	before := w.NextSeq()
	err = w.CommitSnapshot(t.Context(), plan, SnapshotCommitOptions{Gate: gate, Lease: lease})
	require.ErrorIs(t, err, policygate.ErrPolicyChanged)
	require.Equal(t, before, w.NextSeq(), "stale policy commit must not allocate rows")
	_, closer, getErr := db.Get(w.snapshotKey(snapshot.DID))
	require.Error(t, getErr, "stale policy commit must not persist a boundary")
	if closer != nil {
		_ = closer.Close()
	}

	// Re-capture under the new policy revision and commit cleanly.
	fresh, err := gate.Lease(t.Context())
	require.NoError(t, err)
	metadata2 := &AttributionMetadata{
		StreamID: "stream", Policy: attribution.Policy{Revision: 2, Collections: fresh.Policy().Collections},
		Provenance: attribution.ProvenanceReconciliation,
	}
	snapshot.AppendMetadata = metadata2
	plan2, err := w.PrepareSnapshot(t.Context(), snapshot)
	require.NoError(t, err)
	require.NoError(t, w.CommitSnapshot(t.Context(), plan2, SnapshotCommitOptions{Gate: gate, Lease: fresh}))
	_, closer, err = db.Get(w.snapshotKey(snapshot.DID))
	require.NoError(t, err)
	_ = closer.Close()
	rows, _, ok, _ := w.ReadLog().ReadFrom(1, 10)
	require.True(t, ok)
	require.Len(t, rows, 1)
	meta, err := history.Lookup(rows[0].Event().Seq)
	require.NoError(t, err)
	require.EqualValues(t, 2, *meta.PolicyRev)
}

func TestSnapshotCommitWaitsForRewriteWithoutHoldingPolicyGate(t *testing.T) {
	db := newTestStore(t)
	policy, err := selection.Open(db, []string{"org.example.record"})
	require.NoError(t, err)
	history, err := attribution.Open(db, "stream", "gate-wait-rewrite")
	require.NoError(t, err)
	guard := &testRewriteGuard{lockEntered: make(chan struct{}), releaseLock: make(chan struct{})}
	w := snapshotTestWriter(t, Config{Store: db, CollectionPolicy: policy, Attribution: history, AttributionDomain: "gate-wait-rewrite", SnapshotRewriteGuard: guard})
	gate := policygate.New(policy, w, "gate-wait-rewrite")
	lease, err := gate.Lease(t.Context())
	require.NoError(t, err)
	snapshot := Snapshot{DID: "did:plc:gatewait", Rev: "rev2", Collections: []string{"org.example.record"}, Records: []segment.Event{{Kind: segment.KindCreateResync, DID: "did:plc:gatewait", Rev: "rev2", Collection: "org.example.record", Rkey: "present", Payload: []byte(`{"present":true}`)}}, AppendMetadata: &AttributionMetadata{StreamID: "stream", Policy: attribution.Policy{Revision: 1, Collections: []string{"org.example.record"}}, Provenance: attribution.ProvenanceReconciliation}}
	before := w.NextSeq()
	plan, err := w.PrepareSnapshot(t.Context(), snapshot)
	require.NoError(t, err)
	commitDone := make(chan error, 1)
	go func() {
		commitDone <- w.CommitSnapshot(t.Context(), plan, SnapshotCommitOptions{Gate: gate, Lease: lease})
	}()
	select {
	case <-guard.lockEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("commit did not wait for rewrite lock")
	}
	// The commit is waiting for the rewrite lock, before taking the policy token.
	requireCompletes(t, 2*time.Second, func() error {
		return gate.Adopt(t.Context(), "gate-wait-rewrite", func(*uint64) error {
			_, err := policy.Update(1, []string{"org.example.other"}, nil)
			return err
		})
	})
	close(guard.releaseLock)
	require.ErrorIs(t, <-commitDone, policygate.ErrPolicyChanged)
	require.Equal(t, before, w.NextSeq(), "aborted commit must not append rows")
}

type snapshotBatchFault struct {
	mu      sync.Mutex
	failing bool
	prefix  []byte
}

func (f *snapshotBatchFault) BeforeWrite(op store.WriteOp, keys [][]byte) error {
	if op != store.WriteOpBatchCommit {
		return nil
	}
	f.mu.Lock()
	failing, prefix := f.failing, f.prefix
	f.mu.Unlock()
	if !failing {
		return nil
	}
	for _, key := range keys {
		if strings.HasPrefix(string(key), string(prefix)) {
			return errors.New("injected snapshot batch failure")
		}
	}
	return nil
}

func (f *snapshotBatchFault) setFailing(value bool) {
	f.mu.Lock()
	f.failing = value
	f.mu.Unlock()
}

func TestSnapshotBoundaryAndChainStateCommitAtomicallyAndRetryRecovers(t *testing.T) {
	dir := t.TempDir()
	fault := &snapshotBatchFault{prefix: []byte("hypercerts/snapshot/"), failing: true}
	db, err := store.Open(filepath.Join(dir, "meta"), nil, store.WithFaultInjector(fault))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	var durableHookCalls atomic.Int32
	w, err := Open(Config{
		SegmentsDir: filepath.Join(dir, "segments"), Store: db, Logger: logger,
		OnDurableBatch: func(_ context.Context, b *pebble.Batch, _ uint64, _ bool, _ any) (func(), func(error), error) {
			durableHookCalls.Add(1)
			if err := b.Set([]byte("test/chain-state"), []byte("promoted"), nil); err != nil {
				return nil, nil, err
			}
			return nil, nil, nil
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	snapshot := Snapshot{DID: "did:plc:atomic", Rev: "rev2", Collections: []string{"org.example.record"}, Records: []segment.Event{{Kind: segment.KindCreateResync, DID: "did:plc:atomic", Rev: "rev2", Collection: "org.example.record", Rkey: "present", Payload: []byte(`{"present":true}`)}}}
	before := w.NextSeq()
	plan, err := w.PrepareSnapshot(t.Context(), snapshot)
	require.NoError(t, err)
	require.Equal(t, before, w.NextSeq(), "prepare must not write rows")
	_, closer, getErr := db.Get(w.snapshotKey(snapshot.DID))
	require.Error(t, getErr)
	if closer != nil {
		_ = closer.Close()
	}
	require.ErrorContains(t, w.CommitSnapshot(t.Context(), plan, SnapshotCommitOptions{}), "injected snapshot batch failure")
	_, closer, getErr = db.Get([]byte("test/chain-state"))
	require.Error(t, getErr, "failed batch must not stage chain state")
	if closer != nil {
		_ = closer.Close()
	}
	_, _, getErr = db.Get(w.snapshotKey(snapshot.DID))
	require.Error(t, getErr, "failed batch must not persist boundary")
	// Retry with the fault cleared recovers idempotently: the first attempt's
	// segment row is observed by the plan, so no duplicate row is appended.
	fault.setFailing(false)
	require.NoError(t, w.ReconcileSnapshot(t.Context(), snapshot))
	value, closer, err := db.Get([]byte("test/chain-state"))
	require.NoError(t, err)
	require.Equal(t, "promoted", string(value))
	_ = closer.Close()
	_, closer, err = db.Get(w.snapshotKey(snapshot.DID))
	require.NoError(t, err)
	_ = closer.Close()
	require.Positive(t, durableHookCalls.Load())
	var rows []segment.Event
	files, err := SegmentFiles(w.cfg.SegmentsDir)
	require.NoError(t, err)
	for _, file := range files {
		w.rowReader(t, file.Path, &rows)
	}
	matches := 0
	for _, row := range rows {
		if row.DID == snapshot.DID && row.Kind == segment.KindUpdate && row.Rkey == "present" && row.Rev == snapshot.Rev {
			matches++
		}
	}
	require.Equal(t, 1, matches, "retry must not duplicate replacement row")
}
