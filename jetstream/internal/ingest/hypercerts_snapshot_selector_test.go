package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"

	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"
)

type snapshotSelectorStub struct {
	selections  []SnapshotBlockSelection
	activePaths []string
	selectErr   error
	activeErr   error
	selectCalls int
	activeCalls int
	lastDID     string
	selectFunc  func(context.Context, string) ([]SnapshotBlockSelection, error)
}

func (s *snapshotSelectorStub) SelectBlocksForDID(ctx context.Context, did string) ([]SnapshotBlockSelection, error) {
	s.selectCalls++
	s.lastDID = did
	if s.selectFunc != nil {
		return s.selectFunc(ctx, did)
	}
	if s.selectErr != nil {
		return nil, s.selectErr
	}
	return s.selections, nil
}

func (s *snapshotSelectorStub) ActiveSegmentPaths(ctx context.Context) ([]string, error) {
	s.activeCalls++
	if s.activeErr != nil {
		return nil, s.activeErr
	}
	return s.activePaths, nil
}

type snapshotOpenTrackingFS struct {
	vfs.FS

	mu     sync.Mutex
	opens  map[string]int
	failOn map[string]bool
}

func newSnapshotOpenTrackingFS(base vfs.FS) *snapshotOpenTrackingFS {
	return &snapshotOpenTrackingFS{
		FS:     base,
		opens:  map[string]int{},
		failOn: map[string]bool{},
	}
}

func (f *snapshotOpenTrackingFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	f.mu.Lock()
	f.opens[name]++
	fail := f.failOn[name]
	f.mu.Unlock()
	if fail {
		return nil, fmt.Errorf("unexpected open of %s", name)
	}
	return f.FS.Open(name, opts...)
}

func (f *snapshotOpenTrackingFS) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.opens = map[string]int{}
}

func (f *snapshotOpenTrackingFS) failPath(path string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failOn[path] = true
}

func (f *snapshotOpenTrackingFS) openCount(path string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.opens[path]
}

func newSnapshotSelectorTestWriter(t *testing.T, cfg Config) *Writer {
	t.Helper()
	cfg.SegmentsDir = filepath.Join(t.TempDir(), "segments")
	if cfg.Store == nil {
		cfg.Store = newTestStore(t)
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	w, err := Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	return w
}

func readActiveSnapshotRows(t *testing.T, fs vfs.FS, path string) []segment.Event {
	t.Helper()
	var rows []segment.Event
	require.NoError(t, segment.WalkActiveFS(fs, path, func(events []segment.Event) error {
		rows = append(rows, events...)
		return nil
	}))
	return rows
}

func TestReconcileSnapshotSelectorSkipsSealedMissesAndWalksActiveAndUnresident(t *testing.T) {
	const (
		did        = "did:plc:selector-target"
		collection = "app.bsky.feed.post"
		revOld     = "3l3qo2vutsw2b"
		revSnap    = "3l3qo2vutsw2c"
	)
	baseFS := vfs.NewMem()
	trackingFS := newSnapshotOpenTrackingFS(baseFS)
	w := newSnapshotSelectorTestWriter(t, Config{FS: trackingFS, MaxEventsPerBlock: 1})
	dir := w.cfg.SegmentsDir

	noise := segment.Event{Kind: segment.KindCreate, DID: "did:plc:noise", Collection: collection, Rkey: "noise", Rev: revOld}
	require.NoError(t, w.Append(t.Context(), &noise))
	require.NoError(t, w.ForceRotate(t.Context()))
	sealedMissPath := filepath.Join(dir, SegmentFilename(0))

	unresidentRow := segment.Event{Kind: segment.KindCreate, DID: did, Collection: collection, Rkey: "sealed-old", Rev: revOld}
	require.NoError(t, w.Append(t.Context(), &unresidentRow))
	require.NoError(t, w.ForceRotate(t.Context()))
	sealedUnresidentPath := filepath.Join(dir, SegmentFilename(1))

	activeRow := segment.Event{Kind: segment.KindCreate, DID: did, Collection: collection, Rkey: "active-old", Rev: revOld}
	require.NoError(t, w.Append(t.Context(), &activeRow))
	activePath := filepath.Join(dir, SegmentFilename(2))
	require.Equal(t, uint64(2), w.ActiveIndex())

	selector := &snapshotSelectorStub{activePaths: []string{sealedUnresidentPath, activePath}}
	w.cfg.SnapshotSelector = selector
	trackingFS.reset()
	trackingFS.failPath(sealedMissPath)

	snapshot := Snapshot{
		DID: did, Rev: revSnap, Collections: []string{collection},
		Records: []segment.Event{{Kind: segment.KindCreateResync, DID: did, Rev: revSnap, Collection: collection, Rkey: "present"}},
	}
	require.NoError(t, w.ReconcileSnapshot(t.Context(), snapshot))

	require.Equal(t, 1, selector.selectCalls)
	require.Equal(t, did, selector.lastDID)
	require.Equal(t, 1, selector.activeCalls)
	require.Zero(t, trackingFS.openCount(sealedMissPath), "sealed bloom miss must not be opened")
	require.NotZero(t, trackingFS.openCount(sealedUnresidentPath), "unresident sealed path must be scanned")
	require.NotZero(t, trackingFS.openCount(activePath), "active path must be scanned")

	rows := readActiveSnapshotRows(t, baseFS, activePath)
	got := map[string]segment.Kind{}
	for _, row := range rows {
		got[row.Rkey] = row.Kind
	}
	require.Equal(t, segment.KindUpdate, got["present"])
	require.Equal(t, segment.KindDelete, got["sealed-old"])
	require.Equal(t, segment.KindDelete, got["active-old"])
}

func TestReconcileSnapshotSelectorCancellationStopsWaitWithoutFallbackScan(t *testing.T) {
	const (
		did        = "did:plc:selector-cancel"
		collection = "app.bsky.feed.post"
		revOld     = "3l3qo2vutsw2b"
		revSnap    = "3l3qo2vutsw2c"
	)
	baseFS := vfs.NewMem()
	trackingFS := newSnapshotOpenTrackingFS(baseFS)
	w := newSnapshotSelectorTestWriter(t, Config{FS: trackingFS, MaxEventsPerBlock: 1})
	dir := w.cfg.SegmentsDir

	row := segment.Event{Kind: segment.KindCreate, DID: "did:plc:noise", Collection: collection, Rkey: "noise", Rev: revOld}
	require.NoError(t, w.Append(t.Context(), &row))
	require.NoError(t, w.ForceRotate(t.Context()))
	sealedPath := filepath.Join(dir, SegmentFilename(0))

	started := make(chan struct{})
	selector := &snapshotSelectorStub{selectFunc: func(ctx context.Context, _ string) ([]SnapshotBlockSelection, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	w.cfg.SnapshotSelector = selector
	trackingFS.reset()
	trackingFS.failPath(sealedPath)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- w.ReconcileSnapshot(ctx, Snapshot{
			DID: did, Rev: revSnap, Collections: []string{collection},
			Records: []segment.Event{{Kind: segment.KindCreateResync, DID: did, Rev: revSnap, Collection: collection, Rkey: "present"}},
		})
	}()
	<-started
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Zero(t, trackingFS.openCount(sealedPath), "cancelled selector wait must not fall back to opening sealed segments")
}

func TestReconcileSnapshotSelectorReadsBloomSelectedBlocks(t *testing.T) {
	const (
		did        = "did:plc:selector-blocks"
		collection = "app.bsky.feed.post"
		revOld     = "3l3qo2vutsw2b"
		revSnap    = "3l3qo2vutsw2c"
	)
	baseFS := vfs.NewMem()
	trackingFS := newSnapshotOpenTrackingFS(baseFS)
	w := newSnapshotSelectorTestWriter(t, Config{FS: trackingFS, MaxEventsPerBlock: 1})
	dir := w.cfg.SegmentsDir

	for _, ev := range []segment.Event{
		{Kind: segment.KindCreate, DID: did, Collection: collection, Rkey: "removed", Rev: revOld},
		{Kind: segment.KindCreate, DID: "did:plc:noise", Collection: collection, Rkey: "noise", Rev: revOld},
		{Kind: segment.KindCreate, DID: did, Collection: collection, Rkey: "removed2", Rev: revOld},
	} {
		require.NoError(t, w.Append(t.Context(), &ev))
	}
	require.NoError(t, w.ForceRotate(t.Context()))
	sealedPath := filepath.Join(dir, SegmentFilename(0))
	activePath := filepath.Join(dir, SegmentFilename(1))

	r, err := segment.Open(segment.ReaderConfig{Path: sealedPath, FS: baseFS})
	require.NoError(t, err)
	selected, err := r.BlocksContainingDID(did)
	require.NoError(t, r.Close())
	require.NoError(t, err)
	require.Equal(t, []int{0, 2}, selected, "premise: pruning skips the noise block")

	selector := &snapshotSelectorStub{
		selections:  []SnapshotBlockSelection{{Path: sealedPath, Blocks: selected}},
		activePaths: []string{activePath},
	}
	w.cfg.SnapshotSelector = selector
	trackingFS.reset()

	snapshot := Snapshot{
		DID: did, Rev: revSnap, Collections: []string{collection},
		Records: []segment.Event{{Kind: segment.KindCreateResync, DID: did, Rev: revSnap, Collection: collection, Rkey: "present"}},
	}
	require.NoError(t, w.ReconcileSnapshot(t.Context(), snapshot))
	require.Equal(t, 1, selector.selectCalls)
	require.Equal(t, 1, trackingFS.openCount(sealedPath))

	rows := readActiveSnapshotRows(t, baseFS, activePath)
	got := map[string]segment.Kind{}
	for _, row := range rows {
		got[row.Rkey] = row.Kind
	}
	require.Equal(t, segment.KindUpdate, got["present"])
	require.Equal(t, segment.KindDelete, got["removed"])
	require.Equal(t, segment.KindDelete, got["removed2"])
	_, noiseEmitted := got["noise"]
	require.False(t, noiseEmitted)
}

func TestReconcileSnapshotSelectorFailsOpen(t *testing.T) {
	const (
		did        = "did:plc:selector-failopen"
		collection = "app.bsky.feed.post"
		revOld     = "3l3qo2vutsw2b"
		revSnap    = "3l3qo2vutsw2c"
	)
	for _, tc := range []struct {
		name      string
		configure func(t *testing.T, sealedPath string) *snapshotSelectorStub
	}{
		{
			name: "selection error",
			configure: func(t *testing.T, sealedPath string) *snapshotSelectorStub {
				return &snapshotSelectorStub{selectErr: errors.New("bloom metadata unavailable")}
			},
		},
		{
			name: "active paths error",
			configure: func(t *testing.T, sealedPath string) *snapshotSelectorStub {
				return &snapshotSelectorStub{activeErr: errors.New("list segments unavailable")}
			},
		},
		{
			name: "invalid block selection",
			configure: func(t *testing.T, sealedPath string) *snapshotSelectorStub {
				return &snapshotSelectorStub{selections: []SnapshotBlockSelection{{Path: sealedPath, Blocks: []int{99}}}}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			baseFS := vfs.NewMem()
			w := newSnapshotSelectorTestWriter(t, Config{FS: baseFS, MaxEventsPerBlock: 1})
			dir := w.cfg.SegmentsDir
			row := segment.Event{Kind: segment.KindCreate, DID: did, Collection: collection, Rkey: "removed", Rev: revOld}
			require.NoError(t, w.Append(t.Context(), &row))
			require.NoError(t, w.ForceRotate(t.Context()))
			sealedPath := filepath.Join(dir, SegmentFilename(0))
			activePath := filepath.Join(dir, SegmentFilename(1))

			w.cfg.SnapshotSelector = tc.configure(t, sealedPath)
			snapshot := Snapshot{
				DID: did, Rev: revSnap, Collections: []string{collection},
				Records: []segment.Event{{Kind: segment.KindCreateResync, DID: did, Rev: revSnap, Collection: collection, Rkey: "present"}},
			}
			require.NoError(t, w.ReconcileSnapshot(context.Background(), snapshot))

			rows := readActiveSnapshotRows(t, baseFS, activePath)
			got := map[string]segment.Kind{}
			for _, row := range rows {
				got[row.Rkey] = row.Kind
			}
			require.Equal(t, segment.KindUpdate, got["present"])
			require.Equal(t, segment.KindDelete, got["removed"], "fail-open scan must still observe sealed rows")
		})
	}
}
