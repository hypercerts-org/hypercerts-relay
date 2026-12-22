package jetstreamd

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/manifest"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"
)

const (
	selectorTestDID          = "did:plc:selector-target"
	selectorTestCollection   = "app.bsky.feed.post"
	selectorTestOldRev       = "3l3qo2vutsw2b"
	selectorTestSnapshotRev  = "3l3qo2vutsw2c"
	selectorTestSegmentsDir  = "/segments"
	selectorTestSealedFile   = "seg_0000000000.jss"
	selectorTestActiveFile   = "seg_0000000001.jss"
	selectorTestStallTimeout = 5 * time.Second
)

type blockedManifestOpenFS struct {
	vfs.FS
	target      string
	started     chan struct{}
	release     chan struct{}
	startOnce   sync.Once
	releaseOnce sync.Once
}

func (f *blockedManifestOpenFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	if name == f.target {
		f.startOnce.Do(func() { close(f.started) })
		<-f.release
	}
	return f.FS.Open(name, opts...)
}

func (f *blockedManifestOpenFS) releaseLoad() {
	f.releaseOnce.Do(func() { close(f.release) })
}

type failingOpenFS struct {
	vfs.FS
	target string
}

func (f *failingOpenFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	if name == f.target {
		return nil, errors.New("simulated manifest open failure")
	}
	return f.FS.Open(name, opts...)
}

type snapshotReadSpan struct {
	offset int64
	length int64
}

type snapshotOpenTrackingFS struct {
	vfs.FS

	mu    sync.Mutex
	opens map[string]int
	reads map[string][]snapshotReadSpan
}

func newSnapshotOpenTrackingFS(base vfs.FS) *snapshotOpenTrackingFS {
	return &snapshotOpenTrackingFS{
		FS:    base,
		opens: map[string]int{},
		reads: map[string][]snapshotReadSpan{},
	}
}

type snapshotTrackingFile struct {
	vfs.File
	fs   *snapshotOpenTrackingFS
	path string
}

func (f *snapshotTrackingFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.File.ReadAt(p, off)
	if n > 0 {
		f.fs.mu.Lock()
		f.fs.reads[f.path] = append(f.fs.reads[f.path], snapshotReadSpan{offset: off, length: int64(n)})
		f.fs.mu.Unlock()
	}
	return n, err
}

func (f *snapshotOpenTrackingFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	f.mu.Lock()
	f.opens[name]++
	f.mu.Unlock()
	file, err := f.FS.Open(name, opts...)
	if err != nil {
		return nil, err
	}
	return &snapshotTrackingFile{File: file, fs: f, path: name}, nil
}

func (f *snapshotOpenTrackingFS) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.opens = map[string]int{}
	f.reads = map[string][]snapshotReadSpan{}
}

func (f *snapshotOpenTrackingFS) openCount(path string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.opens[path]
}

func (f *snapshotOpenTrackingFS) readOverlaps(path string, start, end int64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, span := range f.reads[path] {
		if span.offset < end && start < span.offset+span.length {
			return true
		}
	}
	return false
}

func writeSelectorSealedSegment(t *testing.T, base vfs.FS, segDir, sealedPath string) {
	t.Helper()
	writeSelectorSealedEvents(t, base, segDir, sealedPath, []segment.Event{{
		Seq: 1, Kind: segment.KindCreate, DID: selectorTestDID,
		Collection: selectorTestCollection, Rkey: "removed", Rev: selectorTestOldRev,
		Payload: []byte{0xa0},
	}})
}

func writeSelectorSealedEvents(t *testing.T, base vfs.FS, segDir, sealedPath string, events []segment.Event) {
	t.Helper()
	require.NoError(t, base.MkdirAll(segDir, 0o755))
	sw, err := segment.New(segment.Config{Path: sealedPath, FS: base, MaxEventsPerBlock: 1})
	require.NoError(t, err)
	defer func() { _ = sw.Close() }()
	for _, ev := range events {
		full, err := sw.Append(ev)
		require.NoError(t, err)
		if full {
			require.NoError(t, sw.Flush())
		}
	}
	require.NoError(t, sw.Flush())
	_, err = sw.Seal()
	require.NoError(t, err)
}

func newSelectorTestWriter(t *testing.T, fs vfs.FS, selector ingest.SnapshotArchiveSelector) *ingest.Writer {
	t.Helper()
	db, err := store.Open(t.TempDir(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	w, err := ingest.Open(ingest.Config{
		SegmentsDir:       selectorTestSegmentsDir,
		FS:                fs,
		Store:             db,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		MaxEventsPerBlock: 1,
		SnapshotSelector:  selector,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	return w
}

func waitManifestStalled(t *testing.T, fs *blockedManifestOpenFS) {
	t.Helper()
	select {
	case <-fs.started:
	case <-time.After(selectorTestStallTimeout):
		t.Fatal("manifest load did not reach the stalled segment open")
	}
}

func selectorTestSnapshot() ingest.Snapshot {
	return ingest.Snapshot{
		DID:         selectorTestDID,
		Rev:         selectorTestSnapshotRev,
		Collections: []string{selectorTestCollection},
		Records: []segment.Event{{
			Kind: segment.KindCreateResync, DID: selectorTestDID,
			Rev: selectorTestSnapshotRev, Collection: selectorTestCollection, Rkey: "present",
		}},
	}
}

func readActiveSelectorEvents(t *testing.T, fs vfs.FS, path string) []segment.Event {
	t.Helper()
	var rows []segment.Event
	require.NoError(t, segment.WalkActiveFS(fs, path, func(events []segment.Event) error {
		rows = append(rows, events...)
		return nil
	}))
	return rows
}

func readActiveSelectorRows(t *testing.T, fs vfs.FS, path string) map[string]segment.Kind {
	t.Helper()
	got := map[string]segment.Kind{}
	for _, row := range readActiveSelectorEvents(t, fs, path) {
		got[row.Rkey] = row.Kind
	}
	return got
}

func TestManifestSnapshotSelectorUsesDirectScanDuringWarmup(t *testing.T) {
	baseFS := vfs.NewMem()
	trackingFS := newSnapshotOpenTrackingFS(baseFS)
	sealedPath := filepath.Join(selectorTestSegmentsDir, selectorTestSealedFile)
	activePath := filepath.Join(selectorTestSegmentsDir, selectorTestActiveFile)
	writeSelectorSealedSegment(t, baseFS, selectorTestSegmentsDir, sealedPath)

	manifestFS := &blockedManifestOpenFS{
		FS:      trackingFS,
		target:  sealedPath,
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	t.Cleanup(manifestFS.releaseLoad)
	m, err := manifest.OpenBackground(context.Background(), manifest.Options{
		SegmentsDir: selectorTestSegmentsDir,
		FS:          manifestFS,
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	waitManifestStalled(t, manifestFS)
	require.False(t, m.Ready(), "manifest must still be warming up")

	w := newSelectorTestWriter(t, trackingFS, newManifestSnapshotSelector(m))
	trackingFS.reset()

	ctx, cancel := context.WithTimeout(t.Context(), selectorTestStallTimeout)
	defer cancel()
	require.NoError(t, w.ReconcileSnapshot(ctx, selectorTestSnapshot()))
	require.False(t, m.Ready(), "snapshot reconciliation must not wait for manifest readiness")
	require.NotZero(t, trackingFS.openCount(sealedPath), "fallback must scan the sealed segment directly")

	got := readActiveSelectorRows(t, baseFS, activePath)
	require.Equal(t, segment.KindUpdate, got["present"])
	require.Equal(t, segment.KindDelete, got["removed"], "direct scan must observe the sealed row")

	manifestFS.releaseLoad()
	waitCtx, waitCancel := context.WithTimeout(t.Context(), selectorTestStallTimeout)
	defer waitCancel()
	require.NoError(t, m.Wait(waitCtx))
	require.True(t, m.Ready())

	selector := newManifestSnapshotSelector(m)
	active, err := selector.ActiveSegmentPaths(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{activePath}, active)
	selections, err := selector.SelectBlocksForDID(t.Context(), selectorTestDID)
	require.NoError(t, err)
	require.Len(t, selections, 1)
	require.Equal(t, sealedPath, selections[0].Path)
	require.NotEmpty(t, selections[0].Blocks)
}

func TestManifestSnapshotSelectorReconcilesNonAdjacentSelectedBlocks(t *testing.T) {
	baseFS := vfs.NewMem()
	trackingFS := newSnapshotOpenTrackingFS(baseFS)
	sealedPath := filepath.Join(selectorTestSegmentsDir, selectorTestSealedFile)
	activePath := filepath.Join(selectorTestSegmentsDir, selectorTestActiveFile)
	const noiseDID = "did:plc:selector-noise"
	writeSelectorSealedEvents(t, baseFS, selectorTestSegmentsDir, sealedPath, []segment.Event{
		{
			Seq: 1, Kind: segment.KindCreate, DID: selectorTestDID,
			Collection: selectorTestCollection, Rkey: "removed", Rev: selectorTestOldRev,
			Payload: []byte{0xa0},
		},
		{
			Seq: 2, Kind: segment.KindCreate, DID: noiseDID,
			Collection: selectorTestCollection, Rkey: "noise", Rev: selectorTestOldRev,
			Payload: []byte{0xa1},
		},
		{
			Seq: 3, Kind: segment.KindCreate, DID: selectorTestDID,
			Collection: selectorTestCollection, Rkey: "removed2", Rev: selectorTestOldRev,
			Payload: []byte{0xa2},
		},
	})

	// Capture the exact on-disk block body ranges so the test can prove which
	// blocks reconciliation actually decoded, independent of timing or logs.
	verified, err := segment.Open(segment.ReaderConfig{Path: sealedPath, FS: baseFS})
	require.NoError(t, err, "fixture must be a sealed segment")
	blocks := verified.Blocks()
	require.NoError(t, verified.Close())
	require.Len(t, blocks, 3)
	blockBodyRange := func(i int) (int64, int64) {
		start := int64(blocks[i].Offset) + 8
		return start, start + int64(blocks[i].CompressedSize)
	}

	m, err := manifest.OpenBackground(t.Context(), manifest.Options{
		SegmentsDir: selectorTestSegmentsDir,
		FS:          trackingFS,
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	require.NoError(t, m.Wait(t.Context()))
	require.True(t, m.Ready())
	require.Equal(t, 1, m.SegmentCount())

	selector := newManifestSnapshotSelector(m)
	selections, err := selector.SelectBlocksForDID(t.Context(), selectorTestDID)
	require.NoError(t, err)
	require.Len(t, selections, 1)
	require.Equal(t, sealedPath, selections[0].Path)
	require.Equal(t, []int{0, 2}, selections[0].Blocks, "manifest blooms must pick only the target blocks")

	w := newSelectorTestWriter(t, trackingFS, selector)
	trackingFS.reset()
	require.NoError(t, w.ReconcileSnapshot(t.Context(), selectorTestSnapshot()))

	start0, end0 := blockBodyRange(0)
	start1, end1 := blockBodyRange(1)
	start2, end2 := blockBodyRange(2)
	require.True(t, trackingFS.readOverlaps(sealedPath, start0, end0), "selected block 0 must be decoded")
	require.False(t, trackingFS.readOverlaps(sealedPath, start1, end1), "noise-only block 1 must not be decoded")
	require.True(t, trackingFS.readOverlaps(sealedPath, start2, end2), "selected block 2 must be decoded")

	rows := readActiveSelectorEvents(t, baseFS, activePath)
	got := map[string]segment.Kind{}
	for _, row := range rows {
		got[row.Rkey] = row.Kind
		require.Equal(t, selectorTestDID, row.DID, "reconcile must emit only target-DID rows")
	}
	require.Equal(t, map[string]segment.Kind{
		"present":  segment.KindUpdate,
		"removed":  segment.KindDelete,
		"removed2": segment.KindDelete,
	}, got)
	require.NotContains(t, got, "noise", "noise DID row must not be emitted")
}

func TestManifestSnapshotSelectorCancellationDuringWarmupDoesNotScan(t *testing.T) {
	baseFS := vfs.NewMem()
	trackingFS := newSnapshotOpenTrackingFS(baseFS)
	sealedPath := filepath.Join(selectorTestSegmentsDir, selectorTestSealedFile)
	writeSelectorSealedSegment(t, baseFS, selectorTestSegmentsDir, sealedPath)

	manifestFS := &blockedManifestOpenFS{
		FS:      trackingFS,
		target:  sealedPath,
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	t.Cleanup(manifestFS.releaseLoad)
	m, err := manifest.OpenBackground(context.Background(), manifest.Options{
		SegmentsDir: selectorTestSegmentsDir,
		FS:          manifestFS,
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	waitManifestStalled(t, manifestFS)

	w := newSelectorTestWriter(t, trackingFS, newManifestSnapshotSelector(m))
	trackingFS.reset()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	selector := newManifestSnapshotSelector(m)
	_, err = selector.ActiveSegmentPaths(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, ingest.ErrSnapshotSelectorUnavailable)

	require.ErrorIs(t, w.ReconcileSnapshot(ctx, selectorTestSnapshot()), context.Canceled)
	require.Zero(t, trackingFS.openCount(sealedPath), "canceled reconciliation must not fall back to scanning")
	require.False(t, m.Ready())
}

func TestManifestSnapshotSelectorFallsBackAfterManifestLoadError(t *testing.T) {
	baseFS := vfs.NewMem()
	sealedPath := filepath.Join(selectorTestSegmentsDir, selectorTestSealedFile)
	activePath := filepath.Join(selectorTestSegmentsDir, selectorTestActiveFile)
	writeSelectorSealedSegment(t, baseFS, selectorTestSegmentsDir, sealedPath)

	m, err := manifest.OpenBackground(context.Background(), manifest.Options{
		SegmentsDir: selectorTestSegmentsDir,
		FS:          &failingOpenFS{FS: baseFS, target: sealedPath},
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	require.Error(t, m.Wait(t.Context()), "manifest load failure must be reported")
	require.True(t, m.Ready(), "a finished failed load is still ready")

	w := newSelectorTestWriter(t, baseFS, newManifestSnapshotSelector(m))
	require.NoError(t, w.ReconcileSnapshot(t.Context(), selectorTestSnapshot()))

	got := readActiveSelectorRows(t, baseFS, activePath)
	require.Equal(t, segment.KindUpdate, got["present"])
	require.Equal(t, segment.KindDelete, got["removed"], "manifest load errors must still fail open to direct scan")
}
