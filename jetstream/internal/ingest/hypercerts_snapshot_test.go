package ingest

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/gt"
	"github.com/stretchr/testify/require"
)

func TestSnapshotBoundaryDoesNotCrossBootstrapSequenceDomain(t *testing.T) {
	st := newTestStore(t)
	policy, err := selection.Open(st, []string{"org.example.record"})
	require.NoError(t, err)
	cfg := Config{Store: st, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), CollectionPolicy: policy, SegmentsDir: filepath.Join(t.TempDir(), "bootstrap"), SeqKey: "live_segments/seq/next", AsyncFlushWorkers: 2, MaxEventsPerBlock: 1}
	bootstrap, err := Open(cfg)
	require.NoError(t, err)
	snapshot := Snapshot{DID: "did:plc:test", Rev: "rev2", Collections: []string{"org.example.record"}, Records: []segment.Event{{Kind: segment.KindCreateResync, DID: "did:plc:test", Rev: "rev2", Collection: "org.example.record", Rkey: "present"}}}
	require.NoError(t, bootstrap.ReconcileSnapshot(t.Context(), snapshot))
	require.NoError(t, bootstrap.Close())
	cfg.SeqKey = seqNextKey
	cfg.SegmentsDir = filepath.Join(t.TempDir(), "steady")
	steady, err := Open(cfg)
	require.NoError(t, err)
	defer steady.Close()
	imported := snapshot.Records[0]
	require.NoError(t, steady.Append(t.Context(), &imported))
	require.NotZero(t, imported.Seq, "bootstrap boundary must not filter rows before their merge into steady archive")
}

func TestHypercertsScopedSnapshotPreservesConcurrentAndOtherCollections(t *testing.T) {
	dir := t.TempDir()
	db, err := store.Open(dir, nil)
	require.NoError(t, err)
	defer db.Close()
	policy, err := selection.Open(db, []string{"app.bsky.feed.post", "app.bsky.feed.like"})
	require.NoError(t, err)
	cfg := Config{SegmentsDir: filepath.Join(dir, "segments"), Store: db, CollectionPolicy: policy, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	w, err := Open(cfg)
	require.NoError(t, err)
	record := func(coll, key, rev string, kind segment.Kind) segment.Event {
		return segment.Event{DID: "did:plc:snapshot", Collection: coll, Rkey: key, Rev: rev, Kind: kind}
	}
	for _, r := range []segment.Event{
		record("app.bsky.feed.like", "other", "3l3qo2vutsw2b", segment.KindCreate),
		record("app.bsky.feed.post", "remove", "3l3qo2vutsw2b", segment.KindCreate),
		record("app.bsky.feed.post", "newer", "3l3qo2vutsw2d", segment.KindUpdate),
	} {
		require.NoError(t, w.Append(t.Context(), &r))
	}
	snapshot := Snapshot{DID: "did:plc:snapshot", Rev: "3l3qo2vutsw2c", Collections: []string{"app.bsky.feed.post"}, Records: []segment.Event{record("app.bsky.feed.post", "newer", "3l3qo2vutsw2c", segment.KindCreateResync), record("app.bsky.feed.post", "snapshot", "3l3qo2vutsw2c", segment.KindCreateResync)}}
	require.NoError(t, w.ReconcileSnapshot(t.Context(), snapshot))
	next := w.NextSeq()
	require.NoError(t, w.ReconcileSnapshot(t.Context(), snapshot))
	require.Equal(t, next, w.NextSeq(), "retry must be idempotent")
	stale := record("app.bsky.feed.post", "snapshot", "3l3qo2vutsw2b", segment.KindDelete)
	require.NoError(t, w.Append(t.Context(), &stale))
	require.Zero(t, stale.Seq)
	require.NoError(t, w.Close())
	w, err = Open(cfg)
	require.NoError(t, err)
	defer w.Close()
	require.NoError(t, w.Append(t.Context(), &stale))
	require.Zero(t, stale.Seq, "snapshot boundary survives restart")
	files, err := SegmentFiles(cfg.SegmentsDir)
	require.NoError(t, err)
	var rows []segment.Event
	for _, file := range files {
		require.NoError(t, segment.WalkActive(file.Path, func(events []segment.Event) error { rows = append(rows, events...); return nil }))
	}
	var removed, other, newer int
	for _, r := range rows {
		require.NotEqual(t, segment.KindSync, r.Kind)
		switch r.Rkey {
		case "other":
			other++
			require.Equal(t, segment.KindCreate, r.Kind)
		case "newer":
			newer++
			require.Equal(t, "3l3qo2vutsw2d", r.Rev)
		case "remove":
			if r.Kind == segment.KindDelete {
				removed++
			}
		}
	}
	require.Equal(t, 1, other)
	require.Equal(t, 1, newer)
	require.Equal(t, 1, removed)
}

func TestHypercertsManagedSnapshotWritesRowsAndAttribution(t *testing.T) {
	for _, mode := range []struct {
		name    string
		workers int
	}{{"sync", 0}, {"async", 2}} {
		t.Run(mode.name, func(t *testing.T) {
			w := newTestWriter(t, Config{AsyncFlushWorkers: mode.workers, MaxEventsPerBlock: 1})
			manager, err := attribution.Open(w.cfg.Store, "stream", "snapshot-attribution")
			require.NoError(t, err)
			w.cfg.Attribution = manager
			w.cfg.AttributionDomain = "snapshot-attribution"
			w.cfg.CollectionPolicy, err = selection.Open(w.cfg.Store, []string{"org.example.record"})
			require.NoError(t, err)
			policy := attribution.Policy{Revision: 1, Collections: []string{"org.example.record"}}
			snapshot := Snapshot{
				DID: "did:plc:snapshot-attribution", Rev: "rev2", Collections: []string{"org.example.record"},
				Records:        []segment.Event{{Kind: segment.KindCreateResync, DID: "did:plc:snapshot-attribution", Rev: "rev2", Collection: "org.example.record", Rkey: "present", Payload: []byte(`{"value":true}`)}},
				AppendMetadata: &AttributionMetadata{StreamID: "stream", Policy: policy, Provenance: attribution.ProvenanceSnapshot},
			}
			// Seed prior state so reconciliation must emit an actual generated delete.
			old := segment.Event{Kind: segment.KindCreate, DID: snapshot.DID, Rev: "rev1", Collection: "org.example.record", Rkey: "removed", Payload: []byte(`{"old":true}`)}
			old.Seq = w.nextSeq
			boundarySeq := uint64(1)
			boundaryID := "prior-snapshot"
			preparedOld, err := manager.PrepareSegment(old, "stream", policy, attribution.ProvenanceSnapshot, attribution.Boundary{Seq: &boundarySeq, SnapshotID: &boundaryID})
			require.NoError(t, err)
			old.Seq = preparedOld.Event.Seq
			_, err = w.active.Append(old)
			require.NoError(t, err)
			w.nextSeq++
			w.cfg.Metrics.setNextSeq(w.nextSeq)
			w.readLog.append(&old)
			require.NoError(t, w.Flush(context.Background()))
			before := w.NextSeq()
			require.NoError(t, w.ReconcileSnapshot(context.Background(), snapshot))
			require.Equal(t, before+2, w.NextSeq(), "snapshot replacement and generated delete are appended")
			require.NoError(t, w.Flush(context.Background()))
			assertManagedSnapshotRowsAndAttribution(t, w.cfg.SegmentsDir, before, manager)
		})
	}
}

func assertManagedSnapshotRowsAndAttribution(t *testing.T, segmentsDir string, before uint64, manager *attribution.Manager) {
	t.Helper()
	files, err := SegmentFiles(segmentsDir)
	require.NoError(t, err)
	var rows []segment.Event
	for _, file := range files {
		require.NoError(t, segment.WalkActive(file.Path, func(events []segment.Event) error {
			rows = append(rows, events...)
			return nil
		}))
	}
	var replacement, generatedDelete *segment.Event
	for i := range rows {
		row := &rows[i]
		if row.Seq < before {
			continue
		}
		if row.Rkey == "present" && row.Kind == segment.KindUpdate {
			replacement = row
		}
		if row.Rkey == "removed" && row.Kind == segment.KindDelete {
			generatedDelete = row
		}
	}
	require.NotNil(t, replacement)
	require.NotNil(t, generatedDelete)
	for _, row := range []*segment.Event{replacement, generatedDelete} {
		got, err := manager.Lookup(row.Seq)
		require.NoError(t, err)
		require.Equal(t, attribution.ProvenanceSnapshot, got.Provenance)
		require.EqualValues(t, 1, *got.PolicyRev)
	}
}

func TestHypercertsMixedSnapshotSyncAndConcurrentAccountDeletion(t *testing.T) {
	dir := t.TempDir()
	db, err := store.Open(dir, nil)
	require.NoError(t, err)
	defer db.Close()
	policy, err := selection.Open(db, []string{"app.bsky.feed.post"})
	require.NoError(t, err)
	w, err := Open(Config{Logger: slog.Default(), SegmentsDir: filepath.Join(dir, "segments"), Store: db, CollectionPolicy: policy})
	require.NoError(t, err)
	defer w.Close()
	did := "did:plc:snapshot"
	post := segment.Event{DID: did, Rev: "3l3qo2vutsw2d", Kind: segment.KindCreateResync, Collection: "app.bsky.feed.post", Rkey: "new"}
	require.NoError(t, w.ReconcileSnapshot(t.Context(), Snapshot{DID: did, Rev: post.Rev, Collections: []string{post.Collection}, Records: []segment.Event{post}}))
	_, err = policy.Update(1, []string{"app.bsky.feed.post", "app.bsky.feed.like"}, nil)
	require.NoError(t, err)
	like := segment.Event{DID: did, Rev: "3l3qo2vutsw2b", Kind: segment.KindCreate, Collection: "app.bsky.feed.like", Rkey: "missing"}
	require.NoError(t, w.Append(t.Context(), &like))
	handled, err := w.ReconcileSync(t.Context(), did, "3l3qo2vutsw2c", nil)
	require.NoError(t, err)
	require.True(t, handled)
	require.NoError(t, w.Flush(t.Context()))
	files, err := SegmentFiles(filepath.Join(dir, "segments"))
	require.NoError(t, err)
	var rows []segment.Event
	for _, f := range files {
		require.NoError(t, segment.WalkActive(f.Path, func(es []segment.Event) error { rows = append(rows, es...); return nil }))
	}
	ts := tombstone.New()
	for i := range rows {
		err := ts.Observe(&rows[i])
		require.NoError(t, err)
	}
	survived := false
	deletedLike := false
	for _, r := range rows {
		require.NotEqual(t, segment.KindSync, r.Kind)
		if r.Rkey == "new" {
			drop, _ := ts.Snapshot().ShouldDrop(&r)
			require.False(t, drop)
			survived = true
		}
		if r.Rkey == "missing" && r.Kind == segment.KindDelete {
			deletedLike = true
		}
	}
	require.True(t, survived)
	require.True(t, deletedLike)
	account := comatproto.SyncSubscribeRepos_Account{DID: did, Active: false, Status: gt.Some("deleted")}
	payload, err := account.MarshalCBOR()
	require.NoError(t, err)
	ev := segment.Event{Kind: segment.KindAccount, DID: did, Payload: payload}
	require.NoError(t, w.Append(t.Context(), &ev))
	next := w.NextSeq()
	post.Rev = "3l3qo2vutsw2e"
	post.Rkey = "resurrect"
	require.ErrorIs(t, w.ReconcileSnapshot(t.Context(), Snapshot{DID: did, Rev: post.Rev, Collections: []string{post.Collection}, Records: []segment.Event{post}}), ErrAccountUnavailable)
	require.Equal(t, next, w.NextSeq())
	// hypercerts: the sync entry points report the same outcome instead of
	// success, so a caller can tell that nothing was published.
	_, err = w.ReconcileSyncWithCollections(t.Context(), did, post.Rev, []segment.Event{post}, []string{post.Collection})
	require.ErrorIs(t, err, ErrAccountUnavailable)
	require.Equal(t, next, w.NextSeq())
}

func TestHypercertsFirstSyncAlwaysUsesSnapshotSerialization(t *testing.T) {
	db, err := store.Open(t.TempDir(), nil)
	require.NoError(t, err)
	defer db.Close()
	policy, err := selection.Open(db, []string{"app.bsky.feed.post"})
	require.NoError(t, err)
	called := false
	w, err := Open(Config{Logger: slog.Default(), SegmentsDir: filepath.Join(t.TempDir(), "segments"), Store: db, CollectionPolicy: policy, ReconcileSnapshot: func(_ context.Context, s Snapshot) error {
		called = true
		require.Equal(t, "did:plc:first", s.DID)
		return nil
	}})
	require.NoError(t, err)
	defer w.Close()
	handled, err := w.ReconcileSync(t.Context(), "did:plc:first", "3l3qo2vutsw2c", nil)
	require.NoError(t, err)
	require.True(t, handled)
	require.True(t, called)
}

// hypercerts: TECH-932 F8 — unreconcilable upstream #sync replacement sets must
// surface as ErrSyncRecordMismatch so the live consumer drops the event instead
// of ending Run in a restart loop.

func TestReconcileSyncRecordMismatchIsSentinel(t *testing.T) {
	did, rev := "did:plc:mismatch", "3l4qkcqzmcs2c"
	cols := []string{"app.bsky.feed.post"}
	rows := []segment.Event{
		{Kind: segment.KindCreate, DID: did, Rev: rev, Collection: cols[0], Rkey: "ok"},
		{Kind: segment.KindCreate, DID: did, Rev: "3l4qkcqzmcs2z", Collection: cols[0], Rkey: "wrongrev"},
	}

	reached := false
	w := &Writer{cfg: Config{ReconcileSnapshot: func(context.Context, Snapshot) error {
		reached = true
		return nil
	}}}

	_, err := w.ReconcileSyncWithMetadata(t.Context(), did, rev, rows, cols, AttributionMetadata{})
	require.ErrorIs(t, err, ErrSyncRecordMismatch)
	require.ErrorIs(t, w.reconcileSync(t.Context(), did, rev, rows, cols), ErrSyncRecordMismatch)
	require.False(t, reached, "a mismatched row must fail before any reconciliation or write")
}

// The same key in two snapshot rows maps to the drop sentinel, not an
// unclassified error that would end the live consumer.
func TestPlanReplacementDuplicateRecordIsSentinel(t *testing.T) {
	did, rev := "did:plc:dupe", "3l4qkcqzmcs2c"
	s := &snapshotArchiveState{latest: map[string]segment.Event{}}
	snap := Snapshot{
		DID: did, Rev: rev, Collections: []string{"app.bsky.feed.post"},
		Records: []segment.Event{
			{Kind: segment.KindCreate, DID: did, Rev: rev, Collection: "app.bsky.feed.post", Rkey: "twice"},
			{Kind: segment.KindCreate, DID: did, Rev: rev, Collection: "app.bsky.feed.post", Rkey: "twice"},
		},
	}
	_, err := s.planReplacement(snap)
	require.ErrorIs(t, err, ErrSyncRecordMismatch)
}

// The other snapshot tests reconcile against the active segment only. A sealed
// segment is read through its DID blooms, so the target's rows in non-adjacent
// blocks must all still be found.
func TestReconcileSnapshotFindsRowsInBloomSelectedSealedBlocks(t *testing.T) {
	const (
		did        = "did:plc:sealedtarget"
		collection = "app.bsky.feed.post"
		revOld     = "3l3qo2vutsw2b"
		revSnap    = "3l3qo2vutsw2c"
	)
	w := newTestWriter(t, Config{MaxEventsPerBlock: 1})
	for _, ev := range []segment.Event{
		{Kind: segment.KindCreate, DID: did, Collection: collection, Rkey: "removed", Rev: revOld},
		{Kind: segment.KindCreate, DID: "did:plc:noise", Collection: collection, Rkey: "noise", Rev: revOld},
		{Kind: segment.KindCreate, DID: did, Collection: collection, Rkey: "removed2", Rev: revOld},
	} {
		require.NoError(t, w.Append(t.Context(), &ev))
	}
	require.NoError(t, w.ForceRotate(t.Context()))

	r, err := segment.Open(segment.ReaderConfig{Path: filepath.Join(w.cfg.SegmentsDir, SegmentFilename(0))})
	require.NoError(t, err, "fixture must be a sealed segment")
	selected, err := r.BlocksContainingDID(did)
	require.NoError(t, r.Close())
	require.NoError(t, err)
	// Premise guard: pruning skips block 1, and the selection is not a prefix of
	// the block list, so reading the wrong blocks cannot pass by accident.
	require.Equal(t, []int{0, 2}, selected)

	require.NoError(t, w.ReconcileSnapshot(t.Context(), Snapshot{DID: did, Rev: revSnap, Collections: []string{collection}, Records: []segment.Event{
		{Kind: segment.KindCreateResync, DID: did, Collection: collection, Rkey: "present", Rev: revSnap},
	}}))
	require.NoError(t, w.Flush(t.Context()))
	type emitted struct {
		kind segment.Kind
		rkey string
	}
	var got []emitted
	require.NoError(t, segment.WalkActive(filepath.Join(w.cfg.SegmentsDir, SegmentFilename(1)), func(rows []segment.Event) error {
		for _, row := range rows {
			got = append(got, emitted{row.Kind, row.Rkey})
		}
		return nil
	}))
	// removed is only in block 0 and removed2 only in block 2.
	require.Equal(t, []emitted{{segment.KindUpdate, "present"}, {segment.KindDelete, "removed"}, {segment.KindDelete, "removed2"}}, got)
}

// Account state is read from the archive too, so an inactive account recorded
// only in a sealed segment must still block the snapshot.
func TestReconcileSnapshotSeesInactiveAccountInSealedSegment(t *testing.T) {
	const did = "did:plc:sealedaccount"
	w := newTestWriter(t, Config{})
	payload, err := (&comatproto.SyncSubscribeRepos_Account{DID: did, Active: false, Status: gt.Some("deleted")}).MarshalCBOR()
	require.NoError(t, err)
	require.NoError(t, w.Append(t.Context(), &segment.Event{Kind: segment.KindAccount, DID: did, Payload: payload}))
	require.NoError(t, w.ForceRotate(t.Context()))

	rev := "3l3qo2vutsw2c"
	err = w.ReconcileSnapshot(t.Context(), Snapshot{DID: did, Rev: rev, Collections: []string{"app.bsky.feed.post"}, Records: []segment.Event{
		{Kind: segment.KindCreateResync, DID: did, Collection: "app.bsky.feed.post", Rkey: "post", Rev: rev},
	}})
	require.ErrorIs(t, err, ErrAccountUnavailable)
}
