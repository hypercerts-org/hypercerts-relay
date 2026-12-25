package ingest

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/stretchr/testify/require"
)

func TestPublishSnapshotChunksYieldAndStopOnPolicyChange(t *testing.T) {
	// Keep this test focused on publish behavior (no attribution manager).
	policy, err := selection.Open(newTestStore(t), []string{"app.bsky.feed.post"})
	require.NoError(t, err)
	dir := t.TempDir()
	storeDB, err := store.Open(filepath.Join(dir, "meta"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = storeDB.Close() })
	writer := snapshotTestWriter(t, Config{Store: storeDB, CollectionPolicy: policy, SegmentsDir: filepath.Join(dir, "segments")})
	gate := policygate.New(policy, writer, "publish-chunk-test")

	const did = "did:plc:publishchunks"
	seed := segment.Event{Kind: segment.KindCreate, DID: did, Collection: "app.bsky.feed.post", Rkey: "old", Rev: "3mmoojp7vgo2a", Payload: []byte(`{"old":true}`)}
	require.NoError(t, writer.Append(t.Context(), &seed))
	require.NoError(t, writer.Flush(t.Context()))

	snapshot := Snapshot{
		DID: did, Rev: "3mmoojp7vgo2g", Collections: []string{"app.bsky.feed.post"},
		Records: []segment.Event{
			{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "a", Payload: []byte(`{"a":true}`)},
			{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "b", Payload: []byte(`{"b":true}`)},
			{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "c", Payload: []byte(`{"c":true}`)},
		},
	}
	plan, err := writer.PrepareSnapshot(t.Context(), snapshot)
	require.NoError(t, err)
	lease, err := gate.Lease(t.Context())
	require.NoError(t, err)
	var chunkCalls, yields atomic.Int32
	var liveAppended bool
	onFinalize := atomic.Bool{}
	err = writer.PublishSnapshot(t.Context(), plan, SnapshotPublishOptions{
		Gate: gate, Lease: lease, ChunkRows: 1,
		Yield: func(ctx context.Context) error {
			yields.Add(1)
			// Live writes for an unrelated DID proceed between chunks.
			live := segment.Event{Kind: segment.KindCreate, DID: "did:plc:livebetween", Collection: "app.bsky.feed.post", Rkey: "live", Rev: "3mmoojp7vgo2h", Payload: []byte(`{"live":true}`)}
			if err := writer.Append(ctx, &live); err != nil {
				return err
			}
			liveAppended = live.Seq != 0
			// Adopt a policy revision during the yield; the next chunk must not
			// write under the stale lease.
			_, err := policy.Update(1, []string{"app.bsky.feed.like"}, func(selection.Policy, *pebble.Batch) error { return nil })
			return err
		},
		OnChunk:    func(int) error { chunkCalls.Add(1); return nil },
		OnFinalize: func(committed bool) { onFinalize.Store(committed) },
	})
	require.ErrorIs(t, err, policygate.ErrPolicyChanged)
	require.True(t, liveAppended, "yield must allow unrelated live append between chunks")
	require.GreaterOrEqual(t, yields.Load(), int32(1))
	require.False(t, onFinalize.Load(), "aborted final batch must report uncommitted")
	require.NoError(t, writer.Flush(t.Context()))

	var rows []segment.Event
	files, err := SegmentFiles(writer.cfg.SegmentsDir)
	require.NoError(t, err)
	for _, file := range files {
		writer.rowReader(t, file.Path, &rows)
	}
	var published []string
	for _, row := range rows {
		if row.DID == did && row.Rev == snapshot.Rev {
			published = append(published, row.Rkey)
		}
	}
	require.Equal(t, []string{"a"}, published, "only the chunk committed before adoption may be published")
	_, closer, getErr := storeDB.Get(writer.snapshotKey(did))
	require.Error(t, getErr, "aborted publish must not persist a snapshot boundary")
	if closer != nil {
		_ = closer.Close()
	}
}

func TestPublishSnapshotMarkerIdempotentAfterFailedFinalBatch(t *testing.T) {
	dir := t.TempDir()
	boundaryPrefix := []byte("hypercerts/snapshot/")
	fault := &snapshotBatchFault{prefix: boundaryPrefix, failing: true}
	db, err := store.Open(filepath.Join(dir, "meta"), nil, store.WithFaultInjector(fault))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	writer := snapshotTestWriter(t, Config{Store: db, SegmentsDir: filepath.Join(dir, "segments")})
	const did = "did:plc:publishatomic"
	const rev = "3mmoojp7vgo2g"
	// Seed an older selected row to verify missing deletes also commit atomically.
	old := segment.Event{Kind: segment.KindCreate, DID: did, Collection: "app.bsky.feed.post", Rkey: "old", Rev: "3mmoojp7vgo2a", Payload: []byte(`{"old":true}`)}
	require.NoError(t, writer.Append(t.Context(), &old))
	require.NoError(t, writer.Flush(t.Context()))

	snapshot := Snapshot{DID: did, Rev: rev, Collections: []string{"app.bsky.feed.post"}, Records: []segment.Event{
		{Kind: segment.KindCreateResync, DID: did, Rev: rev, Collection: "app.bsky.feed.post", Rkey: "fresh", Payload: []byte(`{"fresh":true}`)},
	}}
	markerPayload, err := tombstone.EncodeScopedSync([]byte{0xa0}, tombstone.SyncScope{Collections: []string{"app.bsky.feed.post"}, Paths: []string{}})
	require.NoError(t, err)
	trailing := []SnapshotTrailingRow{{
		Event: segment.Event{Kind: segment.KindSync, DID: did, Rev: rev, Payload: markerPayload},
	}}
	chainKey := []byte("test/repair-chain")
	plan, err := writer.PrepareSnapshot(t.Context(), snapshot)
	require.NoError(t, err)
	require.False(t, plan.HasSyncMarker(rev))
	require.ErrorContains(t, writer.PublishSnapshot(t.Context(), plan, SnapshotPublishOptions{
		Trailing: trailing,
		FinalizeBatch: func(b *pebble.Batch) error {
			if err := b.Set([]byte("hypercerts/snapshot/"+did), []byte(`{"revisions":{"app.bsky.feed.post":"`+rev+`"}}`), nil); err != nil {
				return err
			}
			return b.Set(chainKey, []byte("chain"), nil)
		},
		OnFinalize: func(bool) {},
	}), "injected snapshot batch failure")
	_, closer, getErr := db.Get(chainKey)
	require.Error(t, getErr, "failed final batch must not persist chain metadata")
	if closer != nil {
		_ = closer.Close()
	}
	fault.setFailing(false)

	// Re-prepare observes the marker row already fsynced in the segment file
	// before the failed metadata commit, so retry must not append it again.
	plan2, err := writer.PrepareSnapshot(t.Context(), snapshot)
	require.NoError(t, err)
	require.True(t, plan2.HasSyncMarker(rev), "prepared cut must observe the prior marker row")
	reached, err := writer.SnapshotBoundaryReached(did, rev, snapshot.Collections)
	require.NoError(t, err)
	require.False(t, reached)
	require.NoError(t, writer.PublishSnapshot(t.Context(), plan2, SnapshotPublishOptions{
		FinalizeBatch: func(b *pebble.Batch) error {
			if err := b.Set([]byte("hypercerts/snapshot/"+did), []byte(`{"revisions":{"app.bsky.feed.post":"`+rev+`"}}`), nil); err != nil {
				return err
			}
			return b.Set(chainKey, []byte("chain"), nil)
		},
		OnFinalize: func(committed bool) { require.True(t, committed) },
	}))
	require.NoError(t, writer.Flush(t.Context()))
	reached, err = writer.SnapshotBoundaryReached(did, rev, snapshot.Collections)
	require.NoError(t, err)
	require.True(t, reached)
	var rows []segment.Event
	files, err := SegmentFiles(writer.cfg.SegmentsDir)
	require.NoError(t, err)
	for _, file := range files {
		writer.rowReader(t, file.Path, &rows)
	}
	markers := 0
	fresh := 0
	deletes := 0
	for _, row := range rows {
		if row.DID != did {
			continue
		}
		switch {
		case row.Kind == segment.KindSync:
			markers++
		case row.Kind.IsMaterialization() && row.Rkey == "fresh":
			fresh++
		case row.Kind == segment.KindDelete && row.Rkey == "old":
			deletes++
		}
	}
	require.Equal(t, 1, markers, "retry after failed final batch must not emit KindSync twice")
	require.Equal(t, 1, fresh, "replacement row must not duplicate")
	require.Equal(t, 1, deletes, "missing selected delete must publish once")
}

func TestPublishSnapshotNoopSkipsTrailingAndFinalize(t *testing.T) {
	const did = "did:plc:publishnoop"
	dir := t.TempDir()
	db, err := store.Open(filepath.Join(dir, "meta"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	writer := snapshotTestWriter(t, Config{Store: db, SegmentsDir: filepath.Join(dir, "segments")})
	syncPayload, err := (&comatproto.SyncSubscribeRepos_Sync{DID: did, Rev: "3mmoojp7vgo2h", Time: "2026-05-21T00:00:00Z"}).MarshalCBOR()
	require.NoError(t, err)
	unscoped := segment.Event{Kind: segment.KindSync, DID: did, Rev: "3mmoojp7vgo2h", Payload: syncPayload}
	require.NoError(t, writer.Append(t.Context(), &unscoped))
	require.NoError(t, writer.Flush(t.Context()))
	before := writer.NextSeq()

	snapshot := Snapshot{DID: did, Rev: "3mmoojp7vgo2g", Collections: []string{"app.bsky.feed.post"}, Records: []segment.Event{
		{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "stale", Payload: []byte(`{"stale":true}`)},
	}}
	plan, err := writer.PrepareSnapshot(t.Context(), snapshot)
	require.NoError(t, err)
	require.True(t, plan.noop)
	var noopCalled bool
	finalizeCalled := false
	committedFinal := true
	err = writer.PublishSnapshot(t.Context(), plan, SnapshotPublishOptions{
		Trailing: []SnapshotTrailingRow{{Event: segment.Event{Kind: segment.KindSync, DID: did, Rev: "3mmoojp7vgo2g", Payload: []byte{0xa0}}}},
		FinalizeBatch: func(b *pebble.Batch) error {
			finalizeCalled = true
			return b.Set([]byte("test/noop-finalize"), []byte("should-not-write"), nil)
		},
		OnNoop:     func() { noopCalled = true },
		OnFinalize: func(committed bool) { committedFinal = committed },
	})
	require.NoError(t, err)
	require.True(t, noopCalled)
	require.False(t, finalizeCalled, "noop publish must not run FinalizeBatch")
	require.False(t, committedFinal)
	require.Equal(t, before, writer.NextSeq(), "noop publish must not write trailing rows or markers")
	_, closer, getErr := db.Get([]byte("test/noop-finalize"))
	require.Error(t, getErr)
	if closer != nil {
		_ = closer.Close()
	}
	_, closer, getErr = db.Get(writer.snapshotKey(did))
	require.Error(t, getErr, "noop publish must not write a boundary")
	if closer != nil {
		_ = closer.Close()
	}
}

type changingEpochGuard struct{ n atomic.Uint64 }

func (g *changingEpochGuard) RewriteEpoch() uint64                         { return g.n.Add(1) }
func (g *changingEpochGuard) WithSnapshotCommitLock(fn func() error) error { return fn() }

func TestArchiveContainsEventsRejectsConcurrentRewrite(t *testing.T) {
	guard := &changingEpochGuard{}
	writer := snapshotTestWriter(t, Config{SnapshotRewriteGuard: guard})
	_, err := writer.ArchiveContainsEvents(t.Context(), "did:plc:rewrite", []segment.Event{{
		Kind: segment.KindCreate, DID: "did:plc:rewrite", Rev: "rev1",
		Collection: "app.bsky.feed.post", Rkey: "r", Payload: []byte(`{"r":true}`),
	}})
	require.ErrorIs(t, err, ErrSnapshotStale)
}
