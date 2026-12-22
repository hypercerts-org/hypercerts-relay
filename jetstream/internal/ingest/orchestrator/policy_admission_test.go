package orchestrator

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/stretchr/testify/require"
)

// TestSnapshotCommitTakesRewriteLockBeforePolicyAdmission pins the lock order
// rewrite guard -> policy admission token -> writer locks. The rewrite lock is
// held blocked by the test: the snapshot commit must wait on it BEFORE taking
// the policy token, so policy adoption can complete while compaction/import
// holds the rewrite lock. An obsolete gate -> rewrite-with-rewrite-callback
// order would block adoption behind the held rewrite lock.
func TestSnapshotCommitTakesRewriteLockBeforePolicyAdmission(t *testing.T) {
	db, err := store.Open(t.TempDir(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	manager, err := selection.Open(db, []string{"app.bsky.feed.post"})
	require.NoError(t, err)
	o := &Orchestrator{}
	writer, err := ingest.Open(ingest.Config{
		SegmentsDir:          filepath.Join(t.TempDir(), "segments"),
		Store:                db,
		CollectionPolicy:     manager,
		SnapshotRewriteGuard: o,
		Logger:               slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	gate := policygate.New(manager, writer, "test")
	lease, err := gate.Lease(t.Context())
	require.NoError(t, err)
	snapshot := ingest.Snapshot{
		DID: "did:plc:lockorder", Rev: "rev2", Collections: []string{"app.bsky.feed.post"},
		Records: []segment.Event{{
			Kind: segment.KindCreateResync, DID: "did:plc:lockorder", Rev: "rev2",
			Collection: "app.bsky.feed.post", Rkey: "present", Payload: []byte(`{"present":true}`),
		}},
	}
	plan, err := writer.PrepareSnapshot(t.Context(), snapshot)
	require.NoError(t, err)
	before := writer.NextSeq()

	rewriteHeld := make(chan struct{})
	releaseRewrite := make(chan struct{})
	rewriteDone := make(chan error, 1)
	go func() {
		rewriteDone <- o.WithSnapshotCommitLock(func() error {
			close(rewriteHeld)
			<-releaseRewrite
			return nil
		})
	}()
	select {
	case <-rewriteHeld:
	case <-time.After(2 * time.Second):
		t.Fatal("test did not hold the rewrite lock")
	}

	commitDone := make(chan error, 1)
	go func() {
		commitDone <- writer.CommitSnapshot(t.Context(), plan, ingest.SnapshotCommitOptions{Gate: gate, Lease: lease})
	}()

	adoptDone := make(chan error, 1)
	go func() {
		adoptDone <- gate.Adopt(t.Context(), "test", func(*uint64) error {
			_, updateErr := manager.Update(1, []string{"app.bsky.feed.like"}, nil)
			return updateErr
		})
	}()
	select {
	case err := <-adoptDone:
		require.NoError(t, err, "policy adoption must not wait behind a rewrite lock held while a snapshot commit waits")
	case <-time.After(2 * time.Second):
		t.Fatal("policy adoption blocked: snapshot commit took the policy token before the rewrite lock")
	}
	close(releaseRewrite)
	require.NoError(t, <-rewriteDone)
	require.ErrorIs(t, <-commitDone, policygate.ErrPolicyChanged)
	require.Equal(t, before, writer.NextSeq(), "aborted commit must not append rows")
	_, closer, getErr := db.Get([]byte("hypercerts/snapshot/did:plc:lockorder"))
	require.Error(t, getErr, "aborted commit must not persist a boundary")
	if closer != nil {
		_ = closer.Close()
	}
	_ = context.Background
}
