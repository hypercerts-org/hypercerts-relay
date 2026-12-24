package orchestrator

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/stretchr/testify/require"
)

type orchestratorBlockingSelector struct {
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *orchestratorBlockingSelector) SelectBlocksForDID(ctx context.Context, _ string) ([]ingest.SnapshotBlockSelection, error) {
	if s.calls.Add(1) == 1 {
		s.once.Do(func() { close(s.started) })
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return nil, ingest.ErrSnapshotSelectorUnavailable
}

func (s *orchestratorBlockingSelector) ActiveSegmentPaths(context.Context) ([]string, error) {
	return nil, nil
}

func TestManagedReconcileRewritesAndPolicyAdoptionDoNotBlockEachOther(t *testing.T) {
	dir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	db, err := store.Open(filepath.Join(dir, "meta"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	policy, err := selection.Open(db, []string{"org.example.record"})
	require.NoError(t, err)
	history, err := attribution.Open(db, "stream", "orchestrator-rewrite")
	require.NoError(t, err)
	require.NoError(t, history.EnsureInitialPolicyHistory(attribution.Policy{Revision: 1, Collections: []string{"org.example.record"}}, nil))
	selector := &orchestratorBlockingSelector{started: make(chan struct{}), release: make(chan struct{})}
	o := &Orchestrator{logger: logger}
	writer, err := ingest.Open(ingest.Config{
		SegmentsDir:           filepath.Join(dir, "segments"),
		Store:                 db,
		Logger:                logger,
		CollectionPolicy:      policy,
		Attribution:           history,
		AttributionDomain:     "orchestrator-rewrite",
		SnapshotSelector:      selector,
		SnapshotRewriteGuard:  o,
		ReadLogRetentionBytes: 1 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	gate := policygate.New(policy, writer, "orchestrator-rewrite")
	o.cfg.Attribution = history
	o.cfg.AttributionStreamID = "stream"
	o.cfg.CollectionPolicy = policy
	o.cfg.PolicyGate = gate
	o.steadyWriter.Store(writer)

	snapshot := ingest.Snapshot{
		DID: "did:plc:orchrewrite", Rev: "rev2", Collections: []string{"org.example.record"},
		Records: []segment.Event{{Kind: segment.KindCreateResync, DID: "did:plc:orchrewrite", Rev: "rev2", Collection: "org.example.record", Rkey: "present", Payload: []byte(`{"present":true}`)}},
	}
	done := make(chan error, 1)
	go func() { done <- o.ReconcileSnapshot(t.Context(), snapshot) }()
	select {
	case <-selector.started:
	case <-time.After(2 * time.Second):
		t.Fatal("managed reconcile did not reach snapshot prepare wait")
	}

	// Hold the rewrite lock (simulating compaction holding it while the commit
	// waits) before letting the scan finish. Releasing it advances the rewrite
	// epoch, requiring the prepared plan to be discarded and re-prepared.
	rewriteHeld := make(chan struct{})
	releaseRewrite := make(chan struct{})
	rewriteDone := make(chan error, 1)
	go func() {
		rewriteDone <- o.withRewriteLock(func() error {
			close(rewriteHeld)
			<-releaseRewrite
			return nil
		})
	}()
	<-rewriteHeld
	close(selector.release)

	// Policy adoption must complete while the commit is waiting for the rewrite
	// lock and while the prepare is done; no gate token is held across the wait.
	adoptDone := make(chan error, 1)
	go func() {
		adoptDone <- gate.Adopt(t.Context(), "orchestrator-rewrite", func(boundary *uint64) error {
			_, updateErr := policy.Update(1, []string{"org.example.other", "org.example.record"}, nil)
			return updateErr
		})
	}()
	select {
	case err := <-adoptDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("policy adoption blocked behind rewrite lock wait")
	}
	// Adoption incremented the policy revision; the requeued reconciliation
	// needs history for revision 2 to build its metadata under the new lease.
	require.NoError(t, history.EnsureInitialPolicyHistory(attribution.Policy{Revision: 2, Collections: policy.Current().Collections}, nil))
	close(releaseRewrite)
	require.NoError(t, <-rewriteDone)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("reconciliation did not finish after rewrite lock release")
	}
	require.GreaterOrEqual(t, selector.calls.Load(), int32(2), "rewrite epoch must invalidate the first plan")
	require.NoError(t, writer.Flush(t.Context()))
	entries, _, ok, _ := writer.ReadLog().ReadFrom(1, 10)
	require.True(t, ok)
	require.Len(t, entries, 1)
	meta, err := history.Lookup(entries[0].Event().Seq)
	require.NoError(t, err)
	require.EqualValues(t, 2, *meta.PolicyRev)
	require.Equal(t, "present", entries[0].Event().Rkey)
}
