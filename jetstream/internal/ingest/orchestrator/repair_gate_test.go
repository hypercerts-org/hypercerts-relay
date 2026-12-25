package orchestrator

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/stretchr/testify/require"
)

func newRepairOrchestrator(t *testing.T) (*Orchestrator, *ingest.Writer, *repair.Coordinator) {
	t.Helper()
	dir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	db, err := store.Open(filepath.Join(dir, "meta"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	policy, err := selection.Open(db, []string{"org.example.record"})
	require.NoError(t, err)
	history, err := attribution.Open(db, "stream", "orchestrator-repair")
	require.NoError(t, err)
	require.NoError(t, history.EnsureInitialPolicyHistory(attribution.Policy{Revision: 1, Collections: []string{"org.example.record"}}, nil))
	writer, err := ingest.Open(ingest.Config{
		SegmentsDir:           filepath.Join(dir, "segments"),
		Store:                 db,
		DataDir:               dir,
		Logger:                logger,
		CollectionPolicy:      policy,
		Attribution:           history,
		AttributionDomain:     "orchestrator-repair",
		ReadLogRetentionBytes: 1 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	coord, err := repair.Open(repair.Config{
		Store: db, DataDir: dir, Policy: policy,
		Writer:      func() *ingest.Writer { return writer },
		Attribution: history, StreamID: "stream", SyncStateStore: syncstate.New(db),
		Logger: logger, Workers: 1, ChunkRows: 1,
	})
	require.NoError(t, err)
	gate := policygate.New(policy, writer, "orchestrator-repair")
	coord.SetPolicyGate(gate)
	o := &Orchestrator{logger: logger}
	o.cfg.Attribution = history
	o.cfg.AttributionStreamID = "stream"
	o.cfg.CollectionPolicy = policy
	o.cfg.PolicyGate = gate
	o.cfg.Repair = coord
	o.steadyWriter.Store(writer)
	return o, writer, coord
}

func TestReconcileSnapshotExternalGateSuccess(t *testing.T) {
	o, writer, coord := newRepairOrchestrator(t)
	const did = "did:plc:orchrepair"
	snapshot := ingest.Snapshot{
		DID: did, Rev: "rev2", Collections: []string{"org.example.record"},
		Records: []segment.Event{{Kind: segment.KindCreateResync, DID: did, Rev: "rev2", Collection: "org.example.record", Rkey: "present", Payload: []byte(`{"present":true}`)}},
	}
	require.NoError(t, o.ReconcileSnapshot(t.Context(), snapshot))
	require.False(t, coord.IsGated(did))
	status := coord.Status()
	require.Len(t, status, 1)
	require.Equal(t, repair.PhaseComplete, status[0].Phase)
	require.NoError(t, writer.Flush(t.Context()))
	entries, _, ok, _ := writer.ReadLog().ReadFrom(1, 10)
	require.True(t, ok)
	require.Len(t, entries, 1)
}

func TestReconcileSnapshotExternalGateCommitCheckFailureMarksIncomplete(t *testing.T) {
	o, writer, coord := newRepairOrchestrator(t)
	const did = "did:plc:orchrepairfail"
	injected := errors.New("injected job cancellation")
	ctx := ingest.WithCommitGuard(t.Context(), func(context.Context, func() error) error { return injected })
	snapshot := ingest.Snapshot{
		DID: did, Rev: "rev2", Collections: []string{"org.example.record"},
		Records: []segment.Event{{Kind: segment.KindCreateResync, DID: did, Rev: "rev2", Collection: "org.example.record", Rkey: "present", Payload: []byte(`{"present":true}`)}},
	}
	require.ErrorIs(t, o.ReconcileSnapshot(ctx, snapshot), injected)
	require.False(t, coord.IsGated(did))
	status := coord.Status()
	require.Len(t, status, 1)
	require.Equal(t, repair.PhaseIncomplete, status[0].Phase)
	require.EqualValues(t, 1, writer.NextSeq(), "canceled external reconcile must not publish rows")
}
