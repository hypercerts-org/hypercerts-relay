package backfill

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/jcalabro/atmos"
	"github.com/stretchr/testify/require"
)

func TestSegmentHandlerCoordinatorRepairStagesGatesAndPublishes(t *testing.T) {
	dir := t.TempDir()
	db, err := store.Open(filepath.Join(dir, "db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	stream, domain := "stream", "backfill-repair-test"
	history, err := attribution.Open(db, stream, domain)
	require.NoError(t, err)
	require.NoError(t, history.EnsureInitialPolicyHistory(attribution.Policy{Revision: 1, Collections: []string{"app.bsky.feed.post"}}, nil))
	policy, err := selection.Open(db, []string{"app.bsky.feed.post"})
	require.NoError(t, err)
	state := syncstate.New(db)
	writer, err := ingest.Open(ingest.Config{
		SegmentsDir:           filepath.Join(dir, "segments"),
		Store:                 db,
		DataDir:               dir,
		Logger:                slog.New(slog.NewTextHandler(io.Discard, nil)),
		CollectionPolicy:      policy,
		Attribution:           history,
		AttributionDomain:     domain,
		ReadLogRetentionBytes: 1 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	gate := policygate.New(policy, writer, domain)
	coord, err := repair.Open(repair.Config{
		Store: db, DataDir: dir, Policy: policy,
		Writer:         func() *ingest.Writer { return writer },
		Attribution:    history,
		StreamID:       stream,
		SyncStateStore: state,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		Workers:        1,
		ChunkRows:      2,
	})
	require.NoError(t, err)
	coord.SetPolicyGate(gate)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- coord.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("coordinator did not stop")
		}
	})

	did := atmos.DID("did:plc:backfillrepair")
	repo, commit := buildSingleRecordRepo(t, did, "app.bsky.feed.post", "present", map[string]any{"text": "present"})
	handler := NewSegmentHandler(writer, nil, nil)
	handler.policyGate, handler.attribution, handler.streamID = gate, history, stream
	handler.SetRepair(coord)
	require.NoError(t, handler.HandleRepoResync(t.Context(), did, repo, commit, nil))
	require.False(t, coord.IsGated(string(did)))
	status := coord.Status()
	require.Len(t, status, 1)
	require.Equal(t, repair.PhaseComplete, status[0].Phase)
	require.NoError(t, writer.Flush(t.Context()))
	entries, _, ok, _ := writer.ReadLog().ReadFrom(1, 20)
	require.True(t, ok)
	found := false
	for _, entry := range entries {
		ev := entry.Event()
		if ev.DID == string(did) && ev.Kind.IsMaterialization() && ev.Rkey == "present" {
			found = true
		}
	}
	require.True(t, found)
}
