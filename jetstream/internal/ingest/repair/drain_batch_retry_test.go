package repair

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos/cbor"
	"github.com/stretchr/testify/require"
)

func TestBatchedDrainCommitFailureRetryDoesNotBookRollForwardNote(t *testing.T) {
	t.Parallel()
	fault := &armedFault{prefix: []byte(inboxKeyPrefix), op: store.WriteOpBatchCommit}
	e := newReviewEnv(t, reviewEnvOpts{storeOpts: []store.Option{store.WithFaultInjector(fault)}})
	const did = "did:plc:batchcrash"
	_, err := e.coord.BeginExternalGate(t.Context(), did, "3mmoojp7vgo2a", "pds_job")
	require.NoError(t, err)
	for i := 0; i < 5; i++ {
		rev := fmt.Sprintf("3mmoojp7vgo3%d", i+2)
		outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
			DID: did, Seq: int64(100 + i), Kind: "commit", Rev: rev,
			DataCID: cbor.ComputeCID(cbor.CodecDagCBOR, []byte(rev)).String(), WitnessedAt: 1,
			Rows: []segment.Event{{
				Kind: segment.KindCreate, DID: did, Rev: rev,
				Collection: "app.bsky.feed.post", Rkey: fmt.Sprintf("r%d", i), Payload: []byte(`{}`),
			}},
		})
		require.NoError(t, err)
		require.Equal(t, InboxEnqueued, outcome)
	}
	e.coord.mu.Lock()
	e.coord.jobs[did].Phase = PhaseDraining
	cp := *e.coord.jobs[did]
	e.coord.mu.Unlock()
	fault.Arm(errors.New("boom"))
	require.Error(t, e.coord.drainInbox(t.Context(), &cp, true), "injected batch commit failure must surface")
	require.True(t, fault.fired.Load())
	require.NoError(t, e.writer.Close())

	writer, err := ingest.Open(ingest.Config{
		CollectionPolicy: e.policy, Attribution: e.history, AttributionDomain: "repair-test",
		SegmentsDir: filepath.Join(e.dir, "segments"), DataDir: e.dir, Store: e.store,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), ReadLogRetentionBytes: 1 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	gate := policygate.New(e.policy, writer, "repair-test")
	reopened, err := Open(Config{
		Store: e.store, DataDir: e.dir, Policy: e.policy,
		PolicyGate:  func() *policygate.Gate { return gate },
		Writer:      func() *ingest.Writer { return writer },
		Attribution: e.history, StreamID: "stream", SyncStateStore: e.state,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		Workers: 1, ChunkRows: 2, MaxStageBytes: 1 << 20, MaxInboxRows: 64, MaxInboxBytes: 1 << 20,
	})
	require.NoError(t, err)
	cp = *reopened.jobs[did]
	require.NoError(t, reopened.drainInbox(t.Context(), &cp, true))
	_, ok := reopened.Need(did)
	require.False(t, ok, "retrying already-archived batch rows must not book a roll_forward note")
	require.Empty(t, reopened.jobs[did].DiscardedRev)

	require.NoError(t, writer.Flush(t.Context()))
	latest, err := writer.ArchiveLatestRecordRevs(t.Context(), did, []string{"app.bsky.feed.post"})
	require.NoError(t, err)
	require.Len(t, latest, 5, "all batched rows must remain archived")
}
