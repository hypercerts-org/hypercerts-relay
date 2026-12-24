package repair

import (
	"fmt"
	"testing"

	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/cbor"
	"github.com/stretchr/testify/require"
)

func TestDrainBatchesQueuedCommitsAndScansArchiveOnce(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:drainbatch"
	_, err := e.coord.BeginExternalGate(t.Context(), did, "3mmoojp7vgo2a", "pds_job")
	require.NoError(t, err)
	const n = 20
	var lastRev string
	var lastRoot cbor.CID
	for i := 0; i < n; i++ {
		rev := fmt.Sprintf("3mmoojp7vgo3%02d", i+10)
		root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte(fmt.Sprintf("batch-root-%d", i)))
		lastRev, lastRoot = rev, root
		row := segment.Event{
			Kind: segment.KindCreate, DID: did, Rev: rev,
			Collection: "app.bsky.feed.post", Rkey: fmt.Sprintf("r%02d", i),
			Payload: []byte(fmt.Sprintf(`{"i":%d}`, i)),
		}
		outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
			DID: did, Seq: int64(100 + i), Kind: "commit", Rev: rev, DataCID: root.String(),
			Rows: []segment.Event{row}, WitnessedAt: 1000 + int64(i),
		})
		require.NoError(t, err)
		require.Equal(t, InboxEnqueued, outcome)
	}
	e.coord.mu.Lock()
	e.coord.jobs[did].Phase = PhaseDraining
	e.coord.mu.Unlock()

	stop := startRepairWorker(t, e.coord)
	waitRepairPhaseCh(t, e.coord, did, PhaseComplete)
	stop()
	require.Equal(t, int64(1), e.coord.archiveScans.Load(),
		"one drain pass over %d commits must scan the archive once", n)
	require.Equal(t, int64(1), e.coord.drainBatches.Load(),
		"%d simple commits should drain in one batched append", n)
	rows := readTestRows(t, e)
	seen := map[string]bool{}
	for i := range rows {
		if rows[i].DID == did && rows[i].Kind == segment.KindCreate {
			seen[rows[i].Rkey] = true
		}
	}
	require.Len(t, seen, n)
	remaining, err := e.coord.nextInboxRecord(did)
	require.NoError(t, err)
	require.Nil(t, remaining)
	chain, err := syncstate.New(e.store).LoadChain(t.Context(), atmos.DID(did))
	require.NoError(t, err)
	require.NotNil(t, chain)
	require.Equal(t, lastRev, chain.Rev, "batched drain must advance chain to the last commit")
	require.True(t, lastRoot.Equal(chain.Data))
}
