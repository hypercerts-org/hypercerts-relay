package repair

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/segment"
	"github.com/stretchr/testify/require"
)

func TestGatedCommitDropsLongRkeyRowAtEnqueue(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:longrkey"
	_, err := e.coord.BeginExternalGate(t.Context(), did, "3mmoojp7vgo2a", "pds_job")
	require.NoError(t, err)
	longRkey := strings.Repeat("a", 300)
	rows := []segment.Event{
		{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "good", Payload: []byte(`{"good":true}`)},
		{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: longRkey, Payload: []byte(`{"long":true}`)},
	}
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 5, Kind: "commit", Rev: "3mmoojp7vgo2g", Rows: rows,
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	rec, err := e.coord.nextInboxRecord(did)
	require.NoError(t, err)
	require.NotNil(t, rec)
	require.Equal(t, 1, rec.RowCount, "field-too-long row must be dropped at enqueue, not fail drain later")
	blobRows, _, err := e.coord.readInboxBlob(rec)
	require.NoError(t, err)
	require.Len(t, blobRows, 1)
	require.Equal(t, "good", blobRows[0].Rkey)

	e.coord.mu.Lock()
	e.coord.jobs[did].Phase = PhaseDraining
	e.coord.mu.Unlock()
	stop := startRepairWorker(t, e.coord)
	waitRepairPhaseCh(t, e.coord, did, PhaseComplete)
	stop()
	archived := readTestRows(t, e)
	for i := range archived {
		if archived[i].DID == did {
			require.NotEqual(t, longRkey, archived[i].Rkey)
		}
	}
}

func TestPruneTerminalJobRemovesPublishFailedStageBlob(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) { c.MaxTerminalJobs = 1 }})
	rel := e.coord.stagePath("did:plc:prunestage", 1)
	abs := e.coord.absPath(rel)
	require.NoError(t, os.MkdirAll(filepath.Dir(abs), 0o755))
	require.NoError(t, os.WriteFile(abs, []byte("kept-stage"), 0o600))
	require.True(t, fileExists(e.coord.fs, abs))
	now := e.coord.now()
	e.coord.mu.Lock()
	e.coord.jobs["did:plc:prunestage"] = &Job{
		DID: "did:plc:prunestage", Phase: PhaseIncomplete, FailureCode: "publish_failed",
		StagePath: rel, CompletedAt: now.Add(-2 * time.Hour),
	}
	e.coord.jobs["did:plc:prunekeep"] = &Job{
		DID: "did:plc:prunekeep", Phase: PhaseComplete, CompletedAt: now.Add(-time.Hour),
	}
	e.coord.pruneTerminalLocked()
	_, oldKept := e.coord.jobs["did:plc:prunestage"]
	e.coord.mu.Unlock()
	require.False(t, oldKept)
	require.False(t, fileExists(e.coord.fs, abs), "pruning a terminal job must not leave its stage blob behind")
}
