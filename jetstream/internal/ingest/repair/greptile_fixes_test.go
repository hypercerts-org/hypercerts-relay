package repair

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble"
	"github.com/stretchr/testify/require"
)

func TestFailedExternalGateKeepsCommitsAtOrBelowSnapshotRev(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:uncommittedsnapshot"
	gen, err := e.coord.BeginExternalGate(t.Context(), did, "3mmoojp7vgo2z", "pds_job")
	require.NoError(t, err)
	rows, rkey := buildTestCommitRows(did, "3mmoojp7vgo2h", "captured")
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{DID: did, Seq: 10, Kind: "commit", Rev: "3mmoojp7vgo2h", Rows: rows})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	require.NoError(t, e.coord.FinishExternalGate(t.Context(), did, gen, false))

	archived := 0
	for _, row := range readTestRows(t, e) {
		if row.DID == did && row.Rkey == rkey {
			archived++
		}
	}
	require.Equal(t, 1, archived, "the snapshot never committed, so the captured commit must be archived")
}

func TestFinishExternalGateReleasesClaimWhenFirstPersistFails(t *testing.T) {
	t.Parallel()
	fault := &armedFault{prefix: []byte(jobKeyPrefix)}
	e := newReviewEnv(t, reviewEnvOpts{storeOpts: []store.Option{store.WithFaultInjector(fault)}})
	const did = "did:plc:claimleak"
	gen, err := e.coord.BeginExternalGate(t.Context(), did, "3mmoojp7vgo2a", "pds_job")
	require.NoError(t, err)
	fault.Arm(errors.New("disk full"))
	require.ErrorContains(t, e.coord.FinishExternalGate(t.Context(), did, gen, true), "disk full")

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, e.coord.FinishExternalGate(ctx, did, gen, true))
	require.False(t, e.coord.IsGated(did))
}

func TestSyncCapturedUnderEmptyPolicyDoesNotDeleteAfterPolicyChange(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:emptypolicysync"
	rows, _ := buildTestCommitRows(did, "3mmoojp7vgo2a", "keep")
	appendLiveTestRow(t, e, &rows[0])
	setPolicy := func(revision uint64, collections ...string) {
		_, err := e.policy.Update(revision-1, collections, func(selection.Policy, *pebble.Batch) error { return nil })
		require.NoError(t, err)
		require.NoError(t, e.history.EnsureInitialPolicyHistory(attribution.Policy{Revision: revision, Collections: collections}, nil))
	}
	setPolicy(2)
	gen, err := e.coord.BeginExternalGate(t.Context(), did, "3mmoojp7vgo2b", "pds_job")
	require.NoError(t, err)
	marker, err := syncMarkerPayloadForTest(did, "3mmoojp7vgo2h")
	require.NoError(t, err)
	handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
		DID: did, Rev: "3mmoojp7vgo2h", EnvelopePayload: marker, Source: "live", Reason: "sync_event",
		Iterate: func([]string, func(segment.Event) error) error { return nil },
	})
	require.NoError(t, err)
	require.True(t, handled)
	setPolicy(3, "app.bsky.feed.post")
	require.NoError(t, e.coord.FinishExternalGate(t.Context(), did, gen, true))

	for _, row := range readTestRows(t, e) {
		require.NotEqual(t, segment.KindDelete, row.Kind, "a sync captured with no collections must not delete records")
	}
	require.Equal(t, "policy_changed", e.coord.Status()[0].FailureCode)
}

func TestCommitsWithNoSelectedRowsAreBoundedByInboxRowLimit(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) { c.MaxInboxRows = 2 }})
	const did = "did:plc:emptycommits"
	gen, err := e.coord.BeginExternalGate(t.Context(), did, "3mmoojp7vgo2a", "pds_job")
	require.NoError(t, err)
	want := []InboxEnqueueOutcome{InboxEnqueued, InboxEnqueued, InboxSkippedCommit}
	for i, rev := range []string{"3mmoojp7vgo2h", "3mmoojp7vgo2i", "3mmoojp7vgo2j"} {
		outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{DID: did, Seq: int64(10 + i), Kind: "commit", Rev: rev})
		require.NoError(t, err)
		require.Equal(t, want[i], outcome)
	}
	// A restart recounts from the durable records and must charge them the same.
	reopened := reopenRepairCoordinator(t, e, nil)
	require.Equal(t, 2, reopened.Status()[0].InboxRows)

	require.NoError(t, e.coord.FinishExternalGate(t.Context(), did, gen, true))
	require.Zero(t, e.coord.Status()[0].InboxRows)
	rec, err := e.coord.nextInboxRecord(did)
	require.NoError(t, err)
	require.Nil(t, rec)
}

func TestReplacingTerminalJobRemovesRetainedStageBlob(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:replacestage"
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
	e.coord.mu.Lock()
	job := e.coord.jobs[did]
	// publish_failed is the one terminal outcome that keeps its stage blob.
	job.Phase, job.FailureCode = PhaseIncomplete, "publish_failed"
	require.NoError(t, e.coord.putJobLocked(job))
	old := e.coord.absPath(job.StagePath)
	e.coord.mu.Unlock()
	require.True(t, fileExists(e.coord.fs, old))

	stageTestResync(t, e.coord, did, "3mmoojp7vgo2h", 1, 222)

	require.False(t, fileExists(e.coord.fs, old), "the replaced job's stage blob is unreachable")
}
