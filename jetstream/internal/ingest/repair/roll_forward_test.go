package repair

import (
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/stretchr/testify/require"
)

func TestRollForwardInboxCommitDiscardedWhenArchiveIsNewer(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:rollforwardcommit"
	const gateRev = "3mmoojp7vgo2g"
	const oldRev = "3mmoojp7vgo2h"
	const newRev = "3mmoojp7vgo2i"
	stageTestResync(t, e.coord, did, gateRev, 1, 111)

	oldRows := []segment.Event{
		{Kind: segment.KindCreate, DID: did, Rev: oldRev, Collection: "app.bsky.feed.post", Rkey: "x", Payload: []byte(`{"x":"old"}`)},
		{Kind: segment.KindCreate, DID: did, Rev: oldRev, Collection: "app.bsky.feed.post", Rkey: "y", Payload: []byte(`{"y":"old"}`)},
	}
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{DID: did, Seq: 10, Kind: "commit", Rev: oldRev, Rows: oldRows})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)

	// v0.13.0 archived a newer row for x while ignoring the repair inbox.
	newer := segment.Event{Kind: segment.KindUpdate, DID: did, Rev: newRev, Collection: "app.bsky.feed.post", Rkey: "x", Payload: []byte(`{"x":"newer"}`)}
	appendLiveTestRow(t, e, &newer)
	require.NotZero(t, newer.Seq)
	require.NoError(t, e.writer.Flush(t.Context()))

	reopened := reopenRepairCoordinator(t, e, nil)
	stop := startRepairWorker(t, reopened)
	waitRepairPhaseCh(t, reopened, did, PhaseComplete)
	stop()

	note, ok := reopened.Need(did)
	require.True(t, ok, "discarding a superseded commit must leave a repair note")
	require.Equal(t, newRev, note.RequiredRev)
	require.Equal(t, "roll_forward", note.LastError)
	require.Equal(t, "roll_forward", note.Reason)
	require.False(t, note.NextAttemptAt.After(time.Now().Add(time.Second)), "roll-forward repair must be due immediately")

	rows := readTestRows(t, e)
	var sawNewer, sawOldX, sawOldY bool
	for _, row := range rows {
		if row.DID != did {
			continue
		}
		if row.Rkey == "x" {
			if row.Rev == newRev {
				sawNewer = true
			}
			if row.Rev == oldRev {
				sawOldX = true
			}
		}
		if row.Rkey == "y" {
			sawOldY = true
		}
	}
	require.True(t, sawNewer, "newer v0.13.0 row must remain")
	require.False(t, sawOldX, "older queued commit row must not be applied over newer state")
	require.False(t, sawOldY, "superseded commit must be discarded whole and covered by the note")
}

func TestRollForwardInboxAccountIdentityDroppedWhenNewerApplied(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:rollforwardaccount"
	const gateRev = "3mmoojp7vgo2g"
	stageTestResync(t, e.coord, did, gateRev, 1, 111)

	oldAccount := segment.Event{Kind: segment.KindAccount, DID: did, UpstreamRelayCursor: 10, Payload: accountPayloadForTest(t, did, false)}
	oldIdentity := segment.Event{Kind: segment.KindIdentity, DID: did, UpstreamRelayCursor: 10, Payload: []byte{0xa0}}
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{DID: did, Seq: 10, Kind: "account", Rows: []segment.Event{oldAccount}})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	outcome, err = e.coord.TryEnqueueInbox(t.Context(), InboxInput{DID: did, Seq: 11, Kind: "identity", Rows: []segment.Event{oldIdentity}})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)

	// v0.13.0 archived newer account/identity events and applied ratchets.
	newAccount := segment.Event{Kind: segment.KindAccount, DID: did, UpstreamRelayCursor: 11, Payload: accountPayloadForTest(t, did, true)}
	newIdentity := segment.Event{Kind: segment.KindIdentity, DID: did, UpstreamRelayCursor: 11, Payload: []byte{0xa0}}
	appendLiveTestRow(t, e, &newAccount)
	appendLiveTestRow(t, e, &newIdentity)
	require.NoError(t, e.writer.Flush(t.Context()))
	e.state.RecordAccountSeq(atmos.DID(did), 11)
	e.state.RecordIdentitySeq(atmos.DID(did), 11)
	require.NoError(t, e.state.SaveHosting(t.Context(), atmos.DID(did), atmossync.HostingState{Active: true, Seq: 11, Time: "2026-05-21T00:00:00Z"}))
	e.state.PromoteHosting(atmos.DID(did), 11)
	require.NoError(t, e.state.Flush())

	reopened := reopenRepairCoordinator(t, e, nil)
	stop := startRepairWorker(t, reopened)
	waitRepairPhaseCh(t, reopened, did, PhaseComplete)
	stop()

	rows := readTestRows(t, e)
	var accounts, identities int
	for _, row := range rows {
		if row.DID != did {
			continue
		}
		switch row.Kind {
		case segment.KindAccount:
			accounts++
		case segment.KindIdentity:
			identities++
		}
	}
	require.Equal(t, 1, accounts, "older queued account event must not be archived")
	require.Equal(t, 1, identities, "older queued identity event must not be archived")
	appliedAccount, err := syncstate.New(e.store).LoadAppliedAccountSeq(t.Context(), atmos.DID(did))
	require.NoError(t, err)
	require.Equal(t, int64(11), appliedAccount)
	appliedIdentity, err := syncstate.New(e.store).LoadAppliedIdentitySeq(t.Context(), atmos.DID(did))
	require.NoError(t, err)
	require.Equal(t, int64(11), appliedIdentity)
	hosting, err := syncstate.New(e.store).LoadAppliedHosting(t.Context(), atmos.DID(did))
	require.NoError(t, err)
	require.NotNil(t, hosting)
	require.True(t, hosting.Active)
	require.Equal(t, int64(11), hosting.Seq)
	_, ok := reopened.Need(did)
	require.False(t, ok, "dropping superseded account/identity events must not create a repair note")
}

func TestRollForwardStagedJobDoesNotOverwriteNewerArchivedRow(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:rollforwardjob"
	const oldRev = "3mmoojp7vgo2g"
	const newRev = "3mmoojp7vgo2h"
	marker, err := syncMarkerPayloadForTest(did, oldRev)
	require.NoError(t, err)
	handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
		DID: did, Rev: oldRev, EnvelopePayload: marker,
		Source: "test", Reason: "async_resync", UnblockChain: true,
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{
				Kind: segment.KindCreateResync, DID: did, Rev: oldRev,
				Collection: "app.bsky.feed.post", Rkey: "x", Payload: []byte(`{"x":"staged-old"}`),
			})
		},
	})
	require.NoError(t, err)
	require.True(t, handled)

	newer := segment.Event{Kind: segment.KindUpdate, DID: did, Rev: newRev, Collection: "app.bsky.feed.post", Rkey: "x", Payload: []byte(`{"x":"newer"}`)}
	appendLiveTestRow(t, e, &newer)
	require.NotZero(t, newer.Seq)
	require.NoError(t, e.writer.Flush(t.Context()))

	reopened := reopenRepairCoordinator(t, e, nil)
	stop := startRepairWorker(t, reopened)
	waitRepairPhaseCh(t, reopened, did, PhaseComplete)
	stop()

	rows := readTestRows(t, e)
	var sawNewer, sawOld bool
	for _, row := range rows {
		if row.DID == did && row.Rkey == "x" {
			if row.Rev == newRev {
				sawNewer = true
			}
			if row.Rev == oldRev {
				sawOld = true
			}
		}
	}
	require.True(t, sawNewer, "newer v0.13.0 row must remain")
	require.False(t, sawOld, "staged old snapshot must not overwrite newer archived state")
}

func TestRecoverUnpublishedTerminalJobPreservesAccountIdentityAndNotesCommitLoss(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:rollforwardterminal"
	const snapRev = "3mmoojp7vgo2g"
	const commitRev = "3mmoojp7vgo2h"
	stageTestResync(t, e.coord, did, snapRev, 1, 111)
	enqueue := func(seq int64, kind, rev string, rows []segment.Event) {
		outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{DID: did, Seq: seq, Kind: kind, Rev: rev, Rows: rows})
		require.NoError(t, err)
		require.Equal(t, InboxEnqueued, outcome)
	}
	enqueue(10, "account", "", []segment.Event{{Kind: segment.KindAccount, DID: did, UpstreamRelayCursor: 10, Payload: accountPayloadForTest(t, did, true)}})
	enqueue(11, "identity", "", []segment.Event{{Kind: segment.KindIdentity, DID: did, UpstreamRelayCursor: 11, Payload: []byte{0xa0}}})
	rows, _ := buildTestCommitRows(did, commitRev, "lost")
	enqueue(12, "commit", commitRev, rows)

	e.coord.mu.Lock()
	job := e.coord.jobs[did]
	job.Phase = PhaseIncomplete
	job.Published = false
	job.FailureCode = "publish_failed"
	job.FailureMessage = "legacy terminal failure with inbox records"
	job.CompletedAt = time.Now()
	job.UpdatedAt = time.Now()
	require.NoError(t, e.coord.putJobLocked(job))
	e.coord.mu.Unlock()

	reopened := reopenRepairCoordinator(t, e, nil)
	recovered := reopened.jobs[did]
	require.Equal(t, PhaseDraining, recovered.Phase)
	require.True(t, recovered.TerminalDiscard)
	stop := startRepairWorker(t, reopened)
	waitRepairPhaseCh(t, reopened, did, PhaseIncomplete)
	stop()
	note, ok := reopened.Need(did)
	require.True(t, ok, "recovered terminal job discarding a commit must leave a note")
	require.Equal(t, commitRev, note.RequiredRev)

	archiveRows := readTestRows(t, e)
	var sawAccount, sawIdentity, sawCommit bool
	for _, row := range archiveRows {
		if row.DID != did {
			continue
		}
		switch row.Kind {
		case segment.KindAccount:
			sawAccount = true
		case segment.KindIdentity:
			sawIdentity = true
		default:
			if row.Rkey == "lost" {
				sawCommit = true
			}
		}
	}
	require.True(t, sawAccount)
	require.True(t, sawIdentity)
	require.False(t, sawCommit)
}
