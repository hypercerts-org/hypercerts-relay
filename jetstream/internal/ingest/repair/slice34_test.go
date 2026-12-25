package repair

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/cbor"
	"github.com/stretchr/testify/require"
)

func waitRepairPhaseCh(t *testing.T, c *Coordinator, did string, phase Phase) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for {
		c.mu.Lock()
		job := c.jobs[did]
		if job != nil && job.Phase == phase {
			c.mu.Unlock()
			return
		}
		ch := c.watchLocked(did)
		c.mu.Unlock()
		select {
		case <-ch:
		case <-deadline.C:
			t.Fatalf("job %s did not reach phase %s: %+v", did, phase, c.Status())
		}
	}
}

func stageGateJob(t *testing.T, coord *Coordinator, did, rev, chainData string) {
	t.Helper()
	marker, err := syncMarkerPayloadForTest(did, rev)
	require.NoError(t, err)
	handled, err := coord.InterceptResync(context.Background(), ResyncRequest{
		DID: did, Rev: rev, EnvelopePayload: marker,
		Source: "test", Reason: "async_resync", ChainDataCID: chainData, UnblockChain: true,
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{
				Kind: segment.KindCreateResync, DID: did, Rev: rev,
				Collection: "app.bsky.feed.post", Rkey: "seed", Payload: []byte(`{"seed":true}`),
			})
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
}

func appendLiveTestRow(t *testing.T, e *testEnv, ev *segment.Event) {
	t.Helper()
	initial, err := e.history.LookupPolicy(1)
	require.NoError(t, err)
	require.NoError(t, e.writer.AppendAttributed(context.Background(), ev, ingest.AttributionMetadata{
		StreamID: "stream", Policy: initial, Provenance: attribution.ProvenanceLive,
	}))
}

func readTestRows(t *testing.T, e *testEnv) []segment.Event {
	t.Helper()
	require.NoError(t, e.writer.Flush(context.Background()))
	entries, _, ok, _ := e.writer.ReadLog().ReadFrom(1, 200)
	require.True(t, ok)
	rows := make([]segment.Event, 0, len(entries))
	for _, entry := range entries {
		rows = append(rows, *entry.Event())
	}
	return rows
}

func TestInboxAlwaysCapturesAccountIdentityOverBudgetAndDrains(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
		c.MaxInboxRows = 1
		c.MaxInboxBytes = 1
	}})
	const did = "did:plc:inboxoverbudget"
	const snapRev = "3mmoojp7vgo2g"
	const skippedRev = "3mmoojp7vgo2h"
	stageTestResync(t, e.coord, did, snapRev, 1, 111)

	accountRow := segment.Event{
		Kind: segment.KindAccount, DID: did, UpstreamRelayCursor: 10,
		Payload: accountPayloadForTest(t, did, true),
	}
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 10, Kind: "account", WitnessedAt: 1000,
		Rows: []segment.Event{accountRow},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	status := e.coord.Status()[0]
	require.Equal(t, 1, status.InboxRows)
	require.Greater(t, status.InboxBytes, int64(1), "account record must be captured beyond MaxInboxBytes")

	identityRow := segment.Event{
		Kind: segment.KindIdentity, DID: did, UpstreamRelayCursor: 11,
		Payload: []byte{0xa0},
	}
	outcome, err = e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 11, Kind: "identity", WitnessedAt: 1001,
		Rows: []segment.Event{identityRow},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	status = e.coord.Status()[0]
	require.Equal(t, 2, status.InboxRows, "identity record must be captured beyond MaxInboxRows")

	commitRows := []segment.Event{{
		Kind: segment.KindCreate, DID: did, Rev: skippedRev,
		Collection: "app.bsky.feed.post", Rkey: "skipped", Payload: []byte(`{"skipped":true}`),
	}}
	outcome, err = e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 12, Kind: "commit", Rev: skippedRev, WitnessedAt: 1002,
		Rows: commitRows,
	})
	require.NoError(t, err)
	require.Equal(t, InboxSkippedCommit, outcome)
	note, ok := e.coord.Need(did)
	require.True(t, ok)
	require.Equal(t, skippedRev, note.RequiredRev)

	e.startWorker(t)
	waitRepairPhaseCh(t, e.coord, did, PhaseComplete)
	status = e.coord.Status()[0]
	require.Equal(t, PhaseComplete, status.Phase)
	require.Empty(t, status.FailureCode)
	require.Zero(t, status.InboxRows)
	require.Zero(t, status.InboxBytes)

	rows := readTestRows(t, e)
	var sawAccount, sawIdentity, sawSkipped bool
	for _, row := range rows {
		if row.DID != did {
			continue
		}
		switch {
		case row.Kind == segment.KindAccount:
			sawAccount = true
		case row.Kind == segment.KindIdentity:
			sawIdentity = true
		case row.Rkey == "skipped":
			sawSkipped = true
		}
	}
	require.True(t, sawAccount, "over-budget account event must drain")
	require.True(t, sawIdentity, "over-budget identity event must drain")
	require.False(t, sawSkipped, "skipped commit must not be archived")
}

func TestSkippedCommitDuringGatePersistsAndLaterRepairCovers(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
		c.MaxInboxRows = 1
	}})
	const did = "did:plc:skippedgate"
	const snapRev = "3mmoojp7vgo2g"
	const firstRev = "3mmoojp7vgo2h"
	const skipRev = "3mmoojp7vgo2i"
	const laterSkipRev = "3mmoojp7vgo2j"
	const repairRev = "3mmoojp7vgo2k"
	rootG := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("skip-gate-root"))
	rootH := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("skip-first-root"))
	rootI := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("skip-second-root"))
	rootJ := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("skip-third-root"))
	rootK := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("skip-repair-root"))
	stageGateJob(t, e.coord, did, snapRev, rootG.String())

	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 10, Kind: "commit", Rev: firstRev, DataCID: rootH.String(), WitnessedAt: 1000,
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: firstRev, Collection: "app.bsky.feed.post", Rkey: "first", Payload: []byte(`{"first":true}`)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)

	outcome, err = e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 11, Kind: "commit", Rev: skipRev, DataCID: rootI.String(), WitnessedAt: 1001,
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: skipRev, Collection: "app.bsky.feed.post", Rkey: "second", Payload: []byte(`{"second":true}`)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxSkippedCommit, outcome)
	note, ok := e.coord.Need(did)
	require.True(t, ok)
	require.Equal(t, skipRev, note.RequiredRev)
	require.Equal(t, inboxSkipReason, note.Reason)
	firstToken := note.Token
	require.Equal(t, skipRev, e.coord.jobs[did].SkippedRev)

	// Reopen with a larger budget: the persisted skip flag must still skip
	// later commits and raise the durable note, and an account event must
	// still be captured.
	reopened := reopenRepairCoordinator(t, e, func(c *Config) { c.MaxInboxRows = 64 })
	require.Equal(t, skipRev, reopened.jobs[did].SkippedRev, "skip flag must survive restart")
	reopenedNote, ok := reopened.Need(did)
	require.True(t, ok)
	require.Equal(t, firstToken, reopenedNote.Token)

	outcome, err = reopened.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 12, Kind: "commit", Rev: laterSkipRev, DataCID: rootJ.String(), WitnessedAt: 1002,
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: laterSkipRev, Collection: "app.bsky.feed.post", Rkey: "third", Payload: []byte(`{"third":true}`)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxSkippedCommit, outcome, "later commit must stay skipped after restart")
	require.Equal(t, 1, reopened.Status()[0].InboxRows, "later commit must not enter the inbox")
	raised, ok := reopened.Need(did)
	require.True(t, ok)
	require.Equal(t, laterSkipRev, raised.RequiredRev)
	require.Greater(t, raised.Token, firstToken, "raising requiredRev must bump the token")
	require.Equal(t, laterSkipRev, reopened.jobs[did].SkippedRev)

	outcome, err = reopened.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 13, Kind: "account", WitnessedAt: 1003,
		Rows: []segment.Event{{Kind: segment.KindAccount, DID: did, UpstreamRelayCursor: 13, Payload: accountPayloadForTest(t, did, true)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome, "account events remain captured after a skipped commit")

	startRepairWorker(t, reopened)
	waitRepairPhaseCh(t, reopened, did, PhaseComplete)
	kept, ok := reopened.Need(did)
	require.True(t, ok, "gate job completing below the skipped rev must keep the note")
	require.Equal(t, laterSkipRev, kept.RequiredRev)
	require.Equal(t, raised.Token, kept.Token)

	// Drain must not advance chain state at or past the skipped rev.
	chain, err := syncstate.New(e.store).LoadChain(t.Context(), atmos.DID(did))
	require.NoError(t, err)
	require.NotNil(t, chain)
	require.Equal(t, firstRev, chain.Rev)
	require.True(t, rootH.Equal(chain.Data))

	rows := readTestRows(t, e)
	for _, row := range rows {
		if row.DID == did && (row.Rkey == "second" || row.Rkey == "third") {
			t.Fatalf("skipped commit row %s was archived", row.Rkey)
		}
	}

	// A later note repair at/after the skipped rev covers the change and
	// clears the note.
	handled, err := stageNoteRepair(t, reopened, noteRepairStage{
		did: did, rev: repairRev, reason: "inbox_budget",
		token: kept.Token, chainDataCID: rootK.String(),
		rows: noteTestRows(did, repairRev, "later", 0),
	})
	require.NoError(t, err)
	require.True(t, handled)
	waitRepairPhaseCh(t, reopened, did, PhaseComplete)
	_, ok = reopened.Need(did)
	require.False(t, ok, "covering note repair must clear the note")
	chain, err = syncstate.New(e.store).LoadChain(t.Context(), atmos.DID(did))
	require.NoError(t, err)
	require.NotNil(t, chain)
	require.Equal(t, repairRev, chain.Rev)
	require.True(t, rootK.Equal(chain.Data))
	rows = readTestRows(t, e)
	var sawLater bool
	for _, row := range rows {
		if row.DID == did && row.Kind.IsMaterialization() && row.Rkey == "later" && row.Rev == repairRev {
			sawLater = true
		}
	}
	require.True(t, sawLater, "later note repair must archive the repaired change")
}

func TestSkippedCommitCrashBetweenNoteAndJobFloorStillBlocksDrainChain(t *testing.T) {
	t.Parallel()
	injected := errors.New("injected skip job persist failure")
	fault := &store.KeyPrefixFault{
		Prefix:  []byte(jobKeyPrefix),
		Op:      store.WriteOpSet,
		Ordinal: 2, // staging writes the job once; skip's putJobLocked is second
		Err:     injected,
	}
	e := newReviewEnv(t, reviewEnvOpts{
		storeOpts: []store.Option{store.WithFaultInjector(fault)},
		mutateConfig: func(c *Config) {
			c.MaxInboxRows = 1
		},
	})
	const did = "did:plc:skipcrashwindow"
	const snapRev = "3mmoojp7vgo2g"
	const firstRev = "3mmoojp7vgo2h"
	const skipRev = "3mmoojp7vgo2i"
	const laterRev = "3mmoojp7vgo2j"
	const repairRev = "3mmoojp7vgo2k"
	rootG := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("crash-gate-root"))
	rootH := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("crash-first-root"))
	rootJ := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("crash-later-root"))
	rootK := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("crash-repair-root"))
	stageGateJob(t, e.coord, did, snapRev, rootG.String())
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 10, Kind: "commit", Rev: firstRev, DataCID: rootH.String(), WitnessedAt: 1000,
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: firstRev, Collection: "app.bsky.feed.post", Rkey: "first", Payload: []byte(`{"first":true}`)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)

	// Crash after the durable note write but before job.SkippedRev persists.
	outcome, err = e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 11, Kind: "commit", Rev: skipRev, WitnessedAt: 1001,
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: skipRev, Collection: "app.bsky.feed.post", Rkey: "skipped", Payload: []byte(`{"skipped":true}`)}},
	})
	require.ErrorIs(t, err, injected)
	require.Equal(t, InboxSkippedCommit, outcome)
	note, ok := e.coord.Need(did)
	require.True(t, ok, "note write must already be durable")
	require.Equal(t, skipRev, note.RequiredRev)

	// Reopen from durable state: the job lost SkippedRev, but the note floor
	// must still prevent draining a later commit's rows/chain past it.
	reopened := reopenRepairCoordinator(t, e, func(c *Config) { c.MaxInboxRows = 64 })
	require.Empty(t, reopened.jobs[did].SkippedRev, "job skip flag was not durable before the crash")
	reopenedNote, ok := reopened.Need(did)
	require.True(t, ok)
	require.Equal(t, skipRev, reopenedNote.RequiredRev)
	outcome, err = reopened.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 12, Kind: "commit", Rev: laterRev, DataCID: rootJ.String(), WitnessedAt: 1002,
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: laterRev, Collection: "app.bsky.feed.post", Rkey: "later", Payload: []byte(`{"later":true}`)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome, "without a durable job floor the later commit is enqueued")
	startRepairWorker(t, reopened)
	waitRepairPhaseCh(t, reopened, did, PhaseComplete)
	kept, ok := reopened.Need(did)
	require.True(t, ok, "note must survive drain after the crash window")
	require.Equal(t, skipRev, kept.RequiredRev)
	chain, err := syncstate.New(e.store).LoadChain(t.Context(), atmos.DID(did))
	require.NoError(t, err)
	require.NotNil(t, chain)
	require.Equal(t, firstRev, chain.Rev, "drain must not advance chain to the skipped or later rev")
	require.True(t, rootH.Equal(chain.Data))
	rows := readTestRows(t, e)
	for _, row := range rows {
		if row.DID == did && (row.Rkey == "skipped" || row.Rkey == "later") {
			t.Fatalf("row %s at/after the skipped rev was applied during drain", row.Rkey)
		}
	}

	// Follow-up note repair at/after the floor covers the skipped commit.
	handled, err := stageNoteRepair(t, reopened, noteRepairStage{
		did: did, rev: repairRev, reason: "inbox_budget",
		token: kept.Token, chainDataCID: rootK.String(),
		rows: noteTestRows(did, repairRev, "covered", 0),
	})
	require.NoError(t, err)
	require.True(t, handled)
	waitRepairPhaseCh(t, reopened, did, PhaseComplete)
	_, ok = reopened.Need(did)
	require.False(t, ok, "covering repair must clear the note")
	chain, err = syncstate.New(e.store).LoadChain(t.Context(), atmos.DID(did))
	require.NoError(t, err)
	require.NotNil(t, chain)
	require.Equal(t, repairRev, chain.Rev)
	require.True(t, rootK.Equal(chain.Data))
	rows = readTestRows(t, e)
	var sawCovered bool
	for _, row := range rows {
		if row.DID == did && row.Rkey == "covered" && row.Rev == repairRev {
			sawCovered = true
		}
	}
	require.True(t, sawCovered)
}

func TestNoteFloorBlocksGatedSyncDrainPastMissingCommit(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:syncfloor"
	const snapRev = "3mmoojp7vgo2g"
	const skipRev = "3mmoojp7vgo2i"
	const syncRev = "3mmoojp7vgo2j"
	const repairRev = "3mmoojp7vgo2k"
	rootG := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("syncfloor-gate-root"))
	rootJ := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("syncfloor-sync-root"))
	rootK := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("syncfloor-repair-root"))
	stageGateJob(t, e.coord, did, snapRev, rootG.String())
	// Simulate the crash window: durable note floor exists, job.SkippedRev is
	// empty, and a gated sync for a later rev lands in the inbox.
	require.NoError(t, e.coord.RequireRepair(did, inboxSkipReason, skipRev))
	marker, err := syncMarkerPayloadForTest(did, syncRev)
	require.NoError(t, err)
	handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
		DID: did, Rev: syncRev, EnvelopePayload: marker, WitnessedAt: 2000,
		Source: "live", Reason: "sync_event", ChainDataCID: rootJ.String(), UnblockChain: true,
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{
				Kind: segment.KindCreateResync, DID: did, Rev: syncRev,
				Collection: "app.bsky.feed.post", Rkey: "sync-later", Payload: []byte(`{"sync":true}`),
			})
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
	startRepairWorker(t, e.coord)
	waitRepairPhaseCh(t, e.coord, did, PhaseComplete)
	kept, ok := e.coord.Need(did)
	require.True(t, ok)
	require.Equal(t, skipRev, kept.RequiredRev)
	chain, err := syncstate.New(e.store).LoadChain(t.Context(), atmos.DID(did))
	require.NoError(t, err)
	if chain != nil {
		require.Less(t, chain.Rev, skipRev, "gated sync at/after the note floor must not advance chain state")
	}
	rows := readTestRows(t, e)
	for _, row := range rows {
		if row.DID == did && row.Rkey == "sync-later" {
			t.Fatal("gated sync at/after the note floor must not be published")
		}
	}
	handled, err = stageNoteRepair(t, e.coord, noteRepairStage{
		did: did, rev: repairRev, reason: inboxSkipReason,
		token: kept.Token, chainDataCID: rootK.String(),
		rows: noteTestRows(did, repairRev, "covered-sync", 0),
	})
	require.NoError(t, err)
	require.True(t, handled)
	waitRepairPhaseCh(t, e.coord, did, PhaseComplete)
	_, ok = e.coord.Need(did)
	require.False(t, ok)
}

func TestNoteDrivenGateDrainsNewerLiveCommit(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:notegatelive"
	const snapRev = "3mmoojp7vgo2g"
	const liveRev = "3mmoojp7vgo2h"
	rootG := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("note-gate-root"))
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", snapRev))
	note, _ := e.coord.Need(did)
	handled, err := stageNoteRepair(t, e.coord, noteRepairStage{
		did: did, rev: snapRev, reason: "chain_break",
		token: note.Token, chainDataCID: rootG.String(),
		rows: noteTestRows(did, snapRev, "fresh", 0),
	})
	require.NoError(t, err)
	require.True(t, handled)
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 10, Kind: "commit", Rev: liveRev, WitnessedAt: 1000,
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: liveRev, Collection: "app.bsky.feed.post", Rkey: "live", Payload: []byte(`{"live":true}`)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	e.startWorker(t)
	waitRepairPhaseCh(t, e.coord, did, PhaseComplete)
	_, ok := e.coord.Need(did)
	require.False(t, ok, "note-driven completion clears the note after draining newer live commits")
	rows := readTestRows(t, e)
	var sawFresh, sawLive bool
	for _, row := range rows {
		if row.DID != did || !row.Kind.IsMaterialization() {
			continue
		}
		switch row.Rkey {
		case "fresh":
			sawFresh = true
		case "live":
			sawLive = true
		}
	}
	require.True(t, sawFresh)
	require.True(t, sawLive, "newer live commit captured during note repair must drain")
}

func TestSkippedCommitGateJobDoesNotUnblockPromotion(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
		c.MaxInboxBytes = 1
	}})
	const did = "did:plc:skippedblocked"
	const snapRev = "3mmoojp7vgo2g"
	const skipRev = "3mmoojp7vgo2h"
	rootG := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("blocked-skip-root"))
	e.state.BlockChainPromotion(atmos.DID(did))
	stageGateJob(t, e.coord, did, snapRev, rootG.String())

	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 10, Kind: "commit", Rev: skipRev, WitnessedAt: 1000,
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: skipRev, Collection: "app.bsky.feed.post", Rkey: "skipped", Payload: []byte(`{"skipped":true}`)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxSkippedCommit, outcome)
	note, ok := e.coord.Need(did)
	require.True(t, ok)
	require.Equal(t, skipRev, note.RequiredRev)

	e.startWorker(t)
	waitRepairPhaseCh(t, e.coord, did, PhaseIncomplete)
	status := e.coord.Status()[0]
	require.Equal(t, "chain_blocked", status.FailureCode)
	require.True(t, e.state.IsChainPromotionBlocked(atmos.DID(did)),
		"a gate job with a skipped commit must not lift chain promotion")
	kept, ok := e.coord.Need(did)
	require.True(t, ok)
	require.Equal(t, skipRev, kept.RequiredRev)
}

type overlapFetchEnv struct {
	e       *testEnv
	started chan struct{}
	release chan struct{}
}

func startBlockingNoteFetch(t *testing.T, e *testEnv, did, rev string, rows []segment.Event, root string) *overlapFetchEnv {
	t.Helper()
	f := &overlapFetchEnv{e: e, started: make(chan struct{}), release: make(chan struct{})}
	fetcher := NoteFetchFunc(func(ctx context.Context, need Need, token uint64) (FetchOutcome, error) {
		close(f.started)
		select {
		case <-f.release:
		case <-ctx.Done():
			return FetchOutcome{}, ctx.Err()
		}
		handled, err := stageNoteRepair(t, e.coord, noteRepairStage{
			did: did, rev: rev, reason: need.Reason,
			token: token, chainDataCID: root,
			rows: rows,
		})
		if err != nil {
			return FetchOutcome{}, err
		}
		if !handled {
			return FetchOutcome{Deferred: true}, nil
		}
		return FetchOutcome{Fetched: &FetchedRepo{Rev: rev}}, nil
	})
	sched, err := NewFetchScheduler(FetchSchedulerConfig{
		Needs:            e.coord.needs,
		Fetcher:          fetcher,
		Workers:          1,
		UnlimitedResyncs: true,
		Jitter:           func() float64 { return 0 },
		Skip:             e.coord.FetchSkipped,
		GateChanges:      e.coord.FetchGateChanges(),
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- sched.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("fetch scheduler did not stop")
		}
	})
	e.startWorker(t)
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", rev))
	select {
	case <-f.started:
	case <-time.After(5 * time.Second):
		t.Fatal("blocking fetch did not start")
	}
	return f
}

func overlapSnapshotRows(did, snapRev string) []segment.Event {
	return []segment.Event{
		{Kind: segment.KindCreateResync, DID: did, Rev: snapRev, Collection: "app.bsky.feed.post", Rkey: "a", Payload: []byte(`{"a":"snapshot"}`)},
		{Kind: segment.KindCreateResync, DID: did, Rev: snapRev, Collection: "app.bsky.feed.post", Rkey: "fresh", Payload: []byte(`{"fresh":true}`)},
	}
}

func testLiveOverlapNewerCommitWins(t *testing.T) {
	t.Helper()
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:overlapnewer"
	const snapRev = "3mmoojp7vgo2c"
	const liveRev = "3mmoojp7vgo2d"
	root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("overlap-newer-root"))
	rows := overlapSnapshotRows(did, snapRev)
	f := startBlockingNoteFetch(t, e, did, snapRev, rows, root.String())
	live := segment.Event{
		Kind: segment.KindUpdate, DID: did, Rev: liveRev,
		Collection: "app.bsky.feed.post", Rkey: "a", Payload: []byte(`{"a":"newer"}`),
	}
	appendLiveTestRow(t, e, &live)
	require.NotZero(t, live.Seq)
	close(f.release)
	waitRepairPhaseCh(t, e.coord, did, PhaseComplete)
	_, ok := e.coord.Need(did)
	require.False(t, ok)

	seen := readTestRows(t, e)
	var sawNewer, sawFresh, sawOldSnapshot bool
	for _, row := range seen {
		if row.DID != did {
			continue
		}
		if row.Rkey == "a" {
			if row.Rev == liveRev && row.Kind == segment.KindUpdate {
				sawNewer = true
			}
			if row.Rev == snapRev {
				sawOldSnapshot = true
			}
		}
		if row.Rkey == "fresh" && row.Rev == snapRev {
			sawFresh = true
		}
	}
	require.True(t, sawNewer, "newer live row must remain in the archive")
	require.True(t, sawFresh, "other snapshot replacement row must publish")
	require.False(t, sawOldSnapshot, "older snapshot row must not overwrite the newer live row")
}

func testLiveOverlapOlderCommitFiltered(t *testing.T) {
	t.Helper()
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:overlapolder"
	const snapRev = "3mmoojp7vgo2c"
	const oldRev = "3mmoojp7vgo2a"
	root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("overlap-older-root"))
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", snapRev))
	note, _ := e.coord.Need(did)
	handled, err := stageNoteRepair(t, e.coord, noteRepairStage{
		did: did, rev: snapRev, reason: "chain_break",
		token: note.Token, chainDataCID: root.String(),
		rows: noteTestRows(did, snapRev, "fresh", 0),
	})
	require.NoError(t, err)
	require.True(t, handled)
	e.startWorker(t)
	waitRepairPhaseCh(t, e.coord, did, PhaseComplete)
	_, ok := e.coord.Need(did)
	require.False(t, ok)

	older := segment.Event{
		Kind: segment.KindCreate, DID: did, Rev: oldRev,
		Collection: "app.bsky.feed.post", Rkey: "stale-old", Payload: []byte(`{"stale":true}`),
	}
	appendLiveTestRow(t, e, &older)
	require.Zero(t, older.Seq, "commit below the durable snapshot boundary must be filtered")
	seen := readTestRows(t, e)
	for _, row := range seen {
		if row.DID == did && row.Rkey == "stale-old" {
			t.Fatalf("older commit below snapshot boundary was archived at rev %s", row.Rev)
		}
	}
}

func testLiveOverlapDeleteNotResurrected(t *testing.T) {
	t.Helper()
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:overlapdelete"
	const seedRev = "3mmoojp7vgo2a"
	const snapRev = "3mmoojp7vgo2c"
	const deleteRev = "3mmoojp7vgo2d"
	seed := segment.Event{
		Kind: segment.KindCreate, DID: did, Rev: seedRev,
		Collection: "app.bsky.feed.post", Rkey: "d", Payload: []byte(`{"d":"seed"}`),
	}
	appendLiveTestRow(t, e, &seed)
	require.NoError(t, e.writer.Flush(t.Context()))
	root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("overlap-delete-root"))
	rows := []segment.Event{
		{Kind: segment.KindCreateResync, DID: did, Rev: snapRev, Collection: "app.bsky.feed.post", Rkey: "d", Payload: []byte(`{"d":"snapshot"}`)},
		{Kind: segment.KindCreateResync, DID: did, Rev: snapRev, Collection: "app.bsky.feed.post", Rkey: "fresh", Payload: []byte(`{"fresh":true}`)},
	}
	f := startBlockingNoteFetch(t, e, did, snapRev, rows, root.String())
	del := segment.Event{
		Kind: segment.KindDelete, DID: did, Rev: deleteRev,
		Collection: "app.bsky.feed.post", Rkey: "d",
	}
	appendLiveTestRow(t, e, &del)
	require.NotZero(t, del.Seq)
	require.NoError(t, e.writer.Flush(t.Context()))
	close(f.release)
	waitRepairPhaseCh(t, e.coord, did, PhaseComplete)
	_, ok := e.coord.Need(did)
	require.False(t, ok)

	seen := readTestRows(t, e)
	var lastD segment.Event
	var sawSnapshotD bool
	for _, row := range seen {
		if row.DID != did || row.Rkey != "d" {
			continue
		}
		if row.Rev == snapRev {
			sawSnapshotD = true
		}
		if row.Seq >= lastD.Seq {
			lastD = row
		}
	}
	require.False(t, sawSnapshotD, "snapshot must not resurrect the record deleted during fetch")
	require.Equal(t, segment.KindDelete, lastD.Kind, "the live delete must remain the latest row")
	require.Equal(t, deleteRev, lastD.Rev)
}

func TestLiveOverlapDuringNoteFetchAndPublish(t *testing.T) {
	t.Parallel()

	t.Run("newer live commit during fetch wins over snapshot", func(t *testing.T) {
		t.Parallel()
		testLiveOverlapNewerCommitWins(t)
	})

	t.Run("older commit appended after publication is filtered", func(t *testing.T) {
		t.Parallel()
		testLiveOverlapOlderCommitFiltered(t)
	})

	t.Run("live delete during fetch is not resurrected by snapshot", func(t *testing.T) {
		t.Parallel()
		testLiveOverlapDeleteNotResurrected(t)
	})
}
