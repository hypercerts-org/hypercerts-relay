package repair

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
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

func noteTestRows(did, rev, rkey string, payloadSize int) []segment.Event {
	payload := []byte(`{"v":true}`)
	if payloadSize > len(payload) {
		payload = append([]byte(nil), make([]byte, payloadSize)...)
		for i := range payload {
			payload[i] = 'x'
		}
	}
	return []segment.Event{{
		Kind: segment.KindCreateResync, DID: did, Rev: rev,
		Collection: "app.bsky.feed.post", Rkey: rkey, Payload: payload,
	}}
}

type noteRepairStage struct {
	did, rev, reason string
	token            uint64
	chainDataCID     string
	rows             []segment.Event
}

func stageNoteRepair(t *testing.T, coord *Coordinator, spec noteRepairStage) (bool, error) {
	t.Helper()
	marker, err := syncMarkerPayloadForTest(spec.did, spec.rev)
	require.NoError(t, err)
	return coord.InterceptRepairNeed(context.Background(), ResyncRequest{
		DID: spec.did, Rev: spec.rev, EnvelopePayload: marker,
		Source: "repair_need", Reason: spec.reason, ChainDataCID: spec.chainDataCID,
		UnblockChain: true, NoteToken: spec.token, WitnessedAt: 123456,
		Iterate: func(collections []string, emit func(segment.Event) error) error {
			for _, row := range spec.rows {
				if err := emit(row); err != nil {
					return err
				}
			}
			return nil
		},
	})
}

func reopenRepairCoordinator(t *testing.T, e *testEnv, mutate func(*Config)) *Coordinator {
	t.Helper()
	cfg := Config{
		Store: e.store, DataDir: e.dir, Policy: e.policy,
		Writer:      func() *ingest.Writer { return e.writer },
		Attribution: e.history, StreamID: "stream", SyncStateStore: e.state,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		Workers: 1, ChunkRows: 2, MaxStageBytes: 1 << 20, MaxInboxRows: 64, MaxInboxBytes: 1 << 20,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	coord, err := Open(cfg)
	require.NoError(t, err)
	return coord
}

func startRepairWorker(t *testing.T, coord *Coordinator) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- coord.Run(ctx) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("coordinator worker did not stop")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func TestNoteDrivenJobCompleteClearsNoteAndArchives(t *testing.T) {
	t.Parallel()

	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:needcomplete"
	const rev = "3mmoojp7vgo2g"
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", rev))
	need, ok := e.coord.Need(did)
	require.True(t, ok)
	root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("need-complete-root"))
	handled, err := stageNoteRepair(t, e.coord, noteRepairStage{
		did: did, rev: rev, reason: "chain_break",
		token: need.Token, chainDataCID: root.String(),
		rows: noteTestRows(did, rev, "fresh", 0),
	})
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, need.Token, e.coord.jobs[did].NoteToken)

	e.startWorker(t)
	waitPhase(t, e.coord, did, PhaseComplete)
	_, ok = e.coord.Need(did)
	require.False(t, ok, "completed note-driven job must clear the note")
	require.Zero(t, e.coord.NeedCount())
	require.NoError(t, e.writer.Flush(t.Context()))
	entries, _, ok, _ := e.writer.ReadLog().ReadFrom(1, 20)
	require.True(t, ok)
	var sawRow, sawMarker bool
	for _, entry := range entries {
		ev := entry.Event()
		if ev.DID != did {
			continue
		}
		if ev.Kind.IsMaterialization() && ev.Rkey == "fresh" {
			sawRow = true
		}
		if ev.Kind == segment.KindSync {
			sawMarker = true
		}
	}
	require.True(t, sawRow, "replacement row must be archived")
	require.True(t, sawMarker, "scoped sync marker must be archived")
	state, err := syncstate.New(e.store).LoadChain(t.Context(), atmos.DID(did))
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Equal(t, rev, state.Rev)
	require.True(t, root.Equal(state.Data))
	reopened, err := OpenNeedStore(e.store, nil)
	require.NoError(t, err)
	_, ok = reopened.Get(did)
	require.False(t, ok, "note deletion must be durable")
}

func TestNoteDrivenNoopPublishClearsNote(t *testing.T) {
	t.Parallel()

	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:neednoop"
	const rev1 = "3mmoojp7vgo2g"
	const rev2 = "3mmoojp7vgo2h"
	// Seed the archive with a newer sync marker so the rev1 snapshot publish
	// resolves as a no-op.
	initial, err := e.history.LookupPolicy(1)
	require.NoError(t, err)
	marker, err := syncMarkerPayloadForTest(did, rev2)
	require.NoError(t, err)
	markerRow := segment.Event{Kind: segment.KindSync, DID: did, Rev: rev2, Payload: marker}
	require.NoError(t, e.writer.AppendAttributed(t.Context(), &markerRow, ingest.AttributionMetadata{
		StreamID: "stream", Policy: initial, Provenance: attribution.ProvenanceLive,
	}))
	require.NoError(t, e.writer.Flush(t.Context()))

	require.NoError(t, e.coord.RequireRepair(did, "chain_break", rev1))
	need, _ := e.coord.Need(did)
	root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("need-noop-root"))
	handled, err := stageNoteRepair(t, e.coord, noteRepairStage{
		did: did, rev: rev1, reason: "chain_break",
		token: need.Token, chainDataCID: root.String(),
		rows: noteTestRows(did, rev1, "fresh", 0),
	})
	require.NoError(t, err)
	require.True(t, handled)
	e.startWorker(t)
	waitPhase(t, e.coord, did, PhaseComplete)
	_, ok := e.coord.Need(did)
	require.False(t, ok, "a no-op publish reaching PhaseComplete is a success and clears the note")
}

func TestNoteDrivenTokenChangeKeepsNote(t *testing.T) {
	t.Parallel()

	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:needtokenchange"
	const rev = "3mmoojp7vgo2g"
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", rev))
	need, _ := e.coord.Need(did)
	root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("need-token-root"))
	handled, err := stageNoteRepair(t, e.coord, noteRepairStage{
		did: did, rev: rev, reason: "chain_break",
		token: need.Token, chainDataCID: root.String(),
		rows: noteTestRows(did, rev, "fresh", 0),
	})
	require.NoError(t, err)
	require.True(t, handled)

	// A newer #sync booking arrives after the fetch captured its token.
	require.NoError(t, e.coord.needs.RequireSyncRepair(did, "sync_event", ""))
	bumped, ok := e.coord.Need(did)
	require.True(t, ok)
	require.Greater(t, bumped.Token, need.Token)
	require.Equal(t, rev, bumped.RequiredRev)
	require.Empty(t, bumped.AfterRev)

	e.startWorker(t)
	waitPhase(t, e.coord, did, PhaseComplete)
	kept, ok := e.coord.Need(did)
	require.True(t, ok, "token mismatch must keep the note")
	require.Equal(t, bumped.Token, kept.Token)
	require.Equal(t, rev, kept.RequiredRev, "clear failure must not change revs")
	require.Empty(t, kept.AfterRev)
}

func TestNoteDrivenIncompleteJobKeepsNote(t *testing.T) {
	t.Parallel()

	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) { c.MaxStageBytes = 64 }})
	const did = "did:plc:needincomplete"
	const rev = "3mmoojp7vgo2g"
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", rev))
	need, _ := e.coord.Need(did)
	root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("need-incomplete-root"))
	handled, err := stageNoteRepair(t, e.coord, noteRepairStage{
		did: did, rev: rev, reason: "chain_break",
		token: need.Token, chainDataCID: root.String(),
		rows: noteTestRows(did, rev, "huge", 256),
	})
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, PhaseIncomplete, e.coord.jobs[did].Phase)
	require.Equal(t, "stage_oversize", e.coord.jobs[did].FailureCode)
	require.Equal(t, need.Token, e.coord.jobs[did].NoteToken)
	kept, ok := e.coord.Need(did)
	require.True(t, ok, "incomplete job must leave the note")
	require.Equal(t, need.Token, kept.Token)
}

func TestNoteDrivenBlockedDIDPublishLiftsBlock(t *testing.T) {
	t.Parallel()

	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:needunblock"
	const rev = "3mmoojp7vgo2g"
	e.state.BlockChainPromotion(atmos.DID(did))
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", rev))
	need, _ := e.coord.Need(did)
	root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("need-unblock-root"))
	handled, err := stageNoteRepair(t, e.coord, noteRepairStage{
		did: did, rev: rev, reason: "chain_break",
		token: need.Token, chainDataCID: root.String(),
		rows: noteTestRows(did, rev, "fresh", 0),
	})
	require.NoError(t, err)
	require.True(t, handled)
	e.startWorker(t)
	waitPhase(t, e.coord, did, PhaseComplete)
	require.False(t, e.state.IsChainPromotionBlocked(atmos.DID(did)), "durable publish must lift the block")
	state, err := syncstate.New(e.store).LoadChain(t.Context(), atmos.DID(did))
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Equal(t, rev, state.Rev)
	require.True(t, root.Equal(state.Data))
	_, ok := e.coord.Need(did)
	require.False(t, ok)
}

type needDeleteFault struct {
	armed atomic.Bool
	err   error
}

func (f *needDeleteFault) BeforeWrite(op store.WriteOp, keys [][]byte) error {
	if !f.armed.Load() || op != store.WriteOpDelete {
		return nil
	}
	for _, key := range keys {
		if strings.HasPrefix(string(key), "hypercerts/repair/need/") {
			return f.err
		}
	}
	return nil
}

func TestNoteDrivenCrashRecoveryStagingPublishAndCleared(t *testing.T) {
	t.Parallel()

	t.Run("crash after staging before publish", func(t *testing.T) {
		t.Parallel()
		e := newReviewEnv(t, reviewEnvOpts{})
		const did = "did:plc:needcrashstage"
		const rev = "3mmoojp7vgo2g"
		require.NoError(t, e.coord.RequireRepair(did, "chain_break", rev))
		need, _ := e.coord.Need(did)
		root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("need-crash-stage-root"))
		handled, err := stageNoteRepair(t, e.coord, noteRepairStage{
			did: did, rev: rev, reason: "chain_break",
			token: need.Token, chainDataCID: root.String(),
			rows: noteTestRows(did, rev, "fresh", 0),
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, PhaseStaged, e.coord.jobs[did].Phase)
		require.NoError(t, e.writer.Flush(t.Context()))

		// "Crash" before any worker runs: reopen on the same durable store.
		reopened := reopenRepairCoordinator(t, e, nil)
		recovered, ok := reopened.Need(did)
		require.True(t, ok, "note must survive crash after staging")
		require.Equal(t, need.Token, recovered.Token)
		require.Equal(t, PhaseStaged, reopened.jobs[did].Phase)
		require.Equal(t, need.Token, reopened.jobs[did].NoteToken)

		stop := startRepairWorker(t, reopened)
		waitPhase(t, reopened, did, PhaseComplete)
		stop()
		_, ok = reopened.Need(did)
		require.False(t, ok, "recovered job completion must clear the note")
	})

	t.Run("crash after final publish before note delete", func(t *testing.T) {
		t.Parallel()
		fault := &needDeleteFault{err: errors.New("injected note delete failure")}
		e := newReviewEnv(t, reviewEnvOpts{storeOpts: []store.Option{store.WithFaultInjector(fault)}})
		const did = "did:plc:needcrashpublish"
		const rev = "3mmoojp7vgo2g"
		require.NoError(t, e.coord.RequireRepair(did, "chain_break", rev))
		need, _ := e.coord.Need(did)
		root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("need-crash-publish-root"))
		handled, err := stageNoteRepair(t, e.coord, noteRepairStage{
			did: did, rev: rev, reason: "chain_break",
			token: need.Token, chainDataCID: root.String(),
			rows: noteTestRows(did, rev, "fresh", 0),
		})
		require.NoError(t, err)
		require.True(t, handled)
		fault.armed.Store(true)
		stop := startRepairWorker(t, e.coord)
		waitPhase(t, e.coord, did, PhaseComplete)
		stop()
		// The publish + PhaseComplete are durable, but the note delete failed;
		// the note is still present for the reopened process to clear.
		_, ok := e.coord.Need(did)
		require.True(t, ok)
		require.Equal(t, PhaseComplete, e.coord.jobs[did].Phase)

		fault.armed.Store(false)
		reopened := reopenRepairCoordinator(t, e, nil)
		_, ok = reopened.Need(did)
		require.False(t, ok, "recovered PhaseComplete note job must clear the note")
		require.NoError(t, e.writer.Flush(t.Context()))
		entries, _, ok, _ := e.writer.ReadLog().ReadFrom(1, 20)
		require.True(t, ok)
		var rows int
		for _, entry := range entries {
			if ev := entry.Event(); ev.DID == did && ev.Kind.IsMaterialization() && ev.Rkey == "fresh" {
				rows++
			}
		}
		require.Equal(t, 1, rows, "durable publish must not duplicate rows on recovery")
	})

	t.Run("crash after note deleted", func(t *testing.T) {
		t.Parallel()
		e := newReviewEnv(t, reviewEnvOpts{})
		const did = "did:plc:needcrashcleared"
		const rev = "3mmoojp7vgo2g"
		require.NoError(t, e.coord.RequireRepair(did, "chain_break", rev))
		need, _ := e.coord.Need(did)
		root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("need-crash-cleared-root"))
		handled, err := stageNoteRepair(t, e.coord, noteRepairStage{
			did: did, rev: rev, reason: "chain_break",
			token: need.Token, chainDataCID: root.String(),
			rows: noteTestRows(did, rev, "fresh", 0),
		})
		require.NoError(t, err)
		require.True(t, handled)
		stop := startRepairWorker(t, e.coord)
		waitPhase(t, e.coord, did, PhaseComplete)
		stop()
		_, ok := e.coord.Need(did)
		require.False(t, ok)
		reopened := reopenRepairCoordinator(t, e, nil)
		_, ok = reopened.Need(did)
		require.False(t, ok, "deleted note must stay deleted after restart")
	})
}

func TestFetchWaitingOnBudgetDoesNotBlockLiveOrPublish(t *testing.T) {
	t.Parallel()

	t.Run("active job budget", func(t *testing.T) {
		t.Parallel()
		e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
			c.MaxActiveJobs = 1
			c.Workers = 1
		}})
		const did1, did2 = "did:plc:needbudget1", "did:plc:needbudget2"
		handled, err := stageNoteRepair(t, e.coord, noteRepairStage{
			did: did1, rev: "3mmoojp7vgo2g", reason: "chain_break",
			token: 0, chainDataCID: "",
			rows: noteTestRows(did1, "3mmoojp7vgo2g", "one", 0),
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, PhaseStaged, e.coord.jobs[did1].Phase)

		type result struct {
			handled bool
			err     error
		}
		waiting := make(chan result, 1)
		go func() {
			h, stageErr := stageNoteRepair(t, e.coord, noteRepairStage{
				did: did2, rev: "3mmoojp7vgo2g", reason: "chain_break",
				token: 0, chainDataCID: "",
				rows: noteTestRows(did2, "3mmoojp7vgo2g", "two", 0),
			})
			waiting <- result{handled: h, err: stageErr}
		}()
		select {
		case res := <-waiting:
			t.Fatalf("second staging returned while active-job budget was full: %+v", res)
		case <-time.After(100 * time.Millisecond):
		}
		// Live append must still work while the fetch worker is waiting.
		initial, err := e.history.LookupPolicy(1)
		require.NoError(t, err)
		liveEvt := segment.Event{Kind: segment.KindCreate, DID: "did:plc:needlivelive", Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "live", Payload: []byte(`{"live":true}`)}
		require.NoError(t, e.writer.AppendAttributed(t.Context(), &liveEvt, ingest.AttributionMetadata{
			StreamID: "stream", Policy: initial, Provenance: attribution.ProvenanceLive,
		}))

		// The publish worker progresses the existing job and frees the budget.
		stop := startRepairWorker(t, e.coord)
		select {
		case res := <-waiting:
			require.NoError(t, res.err)
			require.True(t, res.handled)
		case <-time.After(5 * time.Second):
			t.Fatal("fetch worker did not proceed after job budget freed")
		}
		waitPhase(t, e.coord, did1, PhaseComplete)
		stop()
		require.NoError(t, e.writer.Flush(t.Context()))
		entries, _, ok, _ := e.writer.ReadLog().ReadFrom(1, 50)
		require.True(t, ok)
		var sawLive bool
		for _, entry := range entries {
			if ev := entry.Event(); ev.DID == "did:plc:needlivelive" && ev.Rkey == "live" {
				sawLive = true
			}
		}
		require.True(t, sawLive, "live append must not be blocked by a waiting fetch worker")
	})

	t.Run("stage budget", func(t *testing.T) {
		t.Parallel()
		rows1 := noteTestRows("did:plc:needstage1", "3mmoojp7vgo2g", "one", 128)
		budget := blobSizeForRows(rows1)
		e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
			c.MaxStageBytes = budget
			c.MaxActiveJobs = 4
			c.Workers = 1
		}})
		const did1, did2 = "did:plc:needstage1", "did:plc:needstage2"
		handled, err := stageNoteRepair(t, e.coord, noteRepairStage{
			did: did1, rev: "3mmoojp7vgo2g", reason: "chain_break",
			token: 0, chainDataCID: "",
			rows: rows1,
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, budget, e.coord.stageTotal)

		doneStage := make(chan error, 1)
		go func() {
			_, stageErr := stageNoteRepair(t, e.coord, noteRepairStage{
				did: did2, rev: "3mmoojp7vgo2g", reason: "chain_break",
				token: 0, chainDataCID: "",
				rows: noteTestRows(did2, "3mmoojp7vgo2g", "two", 128),
			})
			doneStage <- stageErr
		}()
		select {
		case err := <-doneStage:
			t.Fatalf("second staging returned while stage budget was full: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
		initial, err := e.history.LookupPolicy(1)
		require.NoError(t, err)
		liveEvt := segment.Event{Kind: segment.KindCreate, DID: "did:plc:needstagelive", Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "live", Payload: []byte(`{"live":true}`)}
		require.NoError(t, e.writer.AppendAttributed(t.Context(), &liveEvt, ingest.AttributionMetadata{
			StreamID: "stream", Policy: initial, Provenance: attribution.ProvenanceLive,
		}))

		stop := startRepairWorker(t, e.coord)
		select {
		case err := <-doneStage:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("fetch worker did not proceed after stage budget freed")
		}
		waitPhase(t, e.coord, did1, PhaseComplete)
		stop()
	})
}
