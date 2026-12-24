package live

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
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
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/streaming"
	"github.com/stretchr/testify/require"
)

type liveRepairEnv struct {
	c      *Consumer
	coord  *repair.Coordinator
	dir    string
	state  *syncstate.PebbleStateStore
	cancel context.CancelFunc
	done   chan error
}

func newLiveRepairEnv(t *testing.T) *liveRepairEnv {
	t.Helper()
	return newLiveRepairEnvWith(t, nil)
}

func newLiveRepairEnvWith(t *testing.T, mutate func(*repair.Config)) *liveRepairEnv {
	t.Helper()
	return newLiveRepairEnvWithStore(t, nil, mutate)
}

func newLiveRepairEnvWithStore(t *testing.T, storeOpts []store.Option, mutate func(*repair.Config)) *liveRepairEnv {
	t.Helper()
	st, err := store.Open(t.TempDir(), nil, storeOpts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	dir := t.TempDir()
	policy, err := selection.Open(st, []string{"app.bsky.feed.post"})
	require.NoError(t, err)
	history, err := attribution.Open(st, "stream", "live-repair-"+t.Name())
	require.NoError(t, err)
	require.NoError(t, history.EnsureInitialPolicyHistory(attribution.Policy{Revision: 1, Collections: []string{"app.bsky.feed.post"}}, nil))
	state := syncstate.New(st)
	var writer *ingest.Writer
	gate := policygate.New(policy, nil, "live-repair-"+t.Name())
	repairCfg := repair.Config{
		Store: st, DataDir: dir, Policy: policy,
		Writer:         func() *ingest.Writer { return writer },
		Attribution:    history,
		StreamID:       "stream",
		SyncStateStore: state,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		Workers:        1,
		ChunkRows:      2,
		MaxStageBytes:  1 << 20,
		MaxInboxRows:   64,
		MaxInboxBytes:  1 << 20,
	}
	if mutate != nil {
		mutate(&repairCfg)
	}
	coord, err := repair.Open(repairCfg)
	require.NoError(t, err)
	c, err := Open(Config{
		SegmentsDir:           filepath.Join(dir, "segments"),
		Store:                 st,
		SeqKey:                SteadySeqKey,
		CursorKey:             CursorKey,
		RelayURL:              "https://example.invalid",
		Logger:                slog.New(slog.NewTextHandler(io.Discard, nil)),
		Verifier:              newTestVerifier(t),
		CollectionPolicy:      policy,
		PolicyGate:            gate,
		Attribution:           history,
		AttributionDomain:     "live-repair-" + t.Name(),
		AttributionStreamID:   "stream",
		SyncStateStore:        state,
		Repair:                coord,
		ReadLogRetentionBytes: 1 << 20,
	})
	require.NoError(t, err)
	writer = c.Writer()
	coord.SetPolicyGate(gate)
	e := &liveRepairEnv{c: c, coord: coord, dir: dir, state: state}
	t.Cleanup(func() {
		if e.cancel != nil {
			e.cancel()
			select {
			case <-e.done:
			case <-time.After(5 * time.Second):
				t.Error("repair coordinator did not stop")
			}
		}
		require.NoError(t, c.Close())
	})
	return e
}

func (e *liveRepairEnv) startRepairWorker(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	e.cancel = cancel
	e.done = make(chan error, 1)
	go func() { e.done <- e.coord.Run(ctx) }()
}

func (e *liveRepairEnv) waitRepairPhase(t *testing.T, did string, phase repair.Phase) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, st := range e.coord.Status() {
			if st.DID == did && st.Phase == phase {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("repair job %s did not reach %s: %+v", did, phase, e.coord.Status())
}

func (e *liveRepairEnv) stageGate(t *testing.T, did, rev string, rows ...segment.Event) {
	t.Helper()
	marker, err := (&comatproto.SyncSubscribeRepos_Sync{DID: did, Rev: rev, Time: "2026-05-21T00:00:00Z"}).MarshalCBOR()
	require.NoError(t, err)
	handled, err := e.coord.InterceptResync(t.Context(), repair.ResyncRequest{
		DID: did, Rev: rev, EnvelopePayload: marker,
		Source: "test", Reason: "async_resync", UnblockChain: true,
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			for _, row := range rows {
				if err := emit(row); err != nil {
					return err
				}
			}
			return nil
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
}

func TestProcessBatchGatedLiveEventsEnterDurableInboxAndDrainInOrder(t *testing.T) {
	t.Parallel()
	e := newLiveRepairEnv(t)
	const did = "did:plc:livegated"

	// Stage the repair job without starting the worker so the gate remains
	// active while live events arrive.
	e.stageGate(t, did, "3mmoojp7vgo2g", segment.Event{
		Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g",
		Collection: "app.bsky.feed.post", Rkey: "fresh", Payload: []byte(`{"fresh":true}`),
	})
	require.EqualValues(t, 1, e.c.Writer().NextSeq(), "no row published before repair completes")

	// A live commit for the gated DID must be captured in the inbox, selected
	// rows only, without publishing to the main archive.
	liveCommit, livePayloads := buildCommit(t, did, "3mmoojp7vgo2h",
		struct{ Coll, Rkey string }{"app.bsky.feed.post", "later"},
		struct{ Coll, Rkey string }{"app.bsky.feed.like", "also-unselected"},
	)
	liveCommit.Seq = 11
	require.NoError(t, e.c.processBatch(t.Context(), []streaming.Event{liveCommit}))
	require.EqualValues(t, 1, e.c.Writer().NextSeq(), "gated live event must not append directly")
	status := e.coord.Status()
	require.Len(t, status, 1)
	require.Equal(t, 1, status[0].InboxRows)
	require.Greater(t, status[0].InboxBytes, int64(0))

	// Unrelated DIDs continue normal streaming.
	otherEvt, _ := buildCommit(t, "did:plc:unrelated", "3mmoojp7vgo2i",
		struct{ Coll, Rkey string }{"app.bsky.feed.post", "other"},
	)
	otherEvt.Seq = 12
	require.NoError(t, e.c.processBatch(t.Context(), []streaming.Event{otherEvt}))
	require.EqualValues(t, 2, e.c.Writer().NextSeq(), "unrelated DID appends normally")

	// Durable inbox blob must not contain the unselected payload value.
	inboxFiles, err := filepath.Glob(filepath.Join(e.dir, "repair", "inbox", "*", "*.bin"))
	require.NoError(t, err)
	require.NotEmpty(t, inboxFiles)
	blob, err := os.ReadFile(inboxFiles[0])
	require.NoError(t, err)
	require.Contains(t, string(blob), string(livePayloads[0][:min(len(livePayloads[0]), 8)]))
	require.NotContains(t, string(blob), "also-unselected-value")

	e.startRepairWorker(t)
	e.waitRepairPhase(t, did, repair.PhaseComplete)
	require.NoError(t, e.c.Writer().Flush(t.Context()))
	entries, _, ok, _ := e.c.Writer().ReadLog().ReadFrom(1, 50)
	require.True(t, ok)
	var freshSeq, laterSeq uint64
	var markers int
	var unselected bool
	for _, entry := range entries {
		ev := entry.Event()
		if ev.Collection == "app.bsky.feed.like" {
			unselected = true
		}
		if ev.DID != did {
			continue
		}
		switch {
		case ev.Kind.IsMaterialization() && ev.Rkey == "fresh":
			freshSeq = ev.Seq
		case ev.Kind.IsMaterialization() && ev.Rkey == "later":
			laterSeq = ev.Seq
		case ev.Kind == segment.KindSync:
			markers++
		}
	}
	require.False(t, unselected, "unselected collection row must never be materialized")
	require.NotZero(t, freshSeq)
	require.NotZero(t, laterSeq)
	require.Greater(t, laterSeq, freshSeq, "inbox live row drains after repair snapshot rows")
	require.Equal(t, 1, markers)
	require.Zero(t, e.coord.Status()[0].InboxRows)
}

func TestProcessBatchGatedCommitFiltersUnselectedDeletes(t *testing.T) {
	t.Parallel()
	e := newLiveRepairEnv(t)
	const did = "did:plc:gateddeletefilter"
	e.stageGate(t, did, "3mmoojp7vgo2g", segment.Event{
		Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g",
		Collection: "app.bsky.feed.post", Rkey: "seed", Payload: []byte(`{"seed":true}`),
	})

	liveCommit, _ := buildCommit(t, did, "3mmoojp7vgo2h", struct{ Coll, Rkey string }{"app.bsky.feed.post", "selected-create"})
	liveCommit.Commit.Ops = append(liveCommit.Commit.Ops,
		comatproto.SyncSubscribeRepos_RepoOp{Action: "delete", Path: "app.bsky.feed.post/selected-del"},
		comatproto.SyncSubscribeRepos_RepoOp{Action: "delete", Path: "app.bsky.feed.like/unselected-del"},
	)
	liveCommit.Seq = 11
	require.NoError(t, e.c.processBatch(t.Context(), []streaming.Event{liveCommit}))
	status := e.coord.Status()
	require.Len(t, status, 1)
	require.Equal(t, 2, status[0].InboxRows, "selected create and selected delete only")
	blobFiles, err := filepath.Glob(filepath.Join(e.dir, "repair", "inbox", "*", "*.bin"))
	require.NoError(t, err)
	require.Len(t, blobFiles, 1)
	blob, err := os.ReadFile(blobFiles[0])
	require.NoError(t, err)
	require.Contains(t, string(blob), "selected-del")
	require.NotContains(t, string(blob), "unselected-del", "unselected delete must never enter inbox blob")
}

func TestProcessBatchGatedCommitOverBudgetSkipsWithoutBlocking(t *testing.T) {
	e := newLiveRepairEnvWith(t, func(c *repair.Config) {
		c.MaxInboxRows = 1
	})
	const did = "did:plc:livebackpressure"
	e.stageGate(t, did, "3mmoojp7vgo2g", segment.Event{
		Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g",
		Collection: "app.bsky.feed.post", Rkey: "seed", Payload: []byte(`{"seed":true}`),
	})
	first, _ := buildCommit(t, did, "3mmoojp7vgo2h", struct{ Coll, Rkey string }{"app.bsky.feed.post", "first"})
	first.Seq = 11
	require.NoError(t, e.c.processBatch(t.Context(), []streaming.Event{first}))
	require.Equal(t, 1, e.coord.Status()[0].InboxRows)
	second, _ := buildCommit(t, did, "3mmoojp7vgo2i", struct{ Coll, Rkey string }{"app.bsky.feed.post", "second"})
	second.Seq = 12
	done := make(chan error, 1)
	go func() { done <- e.c.processBatch(t.Context(), []streaming.Event{second}) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("over-budget gated commit blocked the live consumer")
	}
	require.EqualValues(t, 1, e.c.Writer().NextSeq(), "skipped commit must not be archived")
	require.Equal(t, int64(12), e.c.LastUpstreamSeq())
	note, ok := e.coord.Need(did)
	require.True(t, ok, "skipped commit must durably book a repair note")
	require.Equal(t, "3mmoojp7vgo2i", note.RequiredRev)
	require.Equal(t, "3mmoojp7vgo2i", e.coord.Status()[0].SkippedRev)

	// Other DIDs keep archiving with no consumer error after the skip.
	other, _ := buildCommit(t, "did:plc:livebackpressureother", "3mmoojp7vgo2j", struct{ Coll, Rkey string }{"app.bsky.feed.post", "other"})
	other.Seq = 13
	require.NoError(t, e.c.processBatch(t.Context(), []streaming.Event{other}))
	require.EqualValues(t, 2, e.c.Writer().NextSeq(), "unrelated DID must keep archiving after a skipped commit")
	require.Equal(t, int64(13), e.c.LastUpstreamSeq())
}

func TestProcessBatchSkippedCommitBookingFailureLatchesCursor(t *testing.T) {
	injected := errors.New("injected repair note write failure")
	fault := &store.KeyPrefixFault{
		Prefix:  []byte("hypercerts/repair/need/"),
		Op:      store.WriteOpSet,
		Ordinal: 1,
		Err:     injected,
	}
	e := newLiveRepairEnvWithStore(t, []store.Option{store.WithFaultInjector(fault)}, func(c *repair.Config) {
		c.MaxInboxRows = 1
	})
	const did = "did:plc:livebookfail"
	e.stageGate(t, did, "3mmoojp7vgo2g", segment.Event{
		Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g",
		Collection: "app.bsky.feed.post", Rkey: "seed", Payload: []byte(`{"seed":true}`),
	})
	first, _ := buildCommit(t, did, "3mmoojp7vgo2h", struct{ Coll, Rkey string }{"app.bsky.feed.post", "first"})
	first.Seq = 11
	require.NoError(t, e.c.processBatch(t.Context(), []streaming.Event{first}))
	require.NoError(t, e.c.saveCursorAndSyncState(11))
	require.Equal(t, int64(11), e.c.cursorValue())

	second, _ := buildCommit(t, did, "3mmoojp7vgo2i", struct{ Coll, Rkey string }{"app.bsky.feed.post", "second"})
	second.Seq = 12
	err := e.c.processBatch(t.Context(), []streaming.Event{second})
	require.Error(t, err)
	require.ErrorIs(t, err, injected)
	require.Error(t, e.coord.BookingFailed(), "failed skip booking must set the sticky latch")
	require.Zero(t, e.c.cursorValue(), "latched consumer must not report a cursor past the failed booking")
	require.NoError(t, e.c.saveCursorAndSyncState(12))
	cursor, err := LoadUpstreamCursor(e.c.cfg.Store, CursorKey)
	require.NoError(t, err)
	require.Equal(t, int64(11), cursor, "persisted cursor must not pass the event whose skip booking failed")
}
