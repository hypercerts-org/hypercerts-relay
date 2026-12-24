package repair

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/stretchr/testify/require"
)

func TestTerminalDrainGiveupWaitsForAccountIdentityThenSucceeds(t *testing.T) {
	t.Parallel()
	clock := newMutableTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
		c.Now = clock.Now
		c.Workers = 1
	}})
	const did = "did:plc:terminalaccount"
	gen, err := e.coord.BeginExternalGate(t.Context(), did, "3mmoojp7vgo2a", "pds_job")
	require.NoError(t, err)
	enqueue := func(seq int64, kind, rev string, rows []segment.Event) {
		outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{DID: did, Seq: seq, Kind: kind, Rev: rev, Rows: rows})
		require.NoError(t, err)
		require.Equal(t, InboxEnqueued, outcome)
	}
	enqueue(100, "account", "", []segment.Event{{Kind: segment.KindAccount, DID: did, UpstreamRelayCursor: 100, Payload: accountPayloadForTest(t, did, false)}})
	enqueue(101, "identity", "", []segment.Event{{Kind: segment.KindIdentity, DID: did, UpstreamRelayCursor: 101, Payload: []byte{0xa0}}})
	enqueue(102, "commit", "3mmoojp7vgo2h", []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "commit", Payload: []byte(`{"v":true}`)}})

	e.coord.mu.Lock()
	e.coord.jobs[did].Phase = PhaseDraining
	e.coord.mu.Unlock()
	for range maxDrainErrorAttempts * 2 {
		e.coord.failJob(t.Context(), did, gen, "worker_error", "disk")
	}

	e.coord.mu.Lock()
	job := *e.coord.jobs[did]
	e.coord.mu.Unlock()
	require.Equal(t, PhaseDraining, job.Phase, "terminal give-up must not strand account/identity records")
	require.True(t, job.TerminalDiscard)
	require.True(t, e.coord.IsGated(did))
	require.NotZero(t, job.RetryAt, "remaining account/identity drain must keep backing off")
	rec, err := e.coord.nextInboxRecord(did)
	require.NoError(t, err)
	require.NotNil(t, rec)

	clock.Set(job.RetryAt.Add(time.Second))
	stop := startRepairWorker(t, e.coord)
	waitRepairPhaseCh(t, e.coord, did, PhaseIncomplete)
	stop()
	require.False(t, e.coord.IsGated(did))
	rows := readTestRows(t, e)
	var sawAccount, sawIdentity, sawCommit bool
	for i := range rows {
		if rows[i].DID != did {
			continue
		}
		switch rows[i].Kind {
		case segment.KindAccount:
			sawAccount = true
		case segment.KindIdentity:
			sawIdentity = true
		case segment.KindCreate:
			sawCommit = true
		}
	}
	require.True(t, sawAccount)
	require.True(t, sawIdentity)
	require.False(t, sawCommit, "terminal give-up may discard commit records after account/identity apply")
	remaining, err := e.coord.nextInboxRecord(did)
	require.NoError(t, err)
	require.Nil(t, remaining)
}

func TestRecoverPreservesOrphanAccountIdentityInboxRecords(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"account", "identity"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			e := newReviewEnv(t, reviewEnvOpts{})
			did := "did:plc:orphan" + kind
			_, err := e.coord.BeginExternalGate(t.Context(), did, "3mmoojp7vgo2a", "pds_job")
			require.NoError(t, err)
			row := segment.Event{Kind: segment.KindIdentity, DID: did, UpstreamRelayCursor: 100, Payload: []byte{0xa0}}
			if kind == "account" {
				row = segment.Event{Kind: segment.KindAccount, DID: did, UpstreamRelayCursor: 100, Payload: accountPayloadForTest(t, did, false)}
			}
			outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{DID: did, Seq: 100, Kind: kind, Rows: []segment.Event{row}})
			require.NoError(t, err)
			require.Equal(t, InboxEnqueued, outcome)
			rec, err := e.coord.nextInboxRecord(did)
			require.NoError(t, err)
			require.NotNil(t, rec)
			blobPath := e.coord.absPath(rec.BlobPath)
			require.NoError(t, e.store.Delete(jobKey(did), store.SyncWrites))

			reopened, err := Open(Config{
				Store: e.store, DataDir: e.coord.cfg.DataDir, Policy: e.policy,
				Writer:      func() *ingest.Writer { return e.writer },
				Attribution: e.history, StreamID: "stream", SyncStateStore: e.state,
				Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Workers: 1,
			})
			require.NoError(t, err)
			kept, err := reopened.nextInboxRecord(did)
			require.NoError(t, err)
			require.NotNil(t, kept, "recover must not delete orphan account/identity inbox records")
			require.Equal(t, kind, kept.Kind)
			require.True(t, fileExists(e.coord.fs, blobPath), "preserved orphan blob must remain on disk")
		})
	}
}

func TestPruneTerminalJobsSkipsJobsWithInboxRecords(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) { c.MaxTerminalJobs = 1 }})
	now := e.coord.now()
	e.coord.mu.Lock()
	e.coord.jobs["did:plc:keepinbox"] = &Job{DID: "did:plc:keepinbox", Phase: PhaseComplete, CompletedAt: now.Add(-3 * time.Hour), InboxRows: 1, InboxBytes: 10}
	e.coord.jobs["did:plc:prune1"] = &Job{DID: "did:plc:prune1", Phase: PhaseComplete, CompletedAt: now.Add(-2 * time.Hour)}
	e.coord.jobs["did:plc:prune2"] = &Job{DID: "did:plc:prune2", Phase: PhaseComplete, CompletedAt: now.Add(-time.Hour)}
	e.coord.pruneTerminalLocked()
	_, kept := e.coord.jobs["did:plc:keepinbox"]
	_, prunedOld := e.coord.jobs["did:plc:prune1"]
	_, keptNew := e.coord.jobs["did:plc:prune2"]
	e.coord.mu.Unlock()
	require.True(t, kept, "terminal job with queued inbox must not be pruned")
	require.False(t, prunedOld)
	require.True(t, keptNew)
}
