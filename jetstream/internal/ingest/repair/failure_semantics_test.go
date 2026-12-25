package repair

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos/cbor"
	"github.com/stretchr/testify/require"
)

type mutableTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func newMutableTestClock(t time.Time) *mutableTestClock {
	return &mutableTestClock{now: t}
}

func (c *mutableTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *mutableTestClock) Set(t time.Time) {
	c.mu.Lock()
	c.now = t
	c.mu.Unlock()
}

func waitJobCondition(t *testing.T, c *Coordinator, did, desc string, pred func(*Job) bool) *Job {
	t.Helper()
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	for {
		c.mu.Lock()
		job := c.jobs[did]
		if job != nil && pred(job) {
			cp := *job
			c.mu.Unlock()
			return &cp
		}
		ch := c.watchLocked(did)
		c.mu.Unlock()
		select {
		case <-ch:
		case <-deadline.C:
			t.Fatalf("job %s did not satisfy %s: %+v", did, desc, c.Status())
		case <-t.Context().Done():
			t.Fatalf("context canceled waiting for %s on %s", desc, did)
		}
	}
}

func TestTerminalJobFailuresBookAndScheduleNotes(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
		c.Now = func() time.Time { return now }
	}})
	const rev = "3mmoojp7vgo2g"
	deterministic := []string{
		"stage_oversize", "stage_corrupt", "missing_stage", "inbox_corrupt", "inbox_oversized",
		"invalid_chain_data", "invalid_replacement", "marker_unrepresentable", "account_unavailable",
		"chain_blocked", "policy_changed", "publish_failed",
	}
	for i, code := range deterministic {
		did := fmt.Sprintf("did:plc:failnote%02d", i)
		stageTestResync(t, e.coord, did, rev, 1, 111)
		e.coord.mu.Lock()
		job := e.coord.jobs[did]
		e.coord.markBecameIncompleteLocked(job, code, "test "+code)
		e.coord.mu.Unlock()
		note, ok := e.coord.Need(did)
		require.True(t, ok, "missing note for %s", code)
		require.GreaterOrEqual(t, note.RequiredRev, rev)
		require.Equal(t, code, note.LastError)
		require.Equal(t, now.Add(FetchHardDelay), note.NextAttemptAt, "code %s must get the 6h delay", code)
	}
	for i, code := range []string{"worker_error", "external_failed"} {
		did := fmt.Sprintf("did:plc:failnoteother%d", i)
		stageTestResync(t, e.coord, did, rev, 1, 111)
		e.coord.mu.Lock()
		job := e.coord.jobs[did]
		e.coord.markBecameIncompleteLocked(job, code, "test "+code)
		e.coord.mu.Unlock()
		note, ok := e.coord.Need(did)
		require.True(t, ok, "missing note for %s", code)
		require.Equal(t, code, note.LastError)
		require.Equal(t, now, note.NextAttemptAt, "code %s should be due again immediately", code)
	}
}

func TestNoteDrivenFailureKeepsTokenAndReschedulesDue(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
		c.Now = func() time.Time { return now }
	}})
	const did = "did:plc:notefailreschedule"
	const rev = "3mmoojp7vgo2g"
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", rev))
	note, _ := e.coord.Need(did)
	root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("note-fail-root"))
	handled, err := stageNoteRepair(t, e.coord, noteRepairStage{
		did: did, rev: rev, reason: "chain_break",
		token: note.Token, chainDataCID: root.String(),
		rows: noteTestRows(did, rev, "fresh", 0),
	})
	require.NoError(t, err)
	require.True(t, handled)
	// Simulate the scheduler's fetch-success schedule (10m) with no error.
	_, ok, err := e.coord.needs.updateFetchSchedule(did, func(n *Need) bool {
		n.NextAttemptAt = now.Add(10 * time.Minute)
		n.LastError = ""
		return true
	})
	require.NoError(t, err)
	require.True(t, ok)

	e.coord.mu.Lock()
	job := e.coord.jobs[did]
	e.coord.markBecameIncompleteLocked(job, "stage_oversize", "too big")
	e.coord.mu.Unlock()
	kept, ok := e.coord.Need(did)
	require.True(t, ok)
	require.Equal(t, note.Token, kept.Token, "failure must not clear or bump the note token")
	require.GreaterOrEqual(t, kept.RequiredRev, rev)
	require.Equal(t, "stage_oversize", kept.LastError)
	require.Equal(t, now.Add(FetchHardDelay), kept.NextAttemptAt,
		"terminal failure must replace the fetch-success ResyncInterval schedule")
}

func TestExternalFailureCreatesNoteOnlyAfterLoss(t *testing.T) {
	t.Parallel()
	const rev = "3mmoojp7vgo2g"

	t.Run("no loss creates no note", func(t *testing.T) {
		t.Parallel()
		e := newReviewEnv(t, reviewEnvOpts{})
		const did = "did:plc:externalfailnoloss"
		gen, err := e.coord.BeginExternalGate(t.Context(), did, rev, "pds_job")
		require.NoError(t, err)
		outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
			DID: did, Seq: 10, Kind: "account", WitnessedAt: 1000,
			Rows: []segment.Event{{Kind: segment.KindAccount, DID: did, UpstreamRelayCursor: 10, Payload: accountPayloadForTest(t, did, true)}},
		})
		require.NoError(t, err)
		require.Equal(t, InboxEnqueued, outcome)
		require.NoError(t, e.coord.FinishExternalGate(t.Context(), did, gen, false))
		status := e.coord.Status()
		require.Equal(t, PhaseIncomplete, status[0].Phase)
		require.Equal(t, "external_failed", status[0].FailureCode)
		_, ok := e.coord.Need(did)
		require.False(t, ok, "external failure with nothing skipped or discarded must not create a note")
	})

	t.Run("skipped commit creates note", func(t *testing.T) {
		t.Parallel()
		e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) { c.MaxInboxRows = 1 }})
		const did = "did:plc:externalfailskip"
		gen, err := e.coord.BeginExternalGate(t.Context(), did, rev, "pds_job")
		require.NoError(t, err)
		first, _ := buildTestCommitRows(did, "3mmoojp7vgo2h", "first")
		outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{DID: did, Seq: 10, Kind: "commit", Rev: "3mmoojp7vgo2h", Rows: first})
		require.NoError(t, err)
		require.Equal(t, InboxEnqueued, outcome)
		second, _ := buildTestCommitRows(did, "3mmoojp7vgo2i", "second")
		outcome, err = e.coord.TryEnqueueInbox(t.Context(), InboxInput{DID: did, Seq: 11, Kind: "commit", Rev: "3mmoojp7vgo2i", Rows: second})
		require.NoError(t, err)
		require.Equal(t, InboxSkippedCommit, outcome)
		require.NoError(t, e.coord.FinishExternalGate(t.Context(), did, gen, false))
		status := e.coord.Status()
		require.Equal(t, PhaseIncomplete, status[0].Phase)
		require.Equal(t, "external_failed", status[0].FailureCode)
		note, ok := e.coord.Need(did)
		require.True(t, ok, "external failure after a skipped commit must leave a note")
		require.Equal(t, "3mmoojp7vgo2i", note.RequiredRev)
		require.Equal(t, "external_failed", note.LastError)
	})

	t.Run("discarded commit creates note", func(t *testing.T) {
		t.Parallel()
		e := newReviewEnv(t, reviewEnvOpts{})
		const did = "did:plc:externalfaildiscard"
		gen, err := e.coord.BeginExternalGate(t.Context(), did, rev, "pds_job")
		require.NoError(t, err)
		rows, _ := buildTestCommitRows(did, "3mmoojp7vgo2h", "discard")
		outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{DID: did, Seq: 10, Kind: "commit", Rev: "3mmoojp7vgo2h", Rows: rows})
		require.NoError(t, err)
		require.Equal(t, InboxEnqueued, outcome)
		rec, err := e.coord.nextInboxRecord(did)
		require.NoError(t, err)
		require.NotNil(t, rec)
		require.NoError(t, os.WriteFile(e.coord.absPath(rec.BlobPath), []byte("corrupt"), 0o600))
		require.NoError(t, e.coord.FinishExternalGate(t.Context(), did, gen, false))
		status := e.coord.Status()
		require.Equal(t, PhaseIncomplete, status[0].Phase)
		require.Equal(t, "external_failed", status[0].FailureCode)
		note, ok := e.coord.Need(did)
		require.True(t, ok, "external failure after discarding a commit must leave a note")
		require.Equal(t, "3mmoojp7vgo2h", note.RequiredRev)
		require.Equal(t, "external_failed", note.LastError)
	})
}

// buildTestCommitRows builds one selected commit row with an explicit rev.
func buildTestCommitRows(did, rev, rkey string) ([]segment.Event, string) {
	return []segment.Event{{
		Kind: segment.KindCreate, DID: did, Rev: rev,
		Collection: "app.bsky.feed.post", Rkey: rkey, Payload: []byte(`{"v":true}`),
	}}, rkey
}

func TestRecoverTerminalJobCreatesMissingFailureNote(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
		c.Now = func() time.Time { return now }
	}})
	const did = "did:plc:recoverterminalnote"
	const rev = "3mmoojp7vgo2g"
	stageTestResync(t, e.coord, did, rev, 1, 111)
	e.coord.mu.Lock()
	job := e.coord.jobs[did]
	job.Phase = PhaseIncomplete
	job.FailureCode = "stage_oversize"
	job.FailureMessage = "persisted terminal failure without a note"
	job.CompletedAt = now
	job.UpdatedAt = now
	require.NoError(t, e.coord.putJobLocked(job))
	e.coord.mu.Unlock()
	_, ok := e.coord.Need(did)
	require.False(t, ok)

	reopened := reopenRepairCoordinator(t, e, func(c *Config) {
		c.Now = func() time.Time { return now }
	})
	note, ok := reopened.Need(did)
	require.True(t, ok, "recovering a terminal non-complete job must create its note")
	require.Equal(t, rev, note.RequiredRev)
	require.Equal(t, "stage_oversize", note.LastError)
	require.Equal(t, now.Add(FetchHardDelay), note.NextAttemptAt)
}

func TestStageOversizeSchedulesHardDelaySurvivesRestartAndRateLimitsLog(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
		c.MaxStageBytes = 64
		c.Now = func() time.Time { return now }
		c.Logger = logger
	}})
	const did = "did:plc:stageoversizelog"
	const rev = "3mmoojp7vgo2g"
	stageOversize := func() {
		marker, err := syncMarkerPayloadForTest(did, rev)
		require.NoError(t, err)
		handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
			DID: did, Rev: rev, EnvelopePayload: marker,
			Source: "test", Reason: "async_resync", UnblockChain: true,
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				return emit(segment.Event{
					Kind: segment.KindCreateResync, DID: did, Rev: rev,
					Collection: "app.bsky.feed.post", Rkey: "huge", Payload: make([]byte, 256),
				})
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
	}
	stageOversize()
	job := e.coord.jobs[did]
	require.Equal(t, PhaseIncomplete, job.Phase)
	require.Equal(t, "stage_oversize", job.FailureCode)
	note, ok := e.coord.Need(did)
	require.True(t, ok)
	require.Equal(t, rev, note.RequiredRev)
	require.Equal(t, "stage_oversize", note.LastError)
	require.Equal(t, now.Add(FetchHardDelay), note.NextAttemptAt)
	require.Contains(t, logs.String(), did)
	require.Contains(t, logs.String(), "stage_oversize")
	firstLogCount := strings.Count(logs.String(), "repair job ended incomplete")
	require.Equal(t, 1, firstLogCount)

	// A second oversize failure within the window does not extend the 6h
	// schedule or add another log line for the same DID+code.
	stageOversize()
	note2, ok := e.coord.Need(did)
	require.True(t, ok)
	require.Equal(t, now.Add(FetchHardDelay), note2.NextAttemptAt)
	require.Equal(t, 1, strings.Count(logs.String(), "repair job ended incomplete"))

	// Reopen before the 6h deadline: the durable schedule is preserved.
	reopened := reopenRepairCoordinator(t, e, func(c *Config) {
		c.MaxStageBytes = 1 << 20
		c.Now = func() time.Time { return now.Add(time.Hour) }
	})
	kept, ok := reopened.Need(did)
	require.True(t, ok)
	require.Equal(t, note2.NextAttemptAt, kept.NextAttemptAt)
	require.Equal(t, "stage_oversize", kept.LastError)
}

func TestTerminalFailureLogRateLimited(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	limiter := newTerminalFailureLog(logger, func() time.Time { return now })
	limiter.log("did:plc:loglimit", "stage_oversize", "too big")
	limiter.log("did:plc:loglimit", "stage_oversize", "too big again")
	require.Equal(t, 1, strings.Count(buf.String(), "repair job ended incomplete"))
	require.Contains(t, buf.String(), "did:plc:loglimit")
	require.Contains(t, buf.String(), "stage_oversize")
	now = now.Add(limiter.window + time.Second)
	limiter.log("did:plc:loglimit", "stage_oversize", "too big later")
	require.Equal(t, 2, strings.Count(buf.String(), "repair job ended incomplete"))
}

type failFirstNStoreFault struct {
	prefix []byte
	op     store.WriteOp
	n      int64
	count  atomic.Int64
	err    error
}

func (f *failFirstNStoreFault) BeforeWrite(op store.WriteOp, keys [][]byte) error {
	if f.op != "" && op != f.op {
		return nil
	}
	matched := false
	for _, key := range keys {
		if strings.HasPrefix(string(key), string(f.prefix)) {
			matched = true
			break
		}
	}
	if !matched {
		return nil
	}
	if f.count.Add(1) <= f.n {
		return f.err
	}
	return nil
}

func TestPublishFailureBacksOffDurablyAndGivesUpPreservingAccountIdentity(t *testing.T) {
	t.Parallel()
	clock := newMutableTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	fault := &armedFault{prefix: []byte("hypercerts/snapshot/"), op: store.WriteOpBatchCommit}
	e := newReviewEnv(t, reviewEnvOpts{
		storeOpts: []store.Option{store.WithFaultInjector(fault)},
		mutateConfig: func(c *Config) {
			c.Now = clock.Now
			c.Workers = 1
		},
	})
	const did = "did:plc:publishfailaccount"
	const snapRev = "3mmoojp7vgo2g"
	const rev1 = "3mmoojp7vgo2h"
	const rev2 = "3mmoojp7vgo2i"
	stageTestResync(t, e.coord, did, snapRev, 1, 111)
	enqueue := func(seq int64, kind, rev string, rows []segment.Event) {
		outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{DID: did, Seq: seq, Kind: kind, Rev: rev, Rows: rows})
		require.NoError(t, err)
		require.Equal(t, InboxEnqueued, outcome)
	}
	enqueue(10, "account", "", []segment.Event{{Kind: segment.KindAccount, DID: did, UpstreamRelayCursor: 10, Payload: accountPayloadForTest(t, did, true)}})
	enqueue(11, "identity", "", []segment.Event{{Kind: segment.KindIdentity, DID: did, UpstreamRelayCursor: 11, Payload: []byte{0xa0}}})
	rows1, _ := buildTestCommitRows(did, rev1, "commit1")
	rows2, _ := buildTestCommitRows(did, rev2, "commit2")
	enqueue(12, "commit", rev1, rows1)
	enqueue(13, "commit", rev2, rows2)
	fault.ArmPersistent(errors.New("injected persistent publish failure"))
	e.startWorker(t)

	for attempt := 1; attempt <= maxPublishErrorAttempts-1; attempt++ {
		job := waitJobCondition(t, e.coord, did, fmt.Sprintf("publish attempt %d", attempt), func(j *Job) bool {
			return j.Phase == PhaseStaged && j.Attempts == attempt && !j.RetryAt.IsZero()
		})
		require.Equal(t, clock.Now().Add(jobRetryDelay(attempt)), job.RetryAt, "attempt %d retry delay", attempt)
		clock.Set(job.RetryAt)
		e.coord.mu.Lock()
		e.coord.broadcastLocked(did)
		e.coord.mu.Unlock()
	}
	job := waitJobCondition(t, e.coord, did, "publish_failed", func(j *Job) bool {
		return j.Phase == PhaseIncomplete
	})
	require.Equal(t, "publish_failed", job.FailureCode)
	require.Equal(t, maxPublishErrorAttempts, job.Attempts)
	require.Zero(t, job.InboxRows)
	require.NotEmpty(t, job.StagePath, "publish_failed must keep the staged blob for operator recovery")
	require.Equal(t, rev2, job.DiscardedRev)

	note, ok := e.coord.Need(did)
	require.True(t, ok, "publish_failed must leave a repair note")
	require.Equal(t, rev2, note.RequiredRev, "note must cover the highest discarded commit rev")
	require.Equal(t, "publish_failed", note.LastError)
	require.Equal(t, clock.Now().Add(FetchHardDelay), note.NextAttemptAt)

	require.NoError(t, e.writer.Flush(t.Context()))
	entries, _, ok, _ := e.writer.ReadLog().ReadFrom(1, 100)
	require.True(t, ok)
	var sawAccount, sawIdentity, sawCommit bool
	for _, entry := range entries {
		ev := entry.Event()
		if ev.DID != did {
			continue
		}
		switch ev.Kind {
		case segment.KindAccount:
			sawAccount = true
		case segment.KindIdentity:
			sawIdentity = true
		case segment.KindCreate, segment.KindUpdate, segment.KindDelete, segment.KindCreateResync:
			if ev.Rkey == "commit1" || ev.Rkey == "commit2" {
				sawCommit = true
			}
		}
	}
	require.True(t, sawAccount, "publish_failed giveup must apply account inbox records")
	require.True(t, sawIdentity, "publish_failed giveup must apply identity inbox records")
	require.False(t, sawCommit, "publish_failed giveup must discard commit inbox rows")
}

func TestPublishFailureBackoffSurvivesRestart(t *testing.T) {
	t.Parallel()
	clock := newMutableTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	fault := &armedFault{prefix: []byte("hypercerts/snapshot/"), op: store.WriteOpBatchCommit}
	e := newReviewEnv(t, reviewEnvOpts{
		storeOpts: []store.Option{store.WithFaultInjector(fault)},
		mutateConfig: func(c *Config) {
			c.Now = clock.Now
			c.Workers = 1
		},
	})
	const did = "did:plc:publishbackoffrestart"
	const rev = "3mmoojp7vgo2g"
	stageTestResync(t, e.coord, did, rev, 1, 111)
	fault.Arm(errors.New("injected one-shot publish failure"))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- e.coord.Run(ctx) }()
	job := waitJobCondition(t, e.coord, did, "first publish failure", func(j *Job) bool {
		return j.Phase == PhaseStaged && j.Attempts == 1 && !j.RetryAt.IsZero()
	})
	retryAt := job.RetryAt
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator did not stop")
	}
	clock.Set(retryAt.Add(time.Second))
	reopened := reopenRepairCoordinator(t, e, func(c *Config) {
		c.Now = clock.Now
		c.Workers = 1
	})
	_, ok := reopened.Need(did)
	require.False(t, ok)
	require.Equal(t, 1, reopened.jobs[did].Attempts)
	require.Equal(t, retryAt, reopened.jobs[did].RetryAt)
	stop := startRepairWorker(t, reopened)
	waitRepairPhaseCh(t, reopened, did, PhaseComplete)
	stop()
}

func TestDrainFailureBacksOffAndGivesUpPreservingAccountIdentity(t *testing.T) {
	t.Parallel()
	clock := newMutableTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	fault := &failFirstNStoreFault{
		prefix: []byte(inboxKeyPrefix), op: store.WriteOpBatchCommit,
		err: errors.New("injected drain failure"),
	}
	e := newReviewEnv(t, reviewEnvOpts{
		storeOpts: []store.Option{store.WithFaultInjector(fault)},
		mutateConfig: func(c *Config) {
			c.Now = clock.Now
			c.Workers = 1
		},
	})
	const did = "did:plc:draingiveup"
	const snapRev = "3mmoojp7vgo2g"
	const rev1 = "3mmoojp7vgo2h"
	const rev2 = "3mmoojp7vgo2i"
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", snapRev))
	note, _ := e.coord.Need(did)
	root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("drain-giveup-root"))
	handled, err := stageNoteRepair(t, e.coord, noteRepairStage{
		did: did, rev: snapRev, reason: "chain_break",
		token: note.Token, chainDataCID: root.String(),
		rows: noteTestRows(did, snapRev, "fresh", 0),
	})
	require.NoError(t, err)
	require.True(t, handled)
	enqueue := func(seq int64, kind, rev string, rows []segment.Event) {
		outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{DID: did, Seq: seq, Kind: kind, Rev: rev, Rows: rows})
		require.NoError(t, err)
		require.Equal(t, InboxEnqueued, outcome)
	}
	enqueue(10, "account", "", []segment.Event{{Kind: segment.KindAccount, DID: did, UpstreamRelayCursor: 10, Payload: accountPayloadForTest(t, did, true)}})
	enqueue(11, "identity", "", []segment.Event{{Kind: segment.KindIdentity, DID: did, UpstreamRelayCursor: 11, Payload: []byte{0xa0}}})
	rows1, _ := buildTestCommitRows(did, rev1, "commit1")
	rows2, _ := buildTestCommitRows(did, rev2, "commit2")
	enqueue(12, "commit", rev1, rows1)
	enqueue(13, "commit", rev2, rows2)
	fault.n = int64(maxDrainErrorAttempts)
	fault.count.Store(0)
	e.startWorker(t)

	for attempt := 1; attempt <= maxDrainErrorAttempts-1; attempt++ {
		job := waitJobCondition(t, e.coord, did, fmt.Sprintf("drain attempt %d", attempt), func(j *Job) bool {
			return j.Phase == PhaseDraining && !j.TerminalDiscard && j.DrainAttempts == attempt && !j.RetryAt.IsZero()
		})
		require.Equal(t, clock.Now().Add(jobRetryDelay(attempt)), job.RetryAt, "drain attempt %d retry delay", attempt)
		clock.Set(job.RetryAt)
		e.coord.mu.Lock()
		e.coord.broadcastLocked(did)
		e.coord.mu.Unlock()
	}
	job := waitJobCondition(t, e.coord, did, "drain giveup", func(j *Job) bool {
		return j.Phase == PhaseIncomplete
	})
	require.Equal(t, "worker_error", job.FailureCode)
	require.Zero(t, job.InboxRows)
	require.Equal(t, rev2, job.DiscardedRev)
	note, ok := e.coord.Need(did)
	require.True(t, ok)
	require.Equal(t, rev2, note.RequiredRev)
	require.Equal(t, "worker_error", note.LastError)
	require.Equal(t, clock.Now(), note.NextAttemptAt)

	require.NoError(t, e.writer.Flush(t.Context()))
	entries, _, ok, _ := e.writer.ReadLog().ReadFrom(1, 100)
	require.True(t, ok)
	var sawAccount, sawIdentity, sawCommit bool
	for _, entry := range entries {
		ev := entry.Event()
		if ev.DID != did {
			continue
		}
		switch ev.Kind {
		case segment.KindAccount:
			sawAccount = true
		case segment.KindIdentity:
			sawIdentity = true
		case segment.KindCreate, segment.KindUpdate, segment.KindDelete, segment.KindCreateResync:
			if ev.Rkey == "commit1" || ev.Rkey == "commit2" {
				sawCommit = true
			}
		}
	}
	require.True(t, sawAccount)
	require.True(t, sawIdentity)
	require.False(t, sawCommit)
}

func TestDrainFailureBackoffSurvivesRestart(t *testing.T) {
	t.Parallel()
	clock := newMutableTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	fault := &armedFault{prefix: []byte(inboxKeyPrefix), op: store.WriteOpBatchCommit}
	e := newReviewEnv(t, reviewEnvOpts{
		storeOpts: []store.Option{store.WithFaultInjector(fault)},
		mutateConfig: func(c *Config) {
			c.Now = clock.Now
			c.Workers = 1
		},
	})
	const did = "did:plc:drainbackoffrestart"
	const snapRev = "3mmoojp7vgo2g"
	const rev1 = "3mmoojp7vgo2h"
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", snapRev))
	note, _ := e.coord.Need(did)
	root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("drain-restart-root"))
	handled, err := stageNoteRepair(t, e.coord, noteRepairStage{
		did: did, rev: snapRev, reason: "chain_break",
		token: note.Token, chainDataCID: root.String(),
		rows: noteTestRows(did, snapRev, "fresh", 0),
	})
	require.NoError(t, err)
	require.True(t, handled)
	rows, _ := buildTestCommitRows(did, rev1, "commit1")
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{DID: did, Seq: 10, Kind: "commit", Rev: rev1, Rows: rows})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	fault.Arm(errors.New("injected one-shot drain failure"))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- e.coord.Run(ctx) }()
	job := waitJobCondition(t, e.coord, did, "first drain failure", func(j *Job) bool {
		return j.Phase == PhaseDraining && j.DrainAttempts == 1 && !j.RetryAt.IsZero()
	})
	retryAt := job.RetryAt
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator did not stop")
	}
	clock.Set(retryAt.Add(time.Second))
	reopened := reopenRepairCoordinator(t, e, func(c *Config) {
		c.Now = clock.Now
		c.Workers = 1
	})
	require.Equal(t, 1, reopened.jobs[did].DrainAttempts)
	require.Equal(t, retryAt, reopened.jobs[did].RetryAt)
	stop := startRepairWorker(t, reopened)
	waitRepairPhaseCh(t, reopened, did, PhaseComplete)
	stop()
	_, ok := reopened.Need(did)
	require.False(t, ok, "recovered drain retry must complete and clear the note")
}

func TestStageBudgetPartialWaitDoesNotSpin(t *testing.T) {
	t.Parallel()
	const blockerDID = "did:plc:stageblocker"
	const targetDID = "did:plc:stagetarget"
	const blockerRev = "3mmoojp7vgo2g"
	const targetRev = "3mmoojp7vgo2h"
	blockerRows := noteTestRows(blockerDID, blockerRev, "blocker", 64)
	blockerSize := blobSizeForRows(blockerRows)
	targetRows := noteTestRows(targetDID, targetRev, "target", 64)
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
		c.MaxStageBytes = blockerSize + 10
		c.Workers = 1
	}})
	marker, err := syncMarkerPayloadForTest(blockerDID, blockerRev)
	require.NoError(t, err)
	handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
		DID: blockerDID, Rev: blockerRev, EnvelopePayload: marker,
		Source: "test", Reason: "async_resync", UnblockChain: true,
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			for _, row := range blockerRows {
				if err := emit(row); err != nil {
					return err
				}
			}
			return nil
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, blockerSize, e.coord.stageTotal)

	var attempts atomic.Int64
	targetMarker, err := syncMarkerPayloadForTest(targetDID, targetRev)
	require.NoError(t, err)
	type result struct {
		handled bool
		err     error
	}
	targetDone := make(chan result, 1)
	go func() {
		ok, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
			DID: targetDID, Rev: targetRev, EnvelopePayload: targetMarker,
			Source: "test", Reason: "async_resync", UnblockChain: true,
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				attempts.Add(1)
				for _, row := range targetRows {
					if err := emit(row); err != nil {
						return err
					}
				}
				return nil
			},
		})
		targetDone <- result{ok, err}
	}()
	require.Eventually(t, func() bool {
		e.coord.mu.Lock()
		defer e.coord.mu.Unlock()
		return attempts.Load() == 1 && len(e.coord.watchers) > 0
	}, 2*time.Second, time.Millisecond, "partial stage budget must wait for a budget change, not spin")
	select {
	case <-time.After(100 * time.Millisecond):
	}
	require.Equal(t, int64(1), attempts.Load(), "partial stage budget must not spin while the blocker holds budget")

	e.startWorker(t)
	select {
	case res := <-targetDone:
		require.NoError(t, res.err)
		require.True(t, res.handled)
	case <-time.After(5 * time.Second):
		t.Fatal("target staging did not resume after blocker released stage budget")
	}
	require.Greater(t, attempts.Load(), int64(1), "target must re-attempt staging after budget is released")
	waitRepairPhaseCh(t, e.coord, blockerDID, PhaseComplete)
	waitRepairPhaseCh(t, e.coord, targetDID, PhaseComplete)
}
