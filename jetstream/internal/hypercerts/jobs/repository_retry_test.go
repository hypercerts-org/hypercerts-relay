package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/stretchr/testify/require"
)

type repositoryWorker struct {
	finish chan error
	cancel context.CancelFunc
	done   chan error
}

func startRepositoryWorker(t *testing.T, m *Manager, jobID string, entries map[string]string) (repositoryWorker, Job) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	finish := make(chan error, 1)
	started := make(chan Job, 1)
	done := make(chan error, 1)
	go func() {
		// Closing after publishing the result makes deferred shutdown safe after
		// finishAs has already joined the worker.
		defer close(done)
		done <- m.Run(ctx, func(ctx context.Context, job Job) error {
			if job.ID != jobID {
				return ErrConflict
			}
			if err := m.CheckpointInventory(job.ID, "", entries, true); err != nil {
				return err
			}
			started <- job
			select {
			case err := <-finish:
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case job := <-started:
		return repositoryWorker{finish: finish, cancel: cancel, done: done}, job
	case err := <-done:
		cancel()
		t.Fatalf("job worker exited before publishing its inventory: %v", err)
		return repositoryWorker{}, Job{}
	case <-time.After(10 * time.Second):
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("job worker did not stop within 10 seconds after its inventory timeout")
		}
		t.Fatal("job worker did not publish its inventory within 10 seconds")
		return repositoryWorker{}, Job{}
	}
}

func (w repositoryWorker) stop() error {
	w.cancel()
	return <-w.done
}

func (w repositoryWorker) finishAs(t *testing.T, m *Manager, jobID string, outcome error, state State) {
	t.Helper()
	w.finish <- outcome
	require.Eventually(t, func() bool {
		job, err := m.Get(jobID)
		return err == nil && job.State == state
	}, time.Second, time.Millisecond)
	require.ErrorIs(t, w.stop(), context.Canceled)
}

func (w repositoryWorker) finishIncomplete(t *testing.T, m *Manager, jobID string) {
	t.Helper()
	w.finishAs(t, m, jobID, &InputError{Code: "source_unavailable", Unavailable: true}, Incomplete)
}

func TestRepositoryRetryAttemptPersistsAcrossRestart(t *testing.T) {
	const (
		didA = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
		didB = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"
		revA = "3l3qo2vutsw2b"
		revB = "3l3qo2vutsw2c"
	)
	dir := t.TempDir()
	m, db := newManager(t, dir)
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{didA: revA, didB: revB})
	checkpointed, err := m.Get(job.ID)
	require.NoError(t, err)
	require.NotNil(t, checkpointed.LastProgressAt)
	lastProgressAt := *checkpointed.LastProgressAt

	ready, err := m.GetRepositoryRetry(job.ID, didA)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryReady, ready.State)
	require.Equal(t, revA, ready.ListedRevision)

	first, err := m.BeginRepositoryAttempt(job.ID, didA)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryInFlight, first.State)
	require.Equal(t, 1, first.Attempts)
	second, err := m.BeginRepositoryAttempt(job.ID, didB)
	require.NoError(t, err)
	require.Equal(t, 1, second.Attempts)
	worker.finishIncomplete(t, m, job.ID)

	require.NoError(t, db.Close())
	m, db = newManager(t, dir)
	defer db.Close()

	for did, revision := range map[string]string{didA: revA, didB: revB} {
		restored, getErr := m.GetRepositoryRetry(job.ID, did)
		require.NoError(t, getErr)
		require.Equal(t, RepositoryRetryInFlight, restored.State)
		require.Equal(t, 1, restored.Attempts)
		require.Equal(t, revision, restored.ListedRevision)
	}
	listed, err := m.ListRepositoryRetries(job.ID)
	require.NoError(t, err)
	require.Len(t, listed, 2)
	checkpointed, err = m.Get(job.ID)
	require.NoError(t, err)
	require.Equal(t, lastProgressAt, *checkpointed.LastProgressAt, "claims, reads, and reopen do not change inventory progress")
}

func TestNoOpInventoryCheckpointsDoNotAdvanceProgress(t *testing.T) {
	const did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	m, db := newManager(t, t.TempDir())
	defer db.Close()
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{did: "3l3qo2vutsw2b"})
	checkpointed, err := m.Get(job.ID)
	require.NoError(t, err)
	require.NotNil(t, checkpointed.LastProgressAt)
	lastProgressAt := time.Date(2020, time.January, 2, 3, 4, 5, 0, time.UTC)
	m.mu.Lock()
	storedJob := m.data.Jobs[job.ID]
	storedJob.LastProgressAt = &lastProgressAt
	m.data.Jobs[job.ID] = storedJob
	err = m.commit(m.data)
	m.mu.Unlock()
	require.NoError(t, err)

	require.NoError(t, m.CheckpointInventory(job.ID, "", map[string]string{did: "3l3qo2vutsw2b"}, true))
	current, err := m.Get(job.ID)
	require.NoError(t, err)
	require.Equal(t, lastProgressAt, *current.LastProgressAt, "replaying an identical inventory page is not progress")
	require.NoError(t, m.CheckpointEnumeration(job.ID, "", 0, true))
	current, err = m.Get(job.ID)
	require.NoError(t, err)
	require.Equal(t, lastProgressAt, *current.LastProgressAt, "an already-complete empty checkpoint is not progress")
	worker.finishIncomplete(t, m, job.ID)
}

func TestRepositoryRetryKeysAreIsolatedByJobAndDID(t *testing.T) {
	const did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	m, db := newManager(t, t.TempDir())
	defer db.Close()

	firstJob, err := m.AddSource("https://first.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, firstJob.ID, map[string]string{did: "3l3qo2vutsw2b"})
	firstAttempt, err := m.BeginRepositoryAttempt(firstJob.ID, did)
	require.NoError(t, err)
	require.Equal(t, 1, firstAttempt.Attempts)
	worker.finishIncomplete(t, m, firstJob.ID)

	secondJob, err := m.AddSource("https://second.example")
	require.NoError(t, err)
	worker, _ = startRepositoryWorker(t, m, secondJob.ID, map[string]string{did: "3l3qo2vutsw2c"})
	secondAttempt, err := m.BeginRepositoryAttempt(secondJob.ID, did)
	require.NoError(t, err)
	require.Equal(t, 1, secondAttempt.Attempts)
	worker.finishIncomplete(t, m, secondJob.ID)

	first, err := m.GetRepositoryRetry(firstJob.ID, did)
	require.NoError(t, err)
	second, err := m.GetRepositoryRetry(secondJob.ID, did)
	require.NoError(t, err)
	require.Equal(t, "3l3qo2vutsw2b", first.ListedRevision)
	require.Equal(t, "3l3qo2vutsw2c", second.ListedRevision)
	require.Equal(t, 1, first.Attempts)
	require.Equal(t, 1, second.Attempts)
}

func TestRepositoryRetryFailureAndPDSCooldownPersist(t *testing.T) {
	const did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	dir := t.TempDir()
	m, db := newManager(t, dir)
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{did: "3l3qo2vutsw2b"})
	checkpointed, err := m.Get(job.ID)
	require.NoError(t, err)
	require.NotNil(t, checkpointed.LastProgressAt)
	lastProgressAt := *checkpointed.LastProgressAt
	_, err = m.BeginRepositoryAttempt(job.ID, did)
	require.NoError(t, err)

	retryAt := time.Now().Add(-time.Second).UTC()
	cooldownUntil := time.Now().Add(time.Minute).UTC()
	failure := RepositoryRetryFailure{Category: RepositoryFailureHTTP, HTTPStatus: 503, Stage: RepositoryFailureGetRepoRequest}
	stored, err := m.RecordRepositoryFailure(job.ID, did, failure, &retryAt, &cooldownUntil)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryWait, stored.State)
	require.Equal(t, retryAt, stored.RetryAt)
	require.Equal(t, failure, *stored.Failure)
	require.NotNil(t, stored.FailedAt)
	failedAtJSON, err := json.Marshal(stored)
	require.NoError(t, err)
	var storedJSON map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(failedAtJSON, &storedJSON))
	var exposedFailedAt time.Time
	require.NoError(t, json.Unmarshal(storedJSON["failedAt"], &exposedFailedAt))
	require.Equal(t, *stored.FailedAt, exposedFailedAt)
	require.ErrorIs(t, func() error {
		_, beginErr := m.BeginRepositoryAttempt(job.ID, did)
		return beginErr
	}(), ErrRepositoryCoolingDown)
	checkpointed, err = m.Get(job.ID)
	require.NoError(t, err)
	require.Equal(t, lastProgressAt, *checkpointed.LastProgressAt, "failure and failed claim do not advance progress")
	_, err = m.GetRepositoryRetry(job.ID, did)
	require.NoError(t, err)
	_, err = m.ListRepositoryRetries(job.ID)
	require.NoError(t, err)
	cooldown, found, err := m.GetPDSCooldown("https://PDS.example/")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "https://pds.example", cooldown.PDS)
	require.Equal(t, cooldownUntil, cooldown.Until)
	worker.finishIncomplete(t, m, job.ID)

	require.NoError(t, db.Close())
	m, db = newManager(t, dir)
	defer db.Close()
	restored, err := m.GetRepositoryRetry(job.ID, did)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryWait, restored.State)
	require.Equal(t, 1, restored.Attempts)
	require.Equal(t, failure, *restored.Failure)
	require.Equal(t, retryAt, restored.RetryAt)
	require.NotNil(t, restored.FailedAt)
	require.Equal(t, *stored.FailedAt, *restored.FailedAt)
	checkpointed, err = m.Get(job.ID)
	require.NoError(t, err)
	require.Equal(t, lastProgressAt, *checkpointed.LastProgressAt, "failure and reads leave progress unchanged after reopen")
	cooldown, found, err = m.GetPDSCooldown("https://pds.example")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, cooldownUntil, cooldown.Until)
}

func TestRepositoryRetryRejectsInvalidInputAndRevisionMismatch(t *testing.T) {
	const did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	m, db := newManager(t, t.TempDir())
	defer db.Close()
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	_, err = m.BeginRepositoryAttempt(job.ID, did)
	require.ErrorIs(t, err, ErrConflict, "attempts cannot begin before the job is running")
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{did: "3l3qo2vutsw2b"})

	_, err = m.GetRepositoryRetry(job.ID, "not-a-did")
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = m.GetRepositoryRetry(job.ID, "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb")
	require.ErrorIs(t, err, ErrConflict, "a repository outside the frozen inventory is ineligible")
	_, err = m.BeginRepositoryAttempt("missing-job", did)
	require.ErrorIs(t, err, ErrNotFound)
	_, err = m.BeginRepositoryAttempt(job.ID, did)
	require.NoError(t, err)

	_, err = m.RecordRepositoryFailure(job.ID, did, RepositoryRetryFailure{Category: "raw error", Stage: RepositoryFailureGetRepoRequest}, nil, nil)
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = m.RecordRepositoryFailure(job.ID, did, RepositoryRetryFailure{Category: RepositoryFailureHTTP, Stage: RepositoryFailureGetRepoRequest}, nil, nil)
	require.ErrorIs(t, err, ErrInvalidInput)
	wrongRevision := "3l3qo2vutsw2c"
	require.ErrorIs(t, m.CheckpointRepository(job.ID, did, wrongRevision, "3l3qo2vutsw2b", ""), ErrConflict)
	require.ErrorIs(t, m.CheckpointRepository(job.ID, did, "3l3qo2vutsw2b", "3l3qo2vutsw2a", ""), ErrConflict)
	require.ErrorIs(t, m.CheckpointRepository(job.ID, did, "3l3qo2vutsw2b", "not-a-tid", ""), ErrInvalidInput)
	stillInFlight, err := m.GetRepositoryRetry(job.ID, did)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryInFlight, stillInFlight.State)
	require.Equal(t, 1, stillInFlight.Attempts)
	worker.finishIncomplete(t, m, job.ID)
}

func TestRepositoryFailureAndPDSCooldownCommitAtomically(t *testing.T) {
	const did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	injected := errors.New("injected batch failure")
	fault := &store.KeyPrefixFault{Prefix: []byte(pdsCooldownPrefix), Op: store.WriteOpBatchCommit, Ordinal: 1, Err: injected}
	m, db := newManagerWithOptions(t, t.TempDir(), store.WithFaultInjector(fault))
	defer db.Close()
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{did: "3l3qo2vutsw2b"})
	_, err = m.BeginRepositoryAttempt(job.ID, did)
	require.NoError(t, err)

	retryAt := time.Now().Add(time.Minute)
	cooldownUntil := time.Now().Add(2 * time.Minute)
	_, err = m.RecordRepositoryFailure(job.ID, did, RepositoryRetryFailure{Category: RepositoryFailureHTTP, HTTPStatus: 503, Stage: RepositoryFailureGetRepoRequest}, &retryAt, &cooldownUntil)
	require.ErrorIs(t, err, injected)
	unchanged, err := m.GetRepositoryRetry(job.ID, did)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryInFlight, unchanged.State)
	require.Equal(t, 1, unchanged.Attempts)
	require.Nil(t, unchanged.Failure)
	_, found, err := m.GetPDSCooldown(job.PDS)
	require.NoError(t, err)
	require.False(t, found, "the failed batch must not leave only the cooldown behind")
	worker.finishIncomplete(t, m, job.ID)
}

func TestRecordPDSCooldownRequiresActiveJobAndExtendsCanonicalOrigin(t *testing.T) {
	dir := t.TempDir()
	m, db := newManager(t, dir)
	defer func() { _ = db.Close() }()
	job, err := m.AddSource("https://PDS.example/")
	require.NoError(t, err)
	firstDeadline := time.Now().Add(5 * time.Minute).UTC()
	require.ErrorIs(t, m.RecordPDSCooldown(job.ID, firstDeadline), ErrConflict, "only the active job may record an origin cooldown")

	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{})
	select {
	case <-m.wake:
	default:
	}
	require.NoError(t, m.RecordPDSCooldown(job.ID, firstDeadline))
	select {
	case <-m.wake:
	case <-time.After(time.Second):
		t.Fatal("persisting an origin cooldown must wake the scheduler")
	}
	cooldown, found, err := m.GetPDSCooldown("https://pds.example")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "https://pds.example", cooldown.PDS, "the cooldown uses the canonical origin stored on the active job")
	require.Equal(t, firstDeadline, cooldown.Until)

	shorterDeadline := firstDeadline.Add(-time.Minute)
	require.NoError(t, m.RecordPDSCooldown(job.ID, shorterDeadline))
	cooldown, found, err = m.GetPDSCooldown(job.PDS)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, firstDeadline, cooldown.Until, "cooldowns only extend monotonically")

	laterDeadline := firstDeadline.Add(time.Minute)
	require.NoError(t, m.RecordPDSCooldown(job.ID, laterDeadline))
	cooldown, found, err = m.GetPDSCooldown(job.PDS)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, laterDeadline, cooldown.Until)
	worker.finishIncomplete(t, m, job.ID)
	require.NoError(t, db.Close())

	m, db = newManager(t, dir)
	defer db.Close()
	cooldown, found, err = m.GetPDSCooldown(job.PDS)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, laterDeadline, cooldown.Until, "the cooldown batch is synced across restart")
}

func TestRepositoryCheckpointAndRetryStateCommitAtomically(t *testing.T) {
	const did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	injected := errors.New("injected checkpoint failure")
	fault := &store.KeyPrefixFault{Prefix: []byte(repositoryRetryPrefix), Op: store.WriteOpBatchCommit, Ordinal: 2, Err: injected}
	dir := t.TempDir()
	m, db := newManagerWithOptions(t, dir, store.WithFaultInjector(fault))
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{did: "3l3qo2vutsw2b"})
	currentJob, err := m.Get(job.ID)
	require.NoError(t, err)
	require.NotNil(t, currentJob.LastProgressAt)
	beforeProgress := *currentJob.LastProgressAt
	_, err = m.BeginRepositoryAttempt(job.ID, did)
	require.NoError(t, err)

	// The completion is acknowledged, but its batch fails to commit: none of the
	// completed key, retry-row deletion and progress is applied or published.
	require.NoError(t, m.CheckpointRepository(job.ID, did, "3l3qo2vutsw2b", "3l3qo2vutsw2c", "cursor"))
	require.ErrorIs(t, m.flushCompletions(), injected)
	inFlight, err := m.GetRepositoryRetry(job.ID, did)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryInFlight, inFlight.State)
	currentJob, err = m.Get(job.ID)
	require.NoError(t, err)
	require.NotContains(t, completedRepos(t, m, currentJob.ID), did)
	require.Equal(t, beforeProgress, *currentJob.LastProgressAt, "failed checkpoint batch must not publish its timestamp")
	// The commit's outcome is unknown, so the manager takes no more completions.
	require.ErrorIs(t, m.CheckpointRepository(job.ID, did, "3l3qo2vutsw2b", "3l3qo2vutsw2c", "cursor"), injected)
	require.ErrorIs(t, worker.stop(), injected, "the runtime stops on the local persistence failure")

	require.NoError(t, db.Close())
	m, db = newManager(t, dir)
	worker, _ = startRepositoryWorker(t, m, job.ID, map[string]string{did: "3l3qo2vutsw2b"})
	require.NoError(t, m.CheckpointRepository(job.ID, did, "3l3qo2vutsw2b", "3l3qo2vutsw2c", "cursor"), "the attempt survived the failure")
	require.NoError(t, m.flushCompletions())
	complete, err := m.GetRepositoryRetry(job.ID, did)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryComplete, complete.State)
	require.Equal(t, "3l3qo2vutsw2b", complete.ListedRevision)
	currentJob, err = m.Get(job.ID)
	require.NoError(t, err)
	require.Equal(t, "3l3qo2vutsw2c", completedRepos(t, m, currentJob.ID)[did])
	require.NotNil(t, currentJob.LastProgressAt)
	require.True(t, currentJob.LastProgressAt.After(beforeProgress), "successful repository checkpoint advances progress")
	successfulProgress := *currentJob.LastProgressAt
	listed, err := m.ListRepositoryRetries(job.ID)
	require.NoError(t, err)
	require.Empty(t, listed)
	worker.finishIncomplete(t, m, job.ID)

	require.NoError(t, db.Close())
	m, db = newManager(t, dir)
	defer db.Close()
	complete, err = m.GetRepositoryRetry(job.ID, did)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryComplete, complete.State)
	currentJob, err = m.Get(job.ID)
	require.NoError(t, err)
	require.Equal(t, successfulProgress, *currentJob.LastProgressAt, "repository checkpoint time survives reopen")
}

func TestRepositoryRetryResetOnlyDeletesEligibleUnresolvedRows(t *testing.T) {
	const (
		didComplete = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
		didPending  = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"
		revision    = "3l3qo2vutsw2b"
	)
	m, db := newManager(t, t.TempDir())
	defer db.Close()
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{didComplete: revision, didPending: revision})
	_, err = m.BeginRepositoryAttempt(job.ID, didComplete)
	require.NoError(t, err)
	require.NoError(t, m.CheckpointRepository(job.ID, didComplete, revision, revision, ""))
	_, err = m.BeginRepositoryAttempt(job.ID, didPending)
	require.NoError(t, err)
	_, err = m.RecordRepositoryFailure(job.ID, didPending, RepositoryRetryFailure{Category: RepositoryFailureUnknown, Stage: RepositoryFailureGetRepoBody}, nil, nil)
	require.NoError(t, err)
	worker.finishIncomplete(t, m, job.ID)

	reset, err := m.ResetUnresolvedRepositoryRetries(job.ID)
	require.NoError(t, err)
	require.Equal(t, 1, reset)
	complete, err := m.GetRepositoryRetry(job.ID, didComplete)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryComplete, complete.State)
	ready, err := m.GetRepositoryRetry(job.ID, didPending)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryReady, ready.State)
	require.Zero(t, ready.Attempts)
	listed, err := m.ListRepositoryRetries(job.ID)
	require.NoError(t, err)
	require.Empty(t, listed)
}

func TestRepositoryRetryResetIgnoresCompletionOlderThanListedRevision(t *testing.T) {
	const (
		did      = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
		listed   = "3l3qo2vutsw2b"
		older    = "3l3qo2vutsw2a"
		didCover = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"
	)
	m, db := newManager(t, t.TempDir())
	defer requireClose(t, db)
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{did: listed, didCover: listed})
	for _, d := range []string{did, didCover} {
		_, err = m.BeginRepositoryAttempt(job.ID, d)
		require.NoError(t, err)
		_, err = m.RecordRepositoryFailure(job.ID, d, RepositoryRetryFailure{Category: RepositoryFailureUnknown, Stage: RepositoryFailureGetRepoBody}, nil, nil)
		require.NoError(t, err)
	}
	worker.finishIncomplete(t, m, job.ID)
	primeCompletedRepos(t, m, job.ID, map[string]string{did: older, didCover: listed})

	reset, err := m.ResetUnresolvedRepositoryRetries(job.ID)
	require.NoError(t, err)
	require.Equal(t, 1, reset, "a completion below the listed revision does not cover the repository; one at it does")
	ready, err := m.GetRepositoryRetry(job.ID, did)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryReady, ready.State)
}

func TestFailedJobRetryPreservesCompletedCoordinateAndResetsSameRevisionBudget(t *testing.T) {
	const (
		didComplete = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
		didRetry    = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"
		listedRev   = "3l3qo2vutsw2b"
		newerRev    = "3l3qo2vutsw2c"
	)
	injected := errors.New("injected failed-job retry batch failure")
	fault := &store.KeyPrefixFault{Prefix: []byte(repositoryRetryPrefix), Op: store.WriteOpBatchCommit, Ordinal: 5, Err: injected}
	m, db := newManagerWithOptions(t, t.TempDir(), store.WithFaultInjector(fault))
	defer db.Close()
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	entries := map[string]string{didComplete: listedRev, didRetry: listedRev}
	worker, _ := startRepositoryWorker(t, m, job.ID, entries)
	_, err = m.BeginRepositoryAttempt(job.ID, didComplete)
	require.NoError(t, err)
	require.NoError(t, m.CheckpointRepository(job.ID, didComplete, listedRev, newerRev, ""))
	_, err = m.BeginRepositoryAttempt(job.ID, didRetry)
	require.NoError(t, err)
	_, err = m.RecordRepositoryFailure(job.ID, didRetry, RepositoryRetryFailure{Category: RepositoryFailureHTTP, HTTPStatus: 503, Stage: RepositoryFailureGetRepoRequest}, nil, nil)
	require.NoError(t, err)
	worker.finishAs(t, m, job.ID, &InputError{Code: "invalid_repository"}, Failed)

	require.ErrorIs(t, m.Retry(job.ID), injected)
	unchanged, err := m.Get(job.ID)
	require.NoError(t, err)
	require.Equal(t, Failed, unchanged.State)
	require.Equal(t, map[string]string{didComplete: newerRev}, completedRepos(t, m, unchanged.ID))
	unresolved, err := m.GetRepositoryRetry(job.ID, didRetry)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryUnresolved, unresolved.State)
	require.Equal(t, 1, unresolved.Attempts)

	require.NoError(t, m.Retry(job.ID))
	retried, err := m.Get(job.ID)
	require.NoError(t, err)
	require.Equal(t, map[string]string{didComplete: newerRev}, completedRepos(t, m, retried.ID),
		"a failed retry refreshes inventory without discarding archive-backed checkpoints")
	require.False(t, retried.TotalReposKnown)
	require.Empty(t, retried.Cursor)

	worker, _ = startRepositoryWorker(t, m, job.ID, entries)
	completed, err := m.GetRepositoryRetry(job.ID, didComplete)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryComplete, completed.State)
	fresh, err := m.GetRepositoryRetry(job.ID, didRetry)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryReady, fresh.State,
		"a same-DID/same-revision retry row from the discarded inventory must not carry its old budget")
	require.Zero(t, fresh.Attempts)
	worker.finishIncomplete(t, m, job.ID)
}

func TestIncompleteRetryAtomicallyResetsOnlyUnresolvedBudget(t *testing.T) {
	const (
		didComplete = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
		didRetry    = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"
		listedRev   = "3l3qo2vutsw2b"
		newerRev    = "3l3qo2vutsw2c"
	)
	injected := errors.New("injected incomplete-job retry batch failure")
	fault := &store.KeyPrefixFault{Prefix: []byte(repositoryRetryPrefix), Op: store.WriteOpBatchCommit, Ordinal: 5, Err: injected}
	m, db := newManagerWithOptions(t, t.TempDir(), store.WithFaultInjector(fault))
	defer db.Close()
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{didComplete: listedRev, didRetry: listedRev})
	_, err = m.BeginRepositoryAttempt(job.ID, didComplete)
	require.NoError(t, err)
	require.NoError(t, m.CheckpointRepository(job.ID, didComplete, listedRev, newerRev, ""))
	_, err = m.BeginRepositoryAttempt(job.ID, didRetry)
	require.NoError(t, err)
	_, err = m.RecordRepositoryFailure(job.ID, didRetry, RepositoryRetryFailure{Category: RepositoryFailureHTTP, HTTPStatus: 503, Stage: RepositoryFailureGetRepoRequest}, nil, nil)
	require.NoError(t, err)
	worker.finishIncomplete(t, m, job.ID)

	require.ErrorIs(t, m.Retry(job.ID), injected)
	unchanged, err := m.Get(job.ID)
	require.NoError(t, err)
	require.Equal(t, Incomplete, unchanged.State)
	require.Equal(t, map[string]string{didComplete: newerRev}, completedRepos(t, m, unchanged.ID))
	stillUnresolved, err := m.GetRepositoryRetry(job.ID, didRetry)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryUnresolved, stillUnresolved.State)
	require.Equal(t, 1, stillUnresolved.Attempts)

	require.NoError(t, m.Retry(job.ID))
	retried, err := m.Get(job.ID)
	require.NoError(t, err)
	require.Equal(t, Pending, retried.State)
	require.Equal(t, map[string]string{didComplete: newerRev}, completedRepos(t, m, retried.ID))
	require.True(t, retried.TotalReposKnown, "incomplete retry resumes the frozen inventory")
	completed, err := m.GetRepositoryRetry(job.ID, didComplete)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryComplete, completed.State)
	fresh, err := m.GetRepositoryRetry(job.ID, didRetry)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryReady, fresh.State)
	require.Zero(t, fresh.Attempts)
}

func TestRepositoryRetryDoesNotMaterializeRowsForExistingJobs(t *testing.T) {
	const did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	dir := t.TempDir()
	m, db := newManager(t, dir)
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{did: "3l3qo2vutsw2b"})
	worker.finishIncomplete(t, m, job.ID)
	require.NoError(t, db.Close())

	m, db = newManager(t, dir)
	defer db.Close()
	ready, err := m.GetRepositoryRetry(job.ID, did)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryReady, ready.State)
	require.Zero(t, ready.Attempts)
	listed, err := m.ListRepositoryRetries(job.ID)
	require.NoError(t, err)
	require.Empty(t, listed, "reopening an existing job must not eagerly create retry rows")
}

func TestRepositoryDetailsContinuationUsesImmutableSnapshotAfterCheckpointAndStoreClose(t *testing.T) {
	const (
		didA = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
		didB = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"
		rev  = "3l3qo2vutsw2b"
	)
	m, db := newManager(t, t.TempDir())
	defer db.Close()
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{didA: rev, didB: rev})

	first, err := m.RepositoryDetails(job.ID, "", 1)
	require.NoError(t, err)
	require.NotEmpty(t, first.NextCursor)
	require.Equal(t, Running, first.Snapshot.Job.State)
	require.Equal(t, 2, *first.Snapshot.Diagnostics.UnresolvedRepos)
	require.Equal(t, didA, first.Repositories[0].DID)

	_, err = m.BeginRepositoryAttempt(job.ID, didB)
	require.NoError(t, err)
	require.NoError(t, m.CheckpointRepository(job.ID, didB, rev, rev, ""))
	worker.cancel()
	require.ErrorIs(t, <-worker.done, context.Canceled)
	require.NoError(t, db.Close())

	second, err := m.RepositoryDetails(job.ID, first.NextCursor, 1)
	require.NoError(t, err, "continuation must use the captured projection without reading Pebble")
	require.Equal(t, Running, second.Snapshot.Job.State, "parent status must match the first page snapshot")
	require.Equal(t, 2, *second.Snapshot.Diagnostics.UnresolvedRepos)
	require.Equal(t, didB, second.Repositories[0].DID)
	require.Equal(t, RepositoryRetryReady, second.Repositories[0].State)
	require.Zero(t, second.Repositories[0].Attempts)
}

func TestRepositoryDetailsSnapshotExpiryAndLRUEviction(t *testing.T) {
	const (
		didA = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
		didB = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"
		rev  = "3l3qo2vutsw2b"
	)
	m, db := newManager(t, t.TempDir())
	defer db.Close()
	firstJob, err := m.AddSource("https://first.example")
	require.NoError(t, err)
	firstWorker, _ := startRepositoryWorker(t, m, firstJob.ID, map[string]string{didA: rev, didB: rev})
	firstPage, err := m.RepositoryDetails(firstJob.ID, "", 1)
	require.NoError(t, err)
	id, _, err := decodeRepositoryDetailsCursor(firstPage.NextCursor)
	require.NoError(t, err)

	m.mu.Lock()
	m.repositoryDetailSnapshots[id].ExpiresAt = time.Now().UTC().Add(-time.Second)
	m.mu.Unlock()
	_, err = m.RepositoryDetails(firstJob.ID, firstPage.NextCursor, 1)
	require.ErrorIs(t, err, ErrRepositoryDetailsSnapshotExpired)
	freshPage, err := m.RepositoryDetails(firstJob.ID, "", 1)
	require.NoError(t, err, "expired cursors require a fresh first-page capture")
	require.NotEmpty(t, freshPage.NextCursor)
	firstWorker.finishIncomplete(t, m, firstJob.ID)

	cursors := []string{freshPage.NextCursor}
	jobIDs := []string{firstJob.ID}
	for i := 1; i < maxRepositoryDetailSnapshots; i++ {
		job, addErr := m.AddSource(fmt.Sprintf("https://pds-%d.example", i))
		require.NoError(t, addErr)
		worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{didA: rev, didB: rev})
		page, pageErr := m.RepositoryDetails(job.ID, "", 1)
		require.NoError(t, pageErr)
		require.NotEmpty(t, page.NextCursor)
		cursors = append(cursors, page.NextCursor)
		jobIDs = append(jobIDs, job.ID)
		worker.finishIncomplete(t, m, job.ID)
	}

	_, err = m.RepositoryDetails(jobIDs[0], cursors[0], 1)
	require.NoError(t, err, "access updates the snapshot's LRU position")
	lastJob, err := m.AddSource("https://last.example")
	require.NoError(t, err)
	lastWorker, _ := startRepositoryWorker(t, m, lastJob.ID, map[string]string{didA: rev, didB: rev})
	lastPage, err := m.RepositoryDetails(lastJob.ID, "", 1)
	require.NoError(t, err)
	require.NotEmpty(t, lastPage.NextCursor)
	lastWorker.finishIncomplete(t, m, lastJob.ID)

	_, err = m.RepositoryDetails(jobIDs[0], cursors[0], 1)
	require.NoError(t, err, "the least-recently-used snapshot must remain available")
	_, err = m.RepositoryDetails(jobIDs[1], cursors[1], 1)
	require.ErrorIs(t, err, ErrRepositoryDetailsSnapshotExpired, "the least-recently-used cursor must expire on capacity eviction")
}

// An oversized job is refused from its counters: the undecodable retry row would
// fail the request with a different error if it were read first.
func TestRepositoryDetailsRefuseOversizedJobBeforeReadingRetryRows(t *testing.T) {
	m, db := newManager(t, t.TempDir())
	defer requireClose(t, db)
	job, err := m.AddSource("https://oversized.example")
	require.NoError(t, err)
	entries := make(map[string]string, MaxRepositoryDetailsSnapshotRows+1)
	for i := range MaxRepositoryDetailsSnapshotRows + 1 {
		entries[scaleDID(i)] = journalRevision
	}
	worker, _ := startRepositoryWorker(t, m, job.ID, entries)
	defer func() { _ = worker.stop() }()
	require.NoError(t, db.Set(repositoryRetryKey(job.ID, scaleDID(0)), []byte("{"), store.SyncWrites))
	worker.finishIncomplete(t, m, job.ID)

	_, err = m.RepositoryDetails(job.ID, "", 1)
	require.ErrorIs(t, err, ErrRepositoryDetailsSnapshotTooLarge)
}

func TestRepositoryDetailsAggregateRowLimitEvictsLeastRecentlyUsedSnapshot(t *testing.T) {
	const (
		revision   = "3l3qo2vutsw2b"
		firstRows  = 20_000
		secondRows = 20_000
		thirdRows  = 20_000
	)
	m, db := newManager(t, t.TempDir())
	defer db.Close()

	inventoryEntries := func(count int) map[string]string {
		entries := make(map[string]string, count)
		for i := 0; i < count; i++ {
			var suffix [24]byte
			for j := range suffix {
				suffix[j] = 'a'
			}
			value := i
			for j := len(suffix) - 1; value > 0; j-- {
				suffix[j] = 'a' + byte(value%26)
				value /= 26
			}
			entries["did:plc:"+string(suffix[:])] = revision
		}
		return entries
	}
	createSnapshot := func(pds string, count int) (string, string) {
		job, err := m.AddSource(pds)
		require.NoError(t, err)
		worker, _ := startRepositoryWorker(t, m, job.ID, inventoryEntries(count))
		defer worker.stop()

		page, err := m.RepositoryDetails(job.ID, "", 1)
		require.NoError(t, err)
		require.NotEmpty(t, page.NextCursor)
		worker.finishIncomplete(t, m, job.ID)
		return job.ID, page.NextCursor
	}
	cacheCounts := func() (rows, snapshots int) {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.repositoryDetailRows, len(m.repositoryDetailSnapshots)
	}

	firstJob, firstCursor := createSnapshot("https://first.example", firstRows)
	secondJob, secondCursor := createSnapshot("https://second.example", secondRows)
	rows, snapshots := cacheCounts()
	require.Equal(t, firstRows+secondRows, rows)
	require.LessOrEqual(t, rows, MaxRepositoryDetailsSnapshotRows,
		"the two initial snapshots fit within the aggregate row budget")
	require.Equal(t, 2, snapshots)

	// Touch the first immutable projection after the second, then retain its
	// newly issued continuation cursor for the post-eviction assertion.
	time.Sleep(time.Millisecond)
	firstContinuation, err := m.RepositoryDetails(firstJob, firstCursor, 1)
	require.NoError(t, err)
	require.Len(t, firstContinuation.Repositories, 1)
	firstFreshCursor := firstContinuation.NextCursor
	require.NotEmpty(t, firstFreshCursor)
	require.NotEqual(t, firstCursor, firstFreshCursor)

	thirdJob, thirdCursor := createSnapshot("https://third.example", thirdRows)
	rows, snapshots = cacheCounts()
	require.Equal(t, firstRows+thirdRows, rows,
		"eviction accounting must retain the recently accessed and new projections")
	require.LessOrEqual(t, rows, MaxRepositoryDetailsSnapshotRows)
	require.Equal(t, 2, snapshots,
		"three snapshots are below the eight-snapshot cap; aggregate rows caused the eviction")
	require.Greater(t, firstRows+secondRows+thirdRows, MaxRepositoryDetailsSnapshotRows)

	_, err = m.RepositoryDetails(secondJob, secondCursor, 1)
	require.ErrorIs(t, err, ErrRepositoryDetailsSnapshotExpired,
		"the untouched least-recently-used snapshot must be evicted")
	firstPage, err := m.RepositoryDetails(firstJob, firstFreshCursor, 1)
	require.NoError(t, err, "the touched snapshot's fresh continuation remains valid")
	require.Len(t, firstPage.Repositories, 1)
	thirdPage, err := m.RepositoryDetails(thirdJob, thirdCursor, 1)
	require.NoError(t, err, "the newly-created snapshot remains valid")
	require.Len(t, thirdPage.Repositories, 1)
}

func TestRepositoryRetryMissingFailedAtStaysUnknownAcrossReopen(t *testing.T) {
	const did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	dir := t.TempDir()
	m, db := newManager(t, dir)
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{did: "3l3qo2vutsw2b"})
	_, err = m.BeginRepositoryAttempt(job.ID, did)
	require.NoError(t, err)
	_, err = m.RecordRepositoryFailure(job.ID, did, RepositoryRetryFailure{Category: RepositoryFailureUnknown, Stage: RepositoryFailureGetRepoRequest}, nil, nil)
	require.NoError(t, err)
	worker.finishIncomplete(t, m, job.ID)

	value, closer, err := db.Get(repositoryRetryKey(job.ID, did))
	require.NoError(t, err)
	persisted := map[string]json.RawMessage{}
	require.NoError(t, json.Unmarshal(value, &persisted))
	require.NoError(t, closer.Close())
	delete(persisted, "failedAt")
	legacyValue, err := json.Marshal(persisted)
	require.NoError(t, err)
	require.NoError(t, db.Set(repositoryRetryKey(job.ID, did), legacyValue, store.SyncWrites))
	require.NoError(t, db.Close())

	m, db = newManager(t, dir)
	defer db.Close()
	restored, err := m.GetRepositoryRetry(job.ID, did)
	require.NoError(t, err)
	require.Nil(t, restored.FailedAt, "a missing legacy timestamp is unknown, not synthesized")
	encoded, err := json.Marshal(restored)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), `"failedAt"`)
}

func TestFailedJobRetryStartsFreshBudgetForRefreshedInventory(t *testing.T) {
	const did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	m, db := newManager(t, t.TempDir())
	defer db.Close()
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{did: "3l3qo2vutsw2b"})
	_, err = m.BeginRepositoryAttempt(job.ID, did)
	require.NoError(t, err)
	_, err = m.RecordRepositoryFailure(job.ID, did, RepositoryRetryFailure{Category: RepositoryFailureUnknown, Stage: RepositoryFailureGetRepoRequest}, nil, nil)
	require.NoError(t, err)
	worker.finishAs(t, m, job.ID, &InputError{Code: "invalid_repository"}, Failed)

	require.NoError(t, m.Retry(job.ID))
	worker, _ = startRepositoryWorker(t, m, job.ID, map[string]string{did: "3l3qo2vutsw2c"})
	ready, err := m.GetRepositoryRetry(job.ID, did)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryReady, ready.State, "failed-job retry clears rows from the discarded inventory")
	require.Zero(t, ready.Attempts)
	fresh, err := m.BeginRepositoryAttempt(job.ID, did)
	require.NoError(t, err)
	require.Equal(t, 1, fresh.Attempts)
	listed, err := m.ListRepositoryRetries(job.ID)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	worker.finishIncomplete(t, m, job.ID)
	reset, err := m.ResetUnresolvedRepositoryRetries(job.ID)
	require.NoError(t, err)
	require.Zero(t, reset, "reset must not mutate rows tied to a discarded inventory")
}

func TestRepositoryAcquisitionEvidenceCommitsWithRetryCheckpoint(t *testing.T) {
	const did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	const rev = "3l3qo2vutsw2b"
	injected := errors.New("checkpoint unavailable")
	fault := &store.KeyPrefixFault{Prefix: []byte(repositoryRetryPrefix), Op: store.WriteOpBatchCommit, Ordinal: 2, Err: injected}
	dir := t.TempDir()
	m, db := newManagerWithOptions(t, dir, store.WithFaultInjector(fault))
	job, err := m.AddSource("https://evidence.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{did: rev})
	_, err = m.BeginRepositoryAttempt(job.ID, did)
	require.NoError(t, err)
	require.NoError(t, m.CheckpointRepositoryAcquisition(job.ID, did, rev, rev, "", 4))
	require.ErrorIs(t, m.flushCompletions(), injected)
	before, err := m.Get(job.ID)
	require.NoError(t, err)
	require.Zero(t, before.Evidence.Scanned)
	require.Empty(t, before.CompletedRepos)
	require.ErrorIs(t, worker.stop(), injected)
	require.NoError(t, db.Close())

	m, db = newManager(t, dir)
	worker, _ = startRepositoryWorker(t, m, job.ID, map[string]string{did: rev})
	require.NoError(t, m.CheckpointRepositoryAcquisition(job.ID, did, rev, rev, "", 4))
	require.ErrorIs(t, m.CheckpointRepositoryAcquisition(job.ID, did, rev, rev, "", 4), ErrConflict, "a queued completion already covers the repository")
	require.NoError(t, m.flushCompletions())
	require.ErrorIs(t, m.CheckpointRepositoryAcquisition(job.ID, did, rev, rev, "", 4), ErrConflict)
	after, err := m.Get(job.ID)
	require.NoError(t, err)
	require.Equal(t, 1, after.Evidence.Scanned)
	require.Equal(t, 1, after.Evidence.Matching)
	require.Equal(t, 4, after.Evidence.AttributableRecords)
	worker.finishIncomplete(t, m, job.ID)
	require.NoError(t, m.Retry(job.ID))
	retried, err := m.Get(job.ID)
	require.NoError(t, err)
	require.Equal(t, after.Evidence, retried.Evidence)
	require.Greater(t, retried.AcquisitionGeneration, after.AcquisitionGeneration)
	require.NoError(t, db.Close())
	m, db = newManager(t, dir)
	defer db.Close()
	restored, err := m.Get(job.ID)
	require.NoError(t, err)
	require.Equal(t, after.Evidence, restored.Evidence)
}

func TestStatusDiagnosticInputsOwnCoherentEvidence(t *testing.T) {
	m, db := newManager(t, t.TempDir())
	defer db.Close()
	job, err := m.AddSourceWithRevision("https://pds.example", 7)
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{"did:plc:aaaaaaaaaaaaaaaaaaaaaaaa": "3l3qo2vutsw2b"})
	defer worker.stop()
	deadline := time.Now().UTC().Add(time.Hour)
	require.NoError(t, m.RecordPDSCooldown(job.ID, deadline))
	enabled, revisions, policy, history, snapshots, err := m.StatusDiagnosticInputs()
	require.NoError(t, err)
	require.True(t, enabled[job.PDS])
	require.Equal(t, uint64(7), revisions[job.PDS])
	require.Equal(t, uint64(1), policy.Revision)
	require.Len(t, history, 1)
	require.Len(t, snapshots, 1)
	require.Equal(t, Running, history[0].State)
	require.Equal(t, Running, snapshots[0].Job.State)
	require.Equal(t, history[0].AcquisitionGeneration, snapshots[0].Job.AcquisitionGeneration)
	require.Equal(t, deadline, *snapshots[0].Diagnostics.PDSCooldownUntil)
	require.NoError(t, m.Cancel(job.ID))
	require.Equal(t, Running, history[0].State)
	require.Equal(t, Running, snapshots[0].Job.State)
	history[0].Evidence.Scanned = 99
	enabled[job.PDS] = false
	require.Zero(t, snapshots[0].Job.Evidence.Scanned)
	current, err := m.Get(job.ID)
	require.NoError(t, err)
	require.Zero(t, current.Evidence.Scanned)
	require.True(t, m.Sources()[job.PDS])
}
