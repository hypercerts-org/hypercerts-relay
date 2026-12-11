package jobs

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/stretchr/testify/require"
)

func tuneBatcher(m *Manager, size int, interval time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.completions.maxQueued, m.completions.interval = size, interval
}

func (r *commitRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.commits)
}

func listedDIDs(n int) ([]string, map[string]string) {
	dids := make([]string, n)
	entries := make(map[string]string, n)
	for i := range dids {
		dids[i] = scaleDID(i + 1)
		entries[dids[i]] = journalRevision
	}
	return dids, entries
}

// runningJobWithAttempts returns a running job with an attempt in flight for each
// entry. It has no Run loop, so no timer flushes its completions.
func runningJobWithAttempts(t *testing.T, m *Manager, entries map[string]string) string {
	t.Helper()
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	markRunning(m, job.ID)
	require.NoError(t, m.CheckpointInventory(job.ID, "", entries, true))
	for did := range entries {
		_, err := m.BeginRepositoryAttempt(job.ID, did)
		require.NoError(t, err)
	}
	return job.ID
}

func markRunning(m *Manager, id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	job := m.data.Jobs[id]
	job.State = Running
	m.data.Jobs[id] = job
}

func completeRepository(t *testing.T, m *Manager, id, did string, records int) {
	t.Helper()
	require.NoError(t, m.CheckpointRepositoryAcquisition(id, did, journalRevision, journalRevision, "", records))
}

// Completions queue until the queue fills, then commit as one synced batch. A
// queued one is visible to the state machine but not to committed job state.
func TestRepositoryCompletionsCommitInBatches(t *testing.T) {
	recorder := &commitRecorder{}
	m, db := newManagerWithOptions(t, t.TempDir(), store.WithFaultInjector(recorder))
	defer requireClose(t, db)
	tuneBatcher(m, 4, time.Hour)
	dids, entries := listedDIDs(10)
	id := runningJobWithAttempts(t, m, entries)
	recorder.reset()

	for _, did := range dids[:3] {
		completeRepository(t, m, id, did, 2)
	}
	require.Zero(t, recorder.count(), "queued completions write nothing")
	require.Zero(t, mustGetJob(t, m, id).CompletedRepos, "the job reports committed completions only")
	queued, err := m.GetRepositoryRetry(id, dids[0])
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryComplete, queued.State)
	_, err = m.RecordRepositoryFailure(id, dids[0], RepositoryRetryFailure{Category: RepositoryFailureUnknown, Stage: RepositoryFailureGetRepoRequest}, nil, nil)
	require.ErrorIs(t, err, ErrConflict, "a queued completion cannot be failed")

	completeRepository(t, m, id, dids[3], 2)
	require.Equal(t, 1, recorder.count(), "the fourth completion fills the queue")
	var want []string
	for _, did := range dids[:4] {
		want = append(want, string(completedEntryKey(id, did)), string(repositoryRetryKey(id, did)))
	}
	require.ElementsMatch(t, append(want, string(progressKey(id))), recorder.last(t), "four completions and the job's progress in one batch")
	job := mustGetJob(t, m, id)
	require.Equal(t, 4, job.CompletedRepos)
	require.Equal(t, 4, job.Evidence.Scanned)
	require.Equal(t, 8, job.Evidence.AttributableRecords)
	requireCountersMatchKeys(t, m, id)

	for _, did := range dids[4:] {
		completeRepository(t, m, id, did, 2)
	}
	require.Equal(t, 2, recorder.count(), "six more fill the queue once more and leave two queued")
	require.NoError(t, m.flushCompletions())
	require.Equal(t, 3, recorder.count())
	require.NoError(t, m.flushCompletions())
	require.Equal(t, 3, recorder.count(), "flushing an empty queue commits nothing")
	job = mustGetJob(t, m, id)
	require.Equal(t, 10, job.CompletedRepos)
	require.Equal(t, 10, job.Evidence.Scanned)
	requireCountersMatchKeys(t, m, id)
}

func TestQueuedCompletionsFlushAfterTheInterval(t *testing.T) {
	m, db := newManager(t, t.TempDir())
	defer requireClose(t, db)
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{journalDIDA: journalRevision})
	defer func() { _ = worker.stop() }()
	tuneBatcher(m, completionFlushSize, 20*time.Millisecond)
	_, err = m.BeginRepositoryAttempt(job.ID, journalDIDA)
	require.NoError(t, err)

	completeRepository(t, m, job.ID, journalDIDA, 1)

	require.Eventually(t, func() bool {
		current, err := m.Get(job.ID)
		return err == nil && current.CompletedRepos == 1
	}, 5*time.Second, 5*time.Millisecond, "the timer flushes the queue")
	requireCountersMatchKeys(t, m, job.ID)
	require.ErrorIs(t, worker.stop(), context.Canceled)
}

// A job is never finished, or its receipt sent, with a completion queued.
func TestJobOutcomeWaitsForQueuedCompletions(t *testing.T) {
	recorder := &commitRecorder{}
	m, db := newManagerWithOptions(t, t.TempDir(), store.WithFaultInjector(recorder))
	defer requireClose(t, db)
	received := make(chan Job, 1)
	m.SetReceiptSender(func(_ context.Context, job Job) error {
		received <- job
		return nil
	})
	job, err := m.AddSourceWithRevision("https://pds.example", 7)
	require.NoError(t, err)
	dids, entries := listedDIDs(3)
	worker, _ := startRepositoryWorker(t, m, job.ID, entries)
	defer func() { _ = worker.stop() }()
	tuneBatcher(m, completionFlushSize, time.Hour)
	for _, did := range dids {
		_, err := m.BeginRepositoryAttempt(job.ID, did)
		require.NoError(t, err)
		completeRepository(t, m, job.ID, did, 1)
	}
	recorder.reset()

	worker.finish <- nil
	select {
	case receipt := <-received:
		require.Equal(t, 3, receipt.CompletedRepos, "the receipt reports every completion")
		require.Equal(t, Complete, receipt.State)
	case <-time.After(10 * time.Second):
		t.Fatal("the receipt was not sent")
	}
	require.ErrorIs(t, worker.stop(), context.Canceled)

	var order []string
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	for _, keys := range recorder.commits {
		switch {
		case slices.ContainsFunc(keys, func(key string) bool { return strings.HasPrefix(key, completedKeyPrefix) }):
			order = append(order, "completions")
		case slices.Contains(keys, stateKey):
			order = append(order, "job state")
		}
	}
	require.GreaterOrEqual(t, len(order), 2)
	require.Equal(t, []string{"completions", "job state"}, order[:2], "the completions commit before the job is marked complete")
	require.Len(t, completedRepos(t, m, job.ID), 3)
}

// Every state change flushes the queue first, so counters are final once it is
// visible.
func TestQueuedCompletionsFlushBeforeStateChanges(t *testing.T) {
	const pds = "https://pds.example"
	for name, change := range map[string]func(*testing.T, *Manager, Job){
		"cancel":         func(t *testing.T, m *Manager, job Job) { require.NoError(t, m.Cancel(job.ID)) },
		"source removal": func(t *testing.T, m *Manager, _ Job) { require.NoError(t, m.RemoveSource(pds)) },
		"newer source revision": func(t *testing.T, m *Manager, _ Job) {
			_, err := m.AddSourceWithRevision(pds, 5)
			require.NoError(t, err)
		},
		"policy change": func(t *testing.T, m *Manager, job Job) {
			_, err := m.SetPolicy(t.Context(), job.Policy.Revision, []string{"app.bsky.feed.like"})
			require.NoError(t, err)
		},
	} {
		t.Run(name, func(t *testing.T) {
			m, db := newManager(t, t.TempDir())
			defer requireClose(t, db)
			dids, entries := listedDIDs(2)
			job, err := m.AddSource(pds)
			require.NoError(t, err)
			worker, _ := startRepositoryWorker(t, m, job.ID, entries)
			defer func() { _ = worker.stop() }()
			tuneBatcher(m, completionFlushSize, time.Hour)
			for _, did := range dids {
				_, err := m.BeginRepositoryAttempt(job.ID, did)
				require.NoError(t, err)
				completeRepository(t, m, job.ID, did, 1)
			}

			change(t, m, job)

			changed := mustGetJob(t, m, job.ID)
			require.Equal(t, Canceled, changed.State)
			require.Equal(t, 2, changed.CompletedRepos, "the completions are committed before the job leaves running")
			requireCountersMatchKeys(t, m, job.ID)
			_ = worker.stop() // a cancellation may end the worker with a conflict
		})
	}
}

// Completions lost to a power cut leave their repositories in flight. Counters,
// evidence and completed keys still agree, and redoing them counts each once.
func TestQueuedCompletionsAreRedoneAfterPowerLoss(t *testing.T) {
	if runtime.GOOS == "darwin" {
		t.Skip("store.SyncWrites intentionally maps to pebble.NoSync on darwin")
	}
	fs := newStrictFS(t)
	db := openStrictStore(t, fs)
	m, err := openStrictManager(db)
	require.NoError(t, err)
	dids, entries := listedDIDs(5)
	id := runningJobWithAttempts(t, m, entries)
	for _, did := range dids[:2] {
		completeRepository(t, m, id, did, 1)
	}
	require.NoError(t, m.flushCompletions())
	for _, did := range dids[2:] {
		completeRepository(t, m, id, did, 1)
	}
	require.Equal(t, 2, mustGetJob(t, m, id).CompletedRepos, "three completions are still queued")

	powerLoss(t, fs, db)

	db = openStrictStore(t, fs)
	defer requireClose(t, db)
	m, err = openStrictManager(db)
	require.NoError(t, err)
	restored := mustGetJob(t, m, id)
	require.Equal(t, 2, restored.CompletedRepos)
	require.Equal(t, 2, restored.Evidence.Scanned)
	require.Equal(t, map[string]string{dids[0]: journalRevision, dids[1]: journalRevision}, completedRepos(t, m, id))
	requireCountersMatchKeys(t, m, id)
	for _, did := range dids[2:] {
		retry, err := m.GetRepositoryRetry(id, did)
		require.NoError(t, err)
		require.Equal(t, RepositoryRetryInFlight, retry.State, "%s is redone", did)
		require.Equal(t, 1, retry.Attempts)
	}

	markRunning(m, id)
	for _, did := range dids[2:] {
		completeRepository(t, m, id, did, 1)
	}
	require.NoError(t, m.flushCompletions())
	finished := mustGetJob(t, m, id)
	require.Equal(t, 5, finished.CompletedRepos)
	require.Equal(t, 5, finished.Evidence.Scanned, "no repository is counted twice")
	requireCountersMatchKeys(t, m, id)
}

// Concurrent completions, timer flushes and readers never expose disagreeing
// counters, and the counters end equal to the keys.
func TestConcurrentCompletionsKeepCountersExact(t *testing.T) {
	const workers, perWorker = 8, 40
	m, db := newManager(t, t.TempDir())
	defer requireClose(t, db)
	entries := map[string]string{}
	for i := range workers * perWorker {
		entries[scaleDID(i+1)] = journalRevision
	}
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, entries)
	defer func() { _ = worker.stop() }()
	tuneBatcher(m, 7, time.Millisecond)

	stop := make(chan struct{})
	var readers sync.WaitGroup
	readers.Go(func() {
		previous := 0
		for {
			select {
			case <-stop:
				return
			default:
			}
			current, err := m.Get(job.ID)
			if err != nil || current.Evidence == nil {
				t.Errorf("job without evidence: err %v", err)
				return
			}
			if current.Evidence.Scanned != current.CompletedRepos || current.CompletedRepos < previous {
				t.Errorf("inconsistent job: scanned %d, completed %d after %d", current.Evidence.Scanned, current.CompletedRepos, previous)
				return
			}
			previous = current.CompletedRepos
		}
	})
	var writers sync.WaitGroup
	for w := range workers {
		writers.Go(func() {
			for i := range perWorker {
				did := scaleDID(w*perWorker + i + 1)
				if _, err := m.BeginRepositoryAttempt(job.ID, did); err != nil {
					t.Errorf("begin %s: %v", did, err)
					return
				}
				if err := m.CheckpointRepositoryAcquisition(job.ID, did, journalRevision, journalRevision, "", 1); err != nil {
					t.Errorf("checkpoint %s: %v", did, err)
					return
				}
			}
		})
	}
	writers.Wait()
	close(stop)
	readers.Wait()
	require.NoError(t, m.flushCompletions())

	final := mustGetJob(t, m, job.ID)
	require.Equal(t, workers*perWorker, final.CompletedRepos)
	require.Equal(t, workers*perWorker, final.Evidence.Scanned)
	require.Equal(t, workers*perWorker, final.coveredRepos)
	requireCountersMatchKeys(t, m, job.ID)
	require.ErrorIs(t, worker.stop(), context.Canceled)
}

// A restart treats an in-flight last attempt as unresolved without downloading
// it again, so a success there commits at once instead of waiting for the batch.
func TestFinalAttemptCompletionIsDurableImmediately(t *testing.T) {
	recorder := &commitRecorder{}
	m, db := newManagerWithOptions(t, t.TempDir(), store.WithFaultInjector(recorder))
	defer requireClose(t, db)
	tuneBatcher(m, 100, time.Hour)
	dids, entries := listedDIDs(2)
	id := runningJobWithAttempts(t, m, entries) // attempt 1 of each is in flight
	past := time.Now().Add(-time.Minute)
	failure := RepositoryRetryFailure{Category: RepositoryFailureUnknown, Stage: RepositoryFailureGetRepoRequest}
	for range maxRepositoryAttempts - 1 {
		_, err := m.RecordRepositoryFailure(id, dids[0], failure, &past, nil)
		require.NoError(t, err)
		_, err = m.BeginRepositoryAttempt(id, dids[0])
		require.NoError(t, err)
	}
	recorder.reset()

	completeRepository(t, m, id, dids[1], 1)
	require.Zero(t, recorder.count(), "an earlier attempt stays batched")
	completeRepository(t, m, id, dids[0], 1)
	require.Equal(t, 1, recorder.count(), "the last attempt commits before it is acknowledged")
	require.Equal(t, 2, mustGetJob(t, m, id).CompletedRepos)
}

// After a failed flush it is unknown whether the batch reached disk, and a later
// write rebuilding a progress record from memory would overwrite the counters of
// keys it applied. So every job-state writer is refused until a restart.
func TestFailedCompletionFlushRefusesEveryJobWrite(t *testing.T) {
	injected := errors.New("injected completion batch failure")
	fault := &store.KeyPrefixFault{Prefix: []byte(completedKeyPrefix), Op: store.WriteOpBatchCommit, Ordinal: 1, Err: injected}
	dir := t.TempDir()
	m, db := newManagerWithOptions(t, dir, store.WithFaultInjector(fault))
	tuneBatcher(m, 2, time.Hour)
	dids, entries := listedDIDs(3)
	const pds = "https://pds.example"
	id := runningJobWithAttempts(t, m, entries)
	other, err := m.AddSource("https://other.example")
	require.NoError(t, err)

	completeRepository(t, m, id, dids[0], 1)
	err = m.CheckpointRepositoryAcquisition(id, dids[1], journalRevision, journalRevision, "", 1)
	require.ErrorIs(t, err, injected, "the flush returns the commit error")
	require.ErrorIs(t, err, errJobWritesRefused)
	require.ErrorContains(t, err, "restart Jetstream", "the error says what to do")

	writers := map[string]func() error{
		"completion": func() error {
			return m.CheckpointRepositoryAcquisition(id, dids[2], journalRevision, journalRevision, "", 1)
		},
		"unqueued completion": func() error { return m.Checkpoint(id, dids[2], journalRevision, "") },
		"repository failure": func() error {
			_, err := m.RecordRepositoryFailure(id, dids[2], RepositoryRetryFailure{Category: RepositoryFailureUnknown, Stage: RepositoryFailureGetRepoRequest}, nil, nil)
			return err
		},
		"pds cooldown": func() error { return m.RecordPDSCooldown(id, time.Now().Add(time.Hour)) },
		"inventory page": func() error {
			return m.CheckpointInventory(id, "", map[string]string{scaleDID(99): journalRevision}, false)
		},
		"enumeration": func() error { return m.CheckpointEnumeration(id, "next", 1, false) },
		"total":       func() error { return m.SetTotalRepos(id, 9) },
		"job failure": func() error {
			return m.recordJobFailure(id, JobFailure{Stage: pdsStageListRepos, Category: pdsCauseUnknown, FailedAt: time.Now().UTC()})
		},
		"request": func() error { _, err := m.RequestOnce(pds, "quota_recovery", "request-0"); return err },
		"recovery": func() error {
			_, err := m.RequestRepositoryRecovery(pds, []string{journalDIDA}, "request-1")
			return err
		},
		"add source":    func() error { _, err := m.AddSource("https://third.example"); return err },
		"remove source": func() error { return m.RemoveSource("https://other.example") },
		"cancel":        func() error { return m.Cancel(other.ID) },
		"retry":         func() error { return m.Retry(other.ID) },
	}
	keysBefore := dumpKeyspace(t, db)
	dataBefore := m.data.clone()
	for name, write := range writers {
		err := write()
		require.ErrorIs(t, err, errJobWritesRefused, name)
		require.ErrorIs(t, err, injected, name)
	}
	require.Equal(t, keysBefore, dumpKeyspace(t, db), "no refused write reaches the store")
	require.Equal(t, dataBefore, m.data.clone(), "no refused write changes the job state in memory")

	require.NoError(t, db.Close())
	restarted, db := newManager(t, dir)
	defer requireClose(t, db)
	_, err = restarted.RequestOnce(pds, "quota_recovery", "request-0")
	require.NoError(t, err, "a restart accepts job writes again")
	requireCountersMatchKeys(t, restarted, id)
	require.Zero(t, mustGetJob(t, restarted, id).CompletedRepos, "the failed batch is redone, not counted")
}
