package jobs

import (
	"fmt"
	"maps"
	"math/rand"
	"sync"
	"testing"

	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/stretchr/testify/require"
)

// commitRecorder never fails; it records the keys of every batch commit.
type commitRecorder struct {
	mu      sync.Mutex
	commits [][]string
}

func (r *commitRecorder) BeforeWrite(op store.WriteOp, keys [][]byte) error {
	if op != store.WriteOpBatchCommit {
		return nil
	}
	names := make([]string, len(keys))
	for i, key := range keys {
		names[i] = string(key)
	}
	r.mu.Lock()
	r.commits = append(r.commits, names)
	r.mu.Unlock()
	return nil
}

func (r *commitRecorder) reset() {
	r.mu.Lock()
	r.commits = nil
	r.mu.Unlock()
}

func (r *commitRecorder) last(t *testing.T) []string {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	require.NotEmpty(t, r.commits)
	return r.commits[len(r.commits)-1]
}

func requireCountersMatchKeys(t *testing.T, m *Manager, id string) {
	t.Helper()
	// The batcher's timer can commit between two reads, so read keys and counters
	// under the lock every writer holds. Get would take it again.
	m.mu.Lock()
	defer m.mu.Unlock()
	completed, inventory := completedRepos(t, m, id), inventoryEntries(t, m, id)
	covered := 0
	for did, listed := range inventory {
		if completedRevisionAtLeast(completed[did], listed) {
			covered++
		}
	}
	job := m.data.Jobs[id]
	require.Equal(t, len(completed), job.CompletedRepos, "completed count")
	require.Equal(t, len(inventory), job.inventoryRepos, "inventory count")
	require.Equal(t, covered, job.coveredRepos, "covered count")
}

func rawJobState(t *testing.T, db *store.Store) []byte {
	t.Helper()
	value, closer, err := db.Get([]byte(stateKey))
	require.NoError(t, err)
	defer requireClose(t, closer)
	return append([]byte(nil), value...)
}

func TestRepositoryCheckpointWritesOneKeyAndLeavesJobDocument(t *testing.T) {
	recorder := &commitRecorder{}
	m, db := newManagerWithOptions(t, t.TempDir(), store.WithFaultInjector(recorder))
	defer requireClose(t, db)
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{journalDIDA: journalRevision, journalDIDB: journalRevision})
	defer requireStopped(t, worker)
	_, err = m.BeginRepositoryAttempt(job.ID, journalDIDA)
	require.NoError(t, err)
	before := rawJobState(t, db)
	recorder.reset()

	require.NoError(t, m.CheckpointRepositoryAcquisition(job.ID, journalDIDA, journalRevision, journalRevision, "", 2))
	require.NoError(t, m.flushCompletions())

	require.Equal(t, before, rawJobState(t, db), "a repository checkpoint must not rewrite the job document")
	require.ElementsMatch(t, []string{
		string(completedEntryKey(job.ID, journalDIDA)),
		string(repositoryRetryKey(job.ID, journalDIDA)),
		string(progressKey(job.ID)),
	}, recorder.last(t), "one completed key, the retry row, and the job's progress, in one batch")
	require.Equal(t, map[string]string{journalDIDA: journalRevision}, completedRepos(t, m, job.ID))
	_, retryRowFound, err := readValue(db, repositoryRetryKey(job.ID, journalDIDA))
	require.NoError(t, err)
	require.False(t, retryRowFound, "the retry row is deleted in the same batch")
	current := mustGetJob(t, m, job.ID)
	require.Equal(t, 1, current.CompletedRepos)
	require.Equal(t, 1, current.Evidence.Scanned)
	require.Equal(t, 1, current.Evidence.Matching)
	require.Equal(t, 2, current.Evidence.AttributableRecords)
	requireCountersMatchKeys(t, m, job.ID)
}

func TestInventoryPageWritesOnlyItsEntriesAndProgress(t *testing.T) {
	recorder := &commitRecorder{}
	m, db := newManagerWithOptions(t, t.TempDir(), store.WithFaultInjector(recorder))
	defer requireClose(t, db)
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{})
	defer requireStopped(t, worker)
	first := map[string]string{}
	for i := range 1000 {
		first[fmt.Sprintf("did:web:first%04d.example", i)] = journalRevision
	}
	require.NoError(t, m.CheckpointInventory(job.ID, "page-2", first, false))
	state := rawJobState(t, db)
	recorder.reset()

	second := map[string]string{}
	for i := range 1000 {
		second[fmt.Sprintf("did:web:second%04d.example", i)] = journalRevision
	}
	// A repeated entry is idempotent and writes nothing.
	second["did:web:first0000.example"] = journalRevision
	require.NoError(t, m.CheckpointInventory(job.ID, "page-3", second, false))

	keys := recorder.last(t)
	require.Len(t, keys, 1001, "one key per new repository, plus the progress record")
	require.Contains(t, keys, string(progressKey(job.ID)))
	require.Equal(t, state, rawJobState(t, db), "an inventory page must not rewrite the job document")
	current := mustGetJob(t, m, job.ID)
	require.Equal(t, 2000, current.EnumeratedRepos)
	require.Equal(t, "page-3", current.Cursor)
	requireCountersMatchKeys(t, m, job.ID)

	last := map[string]string{"did:web:third.example": journalRevision}
	require.NoError(t, m.CheckpointInventory(job.ID, "", last, true))
	current = mustGetJob(t, m, job.ID)
	require.True(t, current.TotalReposKnown)
	require.Equal(t, 2001, current.TotalRepos)
	requireCountersMatchKeys(t, m, job.ID)
}

func TestInventoryPageRejectsRevisionChangeAndWritesNothing(t *testing.T) {
	m, db := newManager(t, t.TempDir())
	defer requireClose(t, db)
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{})
	defer requireStopped(t, worker)
	require.NoError(t, m.CheckpointInventory(job.ID, "next", map[string]string{journalDIDA: journalRevision}, false))
	var input *InputError
	err = m.CheckpointInventory(job.ID, "later", map[string]string{journalDIDA: "3l3qo2vutsw2c", journalDIDB: journalRevision}, false)
	require.ErrorAs(t, err, &input)
	require.Equal(t, "invalid_listing", input.Code)
	require.Equal(t, map[string]string{journalDIDA: journalRevision}, inventoryEntries(t, m, job.ID), "a rejected page leaves no entry behind")
	require.Equal(t, "next", mustGetJob(t, m, job.ID).Cursor)
	require.ErrorAs(t, m.CheckpointInventory(job.ID, "x", map[string]string{"": journalRevision}, false), &input)
}

// The final page discards completions it does not cover (unlisted, or listed at
// a newer revision). A large discard commits in chunks with consistent counters.
func TestFinalInventoryPagePrunesUncoveredCompletions(t *testing.T) {
	const (
		older = "3l3qo2vutsw2b"
		newer = "3l3qo2vutsw2c"
	)
	total := 2*completionPruneBatchSize + 100
	m, db := newManager(t, t.TempDir())
	defer requireClose(t, db)
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{})
	defer requireStopped(t, worker)
	completed := make(map[string]string, total)
	listed := make(map[string]string)
	earlier := make(map[string]string) // the part of the listing an earlier page already committed
	for i := range total {
		did := fmt.Sprintf("did:web:repo%05d.example", i)
		completed[did] = older
		var revision string
		switch i % 4 {
		case 0:
			revision = older // still covered
		case 1:
			revision = newer // listed newer than completed: must be re-acquired
		default:
			continue // no longer listed
		}
		if i%8 < 4 {
			earlier[did] = revision
		} else {
			listed[did] = revision
		}
	}
	primeCompletedRepos(t, m, job.ID, completed)
	// A retry restarted the inventory; two pages rediscover it.
	m.mu.Lock()
	restarted := m.data.Jobs[job.ID]
	restarted.TotalReposKnown, restarted.inventoryPresent, restarted.inventoryRepos, restarted.coveredRepos, restarted.TotalRepos = false, false, 0, 0, 0
	m.data.Jobs[job.ID] = restarted
	m.mu.Unlock()
	require.NoError(t, m.CheckpointInventory(job.ID, "more", earlier, false))
	require.NoError(t, m.CheckpointInventory(job.ID, "", listed, true))
	maps.Copy(listed, earlier)

	remaining := completedRepos(t, m, job.ID)
	for did := range remaining {
		require.Equal(t, older, remaining[did])
	}
	kept := 0
	for i := range total {
		did := fmt.Sprintf("did:web:repo%05d.example", i)
		_, ok := remaining[did]
		require.Equal(t, i%4 == 0, ok, did)
		if ok {
			kept++
		}
	}
	current := mustGetJob(t, m, job.ID)
	require.Equal(t, kept, current.CompletedRepos)
	require.Equal(t, len(listed), current.TotalRepos)
	requireCountersMatchKeys(t, m, job.ID)
	snapshots, err := m.DiagnosticSnapshots([]string{job.ID})
	require.NoError(t, err)
	require.Equal(t, (total+3)/4, snapshots[0].CompletedRepos, "only listings the completion covers are complete")
	require.Equal(t, (total+2)/4, *snapshots[0].Diagnostics.UnresolvedRepos, "listed newer than completed")
}

// Progress, completions and the inventory live in their own keys, so job-state
// writes and restarts keep them.
func TestRepositoryStateSurvivesJobStateWritesAndRestart(t *testing.T) {
	// A second, failed job lets a retry rewrite the job state while the first
	// job runs. Only one job runs at a time, so the failed job is prepared first.
	prepareFailed := func(t *testing.T, m *Manager) Job {
		t.Helper()
		failed, err := m.AddSource("https://idle.example")
		require.NoError(t, err)
		worker, _ := startRepositoryWorker(t, m, failed.ID, map[string]string{journalDIDB: journalRevision})
		_, err = m.BeginRepositoryAttempt(failed.ID, journalDIDB)
		require.NoError(t, err)
		_, err = m.RecordRepositoryFailure(failed.ID, journalDIDB, RepositoryRetryFailure{Category: RepositoryFailureUnknown, Stage: RepositoryFailureGetRepoRequest}, nil, nil)
		require.NoError(t, err)
		worker.finishAs(t, m, failed.ID, &InputError{Code: "invalid_repository"}, Failed)
		return failed
	}
	for name, write := range map[string]func(*testing.T, *Manager, Job, Job){
		"cancel": func(t *testing.T, m *Manager, job, _ Job) { require.NoError(t, m.Cancel(job.ID)) },
		"source added": func(t *testing.T, m *Manager, _, _ Job) {
			_, err := m.AddSource("https://other.example")
			require.NoError(t, err)
		},
		"failed retry": func(t *testing.T, m *Manager, _, failed Job) { require.NoError(t, m.Retry(failed.ID)) },
		"policy change": func(t *testing.T, m *Manager, job, _ Job) {
			_, err := m.SetPolicy(t.Context(), job.Policy.Revision, []string{"app.bsky.feed.like"})
			require.NoError(t, err)
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			m, db := newManager(t, dir)
			failed := prepareFailed(t, m)
			job, err := m.AddSource("https://pds.example")
			require.NoError(t, err)
			worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{journalDIDA: journalRevision, journalDIDB: journalRevision})
			checkpointRepositoryForTest(t, m, job.ID, journalDIDA, 1)
			write(t, m, job, failed)
			before := snapshotJob(t, m, job.ID)
			require.Equal(t, 1, before.Job.CompletedRepos)
			requireCountersMatchKeys(t, m, job.ID)
			// A policy change or cancellation may end the worker with a conflict
			// instead of a cancellation; only the durable state matters here.
			_ = worker.stop()
			require.NoError(t, db.Close())

			m, db = newManager(t, dir)
			defer requireClose(t, db)
			after := snapshotJob(t, m, job.ID)
			require.Equal(t, before.Completed, after.Completed)
			require.Equal(t, before.Inventory, after.Inventory)
			require.Equal(t, before.Job.CompletedRepos, after.Job.CompletedRepos)
			require.Equal(t, before.Job.Evidence, after.Job.Evidence)
			require.Equal(t, before.Job.LastProgressAt, after.Job.LastProgressAt)
			requireCountersMatchKeys(t, m, job.ID)
		})
	}
}

// A random mix of pages, completions, restarts of the inventory and reopens
// keeps every counter equal to what the keys say.
func TestCountersStayExactUnderRandomOperations(t *testing.T) {
	const (
		revisions = 3
		pool      = 60
	)
	revision := func(n int) string { return fmt.Sprintf("3l3qo2vutsw2%c", 'b'+rune(n)) }
	dir := t.TempDir()
	m, db := newManager(t, dir)
	rng := rand.New(rand.NewSource(7))
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{})
	defer func() { _ = worker.stop(); _ = db.Close() }()
	level, completions := 0, 0
	for step := range 300 {
		switch rng.Intn(9) {
		case 0, 1: // an inventory page at the current listing level
			page := map[string]string{}
			for range 1 + rng.Intn(8) {
				page[fmt.Sprintf("did:web:repo%02d.example", rng.Intn(pool))] = revision(level)
			}
			if err := m.CheckpointInventory(job.ID, fmt.Sprint(step), page, rng.Intn(4) == 0); err != nil {
				var input *InputError
				require.ErrorAs(t, err, &input) // a page that disagrees with the earlier listing
			}
		case 2, 3, 4, 5: // complete one listed repository
			listed := inventoryEntries(t, m, job.ID)
			for did, rev := range listed {
				if retry, err := m.GetRepositoryRetry(job.ID, did); err == nil && retry.State == RepositoryRetryReady {
					_, err := m.BeginRepositoryAttempt(job.ID, did)
					require.NoError(t, err)
					require.NoError(t, m.CheckpointRepositoryAcquisition(job.ID, did, rev, revision(min(level+rng.Intn(2), revisions-1)), "", rng.Intn(3)))
					completions++
					break
				}
			}
		case 6, 7: // the PDS advanced: the next listing uses newer revisions
			level = min(level+1, revisions-1)
		case 8: // an inventory restart, as an explicit retry of a failed job does
			m.mu.Lock()
			current := m.data.Jobs[job.ID]
			next := m.data.clone()
			current.TotalReposKnown, current.TotalRepos, current.EnumeratedRepos = false, 0, 0
			current.inventoryPresent, current.inventoryRepos, current.coveredRepos = false, 0, 0
			next.Jobs[job.ID] = current
			err := m.commitInventoryReset(next, job.ID, nil)
			m.mu.Unlock()
			require.NoError(t, err)
		}
		requireCountersMatchKeys(t, m, job.ID)
	}
	require.Greater(t, completions, 25, "the run exercises repository completions")
}

func TestOpenRefusesNullProgressRecord(t *testing.T) {
	dir := t.TempDir()
	m, db := newManager(t, dir)
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	require.NoError(t, db.Set(progressKey(job.ID), []byte("null"), store.SyncWrites))
	requireClose(t, db)

	db, err = store.Open(dir, nil)
	require.NoError(t, err)
	defer requireClose(t, db)
	policy, err := selection.Open(db, []string{"app.bsky.feed.post"})
	require.NoError(t, err)
	_, err = Open(db, policy)
	require.ErrorContains(t, err, "invalid persisted job progress")
}
