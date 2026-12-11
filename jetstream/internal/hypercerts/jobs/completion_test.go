package jobs

import (
	"runtime"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// A completion is durable and counted when CheckpointRepository returns. A power
// cut redoes only the repositories still in flight; counters equal the keys and
// redoing them counts each repository once.
func TestRepositoryCompletionsAreDurableOneByOne(t *testing.T) {
	if runtime.GOOS == "darwin" {
		t.Skip("store.SyncWrites intentionally maps to pebble.NoSync on darwin")
	}
	const repositories = 5
	fs := newStrictFS(t)
	db := openStrictStore(t, fs)
	m, err := openStrictManager(db)
	require.NoError(t, err)
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	entries := map[string]string{}
	dids := make([]string, repositories)
	for i := range dids {
		dids[i] = scaleDID(i + 1)
		entries[dids[i]] = journalRevision
	}
	m.mu.Lock()
	running := m.data.Jobs[job.ID]
	running.State = Running
	m.data.Jobs[job.ID] = running
	m.mu.Unlock()
	require.NoError(t, m.CheckpointInventory(job.ID, "", entries, true))
	for _, did := range dids {
		_, err := m.BeginRepositoryAttempt(job.ID, did)
		require.NoError(t, err)
	}
	for i, did := range dids[:2] {
		require.NoError(t, m.CheckpointRepositoryAcquisition(job.ID, did, journalRevision, journalRevision, "", 1))
		require.Equal(t, i+1, mustGetJob(t, m, job.ID).CompletedRepos, "no completion is pending after it returns")
		requireCountersMatchKeys(t, m, job.ID)
	}

	powerLoss(t, fs, db)

	db = openStrictStore(t, fs)
	defer requireClose(t, db)
	m, err = openStrictManager(db)
	require.NoError(t, err)
	restored := mustGetJob(t, m, job.ID)
	require.Equal(t, 2, restored.CompletedRepos)
	require.Equal(t, 2, restored.Evidence.Scanned)
	require.Equal(t, map[string]string{dids[0]: journalRevision, dids[1]: journalRevision}, completedRepos(t, m, job.ID))
	requireCountersMatchKeys(t, m, job.ID)
	m.mu.Lock()
	running = m.data.Jobs[job.ID]
	running.State = Running
	m.data.Jobs[job.ID] = running
	m.mu.Unlock()
	for _, did := range dids[2:] {
		retry, err := m.GetRepositoryRetry(job.ID, did)
		require.NoError(t, err)
		require.Equal(t, RepositoryRetryInFlight, retry.State, "%s is redone", did)
		require.NoError(t, m.CheckpointRepositoryAcquisition(job.ID, did, journalRevision, journalRevision, "", 1))
	}
	finished := mustGetJob(t, m, job.ID)
	require.Equal(t, repositories, finished.CompletedRepos)
	require.Equal(t, repositories, finished.Evidence.Scanned, "no repository is counted twice")
	requireCountersMatchKeys(t, m, job.ID)
}

// Concurrent completions never expose disagreeing counters, and the counters end
// equal to the keys.
func TestConcurrentCompletionsKeepCountersExact(t *testing.T) {
	const workers, perWorker = 4, 25
	m, db := newManager(t, t.TempDir())
	defer requireClose(t, db)
	entries := map[string]string{}
	for i := range workers * perWorker {
		entries[scaleDID(i+1)] = journalRevision
	}
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, entries)
	defer requireStopped(t, worker)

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
			if err != nil || current.Evidence.Scanned != current.CompletedRepos || current.CompletedRepos < previous {
				t.Errorf("inconsistent job: err %v, scanned %d, completed %d after %d", err, current.Evidence.Scanned, current.CompletedRepos, previous)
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

	final := mustGetJob(t, m, job.ID)
	require.Equal(t, workers*perWorker, final.CompletedRepos)
	require.Equal(t, workers*perWorker, final.Evidence.Scanned)
	require.Equal(t, workers*perWorker, final.coveredRepos)
	requireCountersMatchKeys(t, m, job.ID)
}
