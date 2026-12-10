package jobs

import (
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/stretchr/testify/require"
)

func scaleDID(i int) string { return fmt.Sprintf("did:plc:%024x", i) }

// requireClose is for defer: it fails the test on a close error.
func requireClose(tb testing.TB, closer io.Closer) {
	tb.Helper()
	require.NoError(tb, closer.Close())
}

// requireStopped is for defer: it fails the test unless the worker's Run ended by
// cancellation.
func requireStopped(t *testing.T, worker repositoryWorker) {
	t.Helper()
	require.ErrorIs(t, worker.stop(), context.Canceled)
}

func keyedEntries(t *testing.T, db kvReader, prefix []byte) map[string]string {
	t.Helper()
	iter, err := jobIter(db, prefix, "")
	require.NoError(t, err)
	defer func() { require.NoError(t, iter.Close()) }()
	out := map[string]string{}
	for ok := iter.First(); ok; ok = iter.Next() {
		out[string(iter.Key()[len(prefix):])] = string(iter.Value())
	}
	require.NoError(t, iter.Error())
	return out
}

func completedRepos(t *testing.T, m *Manager, id string) map[string]string {
	t.Helper()
	return keyedEntries(t, m.db, completedJobPrefix(id))
}

func inventoryEntries(t *testing.T, m *Manager, id string) map[string]string {
	t.Helper()
	return keyedEntries(t, m.db, inventoryJobPrefix(id))
}

// primeCompletedRepos replaces a job's completed repositories, keeping counters
// consistent with the keys.
func primeCompletedRepos(t *testing.T, m *Manager, id string, repos map[string]string) {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	job := m.data.Jobs[id]
	batch := m.db.NewBatch()
	defer func() { require.NoError(t, batch.Close()) }()
	prefix := completedJobPrefix(id)
	require.NoError(t, batch.DeleteRange(prefix, store.PrefixUpperBound(prefix), nil))
	job.CompletedRepos, job.coveredRepos = len(repos), 0
	for did, revision := range repos {
		require.NoError(t, batch.Set(completedEntryKey(id, did), []byte(revision), nil))
		if listed, found, err := readInventoryRevision(m.db, id, did); err != nil {
			require.NoError(t, err)
		} else if found && completedRevisionAtLeast(revision, listed) {
			job.coveredRepos++
		}
	}
	require.NoError(t, m.commitProgress(batch, job))
}

// readPersistedDataWithProgress reads the state Open restores: the document and
// each job's progress record.
func readPersistedDataWithProgress(db *store.Store) (data, bool, error) {
	persisted, found, err := readPersistedData(db)
	if err != nil || !found {
		return persisted, found, err
	}
	return persisted, true, loadJobProgress(db, &persisted)
}
