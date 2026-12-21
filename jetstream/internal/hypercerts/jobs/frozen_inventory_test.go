package jobs

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFailedRetryReplacesFrozenInventory(t *testing.T) {
	const did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	const oldRevision = "3l3qo2vutsw2b"
	const newRevision = "3l3qo2vutsw2c"
	m, db := newManager(t, t.TempDir())
	defer db.Close()
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{did: oldRevision})
	_, err = m.BeginRepositoryAttempt(job.ID, did)
	require.NoError(t, err)
	_, err = m.RecordRepositoryFailure(job.ID, did, RepositoryRetryFailure{Category: RepositoryFailureUnknown, Stage: RepositoryFailureGetRepoRequest}, nil, nil)
	require.NoError(t, err)
	worker.finishAs(t, m, job.ID, &InputError{Code: "invalid_repository"}, Failed)
	require.Equal(t, map[string]string{did: oldRevision}, inventoryEntries(t, m, job.ID))

	require.NoError(t, m.Retry(job.ID))
	require.Empty(t, inventoryEntries(t, m, job.ID), "an explicit retry discards the frozen inventory in the same write")
	worker, _ = startRepositoryWorker(t, m, job.ID, map[string]string{did: newRevision})
	defer worker.stop()
	ready, err := m.GetRepositoryRetry(job.ID, did)
	require.NoError(t, err)
	require.Equal(t, newRevision, ready.ListedRevision, "the refreshed listing replaces the discarded one")
	_, err = m.BeginRepositoryAttempt(job.ID, did)
	require.NoError(t, err)
	require.ErrorIs(t, m.CheckpointRepository(job.ID, did, oldRevision, newRevision, ""), ErrConflict, "a stale listed revision is not accepted")
	require.NoError(t, m.CheckpointRepository(job.ID, did, newRevision, newRevision, ""))
}
