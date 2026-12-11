package jobs

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"testing"

	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"
)

const strictDataDir = "/data"

func newStrictFS(t *testing.T) *vfs.MemFS {
	t.Helper()
	fs := vfs.NewStrictMem()
	require.NoError(t, fs.MkdirAll(strictDataDir, 0o755))
	root, err := fs.OpenDir("/")
	require.NoError(t, err)
	require.NoError(t, root.Sync())
	require.NoError(t, root.Close())
	return fs
}

// powerLoss closes db and drops everything not synced, as a power cut would.
func powerLoss(t *testing.T, fs *vfs.MemFS, db *store.Store) {
	t.Helper()
	fs.SetIgnoreSyncs(true)
	require.NoError(t, db.Close())
	fs.ResetToSyncedState()
	fs.SetIgnoreSyncs(false)
}

func openStrictStore(t *testing.T, fs *vfs.MemFS, opts ...store.Option) *store.Store {
	t.Helper()
	db, err := store.Open(strictDataDir, nil, append([]store.Option{store.WithFS(fs)}, opts...)...)
	require.NoError(t, err)
	return db
}

func openStrictManager(db *store.Store) (*Manager, error) {
	policy, err := selection.Open(db, []string{"app.bsky.feed.post"})
	if err != nil {
		return nil, err
	}
	return Open(db, policy)
}

const interruptedMigrationRepositories = 2*migrationBatchSize + 17

var errInjectedMigrationWrite = errors.New("injected migration write failure")

type interruptedMigration struct {
	fault     func(id string) *store.KeyPrefixFault
	converted bool
}

// The conversion writes its keys unsynced and replaces the old layout in one
// synced batch. Interrupted before that batch, by a failed write or a power cut,
// it must leave the old state intact and convert correctly on the next start.
// Interrupted right after it, the synced batch has flushed the unsynced chunks
// too.
func TestInterruptedMigrationCompletesOnNextStart(t *testing.T) {
	for name, c := range map[string]interruptedMigration{
		// Ordinal 1 on a prefix is the batch that clears the range, so the chunks
		// of completed keys are ordinals 2, 3 and 4.
		"first chunk of completed keys": {func(id string) *store.KeyPrefixFault {
			return &store.KeyPrefixFault{Prefix: completedJobPrefix(id), Op: store.WriteOpBatchCommit, Ordinal: 2, Err: errInjectedMigrationWrite}
		}, false},
		"last chunk of completed keys": {func(id string) *store.KeyPrefixFault {
			return &store.KeyPrefixFault{Prefix: completedJobPrefix(id), Op: store.WriteOpBatchCommit, Ordinal: 4, Err: errInjectedMigrationWrite}
		}, false},
		"chunk of inventory keys": {func(id string) *store.KeyPrefixFault {
			return &store.KeyPrefixFault{Prefix: inventoryJobPrefix(id), Op: store.WriteOpBatchCommit, Ordinal: 2, Err: errInjectedMigrationWrite}
		}, false},
		"final job state and key swap": {func(string) *store.KeyPrefixFault {
			return &store.KeyPrefixFault{Prefix: []byte(stateKey), Op: store.WriteOpBatchCommit, Ordinal: 1, Err: errInjectedMigrationWrite}
		}, false},
		"right after the final batch": {func(string) *store.KeyPrefixFault {
			// The first state-document commit is the conversion's, the second is
			// Open's own save after it.
			return &store.KeyPrefixFault{Prefix: []byte(stateKey), Op: store.WriteOpBatchCommit, Ordinal: 2, Err: errInjectedMigrationWrite}
		}, true},
	} {
		for _, powerCut := range []bool{false, true} {
			mode := "restart"
			if powerCut {
				mode = "power loss"
			}
			t.Run(name+"/"+mode, func(t *testing.T) { requireInterruptedMigrationRecovers(t, c, powerCut) })
		}
	}
}

func requireInterruptedMigrationRecovers(t *testing.T, c interruptedMigration, powerCut bool) {
	if powerCut && runtime.GOOS == "darwin" {
		t.Skip("store.SyncWrites intentionally maps to pebble.NoSync on darwin")
	}
	fs := newStrictFS(t)
	crash := func(db *store.Store) {
		if powerCut {
			powerLoss(t, fs, db) // only synced writes survive
			return
		}
		require.NoError(t, db.Close())
	}
	db := openStrictStore(t, fs)
	m, err := openStrictManager(db)
	require.NoError(t, err)
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{})
	listed := make(map[string]string, interruptedMigrationRepositories)
	for i := range interruptedMigrationRepositories {
		listed[fmt.Sprintf("did:web:repo%05d.example", i)] = journalRevision
	}
	require.NoError(t, m.CheckpointInventory(job.ID, "", listed, true))
	primeCompletedRepos(t, m, job.ID, listed)
	require.ErrorIs(t, worker.stop(), context.Canceled)
	writeLegacyLayout(t, m, db)
	crash(db)

	db = openStrictStore(t, fs, store.WithFaultInjector(c.fault(job.ID)))
	_, err = openStrictManager(db)
	require.ErrorIs(t, err, errInjectedMigrationWrite)
	crash(db)

	db = openStrictStore(t, fs)
	document, _, err := readPersistedData(db)
	require.NoError(t, err)
	if c.converted {
		require.Equal(t, stateVersion, document.Version, "the synced batch survived")
		require.Zero(t, legacyInventoryValues(t, db))
		require.Len(t, keyedEntries(t, db, completedJobPrefix(job.ID)), interruptedMigrationRepositories, "the unsynced chunks became durable with it")
		require.Len(t, keyedEntries(t, db, inventoryJobPrefix(job.ID)), interruptedMigrationRepositories)
	} else {
		require.Zero(t, document.Version, "the old state is intact")
		require.Equal(t, 1, legacyInventoryValues(t, db))
		// Leftovers of an older attempt must not leak either.
		require.NoError(t, db.Set(completedEntryKey(job.ID, "did:web:leftover.example"), []byte(journalRevision), store.SyncWrites))
		require.NoError(t, db.Set(inventoryEntryKey(job.ID, "did:web:leftover.example"), []byte(journalRevision), store.SyncWrites))
	}
	m, err = openStrictManager(db)
	require.NoError(t, err)
	require.Equal(t, interruptedMigrationRepositories, mustGetJob(t, m, job.ID).CompletedRepos)
	require.Equal(t, listed, completedRepos(t, m, job.ID))
	require.Equal(t, listed, inventoryEntries(t, m, job.ID))
	requireCountersMatchKeys(t, m, job.ID)
	diagnostics, err := m.DiagnosticSnapshots([]string{job.ID})
	require.NoError(t, err)
	require.Zero(t, *diagnostics[0].Diagnostics.UnresolvedRepos)
	require.Zero(t, legacyInventoryValues(t, db))
	require.NoError(t, db.Close())
}
