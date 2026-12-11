package jobs

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/stretchr/testify/require"
)

const (
	journalDIDA     = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	journalDIDB     = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"
	journalRevision = "3l3qo2vutsw2b"
)

// writeLegacyLayout rewrites the durable state into the old layout: completed
// repositories and progress in the job document, one JSON inventory value per
// job, no progress records. Reopen the store to migrate; the manager is stale.
func writeLegacyLayout(t *testing.T, m *Manager, db *store.Store) {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	encoded, err := json.Marshal(m.data)
	require.NoError(t, err)
	var doc map[string]any
	require.NoError(t, json.Unmarshal(encoded, &doc))
	delete(doc, "version")
	jobs := doc["jobs"].(map[string]any)
	batch := db.NewBatch()
	defer func() { require.NoError(t, batch.Close()) }()
	for id, job := range m.data.Jobs {
		raw := jobs[id].(map[string]any)
		raw["completedRepos"] = completedRepos(t, m, id)
		raw["cursor"] = job.Cursor
		raw["enumeratedRepos"] = job.EnumeratedRepos
		raw["totalRepos"] = job.TotalRepos
		raw["totalReposKnown"] = job.TotalReposKnown
		if job.LastProgressAt != nil {
			raw["lastProgressAt"] = job.LastProgressAt
		}
		if job.Evidence != nil {
			raw["acquisitionEvidence"] = job.Evidence
		}
		if job.inventoryPresent {
			blob, err := json.Marshal(map[string]any{"entries": inventoryEntries(t, m, id)})
			require.NoError(t, err)
			require.NoError(t, batch.Set(legacyInventoryKey(id), blob, nil))
		}
		for _, prefix := range [][]byte{inventoryJobPrefix(id), completedJobPrefix(id)} {
			require.NoError(t, batch.DeleteRange(prefix, store.PrefixUpperBound(prefix), nil))
		}
		require.NoError(t, batch.Delete(progressKey(id), nil))
	}
	encoded, err = json.Marshal(doc)
	require.NoError(t, err)
	require.NoError(t, batch.Set([]byte(stateKey), encoded, nil))
	require.NoError(t, db.Commit(batch, store.SyncWrites))
}

func writeLegacyJournalRow(t *testing.T, db *store.Store, completion repositoryCompletion) {
	t.Helper()
	encoded, err := json.Marshal(completion)
	require.NoError(t, err)
	require.NoError(t, db.Set(legacyJournalKey(completion.JobID, completion.DID), encoded, store.SyncWrites))
}

func journalRow(jobID, did string, generation uint64, records int) repositoryCompletion {
	return repositoryCompletion{JobID: jobID, DID: did, ListedRevision: journalRevision, CompletedRevision: journalRevision, Generation: generation, Records: &records, At: time.Now().UTC()}
}

// edit gets the job's acquisition generation, which journal rows must carry to
// be applied.
func editLegacyStore(t *testing.T, dir, jobID string, edit func(db *store.Store, generation uint64)) {
	t.Helper()
	db, err := store.Open(dir, nil)
	require.NoError(t, err)
	document, _, err := readPersistedData(db)
	require.NoError(t, err)
	edit(db, document.Jobs[jobID].AcquisitionGeneration)
	require.NoError(t, db.Close())
}

func journalRows(t *testing.T, db *store.Store) int {
	t.Helper()
	return len(keyedEntries(t, db, []byte(legacyJournalPrefix)))
}

func legacyInventoryValues(t *testing.T, db *store.Store) int {
	t.Helper()
	count := 0
	for key := range keyedEntries(t, db, []byte(inventoryKeyPrefix)) {
		if !strings.Contains(key, "/") {
			count++
		}
	}
	return count
}

// migratedSnapshot is everything an operator can observe about one job.
type migratedSnapshot struct {
	Job         Job
	Completed   map[string]string
	Inventory   map[string]string
	Diagnostics JobDiagnosticSnapshot
}

func snapshotJob(t *testing.T, m *Manager, id string) migratedSnapshot {
	t.Helper()
	job, err := m.Get(id)
	require.NoError(t, err)
	diagnostics, err := m.DiagnosticSnapshots([]string{id})
	require.NoError(t, err)
	return migratedSnapshot{Job: job, Completed: completedRepos(t, m, id), Inventory: inventoryEntries(t, m, id), Diagnostics: diagnostics[0]}
}

// checkpointRepositoryForTest flushes, so the committed state reflects it.
func checkpointRepositoryForTest(t *testing.T, m *Manager, jobID, did string, records int) {
	t.Helper()
	_, err := m.BeginRepositoryAttempt(jobID, did)
	require.NoError(t, err)
	require.NoError(t, m.CheckpointRepositoryAcquisition(jobID, did, journalRevision, journalRevision, "", records))
	require.NoError(t, m.flushCompletions())
}

// seedLegacyJob leaves the store closed with the legacy layout on disk.
func seedLegacyJob(t *testing.T, dir string, completed int) (id string, before migratedSnapshot) {
	t.Helper()
	m, db := newManager(t, dir)
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	entries := map[string]string{journalDIDA: journalRevision, journalDIDB: journalRevision}
	worker, _ := startRepositoryWorker(t, m, job.ID, entries)
	if completed >= 1 {
		checkpointRepositoryForTest(t, m, job.ID, journalDIDB, 3)
	}
	if completed >= 2 {
		checkpointRepositoryForTest(t, m, job.ID, journalDIDA, 0)
	}
	before = snapshotJob(t, m, job.ID)
	require.ErrorIs(t, worker.stop(), context.Canceled)
	before.Job = mustGetJob(t, m, job.ID)
	writeLegacyLayout(t, m, db)
	require.NoError(t, db.Close())
	return job.ID, before
}

func TestMigrationMovesLegacyStateToPerRepositoryKeys(t *testing.T) {
	dir := t.TempDir()
	id, before := seedLegacyJob(t, dir, 2)

	m, db := newManager(t, dir)
	after := snapshotJob(t, m, id)
	require.Equal(t, Pending, after.Job.State, "a job that was running resumes as pending")
	before.Job.State = Pending
	before.Diagnostics.Job.State = Pending
	before.Diagnostics.Diagnostics.Execution = after.Diagnostics.Diagnostics.Execution
	require.Equal(t, before, after, "job state, repositories, evidence, progress and diagnostics survive the migration")
	require.Equal(t, 2, after.Job.CompletedRepos)
	require.Equal(t, map[string]string{journalDIDA: journalRevision, journalDIDB: journalRevision}, after.Completed)
	require.Zero(t, legacyInventoryValues(t, db), "the old inventory values are removed")
	document, found, err := readPersistedData(db)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, stateVersion, document.Version)
	require.NoError(t, db.Close())

	m, db = newManager(t, dir)
	defer requireClose(t, db)
	require.Equal(t, after, snapshotJob(t, m, id), "reopening the migrated state changes nothing")
}

func TestMigrationFoldsCompletionJournalOnce(t *testing.T) {
	dir := t.TempDir()
	id, _ := seedLegacyJob(t, dir, 0)
	start := time.Now().UTC()
	editLegacyStore(t, dir, id, func(db *store.Store, generation uint64) {
		// Journaled against key order: replay follows checkpoint order.
		b := journalRow(id, journalDIDB, generation, 3)
		b.Cursor, b.At = "b", start
		a := journalRow(id, journalDIDA, generation, 0)
		a.Cursor, a.At = "a", start.Add(time.Second)
		writeLegacyJournalRow(t, db, b)
		writeLegacyJournalRow(t, db, a)
	})

	m, db := newManager(t, dir)
	defer requireClose(t, db)
	folded := snapshotJob(t, m, id)
	require.Equal(t, map[string]string{journalDIDA: journalRevision, journalDIDB: journalRevision}, folded.Completed)
	require.Equal(t, 2, folded.Job.CompletedRepos)
	require.Equal(t, 2, folded.Job.Evidence.Scanned, "evidence is counted once per repository")
	require.Equal(t, 1, folded.Job.Evidence.NoMatch)
	require.Equal(t, 1, folded.Job.Evidence.Matching)
	require.Equal(t, 3, folded.Job.Evidence.AttributableRecords)
	require.Equal(t, "a", folded.Job.Cursor, "the last checkpoint sets the cursor")
	require.Equal(t, start.Add(time.Second), *folded.Job.LastProgressAt)
	require.Equal(t, 2, folded.Diagnostics.CompletedRepos)
	require.Zero(t, *folded.Diagnostics.Diagnostics.UnresolvedRepos)
	require.Zero(t, journalRows(t, db), "the journal is removed")
	retry, err := m.GetRepositoryRetry(id, journalDIDA)
	require.NoError(t, err)
	require.Equal(t, RepositoryRetryComplete, retry.State)
}

// Rows the old replay skipped are skipped, and still removed with the journal.
func TestMigrationIgnoresStaleJournalRows(t *testing.T) {
	const newerRevision = "3l3qo2vutsw2c"
	newer := repositoryCompletion{DID: journalDIDB, ListedRevision: journalRevision, CompletedRevision: newerRevision}
	for name, c := range map[string]struct {
		completed int                  // repositories already completed in the legacy document: DID B first
		listing   map[string]string    // replaces the legacy inventory when set
		row       repositoryCompletion // Generation 0 means the job's own
		want      map[string]string
		scanned   int
	}{
		"same revision as a completed repository": {1, nil, journalRow("", journalDIDB, 0, 1), map[string]string{journalDIDB: journalRevision}, 1},
		"other generation":                        {0, nil, journalRow("", journalDIDA, 99, 1), map[string]string{}, 0},
		"replaced listing": {0, map[string]string{journalDIDA: newerRevision, journalDIDB: journalRevision},
			journalRow("", journalDIDA, 0, 1), map[string]string{}, 0},
		"newer revision of a completed repository": {1, nil, newer, map[string]string{journalDIDB: newerRevision}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			id, _ := seedLegacyJob(t, dir, c.completed)
			editLegacyStore(t, dir, id, func(db *store.Store, generation uint64) {
				if c.listing != nil {
					blob, err := json.Marshal(map[string]any{"entries": c.listing})
					require.NoError(t, err)
					require.NoError(t, db.Set(legacyInventoryKey(id), blob, store.SyncWrites))
				}
				row := c.row
				row.JobID, row.At = id, time.Now().UTC()
				if one := 1; row.Records == nil {
					row.Records = &one
				}
				if row.Generation == 0 {
					row.Generation = generation
				}
				writeLegacyJournalRow(t, db, row)
			})
			m, db := newManager(t, dir)
			defer requireClose(t, db)
			require.Equal(t, c.want, completedRepos(t, m, id))
			job := mustGetJob(t, m, id)
			require.Equal(t, len(c.want), job.CompletedRepos)
			require.Equal(t, c.scanned, job.Evidence.Scanned, "an ignored or repeated row counts no evidence")
			require.Zero(t, journalRows(t, db))
		})
	}
}

func TestMigrationKeepsUnknownEvidenceWithoutInventory(t *testing.T) {
	dir := t.TempDir()
	m, db := newManager(t, dir)
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	m.mu.Lock()
	stored := m.data.Jobs[job.ID]
	stored.Evidence = nil
	stored.State = Complete
	stored.TotalRepos, stored.TotalReposKnown = 3, true
	m.data.Jobs[job.ID] = stored
	m.mu.Unlock()
	primeCompletedRepos(t, m, job.ID, map[string]string{"did:plc:old": "revision"})
	writeLegacyLayout(t, m, db)
	require.NoError(t, db.Close())

	m, db = newManager(t, dir)
	defer requireClose(t, db)
	old := mustGetJob(t, m, job.ID)
	require.Nil(t, old.Evidence, "a job saved without attribution keeps unknown evidence")
	require.Equal(t, 1, old.CompletedRepos)
	require.Equal(t, 3, old.TotalRepos)
	require.Equal(t, map[string]string{"did:plc:old": "revision"}, completedRepos(t, m, job.ID))
	require.Empty(t, inventoryEntries(t, m, job.ID))
	diagnostics, err := m.DiagnosticSnapshots([]string{job.ID})
	require.NoError(t, err)
	require.Nil(t, diagnostics[0].Diagnostics.UnresolvedRepos, "a job with no stored inventory reports no unresolved count")
}

func dumpKeyspace(t *testing.T, db *store.Store) map[string]string {
	t.Helper()
	iter, err := db.NewIter(nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, iter.Close()) }()
	out := map[string]string{}
	for ok := iter.First(); ok; ok = iter.Next() {
		out[string(iter.Key())] = string(iter.Value())
	}
	require.NoError(t, iter.Error())
	return out
}

// requireOpenRefusedUnchanged requires Open to fail with wantErr and leave every
// key as it was. The store holds one legacy inventory value and one journal row.
func requireOpenRefusedUnchanged(t *testing.T, dir, wantErr string) {
	t.Helper()
	db, err := store.Open(dir, nil)
	require.NoError(t, err)
	defer requireClose(t, db)
	policy, err := selection.Open(db, []string{"app.bsky.feed.post"})
	require.NoError(t, err)
	before := dumpKeyspace(t, db)
	_, err = Open(db, policy)
	require.ErrorContains(t, err, wantErr)
	require.Equal(t, before, dumpKeyspace(t, db), "a refused conversion leaves every key as it was")
	require.Equal(t, 1, legacyInventoryValues(t, db))
	require.Equal(t, 1, journalRows(t, db))
	document, _, err := readPersistedData(db)
	require.NoError(t, err)
	require.Zero(t, document.Version)
}

func TestMigrationCorruptJournalRowFailsOpenWithoutRewriting(t *testing.T) {
	for name, row := range map[string]func(jobID string) (key []byte, value []byte){
		"undecodable": func(jobID string) ([]byte, []byte) { return legacyJournalKey(jobID, journalDIDA), []byte("{") },
		"key_mismatch": func(jobID string) ([]byte, []byte) {
			encoded, err := json.Marshal(journalRow(jobID, journalDIDB, 1, 1))
			require.NoError(t, err)
			return legacyJournalKey(jobID, journalDIDA), encoded
		},
		"revision_behind_listing": func(jobID string) ([]byte, []byte) {
			behind := journalRow(jobID, journalDIDA, 1, 0)
			behind.ListedRevision = "3l3qo2vutsw2c"
			encoded, err := json.Marshal(behind)
			require.NoError(t, err)
			return legacyJournalKey(jobID, journalDIDA), encoded
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			id, _ := seedLegacyJob(t, dir, 1)
			editLegacyStore(t, dir, id, func(db *store.Store, _ uint64) {
				key, value := row(id)
				require.NoError(t, db.Set(key, value, store.SyncWrites))
			})
			requireOpenRefusedUnchanged(t, dir, "invalid persisted repository completion")
		})
	}
}

// Two active recovery jobs owning one DID are a state the current code refuses
// to open; a legacy store holding them is refused as it is, not converted first.
func TestMigrationOfInvalidLegacyStateFailsClosedWithoutWriting(t *testing.T) {
	dir := t.TempDir()
	m, db := newManager(t, dir)
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	worker, _ := startRepositoryWorker(t, m, job.ID, map[string]string{journalDIDA: journalRevision, journalDIDB: journalRevision})
	checkpointRepositoryForTest(t, m, job.ID, journalDIDA, 1)
	require.ErrorIs(t, worker.stop(), context.Canceled)
	first := seedRecoveryJob(t, m, []string{recoveryDID1})
	m.mu.Lock()
	duplicate := m.data.Jobs[first.ID]
	duplicate.ID = "duplicate"
	m.data.Jobs[duplicate.ID] = duplicate
	generation := m.data.Jobs[job.ID].AcquisitionGeneration
	m.mu.Unlock()
	writeLegacyLayout(t, m, db)
	writeLegacyJournalRow(t, db, journalRow(job.ID, journalDIDB, generation, 2))
	require.NoError(t, db.Close())

	requireOpenRefusedUnchanged(t, dir, "ambiguous")
}

// readPersistedData accepts a legacy document that omits its maps, so the
// conversion must too; an explicit null is still refused.
func TestMigrationLegacyDocumentMaps(t *testing.T) {
	for name, c := range map[string]struct{ document, wantErr string }{
		"no maps":      {`{}`, ""},
		"no jobs":      {`{"initialized":true,"sources":{}}`, ""},
		"no sources":   {`{"initialized":true,"jobs":{}}`, ""},
		"null sources": {`{"sources":null,"jobs":{}}`, "invalid persisted job state"},
	} {
		t.Run(name, func(t *testing.T) {
			db, err := store.Open(t.TempDir(), nil)
			require.NoError(t, err)
			defer requireClose(t, db)
			policy, err := selection.Open(db, []string{"app.bsky.feed.post"})
			require.NoError(t, err)
			require.NoError(t, db.Set([]byte(stateKey), []byte(c.document), store.SyncWrites))

			m, err := Open(db, policy)
			if c.wantErr != "" {
				require.ErrorContains(t, err, c.wantErr)
				return
			}
			require.NoError(t, err)
			require.Empty(t, m.data.Jobs)
			persisted, _, err := readPersistedData(db)
			require.NoError(t, err)
			require.Equal(t, stateVersion, persisted.Version)
		})
	}
}

// journal_rows in the migration log is the row total, not the job count.
func TestReadLegacyJournalCountsRows(t *testing.T) {
	db, err := store.Open(t.TempDir(), nil)
	require.NoError(t, err)
	defer requireClose(t, db)
	writeLegacyJournalRow(t, db, journalRow("job1", journalDIDA, 1, 0))
	writeLegacyJournalRow(t, db, journalRow("job1", journalDIDB, 1, 0))
	writeLegacyJournalRow(t, db, journalRow("job2", journalDIDA, 1, 0))

	byJob, rows, err := readLegacyJournal(db)
	require.NoError(t, err)
	require.Equal(t, 3, rows)
	require.Len(t, byJob, 2)
	require.Len(t, byJob["job1"], 2)
}

// The conversion validates journal rows by key, so a changed key encoding would
// reject rows the previous release wrote. This pins it to a literal from that
// release.
func TestLegacyJournalKeyMatchesPreviousRelease(t *testing.T) {
	require.Equal(t, "hypercerts/backfill-repo-done/job1/ZGlkOnBsYzphYWE", string(legacyJournalKey("job1", "did:plc:aaa")))
}

// A document written by a newer Jetstream is refused before it is decoded, since
// reading could drop fields the next save would overwrite; no key changes.
func TestOpenRefusesStateWrittenByANewerJetstream(t *testing.T) {
	for name, document := range map[string]string{
		"extra field":   `{"version":3,"initialized":true,"sources":{},"jobs":{},"futureField":[1]}`,
		"changed shape": `{"version":3,"sources":[],"jobs":"a different layout"}`,
	} {
		t.Run(name, func(t *testing.T) {
			db, err := store.Open(t.TempDir(), nil)
			require.NoError(t, err)
			defer requireClose(t, db)
			policy, err := selection.Open(db, []string{"app.bsky.feed.post"})
			require.NoError(t, err)
			require.NoError(t, db.Set([]byte(stateKey), []byte(document), store.SyncWrites))
			before := dumpKeyspace(t, db)

			_, err = Open(db, policy)
			require.ErrorContains(t, err, "version 3, written by a newer Jetstream")
			require.ErrorContains(t, err, "must not open it")
			require.ErrorContains(t, err, "restore the data directory from a backup")
			require.Equal(t, before, dumpKeyspace(t, db), "a refused Open writes nothing")
		})
	}
}
