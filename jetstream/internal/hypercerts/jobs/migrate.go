package jobs

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/cockroachdb/pebble"
	"github.com/jcalabro/atmos"
)

// Before stateVersion 2, every job's completed repositories lived in the one
// job-state document, its frozen inventory in one JSON value under
// hypercerts/backfill-job-inventory/<job>, and completions were journaled under
// hypercerts/backfill-repo-done/ until the next document write.
// migrateLegacyState converts that layout to per-repository keys.
//
// It is restartable. The new keys are written first, in unsynced chunks; one
// final synced batch replaces the old layout and writes the new document. Until
// it commits the old state is untouched, so an earlier crash migrates again from
// the start. Each job clears its new key ranges first, so an interrupted
// attempt leaves nothing behind. The old inventory key has no "/" after the job
// ID, so it never falls in a job's new range.
const (
	legacyJournalPrefix = "hypercerts/backfill-repo-done/"

	migrationBatchSize = 5000
)

func legacyInventoryKey(jobID string) []byte { return []byte(inventoryKeyPrefix + jobID) }

func legacyJournalKey(jobID, did string) []byte {
	return []byte(legacyJournalPrefix + jobID + "/" + base64.RawURLEncoding.EncodeToString([]byte(did)))
}

// legacyJobProgress is what the old document stored per job beyond today's fields.
type legacyJobProgress struct {
	CompletedRepos  map[string]string    `json:"completedRepos"`
	Cursor          string               `json:"cursor"`
	EnumeratedRepos int                  `json:"enumeratedRepos"`
	TotalRepos      int                  `json:"totalRepos"`
	TotalReposKnown bool                 `json:"totalReposKnown"`
	LastProgressAt  *time.Time           `json:"lastProgressAt,omitempty"`
	Evidence        *AcquisitionEvidence `json:"acquisitionEvidence,omitempty"`
}

type legacyDocument struct {
	Jobs map[string]legacyJobProgress `json:"jobs"`
}

// repositoryCompletion is one row of the old completion journal. Records is nil
// for the legacy unattributed checkpoint.
type repositoryCompletion struct {
	JobID             string    `json:"jobId"`
	DID               string    `json:"did"`
	ListedRevision    string    `json:"listedRevision"`
	CompletedRevision string    `json:"completedRevision"`
	Generation        uint64    `json:"generation"`
	Records           *int      `json:"records"`
	Cursor            string    `json:"cursor"`
	At                time.Time `json:"at"`
}

func validRepositoryCompletion(completion repositoryCompletion) bool {
	if completion.JobID == "" || completion.At.IsZero() || completion.Records != nil && *completion.Records < 0 {
		return false
	}
	if _, err := atmos.ParseDID(completion.DID); err != nil {
		return false
	}
	listed, err := atmos.ParseTID(completion.ListedRevision)
	if err != nil {
		return false
	}
	completed, err := atmos.ParseTID(completion.CompletedRevision)
	return err == nil && completed.Integer() >= listed.Integer()
}

func migrateLegacyState(db *store.Store) error {
	started := time.Now()
	raw, found, err := readStateDocumentBytes(db)
	if err != nil || !found {
		return err
	}
	doc, legacy, err := decodeLegacyDocument(raw)
	if err != nil {
		return err
	}
	// raw is not used again, so it can be collected during the conversion.
	journalByJob, journalRowCount, err := readLegacyJournal(db)
	if err != nil {
		return err
	}
	ids := make([]string, 0, len(doc.Jobs))
	for id := range doc.Jobs {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	slog.Default().Info("migrating Hypercerts backfill job state to per-repository keys", "jobs", len(ids), "journal_rows", journalRowCount)
	// Fold the journal, compute counters and validate in memory before writing
	// anything: state Open would refuse must fail closed with the old state
	// untouched, not be converted and then refused.
	if err := foldLegacyJobs(db, doc, legacy.Jobs, journalByJob, ids); err != nil {
		return err
	}
	if err := validateMigratedState(doc); err != nil {
		return err
	}
	inventoryRepos, completedRepos, err := writeMigratedJobs(db, doc, legacy.Jobs, ids)
	if err != nil {
		return err
	}
	if err := commitMigratedState(db, doc); err != nil {
		return err
	}
	slog.Default().Info("migrated Hypercerts backfill job state to per-repository keys",
		"jobs", len(doc.Jobs), "inventory_repositories", inventoryRepos, "completed_repositories", completedRepos,
		"journal_rows", journalRowCount, "elapsed", time.Since(started))
	return nil
}

// decodeLegacyDocument decodes the job document as readPersistedData does, so a
// map the old document omitted is empty; only an explicit null is refused.
func decodeLegacyDocument(raw []byte) (data, legacyDocument, error) {
	doc := emptyData()
	doc.Version = 0
	if err := json.Unmarshal(raw, &doc); err != nil {
		return data{}, legacyDocument{}, err
	}
	if doc.Sources == nil || doc.Jobs == nil {
		return data{}, legacyDocument{}, errors.New("invalid persisted job state")
	}
	var legacy legacyDocument
	if err := json.Unmarshal(raw, &legacy); err != nil {
		return data{}, legacyDocument{}, err
	}
	return doc, legacy, nil
}

// foldLegacyJobs replaces each of doc's jobs, in place, with its migrated form.
// It writes nothing.
func foldLegacyJobs(db *store.Store, doc data, legacyJobs map[string]legacyJobProgress, journalByJob map[string][]repositoryCompletion, ids []string) error {
	for _, id := range ids {
		job := doc.Jobs[id]
		state, ok := legacyJobs[id]
		if !ok || job.ID != id || state.CompletedRepos == nil {
			return errors.New("invalid persisted job")
		}
		migrated, err := foldLegacyJob(db, job, state, journalByJob[id])
		if err != nil {
			return err
		}
		doc.Jobs[id] = migrated
	}
	return nil
}

// writeMigratedJobs writes each job's per-repository keys and returns the totals.
// It drops each job's legacy completions from legacyJobs once written, so their
// memory is released as the conversion proceeds.
func writeMigratedJobs(db *store.Store, doc data, legacyJobs map[string]legacyJobProgress, ids []string) (inventoryRepos, completedRepos int, err error) {
	for _, id := range ids {
		jobStarted := time.Now()
		migrated := doc.Jobs[id]
		if err := writeLegacyJobKeys(db, id, legacyJobs[id].CompletedRepos); err != nil {
			return 0, 0, err
		}
		delete(legacyJobs, id)
		inventoryRepos += migrated.inventoryRepos
		completedRepos += migrated.CompletedRepos
		slog.Default().Info("converted Hypercerts backfill job to per-repository keys",
			"job_id", id, "state", migrated.State, "inventory_repositories", migrated.inventoryRepos,
			"completed_repositories", migrated.CompletedRepos, "elapsed", time.Since(jobStarted))
	}
	return inventoryRepos, completedRepos, nil
}

// validateMigratedState applies Open's checks to the converted document, on a
// copy, so a state Open would refuse is never committed.
func validateMigratedState(doc data) error {
	check := doc.clone()
	for _, job := range check.Jobs {
		if !validJobProgress(job.progress()) {
			return errors.New("invalid persisted job progress")
		}
	}
	if err := restorePersistedData(&check); err != nil {
		return err
	}
	if err := restoreRecoveryJobs(&check); err != nil {
		return err
	}
	return resumePersistedJobs(check.Jobs)
}

func readStateDocumentBytes(db *store.Store) ([]byte, bool, error) {
	value, closer, err := db.Get([]byte(stateKey))
	if errors.Is(err, store.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = closer.Close() }()
	return slices.Clone(value), true, nil
}

// A malformed journal row fails the migration rather than being dropped, because
// it holds progress. It returns the rows by job, in checkpoint order, and their
// total count.
func readLegacyJournal(db *store.Store) (map[string][]repositoryCompletion, int, error) {
	prefix := []byte(legacyJournalPrefix)
	iter, err := db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: store.PrefixUpperBound(prefix)})
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = iter.Close() }()
	var completions []repositoryCompletion
	for iter.First(); iter.Valid(); iter.Next() {
		var completion repositoryCompletion
		if err := json.Unmarshal(iter.Value(), &completion); err != nil || !validRepositoryCompletion(completion) || !bytes.Equal(iter.Key(), legacyJournalKey(completion.JobID, completion.DID)) {
			return nil, 0, errors.New("invalid persisted repository completion")
		}
		completions = append(completions, completion)
	}
	if err := iter.Error(); err != nil {
		return nil, 0, err
	}
	slices.SortStableFunc(completions, func(a, b repositoryCompletion) int { return a.At.Compare(b.At) })
	byJob := map[string][]repositoryCompletion{}
	for _, completion := range completions {
		byJob[completion.JobID] = append(byJob[completion.JobID], completion)
	}
	return byJob, len(completions), nil
}

func readLegacyInventory(db *store.Store, jobID string) (map[string]string, bool, error) {
	value, closer, err := db.Get(legacyInventoryKey(jobID))
	if errors.Is(err, store.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = closer.Close() }()
	var inventory struct {
		Entries map[string]string `json:"entries"`
	}
	if err := json.Unmarshal(value, &inventory); err != nil || inventory.Entries == nil {
		return nil, true, errors.New("invalid persisted job inventory")
	}
	return inventory.Entries, true, nil
}

// foldLegacyJob writes nothing. A journal row is skipped for another acquisition
// generation, a listed revision that is no longer the inventory's, or an
// already-recorded revision, so replay is idempotent. It updates
// state.CompletedRepos in place.
func foldLegacyJob(db *store.Store, job Job, state legacyJobProgress, journal []repositoryCompletion) (Job, error) {
	inventory, inventoryFound, err := readLegacyInventory(db, job.ID)
	if err != nil {
		return Job{}, err
	}
	job.applyProgress(jobProgress{
		Cursor: state.Cursor, EnumeratedRepos: state.EnumeratedRepos, TotalRepos: state.TotalRepos, TotalReposKnown: state.TotalReposKnown,
		LastProgressAt: state.LastProgressAt, Evidence: state.Evidence,
	})
	completed := state.CompletedRepos
	for _, completion := range journal {
		if job.AcquisitionGeneration != completion.Generation || completedRevisionAtLeast(completed[completion.DID], completion.CompletedRevision) {
			continue
		}
		if inventory[completion.DID] != completion.ListedRevision {
			continue
		}
		_, alreadyCompleted := completed[completion.DID]
		completed[completion.DID] = completion.CompletedRevision
		applyCompletion(&job, completion.Cursor, completion.At, completion.Records, alreadyCompleted)
	}
	job.inventoryPresent = inventoryFound
	job.inventoryRepos = len(inventory)
	job.CompletedRepos = len(completed)
	for did, listed := range inventory {
		if completedRevisionAtLeast(completed[did], listed) {
			job.coveredRepos++
		}
	}
	return job, nil
}

func writeLegacyJobKeys(db *store.Store, jobID string, completed map[string]string) error {
	inventory, _, err := readLegacyInventory(db, jobID)
	if err != nil {
		return err
	}
	if err := clearJobKeyRanges(db, jobID); err != nil {
		return err
	}
	if err := writeMigratedKeys(db, inventoryEntryKey, jobID, inventory); err != nil {
		return err
	}
	return writeMigratedKeys(db, completedEntryKey, jobID, completed)
}

func clearJobKeyRanges(db *store.Store, jobID string) error {
	batch := db.NewBatch()
	defer func() { _ = batch.Close() }()
	for _, prefix := range [][]byte{inventoryJobPrefix(jobID), completedJobPrefix(jobID)} {
		if err := batch.DeleteRange(prefix, store.PrefixUpperBound(prefix), nil); err != nil {
			return err
		}
	}
	return db.Commit(batch, pebble.NoSync)
}

// The chunks are unsynced; the final synced batch in commitMigratedState makes
// them durable too, because they share the write-ahead log.
func writeMigratedKeys(db *store.Store, key func(jobID, did string) []byte, jobID string, entries map[string]string) error {
	batch := db.NewBatch()
	defer func() { _ = batch.Close() }()
	pending := 0
	for did, revision := range entries {
		if err := batch.Set(key(jobID, did), []byte(revision), nil); err != nil {
			return err
		}
		pending++
		if pending < migrationBatchSize {
			continue
		}
		if err := db.Commit(batch, pebble.NoSync); err != nil {
			return err
		}
		batch.Reset()
		pending = 0
	}
	if pending == 0 {
		return nil
	}
	return db.Commit(batch, pebble.NoSync)
}

// commitMigratedState is the commit point: one synced batch.
func commitMigratedState(db *store.Store, doc data) error {
	batch := db.NewBatch()
	defer func() { _ = batch.Close() }()
	doc.Version = stateVersion
	encoded, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	if err := batch.Set([]byte(stateKey), encoded, nil); err != nil {
		return err
	}
	for _, job := range doc.Jobs {
		if err := stageProgress(batch, job); err != nil {
			return err
		}
	}
	if err := stageLegacyInventoryDeletes(db, batch); err != nil {
		return err
	}
	journal := []byte(legacyJournalPrefix)
	if err := batch.DeleteRange(journal, store.PrefixUpperBound(journal), nil); err != nil {
		return err
	}
	return db.Commit(batch, store.SyncWrites)
}

// Old inventory values are keys directly under the prefix, with no "/" after it.
func stageLegacyInventoryDeletes(db *store.Store, batch *pebble.Batch) error {
	prefix := []byte(inventoryKeyPrefix)
	iter, err := db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: store.PrefixUpperBound(prefix)})
	if err != nil {
		return err
	}
	defer func() { _ = iter.Close() }()
	for iter.First(); iter.Valid(); iter.Next() {
		if bytes.IndexByte(iter.Key()[len(prefix):], '/') >= 0 {
			continue
		}
		if err := batch.Delete(slices.Clone(iter.Key()), nil); err != nil {
			return err
		}
	}
	return iter.Error()
}
