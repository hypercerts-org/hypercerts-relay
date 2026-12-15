package jobs

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"time"

	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/cockroachdb/pebble"
)

// Durable job state is split by how often it changes:
//
//	hypercerts/backfill-jobs                        job metadata for every job (small)
//	hypercerts/backfill-job-progress/<job>          counters and cursor that change per page or repository
//	hypercerts/backfill-job-inventory/<job>/<did>   listed revision of one frozen-inventory repository
//	hypercerts/backfill-job-completed/<job>/<did>   revision of one completed repository
//
// A page or completion writes a constant number of small keys. Job IDs are
// fixed-length hex, so <job>/ is an unambiguous prefix, and DIDs are stored
// verbatim, so a prefix scan returns them in strings.Compare order.
const (
	completedKeyPrefix = "hypercerts/backfill-job-completed/"
	progressKeyPrefix  = "hypercerts/backfill-job-progress/"

	// listReposPageSize is the largest page the atproto listRepos lexicon allows.
	listReposPageSize = 1000
	inventoryPageSize = 1000
)

func inventoryJobPrefix(jobID string) []byte {
	return []byte(inventoryKeyPrefix + jobID + "/")
}

func inventoryEntryKey(jobID, did string) []byte {
	return []byte(inventoryKeyPrefix + jobID + "/" + did)
}

func completedJobPrefix(jobID string) []byte {
	return []byte(completedKeyPrefix + jobID + "/")
}

func completedEntryKey(jobID, did string) []byte {
	return []byte(completedKeyPrefix + jobID + "/" + did)
}

func progressKey(jobID string) []byte {
	return []byte(progressKeyPrefix + jobID)
}

// jobProgress is the state that changes per page or completion. It has its own
// key, written in the same batch as the per-DID keys it counts.
type jobProgress struct {
	Cursor          string               `json:"cursor"`
	EnumeratedRepos int                  `json:"enumeratedRepos"`
	TotalRepos      int                  `json:"totalRepos"`
	TotalReposKnown bool                 `json:"totalReposKnown"`
	LastProgressAt  *time.Time           `json:"lastProgressAt,omitempty"`
	Evidence        *AcquisitionEvidence `json:"acquisitionEvidence,omitempty"`
	// CoveredRepos counts inventory entries whose completed revision is at least
	// the listed one. InventoryPresent tells an empty frozen inventory from none.
	CompletedRepos   int  `json:"completedRepos"`
	InventoryPresent bool `json:"inventoryPresent"`
	InventoryRepos   int  `json:"inventoryRepos"`
	CoveredRepos     int  `json:"coveredRepos"`
}

func (j Job) progress() jobProgress {
	return jobProgress{
		Cursor: j.Cursor, EnumeratedRepos: j.EnumeratedRepos, TotalRepos: j.TotalRepos, TotalReposKnown: j.TotalReposKnown,
		LastProgressAt: cloneTimePointer(j.LastProgressAt), Evidence: cloneEvidence(j.Evidence),
		CompletedRepos: j.CompletedRepos, InventoryPresent: j.inventoryPresent, InventoryRepos: j.inventoryRepos, CoveredRepos: j.coveredRepos,
	}
}

func (j *Job) applyProgress(p jobProgress) {
	j.Cursor, j.EnumeratedRepos, j.TotalRepos, j.TotalReposKnown = p.Cursor, p.EnumeratedRepos, p.TotalRepos, p.TotalReposKnown
	j.LastProgressAt, j.Evidence = p.LastProgressAt, p.Evidence
	j.CompletedRepos, j.inventoryPresent, j.inventoryRepos, j.coveredRepos = p.CompletedRepos, p.InventoryPresent, p.InventoryRepos, p.CoveredRepos
}

func cloneEvidence(evidence *AcquisitionEvidence) *AcquisitionEvidence {
	if evidence == nil {
		return nil
	}
	copied := *evidence
	return &copied
}

func validJobProgress(p jobProgress) bool {
	if p.EnumeratedRepos < 0 || p.TotalRepos < 0 || p.CompletedRepos < 0 || p.InventoryRepos < 0 || p.CoveredRepos < 0 {
		return false
	}
	return p.CoveredRepos <= p.InventoryRepos && p.CoveredRepos <= p.CompletedRepos
}

// kvReader is what the live store and a Pebble snapshot share.
type kvReader interface {
	Get(key []byte) ([]byte, io.Closer, error)
	NewIter(o *pebble.IterOptions) (*pebble.Iterator, error)
}

func readValue(r kvReader, key []byte) (string, bool, error) {
	value, closer, err := r.Get(key)
	if errors.Is(err, store.ErrNotFound) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	defer func() { _ = closer.Close() }()
	return string(value), true, nil
}

func readInventoryRevision(r kvReader, jobID, did string) (string, bool, error) {
	return readValue(r, inventoryEntryKey(jobID, did))
}

func readCompletedRevision(r kvReader, jobID, did string) (string, bool, error) {
	return readValue(r, completedEntryKey(jobID, did))
}

// jobIter iterates the keys under prefix after afterDID, exclusive; an empty
// afterDID starts at the first.
func jobIter(r kvReader, prefix []byte, afterDID string) (*pebble.Iterator, error) {
	lower := prefix
	if afterDID != "" {
		// A NUL byte is the smallest suffix, so this is the first key after afterDID.
		lower = append(append([]byte(nil), prefix...), afterDID+"\x00"...)
	}
	return r.NewIter(&pebble.IterOptions{LowerBound: lower, UpperBound: store.PrefixUpperBound(prefix)})
}

func scanInventory(r kvReader, jobID, afterDID string, fn func(ListedRepository) (bool, error)) error {
	prefix := inventoryJobPrefix(jobID)
	iter, err := jobIter(r, prefix, afterDID)
	if err != nil {
		return err
	}
	defer func() { _ = iter.Close() }()
	for ok := iter.First(); ok; ok = iter.Next() {
		keepGoing, err := fn(ListedRepository{DID: string(iter.Key()[len(prefix):]), Revision: string(iter.Value())})
		if err != nil || !keepGoing {
			return err
		}
	}
	return iter.Error()
}

// scanUnresolved calls fn for each inventory entry after afterDID that no
// completed revision covers. It merge-joins the two key ranges rather than
// looking up each repository.
func scanUnresolved(r kvReader, jobID, afterDID string, fn func(ListedRepository) (bool, error)) error {
	inventoryPrefix, completedPrefix := inventoryJobPrefix(jobID), completedJobPrefix(jobID)
	inventory, err := jobIter(r, inventoryPrefix, afterDID)
	if err != nil {
		return err
	}
	defer func() { _ = inventory.Close() }()
	completedIter, err := jobIter(r, completedPrefix, afterDID)
	if err != nil {
		return err
	}
	defer func() { _ = completedIter.Close() }()
	completed := keyJoin{iter: completedIter, prefix: completedPrefix}
	if err := completed.start(); err != nil {
		return err
	}
	for ok := inventory.First(); ok; ok = inventory.Next() {
		listed := string(inventory.Value())
		completedRevision, found, err := completed.lookup(inventory.Key()[len(inventoryPrefix):])
		if err != nil {
			return err
		}
		if found && completedRevisionAtLeast(completedRevision, listed) {
			continue
		}
		keepGoing, err := fn(ListedRepository{DID: string(inventory.Key()[len(inventoryPrefix):]), Revision: listed})
		if err != nil || !keepGoing {
			return err
		}
	}
	return inventory.Error()
}

// keyJoin looks up ascending DIDs in a second sorted key range while the caller
// walks the first.
type keyJoin struct {
	iter   *pebble.Iterator
	prefix []byte
	valid  bool
}

func (j *keyJoin) start() error {
	j.valid = j.iter.First()
	return j.checkExhausted()
}

// An iterator error is returned, never treated as "not found": that would make a
// covered repository look unresolved or be pruned.
func (j *keyJoin) lookup(did []byte) (string, bool, error) {
	for j.valid && bytes.Compare(j.iter.Key()[len(j.prefix):], did) < 0 {
		j.valid = j.iter.Next()
	}
	if err := j.checkExhausted(); err != nil {
		return "", false, err
	}
	if j.valid && bytes.Equal(j.iter.Key()[len(j.prefix):], did) {
		return string(j.iter.Value()), true, nil
	}
	return "", false, nil
}

func (j *keyJoin) checkExhausted() error {
	if j.valid {
		return nil
	}
	return j.iter.Error()
}

func stageProgress(batch *pebble.Batch, job Job) error {
	encoded, err := json.Marshal(job.progress())
	if err != nil {
		return err
	}
	return batch.Set(progressKey(job.ID), encoded, nil)
}
