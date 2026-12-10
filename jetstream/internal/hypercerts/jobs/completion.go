package jobs

import (
	"time"

	"github.com/cockroachdb/pebble"
)

// job is published only after batch commits.
func (m *Manager) stageCompletion(batch *pebble.Batch, job *Job, did, completedRevision string) (previous string, existed bool, err error) {
	previous, existed, err = readCompletedRevision(m.db, job.ID, did)
	if err != nil {
		return "", false, err
	}
	if err := batch.Set(completedEntryKey(job.ID, did), []byte(completedRevision), nil); err != nil {
		return "", false, err
	}
	if !existed {
		job.CompletedRepos++
	}
	listed, listedFound, err := readInventoryRevision(m.db, job.ID, did)
	if err != nil {
		return "", false, err
	}
	if listedFound {
		wasCovered := existed && completedRevisionAtLeast(previous, listed)
		nowCovered := completedRevisionAtLeast(completedRevision, listed)
		switch {
		case nowCovered && !wasCovered:
			job.coveredRepos++
		case wasCovered && !nowCovered:
			job.coveredRepos--
		}
	}
	return previous, existed, nil
}

// Evidence is reallocated, never written through a shared pointer.
// alreadyCompleted means the DID's evidence was counted when its first completed
// key was written.
func applyCompletion(job *Job, cursor string, at time.Time, records *int, alreadyCompleted bool) {
	job.Cursor = cursor
	job.LastProgressAt = timePointer(at)
	if alreadyCompleted {
		return
	}
	if records == nil {
		job.Evidence = nil
		return
	}
	if job.Evidence == nil {
		return
	}
	recordEvidence(job, *records, at)
}

func recordEvidence(job *Job, records int, at time.Time) {
	evidence := *job.Evidence
	evidence.Scanned++
	if records == 0 {
		evidence.NoMatch++
	} else {
		evidence.Matching++
	}
	evidence.AttributableRecords += records
	evidence.LastProgressAt = at.UTC()
	job.Evidence = &evidence
}
