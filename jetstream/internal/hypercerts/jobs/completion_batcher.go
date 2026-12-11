package jobs

import (
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/cockroachdb/pebble"
)

// Repository completions are queued and committed in one synced batch, like
// jetstream/internal/ingest/backfill/completion_batcher.go (tied to its own
// Store, so not reusable; compare the two when upstream changes). Manager.mu
// guards the queue and all staging, committing and publishing. A completion has
// no event watermark: its records were written before the checkpoint.
//
// A queued completion is acknowledged but not durable. Reported and persisted
// job state covers committed completions only; the per-repository state machine
// also sees queued ones, so they cannot be started, failed or completed again.
//
// The queue flushes, before its caller reads or stages anything else, when:
//
//  1. it fills (completionFlushSize);
//  2. completionFlushInterval has passed since it became non-empty and Run is
//     active. Lock contention and commit time can delay the timer, so it limits
//     crash rework but is no hard bound;
//  3. a job outcome is persisted (persistJobOutcome, also at shutdown), so a job
//     is never finished, or its receipt sent, with a completion queued;
//  4. a state change can cancel a running job (Cancel, RemoveSource, SetPolicy,
//     a newer source revision), so its counters are final once visible.
//
// Inventory pages and retry resets need no barrier: repositories are queued only
// after their inventory is frozen, and a job leaves Running only through 3 or 4.
// Status, diagnostics and the scheduler never flush, so counters trail a running
// pass by about the interval. A flush applies each completion to the job as
// committed then, so other job-state writers need not flush.
//
// A failed flush refuses every job-state write until restart (refuseWrites). A
// crash loses the queue; each lost repository keeps its in_flight retry row, so
// it is redone with one attempt fewer. Counters, evidence and completed keys
// stay exact: they commit in the batch with the completions they count.

const (
	completionFlushSize     = 256
	completionFlushInterval = time.Second
)

type completionKey struct {
	jobID string
	did   string
}

type queuedCompletion struct {
	jobID             string
	did               string
	completedRevision string
	cursor            string
	records           *int
	completed         time.Time
}

// completionBatcher queues acknowledged, not yet durable completions.
// Manager.mu guards its fields.
type completionBatcher struct {
	maxQueued int
	interval  time.Duration

	queued    []queuedCompletion
	revisions map[completionKey]string
	// generation changes whenever the queue empties, so a timer armed for an
	// earlier queue does nothing.
	timer      *time.Timer
	generation uint64
	// err is the first flush failure. A failed synced commit leaves durability
	// unknown, so it is never retried: every later job-state write returns it
	// until restart.
	err error
}

// errJobWritesRefused is wrapped by every write error after a failed flush.
var errJobWritesRefused = errors.New("backfill job state writes are refused until Jetstream restarts")

func newCompletionBatcher() completionBatcher {
	return completionBatcher{
		maxQueued: completionFlushSize,
		interval:  completionFlushInterval,
		revisions: map[completionKey]string{},
	}
}

func (b *completionBatcher) hasPendingDurability() bool { return len(b.queued) > 0 }

// queueComplete reports whether the queue is full. A repository is queued once:
// covers makes any later checkpoint of it a conflict until the queue flushes.
func (b *completionBatcher) queueComplete(c queuedCompletion) bool {
	b.queued = append(b.queued, c)
	b.revisions[completionKey{c.jobID, c.did}] = c.completedRevision
	return len(b.queued) >= b.maxQueued
}

func (b *completionBatcher) covers(jobID, did, listedRevision string) bool {
	revision, queued := b.revisions[completionKey{jobID, did}]
	return queued && completedRevisionAtLeast(revision, listedRevision)
}

// The caller holds mu and has validated the completion.
func (m *Manager) queueCompletionLocked(c queuedCompletion) error {
	b := &m.completions
	if b.err != nil {
		return b.err
	}
	if b.queueComplete(c) {
		return m.flushCompletionsLocked()
	}
	if b.timer == nil && m.running {
		generation := b.generation
		b.timer = time.AfterFunc(b.interval, func() { m.flushCompletionsAfterInterval(generation) })
	}
	return nil
}

func (m *Manager) flushCompletions() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.flushCompletionsLocked()
}

// The caller holds mu; nothing outside the store is called under it.
func (m *Manager) flushCompletionsLocked() error {
	b := &m.completions
	if b.err != nil {
		return b.err
	}
	if !b.hasPendingDurability() {
		return nil
	}
	batch := m.db.NewBatch()
	defer func() { _ = batch.Close() }()
	published, err := m.stageDurableCompletions(batch)
	if err == nil {
		err = m.commitBatch(batch)
	}
	if err != nil {
		return b.refuseWrites(err)
	}
	for id, job := range published {
		m.data.Jobs[id] = job
	}
	b.empty()
	m.signalScheduler()
	return nil
}

// refuseWrites handles a failed flush. The commit may have reached disk but not
// m.data, and a later write would rebuild progress records from stale counters
// over the keys it applied. So it drops the queue, as a crash would, and
// refuses every write until a restart reloads the disk state. A WAL write or
// sync failure never gets here: Pebble exits the process, with the same recovery.
func (b *completionBatcher) refuseWrites(cause error) error {
	b.err = fmt.Errorf("%w: the synced commit of queued repository completions failed (%w), so it is unknown whether they reached disk and memory may no longer match it; check disk space and health and the logs, then restart Jetstream to reload the committed state", errJobWritesRefused, cause)
	slog.Error("repository completion batch failed; refusing all job-state writes until restart", "err", b.err)
	b.empty()
	return b.err
}

func (b *completionBatcher) empty() {
	b.queued = b.queued[:0]
	clear(b.revisions)
	b.generation++
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
}

// stageDurableCompletions applies completions in queue order to the job as
// committed and returns the jobs to publish once batch commits.
func (m *Manager) stageDurableCompletions(batch *pebble.Batch) (map[string]Job, error) {
	jobs := map[string]Job{}
	for _, c := range m.completions.queued {
		job, staged := jobs[c.jobID]
		if !staged {
			var found bool
			if job, found = m.data.Jobs[c.jobID]; !found {
				return nil, errors.New("queued repository completion for an unknown job")
			}
		}
		_, alreadyCompleted, err := m.stageCompletion(batch, &job, c.did, c.completedRevision)
		if err != nil {
			return nil, err
		}
		if err := batch.Delete(repositoryRetryKey(c.jobID, c.did), nil); err != nil {
			return nil, err
		}
		applyCompletion(&job, c.cursor, c.completed, c.records, alreadyCompleted)
		jobs[c.jobID] = job
	}
	for _, job := range jobs {
		if err := stageProgress(batch, job); err != nil {
			return nil, err
		}
	}
	return jobs, nil
}

// A failure cancels the running job, whose further completions could not be
// recorded either; refuseWrites has logged it.
func (m *Manager) flushCompletionsAfterInterval(generation uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := &m.completions
	if b.generation != generation || !b.hasPendingDurability() {
		return
	}
	if err := m.flushCompletionsLocked(); err != nil {
		if m.cancel != nil {
			m.cancel()
		}
	}
}
