// Package jobs owns durable operator-requested PDS/collection backfill work.
package jobs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/cockroachdb/pebble"
	"github.com/jcalabro/atmos"
)

type State string

const (
	Pending    State = "pending"
	Running    State = "running"
	Failed     State = "failed"
	Canceled   State = "canceled"
	Incomplete State = "incomplete"
	Complete   State = "complete"
)
const stateKey = "hypercerts/backfill-jobs"
const inventoryKeyPrefix = "hypercerts/backfill-job-inventory/"

// stateVersion 2 stores inventory and completed repositories as per-DID keys.
const stateVersion = 2

const (
	receiptRetryBase = time.Second
	receiptRetryMax  = time.Minute
)

var errJobYield = errors.New("job yielded to durable retry scheduler")

var ErrConflict = errors.New("job or source state conflict")
var ErrNotFound = errors.New("job not found")
var ErrInvalidInput = errors.New("invalid job input")
var ErrPolicyMirrorRequired = errors.New("Relay policy mirror is required for a Relay-bound source")
var ErrPolicyMirrorUnavailable = errors.New("Relay policy mirror is unreachable")
var ErrReceiptStale = errors.New("recovery receipt rejected as stale")
var ErrReceiptSourceMissing = errors.New("recovery receipt source no longer exists")
var ErrPolicyAdoptionNotReady = errors.New("collection policy adoption is not ready")

// ReasonRepositoryRecovery re-acquires specific repositories whose events the
// live consumer lost to a verify-queue overflow. It is scoped to the DIDs
// recorded at gap detection, not to the whole PDS.
const ReasonRepositoryRecovery = "repository_recovery"

// AcquisitionEvidence is checkpoint-owned evidence for one frozen inventory.
// A nil pointer on older jobs means attribution is unknown, never zero.
type AcquisitionEvidence struct {
	Scanned             int       `json:"scanned"`
	Matching            int       `json:"matching"`
	NoMatch             int       `json:"noMatch"`
	AttributableRecords int       `json:"attributableRecords"`
	LastProgressAt      time.Time `json:"lastProgressAt"`
}

// Fields tagged json:"-" are progress, kept in the job's progress record (see
// jobProgress) rather than the job document. Per-repository state lives in
// per-DID keys (state_keys.go).
type Job struct {
	LastProgressAt *time.Time  `json:"-"`
	LastFailure    *JobFailure `json:"lastFailure,omitempty"`
	// AcquisitionGeneration orders acquisition requests at an exact source/policy
	// coordinate. Explicit retry advances it; claim/restart/outcomes do not.
	AcquisitionGeneration uint64               `json:"acquisitionGeneration,omitempty"`
	Evidence              *AcquisitionEvidence `json:"-"`
	FailureRepository     string               `json:"failureRepository,omitempty"`
	ID                    string               `json:"id"`
	PDS                   string               `json:"pds"`
	Policy                selection.Policy     `json:"policy"`
	Reason                string               `json:"reason"`
	// SourceRevision is the Relay lifecycle revision this job is allowed to
	// acknowledge after it reaches its durable current-state boundary.
	SourceRevision uint64 `json:"sourceRevision,omitempty"`
	State          State  `json:"state"`
	Attempts       int    `json:"attempts"`
	// CompletedRepos counts completed per-DID keys.
	CompletedRepos int `json:"-"`
	// EnumeratedRepos is the durable, non-public subtotal used to resume a
	// single PDS inventory scan without re-counting earlier pages.
	EnumeratedRepos int       `json:"-"`
	TotalRepos      int       `json:"-"`
	TotalReposKnown bool      `json:"-"`
	Cursor          string    `json:"-"`
	ErrorCode       string    `json:"errorCode,omitempty"`
	CreatedAt       time.Time `json:"createdAt"`
	StartedAt       time.Time `json:"startedAt,omitempty"`
	FinishedAt      time.Time `json:"finishedAt,omitempty"`
	// RecoveryDIDs is the exact DID set a ReasonRepositoryRecovery job covers.
	// Empty for every other reason. The job's frozen inventory holds exactly these
	// repositories, so it never scans the whole PDS.
	RecoveryDIDs              []string  `json:"recoveryDids,omitempty"`
	RecoveryDiscoveryFailures []string  `json:"recoveryDiscoveryFailures,omitempty"`
	RecoveryScopeSealed       *bool     `json:"recoveryScopeSealed,omitempty"`
	RecoveryFollowupDIDs      []string  `json:"recoveryFollowupDids,omitempty"`
	Coverage                  string    `json:"coverage"`
	ReceiptPending            bool      `json:"receiptPending,omitempty"`
	ReceiptAttempts           int       `json:"receiptAttempts,omitempty"`
	ReceiptRetryAt            time.Time `json:"receiptRetryAt,omitempty"`
	ReceiptError              string    `json:"receiptError,omitempty"`

	// Counters over the per-DID keys, kept exact by the batches that write them,
	// so status and the scheduler never scan the inventory. inventoryPresent is
	// false for a job that never wrote an inventory key.
	inventoryPresent bool
	inventoryRepos   int
	coveredRepos     int
}

type JobFailure struct {
	Stage      string    `json:"stage"`
	Category   string    `json:"category"`
	HTTPStatus int       `json:"httpStatus,omitempty"`
	FailedAt   time.Time `json:"failedAt"`
}

// SnapshotRejection is durable, bounded non-payload metadata for a direct-PDS
// snapshot that is permanently invalid under the listed policy revision.
type SnapshotRejection struct {
	PDS            string    `json:"pds"`
	PolicyRevision uint64    `json:"policyRevision"`
	DID            string    `json:"did"`
	ListedRevision string    `json:"listedRevision"`
	Kind           string    `json:"kind"`
	Code           string    `json:"code"`
	RejectedAt     time.Time `json:"rejectedAt"`
}

const (
	directPDSSnapshotRejectionKind   = "direct_pds_snapshot"
	snapshotRejectionDigestPrefix    = "sha256:"
	maxSnapshotRejectionPDSLength    = 2048
	snapshotRejectionDigestHexLength = sha256.Size * 2
	maxSnapshotRejections            = 1000
)

// hypercerts: Direct-PDS snapshot rejections are separate from job outcomes so
// retries can acknowledge the same permanently invalid listed revision without
// downloading or materializing it again.
type data struct {
	// Version is the storage layout; a document without one is legacy and Open
	// migrates it.
	Version            int                          `json:"version,omitempty"`
	Actions            map[string]string            `json:"actions,omitempty"`
	Requests           map[string]string            `json:"requests,omitempty"`
	Initialized        bool                         `json:"initialized"`
	Sources            map[string]bool              `json:"sources"`
	SourceRevisions    map[string]uint64            `json:"sourceRevisions,omitempty"`
	SourceTombstones   map[string]uint64            `json:"sourceTombstones,omitempty"`
	Jobs               map[string]Job               `json:"jobs"`
	SnapshotRejections map[string]SnapshotRejection `json:"snapshotRejections"`
}
type Manager struct {
	repositoryDetailSnapshots map[[16]byte]*repositoryDetailsSnapshot
	repositoryDetailRows      int
	wake                      chan struct{}
	mu                        sync.Mutex
	// commitFence keeps job and source state stable across a job's durable
	// archive commit without holding mu through it: commits hold it shared,
	// state changes that can deactivate a job hold it exclusively. Acquire it
	// after the policy admission token and before mu.
	commitFence           sync.RWMutex
	db                    *store.Store
	policy                *selection.Manager
	data                  data
	cancel                context.CancelFunc
	running               bool
	runningID             string
	receiptSender         ReceiptSender
	policyAdvancer        PolicyAdvanceSender
	gate                  *policygate.Gate
	attribution           *attribution.Manager
	attributionDomain     string
	requirePolicyAdoption bool
	receiptRunning        map[string]bool
	receiptCancel         context.CancelFunc
	receiptDone           chan struct{}
	// completions is guarded by mu; see completion_batcher.go.
	completions completionBatcher
}

// ReceiptSender submits a completed job's bounded recovery coordinate to the
// Relay owner. It is nil when no private Relay control seam is configured.
type ReceiptSender func(context.Context, Job) error

// PolicyAdvanceSender records a new Jetstream policy revision with Relay
// before that policy is allowed to create recovery work locally.
type PolicyAdvanceSender func(context.Context, string, uint64, uint64) error

func Open(db *store.Store, policy *selection.Manager) (*Manager, error) {
	if policy == nil {
		return nil, errors.New("jobs require collection policy")
	}
	m := &Manager{db: db, policy: policy, wake: make(chan struct{}, 1), receiptRunning: map[string]bool{}, completions: newCompletionBatcher()}
	persisted, found, err := readPersistedData(db)
	if err != nil {
		return nil, err
	}
	if found && persisted.Version < stateVersion {
		// Release the decoded legacy document before the migration reads it again.
		persisted = data{}
		if err := migrateLegacyState(db); err != nil {
			return nil, err
		}
		if persisted, found, err = readPersistedData(db); err != nil {
			return nil, err
		}
	}
	if !found {
		m.data = emptyData()
		return m, nil
	}
	if err := restorePersistedData(&persisted); err != nil {
		return nil, err
	}
	if err := loadJobProgress(db, &persisted); err != nil {
		return nil, err
	}
	// Recovery restoration reads progress, so it runs after the progress records load.
	if err := restoreRecoveryJobs(&persisted); err != nil {
		return nil, err
	}
	if err := resumePersistedJobs(persisted.Jobs); err != nil {
		return nil, err
	}
	m.data = persisted
	if err := m.save(m.data); err != nil {
		return nil, err
	}
	return m, nil
}

func emptyData() data {
	return data{
		Version:            stateVersion,
		Sources:            map[string]bool{},
		SourceRevisions:    map[string]uint64{},
		SourceTombstones:   map[string]uint64{},
		Jobs:               map[string]Job{},
		SnapshotRejections: map[string]SnapshotRejection{},
	}
}

func readPersistedData(db *store.Store) (data, bool, error) {
	b, closer, err := db.Get([]byte(stateKey))
	if errors.Is(err, store.ErrNotFound) {
		return data{}, false, nil
	}
	if err != nil {
		return data{}, false, err
	}
	defer closer.Close()
	if err := requireReadableStateVersion(b); err != nil {
		return data{}, false, err
	}
	persisted := emptyData()
	persisted.Version = 0
	if err := json.Unmarshal(b, &persisted); err != nil {
		return data{}, false, err
	}
	return persisted, true, nil
}

// requireReadableStateVersion refuses a document from a newer Jetstream before
// decoding it, since reading could drop fields the next save would overwrite. It
// reads the version alone, so it works even if a field's type changed.
func requireReadableStateVersion(document []byte) error {
	var header struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(document, &header); err != nil {
		return err
	}
	if header.Version > stateVersion {
		return fmt.Errorf("backfill job state is version %d, written by a newer Jetstream; this version reads up to version %d and must not open it, so nothing was changed: restore the data directory from a backup taken before the newer Jetstream first ran, or run the newer Jetstream", header.Version, stateVersion)
	}
	return nil
}

// A job document and its progress records are written in one batch, so a missing
// or malformed record is corruption, not a legacy shape.
func loadJobProgress(db *store.Store, persisted *data) error {
	for id, job := range persisted.Jobs {
		value, closer, err := db.Get(progressKey(id))
		if errors.Is(err, store.ErrNotFound) {
			return errors.New("invalid persisted job state: job has no progress record")
		}
		if err != nil {
			return err
		}
		var progress *jobProgress
		err = json.Unmarshal(value, &progress)
		_ = closer.Close()
		if err != nil || progress == nil || !validJobProgress(*progress) {
			return errors.New("invalid persisted job progress")
		}
		job.applyProgress(*progress)
		persisted.Jobs[id] = job
	}
	return nil
}

func restorePersistedData(persisted *data) error {
	if persisted.Sources == nil || persisted.Jobs == nil {
		return errors.New("invalid persisted job state")
	}
	ensureSourceRevisions(persisted)
	if persisted.SourceTombstones == nil {
		persisted.SourceTombstones = map[string]uint64{}
	}
	// hypercerts: Older job documents predate the direct-PDS rejection ledger.
	if persisted.SnapshotRejections == nil {
		persisted.SnapshotRejections = map[string]SnapshotRejection{}
	}
	if err := validateSnapshotRejectionLedger(persisted.SnapshotRejections); err != nil {
		return err
	}
	trimSnapshotRejections(persisted.SnapshotRejections)
	persisted.migrateActionReceipts()
	return nil
}

func validateSnapshotRejectionLedger(rejections map[string]SnapshotRejection) error {
	for key, rejection := range rejections {
		if !validSnapshotRejection(rejection) || key != snapshotRejectionStoredKey(rejection.PDS, rejection.PolicyRevision, rejection.DID, rejection.ListedRevision, rejection.Kind) {
			return errors.New("invalid persisted snapshot rejection")
		}
	}
	return nil
}

func resumePersistedJobs(jobs map[string]Job) error {
	for id, job := range jobs {
		if job.ID != id || job.Policy.Revision == 0 {
			return errors.New("invalid persisted job")
		}
		if job.LastFailure != nil && !validJobFailure(*job.LastFailure) {
			return errors.New("invalid persisted job failure")
		}
		if job.State == Running {
			job.State = Pending
			jobs[id] = job
			continue
		}
		if job.State != Pending && job.State != Complete && job.State != Failed && job.State != Canceled && job.State != Incomplete {
			return errors.New("invalid job status")
		}
	}
	return nil
}

func normalizeSource(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return "", fmt.Errorf("%w: PDS must be an HTTP(S) origin", ErrInvalidInput)
	}
	if u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback())) {
		return "", fmt.Errorf("%w: PDS requires HTTPS except loopback fixtures", ErrInvalidInput)
	}
	u.Host = strings.ToLower(u.Host)
	u.Path = ""
	return u.String(), nil
}

func ensureSourceRevisions(next *data) {
	if next.SourceRevisions == nil {
		next.SourceRevisions = map[string]uint64{}
	}
}
func (m *Manager) save(next data) error {
	batch := m.db.NewBatch()
	defer func() { _ = batch.Close() }()
	if err := m.stageJobState(batch, next); err != nil {
		return err
	}
	return m.commitBatch(batch)
}

// Every job-state write goes through commitBatch, so a failed completion flush
// stops them all (see refuseWrites). The caller holds mu; Open is the exception.
func (m *Manager) commitBatch(batch *pebble.Batch) error {
	if err := m.completions.err; err != nil {
		return err
	}
	return m.db.Commit(batch, store.SyncWrites)
}

// The document and progress records derive from next and commit together, so a
// document is never durable without the progress of the jobs it lists.
func (m *Manager) stageJobState(batch *pebble.Batch, next data) error {
	next.Version = stateVersion
	encoded, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if err := batch.Set([]byte(stateKey), encoded, nil); err != nil {
		return err
	}
	for _, job := range next.Jobs {
		if err := stageProgress(batch, job); err != nil {
			return err
		}
	}
	return nil
}

func (m *Manager) commit(next data) error {
	if err := m.save(next); err != nil {
		return err
	}
	m.data = next
	m.signalScheduler()
	return nil
}

// commitProgress writes one job's progress and the per-DID keys staged in batch,
// then publishes the job. The caller holds mu. A returned error means nothing
// was applied: Pebble exits the process on a WAL write or sync failure.
func (m *Manager) commitProgress(batch *pebble.Batch, job Job) error {
	if err := stageProgress(batch, job); err != nil {
		return err
	}
	if err := m.commitBatch(batch); err != nil {
		return err
	}
	m.data.Jobs[job.ID] = job
	m.signalScheduler()
	return nil
}

func newJob(pds string, policy selection.Policy, reason string, sourceRevision uint64) Job {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\n%d\n%s\n%d", pds, policy.Revision, reason, sourceRevision)))
	return Job{ID: hex.EncodeToString(sum[:16]), PDS: pds, Policy: policy, Reason: reason, SourceRevision: sourceRevision, State: Pending, Evidence: &AcquisitionEvidence{}, CreatedAt: time.Now().UTC(), Coverage: "current_state"}
}

// SeedSources applies CLI configuration once; stale environment cannot revive a removed source.
func (m *Manager) SeedSources(sources []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.data.Initialized {
		return nil
	}
	next := m.data.clone()
	ensureSourceRevisions(&next)
	for _, raw := range sources {
		pds, err := normalizeSource(raw)
		if err != nil {
			return err
		}
		next.Sources[pds] = true
		j := newJob(pds, m.policy.Current(), "source_added", next.SourceRevisions[pds])
		if err := beginAcquisition(next, &j); err != nil {
			return err
		}
		next.Jobs[j.ID] = j
	}
	next.Initialized = true
	if err := m.commit(next); err != nil {
		return err
	}
	return nil
}

// AddSource admits an explicit direct-PDS acquisition target and schedules its
// current-state job without waiting for any live relay event.
func (m *Manager) AddSource(raw string) (Job, error) {
	return m.AddSourceWithRevision(raw, 0)
}

// AddSourceWithRevision remembers the Relay lifecycle coordinate that made an
// explicitly admitted source eligible for a recovery acknowledgement. An
// unversioned compatibility request does not bypass a durable source tombstone.
func (m *Manager) AddSourceWithRevision(raw string, sourceRevision uint64) (Job, error) {
	pds, err := normalizeSource(raw)
	if err != nil {
		return Job{}, err
	}
	defer m.lockDeactivation()()
	if err := m.flushCompletionsLocked(); err != nil {
		return Job{}, err
	}
	next := m.data.clone()
	ensureSourceRevisions(&next)
	if sourceRevision == 0 && next.SourceTombstones[pds] > 0 || sourceRevision > 0 && (sourceRevision < next.SourceRevisions[pds] || sourceRevision <= next.SourceTombstones[pds]) {
		return Job{}, ErrConflict
	}
	if sourceRevision == 0 && next.SourceRevisions[pds] == 0 && next.SourceTombstones[pds] == 0 {
		// Compatibility: old management clients did not version lifecycle
		// commands, and older state may record enabled configuration as false.
		next.Sources[pds] = true
	}
	advanced := sourceRevision > 0 && sourceRevision > next.SourceRevisions[pds]
	if sourceRevision > 0 {
		next.SourceRevisions[pds] = sourceRevision
	}
	if advanced {
		m.cancelStaleSourceJobs(&next, pds, sourceRevision)
	}
	// Legacy seeded sources may carry an explicit false Sources entry from
	// older state without a tombstone; an unversioned add preserves that
	// compatibility. Versioned removes still require a strictly newer revision.
	if sourceRevision == 0 && next.SourceRevisions[pds] == 0 && next.SourceTombstones[pds] == 0 {
		next.Sources[pds] = true
	}
	// An already-enabled matching lifecycle coordinate is idempotent even when
	// policy has advanced since the original durable acceptance. Do not create
	// a second source_added job for a lost HTTP acknowledgment.
	if next.Sources[pds] && sourceRevision > 0 && sourceRevision == next.SourceRevisions[pds] {
		for _, existing := range next.Jobs {
			if existing.PDS == pds && existing.SourceRevision == sourceRevision && existing.Reason == "source_added" {
				return existing.clone(), nil
			}
		}
	}
	job := newJob(pds, m.policy.Current(), "source_added", next.SourceRevisions[pds])
	if existing, ok := next.Jobs[job.ID]; ok && next.Sources[pds] {
		return existing.clone(), nil
	}
	next.Sources[pds] = true
	if sourceRevision > next.SourceTombstones[pds] {
		delete(next.SourceTombstones, pds)
	}
	if err := beginAcquisition(next, &job); err != nil {
		return Job{}, err
	}
	next.Jobs[job.ID] = job
	if err := m.commit(next); err != nil {
		return Job{}, err
	}
	if advanced && m.cancel != nil && m.runningID != "" && m.data.Jobs[m.runningID].PDS == pds && m.data.Jobs[m.runningID].SourceRevision != sourceRevision {
		m.cancel()
	}
	return job.clone(), nil
}
func (m *Manager) RemoveSource(raw string) error {
	return m.RemoveSourceWithRevision(raw, 0)
}

// RemoveSourceWithRevision persists a fence even when the source was never
// registered. A delayed add at this revision or earlier cannot revive it.
func (m *Manager) RemoveSourceWithRevision(raw string, sourceRevision uint64) error {
	pds, err := normalizeSource(raw)
	if err != nil {
		return err
	}
	defer m.lockDeactivation()()
	if err := m.flushCompletionsLocked(); err != nil {
		return err
	}
	next := m.data.clone()
	if sourceRevision == 0 {
		sourceRevision = next.SourceRevisions[pds] + 1
	}
	if sourceRevision < next.SourceRevisions[pds] || sourceRevision < next.SourceTombstones[pds] {
		return ErrConflict
	}
	if next.SourceTombstones == nil {
		next.SourceTombstones = map[string]uint64{}
	}
	if next.SourceRevisions == nil {
		next.SourceRevisions = map[string]uint64{}
	}
	next.SourceTombstones[pds] = sourceRevision
	if sourceRevision > next.SourceRevisions[pds] {
		next.SourceRevisions[pds] = sourceRevision
	}
	if next.Sources == nil {
		next.Sources = map[string]bool{}
	}
	next.Sources[pds] = false
	for id, j := range next.Jobs {
		if j.PDS == pds && (j.State == Pending || j.State == Running) {
			j.State = Canceled
			j.RecoveryFollowupDIDs = nil
			j.ErrorCode = "source_removed"
			j.FinishedAt = time.Now().UTC()
			next.Jobs[id] = j
		}
	}
	if err := m.commit(next); err != nil {
		return err
	}
	if m.cancel != nil && m.runningID != "" && m.data.Jobs[m.runningID].PDS == pds {
		m.cancel()
	}
	return nil
}
func (m *Manager) AddRequirePolicyAdoption(required bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requirePolicyAdoption = required
}

func (m *Manager) BindPolicyAdoption(gate *policygate.Gate, history *attribution.Manager, domain string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gate, m.attribution, m.attributionDomain = gate, history, domain
}

func (m *Manager) SetPolicy(ctx context.Context, expected uint64, collections []string) (selection.Policy, error) {
	collections, err := selection.Normalize(collections)
	if err != nil {
		return selection.Policy{}, err
	}
	m.mu.Lock()
	gate, history, domain := m.gate, m.attribution, m.attributionDomain
	requireAdoption := m.requirePolicyAdoption
	m.mu.Unlock()
	if gate == nil || history == nil || domain == "" {
		if requireAdoption {
			return selection.Policy{}, ErrPolicyAdoptionNotReady
		}
		return m.setPolicyLocked(ctx, expected, collections, nil, false)
	}
	var result selection.Policy
	err = gate.Adopt(ctx, domain, func(boundary *uint64) error {
		var updateErr error
		result, updateErr = m.setPolicyLocked(ctx, expected, collections, boundary, true)
		return updateErr
	})
	return result, err
}

func (m *Manager) setPolicyLocked(ctx context.Context, expected uint64, collections []string, boundary *uint64, boundAdoption bool) (selection.Policy, error) {
	defer m.lockDeactivation()()
	if err := m.flushCompletionsLocked(); err != nil {
		return selection.Policy{}, err
	}
	collections, err := selection.Normalize(collections)
	if err != nil {
		return selection.Policy{}, err
	}
	current := m.policy.Current()
	if expected != current.Revision {
		return selection.Policy{}, selection.ErrRevision
	}
	if slices.Equal(collections, current.Collections) {
		return current, nil
	}
	if expected == ^uint64(0) {
		return selection.Policy{}, errors.New("collection policy revision exhausted")
	}
	if err := m.advanceRecoveryPolicy(ctx, expected+1); err != nil {
		return selection.Policy{}, err
	}
	next := m.data.clone()
	ensureSourceRevisions(&next)
	var policy selection.Policy
	update := func(stagePolicy func(*pebble.Batch) error) error {
		var updateErr error
		policy, updateErr = m.policy.Update(expected, collections, func(candidate selection.Policy, b *pebble.Batch) error {
			return m.stagePolicyJobs(next, candidate, expected+1, stagePolicy, b)
		})
		return updateErr
	}
	if boundAdoption && m.attribution != nil {
		err = m.attribution.WithPolicyCommit(attribution.Policy{Revision: expected + 1, Collections: collections, EffectiveAfterSeq: boundary}, update)
	} else {
		err = update(nil)
	}
	if err != nil {
		return selection.Policy{}, err
	}
	m.data = next
	m.signalScheduler()
	if m.cancel != nil && m.data.Jobs[m.runningID].Policy.Revision != policy.Revision {
		m.cancel()
	}
	return policy, nil
}
func (m *Manager) advanceRecoveryPolicy(ctx context.Context, revision uint64) error {
	for _, pds := range orderedEnabledSources(m.data.Sources) {
		sourceRevision := m.data.SourceRevisions[pds]
		if sourceRevision == 0 {
			continue
		}
		if m.policyAdvancer == nil {
			return ErrPolicyMirrorRequired
		}
		if err := m.policyAdvancer(ctx, pds, sourceRevision, revision); err != nil {
			return fmt.Errorf("advance Relay recovery policy for %s: %w", pds, err)
		}
	}
	return nil
}

func cancelPolicyJobs(next data) {
	for id, job := range next.Jobs {
		if job.State == Pending || job.State == Running {
			job.State = Canceled
			job.RecoveryFollowupDIDs = nil
			job.ErrorCode = "policy_changed"
			job.FinishedAt = time.Now().UTC()
			next.Jobs[id] = job
		}
	}
}

func schedulePolicyJobs(next data, policy selection.Policy) error {
	for pds, enabled := range next.Sources {
		if !enabled {
			continue
		}
		job := newJob(pds, policy, "policy_changed", next.SourceRevisions[pds])
		if err := beginAcquisition(next, &job); err != nil {
			return err
		}
		next.Jobs[job.ID] = job
	}
	return nil
}

func (m *Manager) stagePolicyJobs(next data, candidate selection.Policy, revision uint64, stagePolicy func(*pebble.Batch) error, batch *pebble.Batch) error {
	if stagePolicy != nil {
		if candidate.Revision != revision {
			return selection.ErrRevision
		}
		if err := stagePolicy(batch); err != nil {
			return err
		}
	}
	cancelPolicyJobs(next)
	if err := schedulePolicyJobs(next, candidate); err != nil {
		return err
	}
	return m.stageJobState(batch, next)
}

func (m *Manager) Request(raw, reason string) (Job, error) { return m.RequestOnce(raw, reason, "") }

// RequestOnce durably deduplicates control-plane retries, including terminal jobs.
func (m *Manager) RequestOnce(raw, reason, requestID string) (Job, error) {
	return m.RequestOnceWithSourceRevision(raw, reason, requestID, 0)
}

// RequestOnceWithSourceRevision binds lifecycle intent to a Relay source
// revision when supplied. Legacy requests use the current enabled source state
// without advancing the durable revision.
func (m *Manager) RequestOnceWithSourceRevision(raw, reason, requestID string, sourceRevision uint64) (Job, error) {
	if err := validateRequest(reason, requestID); err != nil {
		return Job{}, err
	}
	pds, err := normalizeSource(raw)
	if err != nil {
		return Job{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if sourceRevision > 0 && (sourceRevision < m.data.SourceRevisions[pds] || sourceRevision <= m.data.SourceTombstones[pds]) {
		return Job{}, ErrConflict
	}
	legacyUnversioned := sourceRevision == 0
	if sourceRevision == 0 {
		sourceRevision = m.data.SourceRevisions[pds]
	}
	if sourceRevision > 0 && sourceRevision <= m.data.SourceTombstones[pds] {
		return Job{}, ErrConflict
	}
	if existing, found, err := m.requestReceipt(pds, reason, requestID, sourceRevision); found {
		return existing, err
	}
	if !m.data.Sources[pds] {
		if !legacyUnversioned || m.data.SourceTombstones[pds] > 0 {
			return Job{}, ErrConflict
		}
		// A legacy unversioned job request cannot prove source admission.
		// Accept only an enabled source in the stored configuration, with no
		// tombstone fence. A false/missing entry remains a conflict.
		return Job{}, ErrConflict
	}
	if !legacyUnversioned && sourceRevision > 0 && sourceRevision != m.data.SourceRevisions[pds] {
		return Job{}, ErrConflict
	}
	next := m.data.clone()
	// Legacy unversioned requests retain the source's known lifecycle revision;
	// they must not manufacture or advance a lifecycle coordinate.
	advanced := false
	if legacyUnversioned {
		sourceRevision = next.SourceRevisions[pds]
		if sourceRevision == 0 {
			for _, existing := range next.Jobs {
				if existing.PDS == pds && existing.SourceRevision > sourceRevision {
					sourceRevision = existing.SourceRevision
				}
			}
		}
		if sourceRevision > next.SourceRevisions[pds] {
			next.SourceRevisions[pds] = sourceRevision
		}
	} else {
		advanced = advanceSourceRevision(&next, pds, sourceRevision)
		if advanced {
			m.cancelStaleSourceJobs(&next, pds, sourceRevision)
		}
	}
	job, err := requestJob(next, pds, reason, m.policy.Current(), next.SourceRevisions[pds])
	if err != nil {
		return Job{}, err
	}
	remembered, err := m.rememberRequest(next, job, requestID)
	if err != nil {
		return Job{}, err
	}
	if advanced {
		m.cancelStaleRunningSourceJob(pds, sourceRevision)
	}
	return remembered, nil
}

func validateRequest(reason, requestID string) error {
	if len(requestID) > 128 {
		return ErrInvalidInput
	}
	if reason != "quota_recovery" && reason != "backfill" {
		return fmt.Errorf("%w: unsupported job reason", ErrInvalidInput)
	}
	return nil
}

func (m *Manager) requestReceipt(pds, reason, requestID string, sourceRevision uint64) (Job, bool, error) {
	if requestID == "" {
		return Job{}, false, nil
	}
	id, ok := m.data.Requests[requestID]
	if !ok {
		return Job{}, false, nil
	}
	existing := m.data.Jobs[id]
	if existing.PDS != pds || existing.Reason != reason || sourceRevisionConflict(existing.SourceRevision, sourceRevision) {
		return Job{}, true, ErrConflict
	}
	return existing.clone(), true, nil
}

func advanceSourceRevision(next *data, pds string, sourceRevision uint64) bool {
	ensureSourceRevisions(next)
	advanced := sourceRevision > next.SourceRevisions[pds]
	if sourceRevision > 0 {
		next.SourceRevisions[pds] = sourceRevision
	}
	return advanced
}

func (m *Manager) cancelStaleRunningSourceJob(pds string, sourceRevision uint64) {
	if m.cancel == nil || m.runningID == "" {
		return
	}
	running := m.data.Jobs[m.runningID]
	if running.PDS == pds && running.SourceRevision != sourceRevision {
		m.cancel()
	}
}

func sourceRevisionConflict(stored, requested uint64) bool {
	return stored != 0 && requested != 0 && stored != requested
}

func (m *Manager) cancelStaleSourceJobs(next *data, pds string, sourceRevision uint64) {
	for id, job := range next.Jobs {
		if job.PDS != pds || (job.State != Pending && job.State != Running) || job.SourceRevision == sourceRevision {
			continue
		}
		job.State = Canceled
		job.RecoveryFollowupDIDs = nil
		job.ErrorCode = "source_revision_changed"
		job.FinishedAt = time.Now().UTC()
		next.Jobs[id] = job
	}
}

// beginAcquisition is called only when scheduling new work or accepting an
// explicit retry, under the manager lock and in the same durable write.
func beginAcquisition(next data, job *Job) error {
	var generation uint64
	for _, existing := range next.Jobs {
		if existing.PDS == job.PDS && existing.Policy.Revision == job.Policy.Revision && existing.SourceRevision == job.SourceRevision && existing.AcquisitionGeneration > generation {
			generation = existing.AcquisitionGeneration
		}
	}
	if generation == ^uint64(0) {
		return ErrConflict
	}
	job.AcquisitionGeneration = generation + 1
	return nil
}

func requestJob(next data, pds, reason string, policy selection.Policy, sourceRevision uint64) (Job, error) {
	for _, existing := range next.Jobs {
		if existing.PDS == pds && existing.Policy.Revision == policy.Revision && existing.Reason == reason && (existing.State == Pending || existing.State == Running) {
			return existing, nil
		}
	}
	j := newJob(pds, policy, reason, sourceRevision)
	if existing, ok := next.Jobs[j.ID]; ok {
		if existing.State == Pending || existing.State == Running {
			return existing, nil
		}
		// A later recovery gap is new work, preserving the previous result.
		sum := sha256.Sum256([]byte(fmt.Sprintf("%s/%d", j.ID, len(next.Jobs))))
		j.ID = hex.EncodeToString(sum[:16])
	}
	if err := beginAcquisition(next, &j); err != nil {
		return Job{}, err
	}
	next.Jobs[j.ID] = j
	return j, nil
}
func (m *Manager) Cancel(id string) error                  { return m.transition(id, Canceled) }
func (m *Manager) Retry(id string) error                   { return m.transition(id, Pending) }
func (m *Manager) transition(id string, state State) error { return m.TransitionOnce(id, state, "") }

// TransitionOnce records command receipts atomically with cancellation/retry.
func (m *Manager) TransitionOnce(id string, state State, requestID string) error {
	if len(requestID) > 128 || (state != Pending && state != Canceled) {
		return ErrInvalidInput
	}
	defer m.lockDeactivation()()
	// A cancellation must not leave completions queued behind the new state.
	if err := m.flushCompletionsLocked(); err != nil {
		return err
	}
	if existing, ok := m.data.Actions[requestID]; requestID != "" && ok {
		if existing != string(state)+":"+id {
			return ErrConflict
		}
		return nil
	}
	j, ok := m.data.Jobs[id]
	if !ok {
		return ErrNotFound
	}
	if !m.canTransition(j, state, requestID != "") {
		return ErrConflict
	}
	return m.commitTransition(j, state, requestID)
}

// commitTransition persists the receipt with the resulting state before stopping
// acquisition. The caller holds mu and has already validated the transition.
func (m *Manager) commitTransition(j Job, state State, requestID string) error {
	next := m.data.clone()
	if requestID != "" {
		if next.Actions == nil {
			next.Actions = map[string]string{}
		}
		next.Actions[requestID] = string(state) + ":" + j.ID
	}
	if requestID != "" && (j.State == state || (state == Pending && j.State == Running)) {
		return m.commit(next)
	}
	if state == Pending {
		j.RecoveryDiscoveryFailures = nil
		if err := beginAcquisition(next, &j); err != nil {
			return err
		}
	}
	resetInventory := state == Pending && j.State == Failed
	resetUnresolved := state == Pending && j.State == Incomplete
	j.State = state
	j.ErrorCode = ""
	j.FailureRepository = ""
	j.FinishedAt = time.Time{}
	if resetInventory {
		resetRetryInventory(&j)
	}
	if state == Canceled {
		j.RecoveryFollowupDIDs = nil
		j.FinishedAt = time.Now().UTC()
	}
	next.Jobs[j.ID] = j
	if err := m.commitTransitionRetryState(next, j.ID, resetInventory, resetUnresolved); err != nil {
		return err
	}
	if state == Canceled && m.cancel != nil && m.runningID == j.ID {
		m.cancel()
	}
	return nil
}
func resetRetryInventory(j *Job) {
	// A permanent listing/snapshot verdict may become valid only when the
	// PDS exposes a changed revision. An explicit retry therefore starts a
	// new frozen inventory rather than treating an old denominator as live.
	j.Cursor = ""
	j.EnumeratedRepos = 0
	j.TotalRepos = 0
	j.TotalReposKnown = false
	// The caller deletes the inventory keys in the same batch.
	j.inventoryPresent, j.inventoryRepos, j.coveredRepos = false, 0, 0
	if j.CompletedRepos == 0 {
		j.Evidence = &AcquisitionEvidence{}
	} else {
		j.Evidence = nil
	}
	j.FailureRepository = ""
}

func (m *Manager) commitTransitionRetryState(next data, id string, resetInventory, resetUnresolved bool) error {
	if resetInventory {
		deletes, err := m.repositoryRetryDeleteKeysLocked(id, false)
		if err != nil {
			return err
		}
		return m.commitInventoryReset(next, id, deletes)
	}
	if resetUnresolved {
		deletes, err := m.repositoryRetryDeleteKeysLocked(id, true)
		if err != nil {
			return err
		}
		return m.commitRepositoryRetryBatch(next, true, nil, deletes, nil)
	}
	return m.commit(next)
}

func (m *Manager) List() []Job {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Job, 0, len(m.data.Jobs))
	for _, j := range m.data.Jobs {
		out = append(out, j.clone())
	}
	slices.SortFunc(out, func(a, b Job) int { return strings.Compare(a.ID, b.ID) })
	return out
}

// Get returns one durable job snapshot.
func (m *Manager) Get(id string) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	job, ok := m.data.Jobs[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	return job.clone(), nil
}
func (m *Manager) SourceRevision(pds string) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.data.SourceRevisions[pds]
}

func (m *Manager) Sources() map[string]bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return maps.Clone(m.data.Sources)
}

// SetReceiptSender configures the private Relay acknowledgement seam. The
// sender is intentionally optional: standalone Jetstream remains usable, but
// only jobs carrying a Relay source revision create a receipt obligation.
func (m *Manager) SetReceiptSender(sender ReceiptSender) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.receiptSender = sender
}

// SetPolicyAdvanceSender configures the private Relay mirror which must
// acknowledge a newer policy before Jetstream commits it.
func (m *Manager) SetPolicyAdvanceSender(sender PolicyAdvanceSender) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.policyAdvancer = sender
}

func orderedEnabledSources(sources map[string]bool) []string {
	result := make([]string, 0, len(sources))
	for pds, enabled := range sources {
		if enabled {
			result = append(result, pds)
		}
	}
	slices.Sort(result)
	return result
}

// snapshotRejectionPosition bounds untrusted source/listing coordinates before
// they enter the durable rejection ledger. Canonical PDS origins, DIDs, and
// TIDs remain exact for operator correlation; every other value becomes a
// fixed digest, never retained raw.
func snapshotRejectionPosition(pds, did, listedRevision string) (string, string, string) {
	return snapshotRejectionPDSPosition(pds), snapshotRejectionDIDPosition(did), snapshotRejectionRevisionPosition(listedRevision)
}

func snapshotRejectionPDSPosition(value string) string {
	normalized, err := normalizeSource(value)
	if err == nil && normalized == value && len(value) <= maxSnapshotRejectionPDSLength {
		return value
	}
	return snapshotRejectionDigest(value)
}

func snapshotRejectionDIDPosition(value string) string {
	if _, err := atmos.ParseDID(value); err == nil {
		return value
	}
	return snapshotRejectionDigest(value)
}

func snapshotRejectionRevisionPosition(value string) string {
	if _, err := atmos.ParseTID(value); err == nil {
		return value
	}
	return snapshotRejectionDigest(value)
}

func snapshotRejectionDigest(value string) string {
	sum := sha256.Sum256([]byte(value))
	return snapshotRejectionDigestPrefix + hex.EncodeToString(sum[:])
}

func validSnapshotRejectionDigest(value string) bool {
	if len(value) != len(snapshotRejectionDigestPrefix)+snapshotRejectionDigestHexLength || !strings.HasPrefix(value, snapshotRejectionDigestPrefix) {
		return false
	}
	decoded, err := hex.DecodeString(strings.TrimPrefix(value, snapshotRejectionDigestPrefix))
	return err == nil && hex.EncodeToString(decoded) == strings.TrimPrefix(value, snapshotRejectionDigestPrefix)
}

func validSnapshotRejectionPDSPosition(value string) bool {
	if validSnapshotRejectionDigest(value) {
		return true
	}
	normalized, err := normalizeSource(value)
	return err == nil && normalized == value && len(value) <= maxSnapshotRejectionPDSLength
}

func validSnapshotRejectionDIDPosition(value string) bool {
	if validSnapshotRejectionDigest(value) {
		return true
	}
	_, err := atmos.ParseDID(value)
	return err == nil
}

func validSnapshotRejectionRevisionPosition(value string) bool {
	if validSnapshotRejectionDigest(value) {
		return true
	}
	_, err := atmos.ParseTID(value)
	return err == nil
}

func snapshotRejectionStoredKey(pds string, policyRevision uint64, did, listedRevision, kind string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\n%d\n%s\n%s\n%s", pds, policyRevision, did, listedRevision, kind)))
	return hex.EncodeToString(sum[:])
}

func validSnapshotRejection(rejection SnapshotRejection) bool {
	return validSnapshotRejectionPDSPosition(rejection.PDS) && rejection.PolicyRevision != 0 && validSnapshotRejectionDIDPosition(rejection.DID) && validSnapshotRejectionRevisionPosition(rejection.ListedRevision) && rejection.Kind == directPDSSnapshotRejectionKind && len(rejection.Code) > 0 && len(rejection.Code) <= 64 && !rejection.RejectedAt.IsZero()
}

// lookupSnapshotRejection returns only an exact listed snapshot decision. A
// changed listed revision deliberately requires a fresh download and verdict.
func (m *Manager) lookupSnapshotRejection(pds string, policyRevision uint64, did, listedRevision, kind string) (SnapshotRejection, bool) {
	pds, did, listedRevision = snapshotRejectionPosition(pds, did, listedRevision)
	m.mu.Lock()
	defer m.mu.Unlock()
	rejection, ok := m.data.SnapshotRejections[snapshotRejectionStoredKey(pds, policyRevision, did, listedRevision, kind)]
	return rejection, ok
}

// ListSnapshotRejections provides deterministic, bounded non-payload
// inspection for private control-plane callers. It returns value copies, never
// the durable ledger map.
func (m *Manager) ListSnapshotRejections() []SnapshotRejection {
	m.mu.Lock()
	defer m.mu.Unlock()
	type keyedRejection struct {
		key       string
		rejection SnapshotRejection
	}
	keyed := make([]keyedRejection, 0, len(m.data.SnapshotRejections))
	for key, rejection := range m.data.SnapshotRejections {
		keyed = append(keyed, keyedRejection{key: key, rejection: rejection})
	}
	slices.SortFunc(keyed, func(a, b keyedRejection) int {
		return strings.Compare(a.key, b.key)
	})
	out := make([]SnapshotRejection, len(keyed))
	for i, item := range keyed {
		out[i] = item.rejection
	}
	return out
}

// recordSnapshotRejection synchronously persists an exact permanent verdict.
// Repeating the same key returns its original bounded metadata unchanged.
func (m *Manager) recordSnapshotRejection(pds string, policyRevision uint64, did, listedRevision, kind, code string) (SnapshotRejection, error) {
	pds, did, listedRevision = snapshotRejectionPosition(pds, did, listedRevision)
	rejection := SnapshotRejection{PDS: pds, PolicyRevision: policyRevision, DID: did, ListedRevision: listedRevision, Kind: kind, Code: code, RejectedAt: time.Now().UTC()}
	if !validSnapshotRejection(rejection) {
		return SnapshotRejection{}, ErrInvalidInput
	}
	key := snapshotRejectionStoredKey(pds, policyRevision, did, listedRevision, kind)
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.data.SnapshotRejections[key]; ok {
		return existing, nil
	}
	next := m.data
	next.SnapshotRejections = cloneSnapshotRejections(m.data.SnapshotRejections)
	next.SnapshotRejections[key] = rejection
	trimSnapshotRejections(next.SnapshotRejections)
	if err := m.commit(next); err != nil {
		return SnapshotRejection{}, err
	}
	return rejection, nil
}

func cloneSnapshotRejections(source map[string]SnapshotRejection) map[string]SnapshotRejection {
	cloned := make(map[string]SnapshotRejection, len(source)+1)
	for key, rejection := range source {
		cloned[key] = rejection
	}
	return cloned
}

// trimSnapshotRejections retains recent durable verdicts without allowing a
// single JSON state document to grow with every rejected listing. Equal
// timestamps use the stored-key order so eviction is deterministic.
func trimSnapshotRejections(rejections map[string]SnapshotRejection) {
	for len(rejections) > maxSnapshotRejections {
		delete(rejections, oldestSnapshotRejectionKey(rejections))
	}
}

func oldestSnapshotRejectionKey(rejections map[string]SnapshotRejection) string {
	var oldestKey string
	var oldest SnapshotRejection
	for key, rejection := range rejections {
		if oldestKey == "" || rejection.RejectedAt.Before(oldest.RejectedAt) || (rejection.RejectedAt.Equal(oldest.RejectedAt) && key < oldestKey) {
			oldestKey = key
			oldest = rejection
		}
	}
	return oldestKey
}

func (m *Manager) active(id string) bool {
	j, ok := m.data.Jobs[id]
	return ok && j.State == Running && m.data.Sources[j.PDS] && j.Policy.Revision == m.policy.Current().Revision && (m.data.SourceRevisions[j.PDS] == 0 || j.SourceRevision == m.data.SourceRevisions[j.PDS])
}

// lockDeactivation is taken by every change that can make a job inactive
// (cancel, source removal or revision advance, policy update). It waits for
// in-flight job commits, so once the change returns no canceled job can still
// write. Never call it from inside a commit.
func (m *Manager) lockDeactivation() (unlock func()) {
	m.commitFence.Lock()
	m.mu.Lock()
	return func() {
		m.mu.Unlock()
		m.commitFence.Unlock()
	}
}

// commitGuard rejects a job's archive commit if the job became inactive or the
// policy moved past the admitted revision (0 if none was admitted), and
// otherwise blocks deactivation until the commit returns.
func (m *Manager) commitGuard(id string, admitted uint64) ingest.CommitGuard {
	return func(_ context.Context, commit func() error) error {
		m.commitFence.RLock()
		defer m.commitFence.RUnlock()
		m.mu.Lock()
		active := m.active(id) && (admitted == 0 || m.policy.Current().Revision == admitted)
		m.mu.Unlock()
		if !active {
			return ErrConflict
		}
		return commit()
	}
}

// Apply runs write if the job is active and holds the deactivation fence and,
// when policy adoption is bound, the policy admission token for the whole
// write, so cancel, source removal, and policy adoption wait for it to return.
// The callback cannot carry a commit guard; long preparations and callbacks
// that use the writer must use ApplyContext with its context instead. The
// callback must not call Cancel, Retry, TransitionOnce,
// AddSourceWithRevision, RemoveSourceWithRevision, or SetPolicy, because each
// waits for the exclusive deactivation fence that Apply holds shared through
// write and deadlocks; it must not call Adopt or Admit on the policy gate for
// the same reason. A nested Apply can also block while a deactivation is
// waiting for that fence.
func (m *Manager) Apply(id string, write func() error) error {
	m.mu.Lock()
	gate := m.gate
	m.mu.Unlock()
	if gate == nil {
		return m.applyFenced(id, 0, write)
	}
	return gate.Admit(context.Background(), func(policy selection.Policy) error {
		return m.applyFenced(id, policy.Revision, write)
	})
}

func (m *Manager) applyFenced(id string, admitted uint64, write func() error) error {
	m.commitFence.RLock()
	defer m.commitFence.RUnlock()
	m.mu.Lock()
	active := m.active(id) && (admitted == 0 || m.policy.Current().Revision == admitted)
	m.mu.Unlock()
	if !active {
		return ErrConflict
	}
	return write()
}

// ApplyContext validates job activity without holding Manager.mu across the
// caller's preparation or archive scan. A policy lease supplies the admitted
// revision for compatibility with callers reading policygate.Admission(ctx),
// and the commit guard on write's context keeps the job active through the
// durable snapshot commit.
func (m *Manager) ApplyContext(ctx context.Context, id string, write func(context.Context) error) error {
	m.mu.Lock()
	if !m.active(id) {
		m.mu.Unlock()
		return ErrConflict
	}
	gate := m.gate
	m.mu.Unlock()
	if gate == nil {
		return write(ingest.WithCommitGuard(ctx, m.commitGuard(id, 0)))
	}
	lease, err := gate.Lease(ctx)
	if err != nil {
		return err
	}
	policy := lease.Policy()
	m.mu.Lock()
	active := m.active(id) && m.policy.Current().Revision == policy.Revision
	m.mu.Unlock()
	if !active {
		return ErrConflict
	}
	return write(ingest.WithCommitGuard(policygate.WithAdmission(ctx, policy), m.commitGuard(id, policy.Revision)))
}

// SetTotalRepos records a known PDS snapshot size. PDSProcessor normally uses
// CheckpointEnumeration so retries never need to re-count earlier pages.
func (m *Manager) SetTotalRepos(id string, total int) error {
	if total < 0 {
		return ErrInvalidInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.active(id) {
		return ErrConflict
	}
	next := m.data.clone()
	job := next.Jobs[id]
	job.TotalRepos = total
	job.TotalReposKnown = true
	next.Jobs[id] = job
	return m.commit(next)
}

// CheckpointEnumeration atomically advances a completed inventory page and its
// active-repository subtotal. A retry begins at the saved cursor, so each page
// contributes to the eventual total at most once.
func (m *Manager) CheckpointEnumeration(id, cursor string, active int, complete bool) error {
	if active < 0 {
		return ErrInvalidInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.active(id) {
		return ErrConflict
	}
	next := m.data.clone()
	job := next.Jobs[id]
	enumeratedRepos := job.EnumeratedRepos + active
	totalRepos := job.TotalRepos
	totalReposKnown := job.TotalReposKnown
	if complete {
		totalRepos = enumeratedRepos
		totalReposKnown = true
	}
	if cursor == job.Cursor && enumeratedRepos == job.EnumeratedRepos && totalRepos == job.TotalRepos && totalReposKnown == job.TotalReposKnown {
		return nil
	}
	job.Cursor = cursor
	job.EnumeratedRepos = enumeratedRepos
	job.TotalRepos = totalRepos
	job.TotalReposKnown = totalReposKnown
	now := time.Now().UTC()
	job.LastProgressAt = &now
	if job.Evidence != nil {
		job.Evidence.LastProgressAt = now
	}
	next.Jobs[id] = job
	return m.commit(next)
}

// CheckpointInventory records one validated listRepos page and advances its
// cursor atomically with the job state. The caller must finish this one scan
// before it starts repository downloads, making the published denominator a
// frozen current-state snapshot rather than a moving PDS census.
//
// A page writes one key per new repository plus the progress record and reads
// nothing proportional to the inventory so far. The final page also removes
// completions the new listing no longer covers.
func (m *Manager) CheckpointInventory(id, cursor string, entries map[string]string, complete bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.active(id) {
		return ErrConflict
	}
	job := m.data.Jobs[id]
	batch := m.db.NewBatch()
	defer func() { _ = batch.Close() }()
	added, covered, err := m.stageInventoryPage(batch, job, entries)
	if err != nil {
		return err
	}
	enumeratedRepos := job.inventoryRepos + added
	totalRepos := job.TotalRepos
	totalReposKnown := job.TotalReposKnown
	if complete {
		totalRepos = enumeratedRepos
		totalReposKnown = true
	}
	if cursor == job.Cursor && added == 0 && enumeratedRepos == job.EnumeratedRepos && totalRepos == job.TotalRepos && totalReposKnown == job.TotalReposKnown {
		return nil
	}
	if complete {
		pruned, err := m.pruneUncoveredCompletions(batch, &job, entries, covered)
		if err != nil {
			return err
		}
		job.CompletedRepos -= pruned
	}
	job.inventoryPresent = true
	job.inventoryRepos += added
	job.coveredRepos += covered
	job.Cursor = cursor
	job.EnumeratedRepos = enumeratedRepos
	job.TotalRepos = totalRepos
	job.TotalReposKnown = totalReposKnown
	now := time.Now().UTC()
	job.LastProgressAt = &now
	if job.Evidence != nil {
		evidence := *job.Evidence
		evidence.LastProgressAt = now
		job.Evidence = &evidence
	}
	return m.commitProgress(batch, job)
}

// A repository already listed at another revision invalidates the listing. It
// returns the new entries and how many of them a completion already covers.
func (m *Manager) stageInventoryPage(batch *pebble.Batch, job Job, entries map[string]string) (added, covered int, err error) {
	for did, revision := range entries {
		isNew, isCovered, err := m.stageInventoryEntry(batch, job, did, revision)
		if err != nil {
			return 0, 0, err
		}
		if isNew {
			added++
		}
		if isCovered {
			covered++
		}
	}
	return added, covered, nil
}

// stageInventoryEntry stages did if it is not listed yet. It reports whether it
// was new and whether a completion already covers it.
func (m *Manager) stageInventoryEntry(batch *pebble.Batch, job Job, did, revision string) (isNew, isCovered bool, err error) {
	if did == "" {
		return false, false, &InputError{Code: "invalid_listing"}
	}
	existing, found, err := readInventoryRevision(m.db, job.ID, did)
	if err != nil {
		return false, false, err
	}
	if found {
		if existing != revision {
			return false, false, &InputError{Code: "invalid_listing"}
		}
		return false, false, nil
	}
	if err := batch.Set(inventoryEntryKey(job.ID, did), []byte(revision), nil); err != nil {
		return false, false, err
	}
	if job.CompletedRepos == 0 {
		return true, false, nil
	}
	completed, found, err := readCompletedRevision(m.db, job.ID, did)
	if err != nil {
		return false, false, err
	}
	return true, found && completedRevisionAtLeast(completed, revision), nil
}

const completionPruneBatchSize = 4096

// pruneUncoveredCompletions deletes every completion the final listing does not
// cover (unlisted, or listed at a newer revision). pageEntries is the final
// page, not yet durable; pageCovered is how many of its entries a completion
// covers.
//
// Each covering completion belongs to exactly one inventory entry, so when the
// counters say nothing is uncovered the completed keys are not read at all.
// Otherwise one pass merge-joins the sorted completed and inventory keys. Each
// full chunk of deletions commits on its own with the job's progress, so no
// batch grows with the listing; repeating a chunk is safe because the criterion
// depends only on the final listing. The last, partial chunk is staged in final
// and its size is returned, for the caller to subtract from the completed count.
func (m *Manager) pruneUncoveredCompletions(final *pebble.Batch, job *Job, pageEntries map[string]string, pageCovered int) (int, error) {
	if job.CompletedRepos == job.coveredRepos+pageCovered {
		return 0, nil
	}
	scan, err := openCompletionScan(m.db, job.ID, pageEntries)
	if err != nil {
		return 0, err
	}
	defer scan.close()
	chunk := make([][]byte, 0, completionPruneBatchSize)
	err = scan.eachUncovered(func(key []byte) error {
		chunk = append(chunk, slices.Clone(key))
		if len(chunk) < completionPruneBatchSize {
			return nil
		}
		if err := m.commitPrunedCompletions(job, chunk); err != nil {
			return err
		}
		chunk = chunk[:0]
		return nil
	})
	if err != nil {
		return 0, err
	}
	for _, key := range chunk {
		if err := final.Delete(key, nil); err != nil {
			return 0, err
		}
	}
	return len(chunk), nil
}

// completionScan walks a job's completed keys against its inventory and the
// final page, which is not durable yet.
type completionScan struct {
	completed       *pebble.Iterator
	completedPrefix []byte
	inventory       *pebble.Iterator
	join            keyJoin
	pageEntries     map[string]string
}

func openCompletionScan(r kvReader, jobID string, pageEntries map[string]string) (*completionScan, error) {
	completedPrefix, inventoryPrefix := completedJobPrefix(jobID), inventoryJobPrefix(jobID)
	completed, err := jobIter(r, completedPrefix, "")
	if err != nil {
		return nil, err
	}
	inventory, err := jobIter(r, inventoryPrefix, "")
	if err != nil {
		_ = completed.Close()
		return nil, err
	}
	scan := &completionScan{completed: completed, completedPrefix: completedPrefix, inventory: inventory, join: keyJoin{iter: inventory, prefix: inventoryPrefix}, pageEntries: pageEntries}
	if err := scan.join.start(); err != nil {
		scan.close()
		return nil, err
	}
	return scan, nil
}

func (s *completionScan) close() {
	_ = s.completed.Close()
	_ = s.inventory.Close()
}

// eachUncovered calls fn, in key order, with the key of every completion the
// final listing does not cover. The key is valid only during the call.
func (s *completionScan) eachUncovered(fn func(key []byte) error) error {
	for ok := s.completed.First(); ok; ok = s.completed.Next() {
		uncovered, err := s.isUncovered(s.completed.Key()[len(s.completedPrefix):], string(s.completed.Value()))
		if err != nil {
			return err
		}
		if !uncovered {
			continue
		}
		if err := fn(s.completed.Key()); err != nil {
			return err
		}
	}
	if err := s.completed.Error(); err != nil {
		return err
	}
	return s.inventory.Error()
}

// isUncovered looks did up in the final page, then in the durable inventory; did
// must ascend across calls, as the join requires.
func (s *completionScan) isUncovered(did []byte, completedRevision string) (bool, error) {
	listed, found := s.pageEntries[string(did)]
	if !found {
		var err error
		if listed, found, err = s.join.lookup(did); err != nil {
			return false, err
		}
	}
	return !found || !completedRevisionAtLeast(completedRevision, listed), nil
}

func (m *Manager) commitPrunedCompletions(job *Job, keys [][]byte) error {
	batch := m.db.NewBatch()
	defer func() { _ = batch.Close() }()
	for _, key := range keys {
		if err := batch.Delete(key, nil); err != nil {
			return err
		}
	}
	pruned := *job
	pruned.CompletedRepos -= len(keys)
	if err := m.commitProgress(batch, pruned); err != nil {
		return err
	}
	*job = pruned
	return nil
}

// Inventory returns the whole frozen listing in DID order, once the terminal
// page is durable. It is as large as the listing, so only callers with a bounded
// inventory (a recovery job) should use it; passes use UnresolvedInventoryPage.
func (m *Manager) Inventory(id string) ([]ListedRepository, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	job, err := m.frozenInventoryJobLocked(id)
	if err != nil {
		return nil, err
	}
	out := make([]ListedRepository, 0, job.inventoryRepos)
	err = scanInventory(m.db, id, "", func(repository ListedRepository) (bool, error) {
		out = append(out, repository)
		return true, nil
	})
	return out, err
}

// UnresolvedInventoryPage skips completed repositories without loading them, so
// a pass holds one page, not the listing.
func (m *Manager) UnresolvedInventoryPage(id, afterDID string, limit int) ([]ListedRepository, error) {
	if limit < 1 {
		return nil, ErrInvalidInput
	}
	m.mu.Lock()
	_, err := m.frozenInventoryJobLocked(id)
	m.mu.Unlock()
	if err != nil {
		return nil, err
	}
	page := make([]ListedRepository, 0, limit)
	// The inventory and completed iterators must read one point in time, or a
	// concurrent flush could make the merge-join mis-pair them. No lock needed.
	snapshot := m.db.NewSnapshot()
	defer func() { _ = snapshot.Close() }()
	err = scanUnresolved(snapshot, id, afterDID, func(repository ListedRepository) (bool, error) {
		page = append(page, repository)
		return len(page) < limit, nil
	})
	return page, err
}

func (m *Manager) frozenInventoryJobLocked(id string) (Job, error) {
	job, ok := m.data.Jobs[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	if !job.TotalReposKnown && job.Reason != ReasonRepositoryRecovery {
		return Job{}, ErrConflict
	}
	return job, nil
}

// ListedRepository is a validated direct-PDS snapshot coordinate frozen for a
// single job. It deliberately excludes CAR data and listing-only metadata.
type ListedRepository struct {
	DID      string
	Revision string
}

func (m *Manager) Checkpoint(id, did, rev, cursor string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.active(id) {
		return ErrConflict
	}
	j := m.data.Jobs[id]
	batch := m.db.NewBatch()
	defer func() { _ = batch.Close() }()
	if did != "" {
		// Legacy checkpoint callers supply no selected-record attribution.
		j.Evidence = nil
		if _, _, err := m.stageCompletion(batch, &j, did, rev); err != nil {
			return err
		}
	}
	j.Cursor = cursor
	j.LastProgressAt = timePointer(time.Now())
	return m.commitProgress(batch, j)
}

// CheckpointAcquisition atomically records a successful verified reconciliation
// and its selected-record evidence. A duplicate DID/revision cannot count twice.
func (m *Manager) CheckpointAcquisition(id, did, rev, cursor string, records int) error {
	if records < 0 {
		return ErrInvalidInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.active(id) {
		return ErrConflict
	}
	j := m.data.Jobs[id]
	batch := m.db.NewBatch()
	defer func() { _ = batch.Close() }()
	previous, existed, err := readCompletedRevision(m.db, id, did)
	if err != nil {
		return err
	}
	if existed {
		if previous == rev {
			return nil
		}
		return ErrConflict
	}
	if _, _, err := m.stageCompletion(batch, &j, did, rev); err != nil {
		return err
	}
	j.Cursor = cursor
	// Old partial inventories retain unknown attribution through completion.
	if j.Evidence != nil {
		now := time.Now().UTC()
		recordEvidence(&j, records, now)
		j.LastProgressAt = timePointer(now)
	}
	return m.commitProgress(batch, j)
}

// StatusInputs returns one coherent source, policy and job coordinate while
// holding the same lock used by policy/source updates.
func (m *Manager) StatusInputs() (map[string]bool, map[string]uint64, selection.Policy, []Job) {
	m.mu.Lock()
	defer m.mu.Unlock()
	list := make([]Job, 0, len(m.data.Jobs))
	for _, j := range m.data.Jobs {
		list = append(list, j.clone())
	}
	return maps.Clone(m.data.Sources), maps.Clone(m.data.SourceRevisions), m.policy.Current(), list
}

type Processor func(context.Context, Job) error

// InputError is safe, bounded outcome metadata, never a payload or raw error.
type InputError struct {
	Code        string
	Unavailable bool
}

func (e *InputError) Error() string { return e.Code }

func (m *Manager) Run(ctx context.Context, process Processor) error {
	var receipts sync.WaitGroup
	if err := m.startRunner(); err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(ctx)
	runDone := make(chan struct{})
	m.mu.Lock()
	m.receiptCancel, m.receiptDone = cancel, runDone
	m.mu.Unlock()
	defer func() {
		cancel()
		receipts.Wait()
		close(runDone)
		m.mu.Lock()
		m.receiptCancel, m.receiptDone = nil, nil
		m.mu.Unlock()
		m.stopRunner()
	}()
	for {
		if err := m.runPass(runCtx, process, &receipts); err != nil {
			m.mu.Lock()
			cancelReceipts := m.receiptCancel
			m.mu.Unlock()
			if cancelReceipts != nil {
				cancelReceipts()
			}
			receipts.Wait()
			return err
		}
	}
}

// Claim and register cancellation under the same lock so removal/policy changes
// cannot slip between the durable Running transition and the active worker.
func (m *Manager) runNext(ctx context.Context, process Processor) (bool, error) {
	m.mu.Lock()
	job, err := m.claimNextLocked()
	if err != nil || job.ID == "" {
		m.mu.Unlock()
		return false, err
	}
	jobCtx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.runningID = job.ID
	// Checkpoints update the manager's copy under mu, so the processor's copy
	// must be taken before the lock is released.
	claimed := job.clone()
	m.mu.Unlock()
	processErr := process(jobCtx, claimed)
	cancel()
	return true, m.finishJob(ctx, job.ID, processErr)
}

func (m *Manager) claimNextLocked() (Job, error) {
	now := time.Now().UTC()
	for _, job := range m.data.Jobs {
		if job.State != Pending {
			continue
		}
		dueAt, found, err := m.pendingJobDueLocked(job, now)
		if err != nil {
			return Job{}, err
		}
		if !found || dueAt.After(now) {
			continue
		}
		if current := m.data.SourceRevisions[job.PDS]; current > 0 && job.SourceRevision != current {
			next := m.data.clone()
			job.State = Canceled
			job.RecoveryFollowupDIDs = nil
			job.ErrorCode = "source_revision_changed"
			job.FinishedAt = time.Now().UTC()
			next.Jobs[job.ID] = job
			if err := m.commit(next); err != nil {
				return Job{}, err
			}
			continue
		}
		next := m.data.clone()
		job.State = Running
		if job.Reason == ReasonRepositoryRecovery {
			sealed := true
			job.RecoveryScopeSealed = &sealed
		}
		job.Attempts++
		job.StartedAt = time.Now().UTC()
		next.Jobs[job.ID] = job
		if err := m.commit(next); err != nil {
			return Job{}, err
		}
		return job, nil
	}
	return Job{}, nil
}

func (m *Manager) finishJob(ctx context.Context, id string, processErr error) error {
	failure, warningJobID, err := m.persistJobOutcome(ctx, id, processErr)
	if err != nil {
		return err
	}
	if failure != nil {
		fields := []any{"job_id", warningJobID, "stage", failure.stage, "cause_class", failure.causeClass}
		if failure.repositoryDID != "" {
			fields = append(fields, "repository_did", failure.repositoryDID)
		}
		if failure.causeClass == pdsCauseHTTP && failure.httpStatus > 0 {
			fields = append(fields, "http_status", failure.httpStatus)
		}
		slog.Default().Warn("direct PDS backfill attempt failed or incomplete", fields...)
	}
	return nil
}

func (m *Manager) persistJobOutcome(ctx context.Context, id string, processErr error) (*pdsAttemptFailure, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cancel = nil
	m.runningID = ""
	// No outcome or receipt may outrun a queued completion. This also covers
	// shutdown, so finished repositories are not redone when Open resumes the job.
	if err := m.flushCompletionsLocked(); err != nil {
		return nil, "", err
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	} // Persisted Running resumes on Open.
	if !m.active(id) {
		return nil, "", nil
	}
	if errors.Is(processErr, errJobYield) {
		next := m.data.clone()
		job := next.Jobs[id]
		job.State = Pending
		job.ErrorCode = ""
		job.FinishedAt = time.Time{}
		next.Jobs[id] = job
		return nil, "", m.commit(next)
	}
	state, code, err := jobOutcome(processErr)
	if err != nil {
		return nil, "", err
	} // Local persistence/invariant failures stop the runtime.
	next := m.data.clone()
	job := next.Jobs[id]
	job.FinishedAt = time.Now().UTC()
	job.State = state
	var boundedFailure *pdsAttemptFailure
	if errors.As(processErr, &boundedFailure) && boundedFailure.repositoryDID != "" {
		if _, err := atmos.ParseDID(boundedFailure.repositoryDID); err == nil && len(boundedFailure.repositoryDID) <= 2048 {
			job.FailureRepository = boundedFailure.repositoryDID
		}
	}
	if state == Complete && job.SourceRevision != 0 && job.Reason != ReasonRepositoryRecovery {
		// This flag is written in the same durable job record as Complete, so a
		// process loss after local success replays the acknowledgement on restart.
		job.ReceiptPending = true
	}
	if code != "" {
		job.ErrorCode = code
	}
	if err := promoteRecoveryFollowups(&next, &job); err != nil {
		return nil, "", err
	}
	next.Jobs[id] = job
	if err := m.commit(next); err != nil {
		return nil, "", err
	}
	var failure *pdsAttemptFailure
	var warningJobID string
	if (state == Failed || state == Incomplete) && errors.As(processErr, &failure) {
		warningJobID = m.data.Jobs[id].ID
	}
	return failure, warningJobID, nil
}

func (m *Manager) flushReceipts(ctx context.Context, receipts *sync.WaitGroup) error {
	sender, pending, err := m.collectReceipts()
	if err != nil {
		return err
	}
	for _, job := range pending {
		receipts.Add(1)
		go func(job Job) {
			defer receipts.Done()
			m.deliverReceipt(ctx, sender, job)
		}(job)
	}
	return nil
}

func (m *Manager) collectReceipts() (ReceiptSender, []Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sender := m.receiptSender
	pending := make([]Job, 0)
	if sender == nil {
		return sender, pending, nil
	}
	now := time.Now().UTC()
	currentPolicyRevision := m.policy.Current().Revision
	next := m.data.clone()
	changed := false
	for _, job := range m.data.Jobs {
		if job.State != Complete || !job.ReceiptPending {
			continue
		}
		if job.Policy.Revision != currentPolicyRevision {
			job.ReceiptPending = false
			job.ReceiptRetryAt = time.Time{}
			job.ReceiptError = "policy_superseded"
			next.Jobs[job.ID] = job
			changed = true
			continue
		}
		if !job.ReceiptRetryAt.After(now) && !m.receiptRunning[job.ID] {
			m.receiptRunning[job.ID] = true
			pending = append(pending, job.clone())
		}
	}
	if changed {
		if err := m.commit(next); err != nil {
			return nil, nil, err
		}
	}
	return sender, pending, nil
}

func receiptAttemptContext(ctx context.Context, done <-chan struct{}) (context.Context, context.CancelFunc, <-chan struct{}) {
	receiptCtx, cancel := context.WithCancel(ctx)
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		select {
		case <-receiptCtx.Done():
		case <-done:
		}
		cancel()
	}()
	return receiptCtx, cancel, exited
}

func (m *Manager) deliverReceipt(ctx context.Context, sender ReceiptSender, job Job) {
	defer func() {
		m.mu.Lock()
		delete(m.receiptRunning, job.ID)
		m.mu.Unlock()
	}()
	m.mu.Lock()
	receiptDone := m.receiptDone
	m.mu.Unlock()
	receiptCtx := ctx
	if receiptDone != nil {
		var cancel context.CancelFunc
		var exited <-chan struct{}
		receiptCtx, cancel, exited = receiptAttemptContext(ctx, receiptDone)
		defer func() {
			cancel()
			<-exited
		}()
	}

	err := sender(receiptCtx, job)
	if receiptCtx.Err() != nil {
		return
	}
	if err != nil {
		if persistErr := m.recordReceiptFailure(job, err); persistErr != nil {
			slog.Error("persist receipt failure", "err", persistErr)
		}
		m.signalScheduler()
		return
	}
	if receiptCtx.Err() != nil {
		return
	}
	if err := m.recordReceiptSuccess(receiptCtx, job); err != nil {
		slog.Error("persist receipt success", "err", err)
	}
}

func (m *Manager) recordReceiptSuccess(ctx context.Context, job Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	next := m.data.clone()
	current, ok := next.Jobs[job.ID]
	if ctx.Err() != nil || !ok || current.State != Complete || !current.ReceiptPending || current.SourceRevision != job.SourceRevision {
		return nil
	}
	current.ReceiptPending = false
	current.ReceiptRetryAt = time.Time{}
	if current.Policy.Revision != m.policy.Current().Revision {
		current.ReceiptError = "policy_superseded"
	} else {
		current.ReceiptError = ""
	}
	next.Jobs[job.ID] = current
	return m.commit(next)
}

func (m *Manager) recordReceiptFailure(job Job, receiptErr error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	next := m.data.clone()
	current, ok := next.Jobs[job.ID]
	if !ok || current.State != Complete || !current.ReceiptPending || current.SourceRevision != job.SourceRevision {
		return nil
	}
	if errors.Is(receiptErr, ErrReceiptStale) {
		current.ReceiptPending = false
		current.ReceiptRetryAt = time.Time{}
		current.ReceiptError = "stale_source_revision"
	} else if errors.Is(receiptErr, ErrReceiptSourceMissing) {
		current.ReceiptPending = false
		current.ReceiptRetryAt = time.Time{}
		current.ReceiptError = "source_not_found"
	} else {
		current.ReceiptAttempts++
		current.ReceiptRetryAt = time.Now().UTC().Add(receiptBackoff(current.ReceiptAttempts))
		current.ReceiptError = "relay_unavailable"
	}
	next.Jobs[job.ID] = current
	return m.commit(next)
}

func receiptBackoff(attempts int) time.Duration {
	delay := receiptRetryBase
	for i := 1; i < attempts && delay < receiptRetryMax; i++ {
		delay *= 2
	}
	if delay > receiptRetryMax {
		return receiptRetryMax
	}
	return delay
}

func jobOutcome(err error) (State, string, error) {
	if err == nil {
		return Complete, "", nil
	}
	var input *InputError
	if errors.As(err, &input) {
		if input.Unavailable {
			return Incomplete, input.Code, nil
		}
		return Failed, input.Code, nil
	}
	if errors.Is(err, context.Canceled) {
		return Pending, "", nil
	}
	return "", "", err
}

// Previous versions mixed action receipts into Requests using an action/ prefix.
// Recognize their typed value, not only their key: a job request ID may itself
// start with action/. Keep every old receipt so journal retries remain safe.
func (d *data) migrateActionReceipts() {
	for key, value := range d.Requests {
		state, id, ok := strings.Cut(value, ":")
		if !strings.HasPrefix(key, "action/") || !ok || (State(state) != Pending && State(state) != Canceled) {
			continue
		}
		if _, exists := d.Jobs[id]; !exists {
			continue
		}
		if d.Actions == nil {
			d.Actions = map[string]string{}
		}
		d.Actions[strings.TrimPrefix(key, "action/")] = value
		delete(d.Requests, key)
	}
}
func (m *Manager) rememberRequest(next data, job Job, requestID string) (Job, error) {
	if requestID != "" {
		if next.Requests == nil {
			next.Requests = map[string]string{}
		}
		next.Requests[requestID] = job.ID
	}
	if err := m.commit(next); err != nil {
		return Job{}, err
	}
	return job.clone(), nil
}
func (m *Manager) canTransition(j Job, state State, hasReceipt bool) bool {
	if state == Pending {
		if j.Reason == ReasonRepositoryRecovery {
			if j.SourceRevision != m.data.SourceRevisions[j.PDS] {
				return false
			}
			owners, err := recoveryOwners(m.data)
			if err != nil {
				return false
			}
			admissions := 0
			for _, did := range j.RecoveryDIDs {
				if owner, exists := owners[did]; exists {
					if owner != j.ID {
						return false
					}
				} else {
					admissions++
				}
			}
			if len(owners)+admissions > recoveryScopeLimit {
				return false
			}
		}
		return m.data.Sources[j.PDS] && j.Policy.Revision == m.policy.Current().Revision && (j.State != Running || hasReceipt)
	}
	return j.State == Pending || j.State == Running || (hasReceipt && j.State == Canceled)
}

// latestRunAt is the job-list ordering key: the newest recorded run activity
// (last progress or last failure), falling back to creation time when neither
// exists. A job with no activity or creation time has the zero time and sorts
// last.
func latestRunAt(job Job) time.Time {
	latest := time.Time{}
	if job.LastProgressAt != nil && job.LastProgressAt.After(latest) {
		latest = *job.LastProgressAt
	}
	if job.LastFailure != nil && job.LastFailure.FailedAt.After(latest) {
		latest = job.LastFailure.FailedAt
	}
	if latest.IsZero() {
		latest = job.CreatedAt
	}
	return latest
}

func compareLatestRun(a, b Job) int {
	if byRecency := latestRunAt(b).Compare(latestRunAt(a)); byRecency != 0 {
		return byRecency
	}
	return strings.Compare(a.ID, b.ID)
}

// ListForDiagnostics returns job snapshots without completed repository sets,
// newest run first. The sort key is the newest of LastProgressAt and
// LastFailure.FailedAt, falling back to CreatedAt; ascending job ID breaks
// ties, and a job with no activity or creation time sorts last. Progress and
// failure activity can move a job on a fresh listing, while an existing job ID
// remains a stable page cursor because pages resolve the cursor by position.
func (m *Manager) ListForDiagnostics() []Job {
	m.mu.Lock()
	out := make([]Job, 0, len(m.data.Jobs))
	for _, job := range m.data.Jobs {
		out = append(out, job.clone())
	}
	m.mu.Unlock()
	slices.SortFunc(out, compareLatestRun)
	return out
}

func validJobFailure(failure JobFailure) bool {
	if failure.Stage != pdsStageListRepos || failure.FailedAt.IsZero() {
		return false
	}
	switch failure.Category {
	case pdsCauseTimeout, pdsCauseCanceled, pdsCauseBodyRead, pdsCauseHTTP, pdsCauseTransport, pdsCauseUnknown:
	default:
		return false
	}
	if failure.Category == pdsCauseHTTP {
		return failure.HTTPStatus >= 100 && failure.HTTPStatus <= 599
	}
	return failure.HTTPStatus == 0
}

func (m *Manager) recordJobFailure(id string, failure JobFailure) error {
	if !validJobFailure(failure) {
		return ErrInvalidInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.data.Jobs[id]; !ok {
		return ErrNotFound
	}
	next := m.data.clone()
	job := next.Jobs[id]
	job.LastFailure = &failure
	next.Jobs[id] = job
	return m.commit(next)
}

// The reset batch also records the restarted job; completed repositories stay.
func (m *Manager) commitInventoryReset(next data, id string, deleteRetries [][]byte) error {
	batch := m.db.NewBatch()
	defer batch.Close()
	if err := m.stageJobState(batch, next); err != nil {
		return err
	}
	prefix := inventoryJobPrefix(id)
	if err := batch.DeleteRange(prefix, store.PrefixUpperBound(prefix), nil); err != nil {
		return err
	}
	for _, key := range deleteRetries {
		if err := batch.Delete(key, nil); err != nil {
			return err
		}
	}
	if err := m.commitBatch(batch); err != nil {
		return err
	}
	m.data = next
	m.signalScheduler()
	return nil
}
func (m *Manager) startRunner() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.running {
		return ErrConflict
	}
	m.running = true
	return nil
}

func (m *Manager) stopRunner() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.running = false
}

func (m *Manager) runPass(ctx context.Context, process Processor, receipts *sync.WaitGroup) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := m.flushReceipts(ctx, receipts); err != nil {
		return err
	}
	worked, err := m.runNext(ctx, process)
	if err != nil || worked {
		return err
	}
	return m.waitForWork(ctx)
}

func (m *Manager) waitForWork(ctx context.Context) error {
	delay, found, err := m.nextWorkDelay()
	if err != nil {
		return err
	}
	if found && delay <= 0 {
		return nil
	}
	var timer *time.Timer
	var timerC <-chan time.Time
	if found {
		timer = time.NewTimer(delay)
		timerC = timer.C
		defer timer.Stop()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-m.wake:
		return nil
	case <-timerC:
		return nil
	}
}

func (m *Manager) completedRevision(id, did string) (string, bool, error) {
	return readCompletedRevision(m.db, id, did)
}
