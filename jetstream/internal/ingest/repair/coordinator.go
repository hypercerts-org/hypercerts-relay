package repair

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/jcalabro/atmos"
	atmosapi "github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/cbor"
	atmossync "github.com/jcalabro/atmos/sync"
)

// Public defaults for the repair pipeline budgets.
const (
	DefaultWorkers       = defaultWorkers
	DefaultHostWorkers   = defaultHostWork
	DefaultChunkRows     = defaultChunk
	DefaultMaxActiveJobs = defaultMaxJobs
	DefaultMaxStageBytes = defaultMaxStage
	DefaultMaxInboxRows  = defaultInboxRow
	DefaultMaxInboxBytes = defaultInboxByt
)

const (
	jobKeyPrefix    = "hypercerts/repair/job/"
	inboxKeyPrefix  = "hypercerts/repair/inbox/"
	jobSchemaVer    = 1
	defaultWorkers  = 2
	defaultChunk    = 128
	defaultMaxJobs  = 64
	defaultHostWork = 1
	defaultMaxStage = 32 << 20
	defaultInboxRow = 4096
	defaultInboxByt = 16 << 20
	defaultTermJobs = 256
)

var (
	errRepairGateClosed = errors.New("repair: gate closed")
	errInboxCommitSkip  = errors.New("repair: inbox commit does not fit")
)

const inboxSkipReason = "inbox_budget"

const policyChangedAfterPartialPublish = "collection policy changed after partial snapshot publish"

// InboxEnqueueOutcome reports the coordinator's exact decision for a gated
// live event under the coordinator lock. InboxSkippedCommit means the commit
// was not archived and a durable repair note was booked before returning.
type InboxEnqueueOutcome uint8

const (
	InboxGateClosed InboxEnqueueOutcome = iota
	InboxEnqueued
	InboxDuplicate
	InboxSkippedCommit
)

// Phase is the durable lifecycle phase of one repair job.
type Phase string

const (
	PhaseQueued     Phase = "queued"
	PhaseStaged     Phase = "staged"
	PhasePublishing Phase = "publishing"
	PhaseDraining   Phase = "draining"
	PhaseExternal   Phase = "external"
	PhaseComplete   Phase = "complete"
	PhaseIncomplete Phase = "incomplete"
	PhaseFailed     Phase = "failed"
)

func (p Phase) terminal() bool {
	return p == PhaseComplete || p == PhaseIncomplete || p == PhaseFailed
}

func (p Phase) active() bool { return !p.terminal() }

// Job is the durable non-payload repair obligation for one DID. It records
// the repair snapshot, staged payload path/checksum, gated inbox counters and
// ordering, skipped/discarded revs, durable retry state (Attempts, RetryAt,
// DrainAttempts), terminal-discard mode, failure code/message, and note token.
type Job struct {
	Version         int       `json:"version"`
	DID             string    `json:"did"`
	Generation      uint64    `json:"generation"`
	Phase           Phase     `json:"phase"`
	Source          string    `json:"source,omitempty"`
	Reason          string    `json:"reason,omitempty"`
	Host            string    `json:"host,omitempty"`
	PDS             string    `json:"pds,omitempty"`
	PolicyRevision  uint64    `json:"policyRevision"`
	Collections     []string  `json:"collections"`
	SnapshotRev     string    `json:"snapshotRev,omitempty"`
	SnapshotData    string    `json:"snapshotData,omitempty"`
	MarkerPayload   []byte    `json:"markerPayload,omitempty"`
	MarkerCursor    int64     `json:"markerCursor,omitempty"`
	WitnessedAt     int64     `json:"witnessedAt,omitempty"`
	StagePath       string    `json:"stagePath,omitempty"`
	StageSHA256     string    `json:"stageSha256,omitempty"`
	StageBytes      int64     `json:"stageBytes,omitempty"`
	RowCount        int       `json:"rowCount,omitempty"`
	NextRow         int       `json:"nextRow,omitempty"`
	InboxRows       int       `json:"inboxRows,omitempty"`
	InboxBytes      int64     `json:"inboxBytes,omitempty"`
	InboxOrder      int64     `json:"inboxOrder,omitempty"`
	InboxAcctSeq    int64     `json:"inboxAccountSeq,omitempty"`
	InboxIdentSeq   int64     `json:"inboxIdentitySeq,omitempty"`
	SkippedRev      string    `json:"skippedRev,omitempty"`
	Attempts        int       `json:"attempts,omitempty"`
	DrainAttempts   int       `json:"drainAttempts,omitempty"`
	RetryAt         time.Time `json:"retryAt,omitempty"`
	FailureCode     string    `json:"failureCode,omitempty"`
	FailureMessage  string    `json:"failureMessage,omitempty"`
	UnblockChain    bool      `json:"unblockChain,omitempty"`
	NoteToken       uint64    `json:"noteToken,omitempty"`
	Published       bool      `json:"published,omitempty"`
	External        bool      `json:"external,omitempty"`
	TerminalDiscard bool      `json:"terminalDiscard,omitempty"`
	AccountDeleted  bool      `json:"accountDeleted,omitempty"`
	AbandonedNote   bool      `json:"abandonedNote,omitempty"`
	DiscardedRev    string    `json:"discardedRev,omitempty"`
	CreatedAt       time.Time `json:"createdAt"`
	UpdatedAt       time.Time `json:"updatedAt"`
	CompletedAt     time.Time `json:"completedAt,omitempty"`
}

// InboxRecord is the durable non-payload header for one gated live event.
// Seq is the drain order key (upstream seq for live events; monotonic for
// synthetic async resyncs). UpstreamSeq is the original upstream seq. The
// payload rows live in a checksummed blob under <DataDir>/repair/inbox/.
type InboxRecord struct {
	Version        int       `json:"version"`
	DID            string    `json:"did"`
	Seq            int64     `json:"seq"`
	UpstreamSeq    int64     `json:"upstreamSeq,omitempty"`
	Kind           string    `json:"kind"`
	Rev            string    `json:"rev,omitempty"`
	DataCID        string    `json:"dataCid,omitempty"`
	BlobPath       string    `json:"blobPath,omitempty"`
	BlobSHA256     string    `json:"blobSha256,omitempty"`
	BlobBytes      int64     `json:"blobBytes,omitempty"`
	RowCount       int       `json:"rowCount,omitempty"`
	PolicyRevision uint64    `json:"policyRevision,omitempty"`
	Collections    []string  `json:"collections,omitempty"`
	MarkerPayload  []byte    `json:"markerPayload,omitempty"`
	WitnessedAt    int64     `json:"witnessedAt,omitempty"`
	Attempted      bool      `json:"attempted,omitempty"`
	EnqueuedAt     time.Time `json:"enqueuedAt"`
}

// rowCharge is what one inbox record counts against MaxInboxRows. A record with
// no selected rows still costs one, so record metadata stays bounded and the
// job keeps its gate until the record is drained.
func (r *InboxRecord) rowCharge() int { return max(r.RowCount, 1) }

// JobStatus is a payload-free diagnostic snapshot of one durable repair job.
type JobStatus struct {
	DID         string    `json:"did"`
	Generation  uint64    `json:"generation"`
	Phase       Phase     `json:"phase"`
	Source      string    `json:"source,omitempty"`
	Reason      string    `json:"reason,omitempty"`
	Host        string    `json:"host,omitempty"`
	PolicyRev   uint64    `json:"policyRevision"`
	SnapshotRev string    `json:"snapshotRev,omitempty"`
	RowCount    int       `json:"rowCount,omitempty"`
	NextRow     int       `json:"nextRow,omitempty"`
	InboxRows   int       `json:"inboxRows,omitempty"`
	InboxBytes  int64     `json:"inboxBytes,omitempty"`
	SkippedRev  string    `json:"skippedRev,omitempty"`
	StageBytes  int64     `json:"stageBytes,omitempty"`
	Attempts    int       `json:"attempts,omitempty"`
	FailureCode string    `json:"failureCode,omitempty"`
	CreatedAt   time.Time `json:"createdAt"`
	UpdatedAt   time.Time `json:"updatedAt"`
	CompletedAt time.Time `json:"completedAt,omitempty"`
}

// ResyncRequest describes one full-repo replacement handed to the coordinator
// for durable staging and publication (live repair fetch, failed-repo retry,
// or external PDS gate).
type ResyncRequest struct {
	DID             string
	Rev             string
	EnvelopePayload []byte
	MarkerCursor    int64
	Source          string
	Reason          string
	Host            string
	PDS             string
	ChainDataCID    string
	UnblockChain    bool
	NoteToken       uint64
	WitnessedAt     int64
	Iterate         func(collections []string, emit func(segment.Event) error) error
}

// InboxInput describes one validated gated live event offered to the durable
// inbox. TryEnqueueInbox never waits on repair budgets.
type InboxInput struct {
	DID           string
	Seq           int64
	Kind          string
	Rev           string
	DataCID       string
	Rows          []segment.Event
	MarkerPayload []byte
	WitnessedAt   int64
}

// Config configures one Coordinator: shared store/filesystem/policy/writer,
// bounded job, stage and per-DID inbox budgets, worker counts, and optional
// policy-change recovery callback. Zero budgets/worker counts use the package
// defaults.
type Config struct {
	Store          *store.Store
	DataDir        string
	FS             vfs.FS
	Policy         *selection.Manager
	PolicyGate     func() *policygate.Gate
	Writer         func() *ingest.Writer
	Attribution    *attribution.Manager
	StreamID       string
	SyncStateStore *syncstate.PebbleStateStore
	Logger         *slog.Logger
	Metrics        *Metrics

	Workers         int
	HostWorkers     int
	ChunkRows       int
	MaxActiveJobs   int
	MaxStageBytes   int64
	MaxInboxRows    int
	MaxInboxBytes   int64
	MaxTerminalJobs int
	StaleAfter      time.Duration
	Now             func() time.Time

	OnPolicyChanged func(context.Context, string) error
}

// Coordinator owns durable per-DID repair jobs, gates/inboxes, publish
// workers, and the fetcher-facing need accessor. Live ingestion never blocks
// on it; TryEnqueueInbox only does short local work or returns a skip outcome.
type Coordinator struct {
	cfg Config
	fs  vfs.FS
	now func() time.Time

	mu             sync.Mutex
	stageMu        sync.Mutex
	jobs           map[string]*Job
	claimed        map[string]bool
	pendingGates   map[string]uint64
	inboxLocks     [256]sync.Mutex
	inboxWriters   map[string]int
	hostLimits     map[string]chan struct{}
	watchers       map[*watchEntry]struct{}
	workNotify     chan struct{}
	reservedJobs   int
	stageTotal     int64
	inboxTotalRows int
	inboxTotalByt  int64

	gate atomic.Pointer[policygate.Gate]
	wg   sync.WaitGroup

	needs            *NeedStore
	fetchGateCh      chan struct{}
	terminalFailures *terminalFailureLog
	archiveScans     atomic.Int64
	drainBatches     atomic.Int64
}

func applyOpenDefaults(cfg *Config) {
	if cfg.FS == nil {
		cfg.FS = vfs.Default
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Metrics == nil {
		cfg.Metrics = &Metrics{}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Workers <= 0 {
		cfg.Workers = defaultWorkers
	}
	if cfg.HostWorkers <= 0 {
		cfg.HostWorkers = defaultHostWork
	}
	if cfg.ChunkRows <= 0 {
		cfg.ChunkRows = defaultChunk
	}
	if cfg.MaxActiveJobs <= 0 {
		cfg.MaxActiveJobs = defaultMaxJobs
	}
	if cfg.MaxStageBytes <= 0 {
		cfg.MaxStageBytes = defaultMaxStage
	}
	if cfg.MaxInboxRows <= 0 {
		cfg.MaxInboxRows = defaultInboxRow
	}
	if cfg.MaxInboxBytes <= 0 {
		cfg.MaxInboxBytes = defaultInboxByt
	}
	if cfg.MaxTerminalJobs <= 0 {
		cfg.MaxTerminalJobs = defaultTermJobs
	}
	if cfg.StaleAfter <= 0 {
		cfg.StaleAfter = 10 * time.Minute
	}
}

// Open validates cfg, creates repair storage roots, and recovers durable
// jobs/gates/inboxes before returning.
func Open(cfg Config) (*Coordinator, error) {
	if cfg.Store == nil {
		return nil, errors.New("repair: Store is required")
	}
	if cfg.DataDir == "" {
		return nil, errors.New("repair: DataDir is required")
	}
	applyOpenDefaults(&cfg)
	needs, err := OpenNeedStore(cfg.Store, cfg.Now)
	if err != nil {
		return nil, err
	}
	c := &Coordinator{
		cfg: cfg, fs: cfg.FS, now: cfg.Now,
		jobs: map[string]*Job{}, claimed: map[string]bool{},
		pendingGates: map[string]uint64{},
		inboxWriters: map[string]int{}, hostLimits: map[string]chan struct{}{},
		watchers: map[*watchEntry]struct{}{}, workNotify: make(chan struct{}, 1),
		needs: needs, fetchGateCh: make(chan struct{}, 1),
		terminalFailures: newTerminalFailureLog(cfg.Logger, cfg.Now),
	}
	needs.onAbandon = func(need *Need, cause, code string) {
		c.cfg.Logger.Warn("repair: abandoned durable repair note",
			"did", need.DID, "cause", cause, "code", code,
			"reason", need.Reason, "requiredRev", need.RequiredRev)
		c.cfg.Metrics.abandoned(code)
	}
	needs.onAbandoned = func(need *Need) {
		c.markNoteAbandoned(need.DID)
	}
	for _, dir := range []string{c.root(), c.stageDir(), c.inboxDir()} {
		if err := ingest.MkdirAllSyncedFS(c.fs, dir, 0o755, "repair"); err != nil {
			return nil, err
		}
	}
	if err := c.recover(); err != nil {
		return nil, err
	}
	c.refreshNeedMetrics()
	return c, nil
}

func (c *Coordinator) SetPolicyGate(g *policygate.Gate) { c.gate.Store(g) }
func (c *Coordinator) policyGate() *policygate.Gate {
	if g := c.gate.Load(); g != nil {
		return g
	}
	if c.cfg.PolicyGate != nil {
		return c.cfg.PolicyGate()
	}
	return nil
}

func (c *Coordinator) root() string     { return c.fs.PathJoin(c.cfg.DataDir, "repair") }
func (c *Coordinator) stageDir() string { return c.fs.PathJoin(c.root(), "stage") }
func (c *Coordinator) inboxDir() string { return c.fs.PathJoin(c.root(), "inbox") }
func (c *Coordinator) absPath(rel string) string {
	return c.fs.PathJoin(c.root(), rel)
}

func didHash(did string) string {
	sum := sha256.Sum256([]byte(did))
	return hex.EncodeToString(sum[:])
}
func jobKey(did string) []byte         { return []byte(jobKeyPrefix + didHash(did)) }
func inboxDIDPrefix(did string) []byte { return []byte(inboxKeyPrefix + didHash(did) + "/") }
func inboxKey(did string, seq int64) []byte {
	return []byte(fmt.Sprintf("%s%s/%020d", inboxKeyPrefix, didHash(did), seq))
}
func inboxKeySeq(key []byte, did string) (int64, bool) {
	prefix := string(inboxDIDPrefix(did))
	if !strings.HasPrefix(string(key), prefix) {
		return 0, false
	}
	var seq int64
	if _, err := fmt.Sscanf(strings.TrimPrefix(string(key), prefix), "%d", &seq); err != nil {
		return 0, false
	}
	return seq, true
}

func encodeJob(job *Job) ([]byte, error) {
	cp := *job
	cp.Version = jobSchemaVer
	if len(cp.FailureMessage) > 512 {
		cp.FailureMessage = cp.FailureMessage[:512]
	}
	return json.Marshal(&cp)
}
func decodeJob(b []byte) (*Job, error) {
	var job Job
	if err := json.Unmarshal(b, &job); err != nil {
		return nil, fmt.Errorf("repair: decode job: %w", err)
	}
	if job.Version != jobSchemaVer || job.DID == "" || job.Generation == 0 || job.Phase == "" {
		return nil, errors.New("repair: invalid durable job metadata")
	}
	return &job, nil
}
func encodeInbox(rec *InboxRecord) ([]byte, error) {
	cp := *rec
	cp.Version = jobSchemaVer
	return json.Marshal(&cp)
}
func decodeInbox(b []byte) (*InboxRecord, error) {
	var rec InboxRecord
	if err := json.Unmarshal(b, &rec); err != nil {
		return nil, fmt.Errorf("repair: decode inbox record: %w", err)
	}
	if rec.Version != jobSchemaVer || rec.DID == "" || rec.Seq <= 0 || rec.Kind == "" {
		return nil, errors.New("repair: invalid durable inbox metadata")
	}
	return &rec, nil
}

func (c *Coordinator) putJobLocked(job *Job) error {
	b, err := encodeJob(job)
	if err != nil {
		return err
	}
	if err := c.cfg.Store.Set(jobKey(job.DID), b, store.SyncWrites); err != nil {
		return fmt.Errorf("repair: persist job %s: %w", job.DID, err)
	}
	prior := c.jobs[job.DID]
	c.jobs[job.DID] = job
	// A new generation forgets the old one, so drop the stage blob it retained.
	if prior != nil && prior.Generation != job.Generation && prior.StagePath != "" {
		if err := removePath(c.fs, c.absPath(prior.StagePath)); err != nil {
			c.cfg.Logger.Warn("repair: persist replaced stage unlink", "did", job.DID, "err", err)
		}
	}
	return nil
}

func (c *Coordinator) recover() error {
	iter, err := c.cfg.Store.NewIter(&pebble.IterOptions{
		LowerBound: []byte(jobKeyPrefix), UpperBound: store.PrefixUpperBound([]byte(jobKeyPrefix)),
	})
	if err != nil {
		return fmt.Errorf("repair: open job scan: %w", err)
	}
	var loaded []*Job
	for iter.First(); iter.Valid(); iter.Next() {
		val, err := iter.ValueAndErr()
		if err != nil {
			_ = iter.Close()
			return fmt.Errorf("repair: read job: %w", err)
		}
		job, err := decodeJob(val)
		if err != nil {
			_ = iter.Close()
			return err
		}
		loaded = append(loaded, job)
	}
	if err := iter.Error(); err != nil {
		_ = iter.Close()
		return fmt.Errorf("repair: iterate jobs: %w", err)
	}
	_ = iter.Close()

	inboxIt, err := c.cfg.Store.NewIter(&pebble.IterOptions{
		LowerBound: []byte(inboxKeyPrefix), UpperBound: store.PrefixUpperBound([]byte(inboxKeyPrefix)),
	})
	if err != nil {
		return fmt.Errorf("repair: open inbox scan: %w", err)
	}
	inboxByDID := map[string][]*InboxRecord{}
	for inboxIt.First(); inboxIt.Valid(); inboxIt.Next() {
		val, err := inboxIt.ValueAndErr()
		if err != nil {
			_ = inboxIt.Close()
			return fmt.Errorf("repair: read inbox: %w", err)
		}
		rec, err := decodeInbox(val)
		if err != nil {
			_ = inboxIt.Close()
			return err
		}
		inboxByDID[rec.DID] = append(inboxByDID[rec.DID], rec)
	}
	if err := inboxIt.Error(); err != nil {
		_ = inboxIt.Close()
		return fmt.Errorf("repair: iterate inbox: %w", err)
	}
	_ = inboxIt.Close()

	c.mu.Lock()
	defer c.mu.Unlock()
	for _, job := range loaded {
		// Recompute all counters from durable state (L3): stale per-job
		// counters after a crash must not inflate budgets or gauges.
		job.InboxRows = 0
		job.InboxBytes = 0
		job.InboxOrder = 0
		job.InboxAcctSeq = 0
		job.InboxIdentSeq = 0
		job.StageBytes = 0
		if job.StagePath != "" {
			_, info, err := readBlob(c.fs, c.absPath(job.StagePath), job.StageSHA256, c.cfg.MaxStageBytes)
			if err != nil || info.Rows != job.RowCount || job.StageSHA256 == "" || info.SHA256 != job.StageSHA256 {
				if rmErr := removePath(c.fs, c.absPath(job.StagePath)); rmErr != nil {
					return rmErr
				}
				job.StagePath = ""
				job.StageSHA256 = ""
				job.StageBytes = 0
				if job.FailureCode == "" {
					job.FailureCode = "stage_corrupt"
					job.FailureMessage = "durable stage blob failed checksum validation"
				}
				if job.Phase.active() {
					job.Phase = PhaseDraining
				}
			} else {
				job.StageBytes = info.Bytes
			}
		}
		c.jobs[job.DID] = job
		if job.Phase.active() {
			c.cfg.Metrics.inc(c.cfg.Metrics.RecoveredJobs)
		}
	}
	for did, records := range inboxByDID {
		job := c.jobs[did]
		var rows int
		var bytes int64
		var corrupt bool
		for _, rec := range records {
			ok := true
			if rec.BlobPath != "" {
				rowsList, info, err := c.readInboxBlob(rec)
				if err != nil || info.Rows != rec.RowCount || info.Bytes != rec.BlobBytes || len(rowsList) != rec.RowCount {
					ok = false
				}
			}
			if job == nil {
				if rec.Kind == "account" || rec.Kind == "identity" {
					// Account and identity events must never be silently
					// dropped by orphan cleanup. Preserve the record (and its
					// blob, via cleanupOrphansLocked's keep set) for explicit
					// operator recovery instead of deleting it.
					c.cfg.Logger.Warn("repair: preserved orphan account/identity inbox record without job", "did", did, "seq", rec.Seq, "kind", rec.Kind)
					continue
				}
				// No owning job can drain this commit/sync record; delete it
				// explicitly rather than preserving an unreachable obligation.
				_ = c.cfg.Store.Delete(inboxKey(did, rec.Seq), store.SyncWrites)
				if rec.BlobPath != "" {
					_ = removePath(c.fs, c.absPath(rec.BlobPath))
				}
				c.cfg.Logger.Warn("repair: removed orphan inbox record without job", "did", did, "seq", rec.Seq)
				c.cfg.Metrics.failed("orphan_inbox")
				continue
			}
			if !ok {
				_ = c.cfg.Store.Delete(inboxKey(did, rec.Seq), store.SyncWrites)
				corrupt = true
				if rec.BlobPath != "" {
					_ = removePath(c.fs, c.absPath(rec.BlobPath))
				}
				continue
			}
			rows += rec.rowCharge()
			bytes += rec.BlobBytes
			if job != nil {
				if rec.Seq > job.InboxOrder {
					job.InboxOrder = rec.Seq
				}
				if rec.Kind == "account" && rec.UpstreamSeq > job.InboxAcctSeq {
					job.InboxAcctSeq = rec.UpstreamSeq
				}
				if rec.Kind == "identity" && rec.UpstreamSeq > job.InboxIdentSeq {
					job.InboxIdentSeq = rec.UpstreamSeq
				}
			}
		}
		if job != nil {
			job.InboxRows = rows
			job.InboxBytes = bytes
			if corrupt && (job.FailureCode == "" || job.FailureCode == "worker_error") {
				job.FailureCode = "inbox_corrupt"
				job.FailureMessage = "durable inbox blob failed checksum validation"
			}
			if corrupt && job.Phase.active() {
				job.Phase = PhaseDraining
			}
		}
	}
	for _, job := range c.jobs {
		if job.FailureCode != "" && job.Phase == PhaseComplete {
			job.Phase = PhaseIncomplete
			job.CompletedAt = c.now()
			job.UpdatedAt = job.CompletedAt
			c.cfg.Metrics.failed(job.FailureCode)
		}
		if job.FailureCode == "stage_corrupt" && job.InboxRows == 0 && job.Phase.active() {
			// No inbox to drain; terminalize the explicit stage failure.
			job.Phase = PhaseIncomplete
			job.CompletedAt = c.now()
			job.UpdatedAt = job.CompletedAt
			c.cfg.Metrics.failed(job.FailureCode)
		}
		if job.Phase == PhaseExternal {
			job.Phase = PhaseDraining
			if job.FailureCode == "" {
				job.FailureCode = "interrupted_external"
				job.FailureMessage = "external reconcile interrupted by restart"
			}
			job.UpdatedAt = c.now()
		}
		if job.Phase.terminal() && job.InboxRows > 0 {
			// Reclaim orphaned inbox work under a terminal job: re-open the
			// gate in draining phase so the worker finishes or fails it
			// explicitly instead of silently stranding records. Unpublished
			// terminal jobs use terminal discard so account/identity records
			// are applied and commits/syncs are dropped with a note.
			if !job.Published && job.Phase != PhaseComplete {
				job.TerminalDiscard = true
				if job.FailureCode == "" {
					job.FailureCode = "worker_error"
				}
			}
			job.Phase = PhaseDraining
			job.UpdatedAt = c.now()
		}
		if job.Phase.terminal() && job.FailureCode != "" {
			c.ensureFailureNoteLocked(job, job.FailureCode)
			c.logTerminalFailure(job.DID, job.FailureCode, job.FailureMessage)
		}
		if err := c.putJobLocked(job); err != nil {
			return err
		}
	}
	for _, job := range c.jobs {
		if job.Phase == PhaseComplete && job.NoteToken != 0 {
			if _, err := c.needs.clearNeedForJob(job.DID, job.SnapshotRev, job.NoteToken); err != nil {
				return err
			}
		}
	}
	c.pruneTerminalLocked()
	c.cleanupOrphansLocked()
	c.refreshMetricsLocked()
	return nil
}

func (c *Coordinator) cleanupOrphansLocked() {
	keep := map[string]struct{}{}
	for _, job := range c.jobs {
		if job.StagePath != "" {
			keep[job.StagePath] = struct{}{}
		}
	}
	it, err := c.cfg.Store.NewIter(&pebble.IterOptions{
		LowerBound: []byte(inboxKeyPrefix), UpperBound: store.PrefixUpperBound([]byte(inboxKeyPrefix)),
	})
	if err == nil {
		for it.First(); it.Valid(); it.Next() {
			v, _ := it.ValueAndErr()
			if rec, err := decodeInbox(append([]byte(nil), v...)); err == nil && rec.BlobPath != "" {
				keep[rec.BlobPath] = struct{}{}
			}
		}
		_ = it.Close()
	}
	c.pruneBlobDir(c.stageDir(), "stage/", keep)
	c.pruneBlobDir(c.inboxDir(), "inbox/", keep)
}

func isTempBlobPath(name, rel string) bool {
	return strings.Contains(name, ".tmp.") || strings.HasSuffix(rel, ".tmp")
}

func (c *Coordinator) pruneBlobFile(full, name, rel string, keep map[string]struct{}) {
	if isTempBlobPath(name, rel) {
		_ = removePath(c.fs, full)
		return
	}
	if _, ok := keep[rel]; !ok {
		_ = removePath(c.fs, full)
	}
}

func (c *Coordinator) pruneNestedBlobDir(full, name, relPrefix string, keep map[string]struct{}) {
	sub, err := c.fs.List(full)
	if err != nil {
		return
	}
	for _, subName := range sub {
		subFull := c.fs.PathJoin(full, subName)
		subInfo, err := c.fs.Stat(subFull)
		if err != nil || subInfo.IsDir() {
			continue
		}
		rel := relPrefix + name + "/" + subName
		c.pruneBlobFile(subFull, subName, rel, keep)
	}
	if remaining, err := c.fs.List(full); err == nil && len(remaining) == 0 && relPrefix == "inbox/" {
		_ = c.fs.Remove(full)
		_ = syncParent(c.fs, full)
	}
}

func (c *Coordinator) pruneBlobDir(dir, relPrefix string, keep map[string]struct{}) {
	entries, err := c.fs.List(dir)
	if err != nil {
		return
	}
	for _, name := range entries {
		full := c.fs.PathJoin(dir, name)
		info, err := c.fs.Stat(full)
		if err != nil {
			continue
		}
		if info.IsDir() {
			c.pruneNestedBlobDir(full, name, relPrefix, keep)
			continue
		}
		c.pruneBlobFile(full, name, relPrefix+name, keep)
	}
}

func (c *Coordinator) pruneTerminalLocked() {
	var terminal []*Job
	for _, job := range c.jobs {
		if job.Phase.terminal() && job.InboxRows == 0 && job.InboxBytes == 0 {
			terminal = append(terminal, job)
		}
	}
	if len(terminal) <= c.cfg.MaxTerminalJobs {
		return
	}
	slices.SortFunc(terminal, func(a, b *Job) int {
		if a.CompletedAt.Before(b.CompletedAt) {
			return -1
		}
		if a.CompletedAt.After(b.CompletedAt) {
			return 1
		}
		return strings.Compare(a.DID, b.DID)
	})
	for _, job := range terminal[:len(terminal)-c.cfg.MaxTerminalJobs] {
		_ = c.cfg.Store.Delete(jobKey(job.DID), store.SyncWrites)
		if job.StagePath != "" {
			if err := removePath(c.fs, c.absPath(job.StagePath)); err != nil {
				c.cfg.Logger.Warn("repair: persist pruned stage unlink", "did", job.DID, "err", err)
			}
		}
		delete(c.jobs, job.DID)
	}
}

// markBecameIncompleteLocked records an incomplete outcome without silently
// dropping already-gated inbox events: if the DID has inbox records, keep the
// gate active in PhaseDraining (with FailureCode) so a worker drains them
// before the terminal incomplete transition.
func (c *Coordinator) markBecameIncompleteLocked(job *Job, code, message string) {
	if job.Phase.terminal() {
		return
	}
	if len(message) > 512 {
		message = message[:512]
	}
	job.FailureCode = code
	job.FailureMessage = message
	if job.InboxRows > 0 {
		job.Phase = PhaseDraining
	} else {
		job.Phase = PhaseIncomplete
		job.CompletedAt = c.now()
		c.cfg.Metrics.failed(code)
	}
	job.UpdatedAt = c.now()
	if job.StagePath != "" {
		if err := removePath(c.fs, c.absPath(job.StagePath)); err != nil {
			c.cfg.Logger.Warn("repair: persist stage unlink", "did", job.DID, "err", err)
		} else {
			job.StagePath = ""
		}
	}
	if job.StagePath == "" {
		job.StageSHA256 = ""
		job.StageBytes = 0
	}
	if job.Phase == PhaseIncomplete {
		c.ensureFailureNoteLocked(job, code)
		c.logTerminalFailure(job.DID, code, message)
	}
	_ = c.putJobLocked(job)
	c.broadcastLocked(job.DID)
	c.notifyFetchGateChange()
}

type watchEntry struct {
	did string
	ch  chan struct{}
}

func (c *Coordinator) broadcastLocked(did string) {
	// Every watcher receives every broadcast; entries are removed before
	// closing so a channel can never be closed twice even across DIDs.
	entries := c.watchers
	c.watchers = map[*watchEntry]struct{}{}
	for entry := range entries {
		close(entry.ch)
	}
	select {
	case c.workNotify <- struct{}{}:
	default:
	}
	c.refreshMetricsLocked()
}

func (c *Coordinator) watchLocked(did string) chan struct{} {
	entry := &watchEntry{did: did, ch: make(chan struct{})}
	c.watchers[entry] = struct{}{}
	return entry.ch
}

func (c *Coordinator) refreshMetricsLocked() {
	var active, gates, rows int
	var bytes int64
	var stage int64
	var progress int
	var oldest time.Time
	var stale int
	now := c.now()
	for _, job := range c.jobs {
		if job.Phase.active() {
			active++
			gates++
			stage += job.StageBytes
			rows += job.InboxRows
			bytes += job.InboxBytes
			progress += job.NextRow
			if oldest.IsZero() || job.CreatedAt.Before(oldest) {
				oldest = job.CreatedAt
			}
			if now.Sub(job.UpdatedAt) > c.cfg.StaleAfter {
				stale++
			}
		}
	}
	c.cfg.Metrics.set(c.cfg.Metrics.ActiveGates, float64(gates))
	c.cfg.Metrics.set(c.cfg.Metrics.QueueDepth, float64(active))
	if oldest.IsZero() {
		c.cfg.Metrics.set(c.cfg.Metrics.QueueOldestAge, 0)
	} else {
		c.cfg.Metrics.set(c.cfg.Metrics.QueueOldestAge, now.Sub(oldest).Seconds())
	}
	c.cfg.Metrics.set(c.cfg.Metrics.InboxRows, float64(rows))
	c.cfg.Metrics.set(c.cfg.Metrics.InboxBytes, float64(bytes))
	c.cfg.Metrics.set(c.cfg.Metrics.StageBytes, float64(stage))
	c.cfg.Metrics.set(c.cfg.Metrics.PublishingProgress, float64(progress))
	c.cfg.Metrics.set(c.cfg.Metrics.StaleJobs, float64(stale))
	if c.needs != nil {
		c.cfg.Metrics.set(c.cfg.Metrics.Needs, float64(c.needs.Count()))
	}
	c.stageTotal = stage
	c.inboxTotalRows = rows
	c.inboxTotalByt = bytes
}

// Status returns payload-free job diagnostics ordered by DID.
func (c *Coordinator) Status() []JobStatus {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refreshMetricsLocked()
	out := make([]JobStatus, 0, len(c.jobs))
	for _, job := range c.jobs {
		out = append(out, JobStatus{
			DID: job.DID, Generation: job.Generation, Phase: job.Phase,
			Source: job.Source, Reason: job.Reason, Host: job.Host,
			PolicyRev: job.PolicyRevision, SnapshotRev: job.SnapshotRev,
			RowCount: job.RowCount, NextRow: job.NextRow,
			InboxRows: job.InboxRows, InboxBytes: job.InboxBytes,
			SkippedRev: job.SkippedRev,
			StageBytes: job.StageBytes, Attempts: job.Attempts,
			FailureCode: job.FailureCode, CreatedAt: job.CreatedAt,
			UpdatedAt: job.UpdatedAt, CompletedAt: job.CompletedAt,
		})
	}
	slices.SortFunc(out, func(a, b JobStatus) int { return strings.Compare(a.DID, b.DID) })
	return out
}

// IsGated reports whether did currently has an active durable repair gate.
func (c *Coordinator) IsGated(did string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	job := c.jobs[did]
	return job != nil && job.Phase.active()
}

func (c *Coordinator) lease(ctx context.Context) (policygate.Lease, selection.Policy, error) {
	if gate := c.policyGate(); gate != nil {
		lease, err := gate.Lease(ctx)
		if err != nil {
			return policygate.Lease{}, selection.Policy{}, err
		}
		return lease, lease.Policy(), nil
	}
	if c.cfg.Policy != nil {
		return policygate.Lease{}, c.cfg.Policy.Current(), nil
	}
	return policygate.Lease{}, selection.Policy{}, errors.New("repair: collection policy unavailable")
}

// capturePolicy returns the coordinator's active collection policy, or ok=false
// when it was opened without a policy manager or gate (validation-only tests).
func (c *Coordinator) capturePolicy(ctx context.Context) (selection.Policy, bool, error) {
	if gate := c.policyGate(); gate != nil && gate.HasPolicy() {
		lease, err := gate.Lease(ctx)
		if err != nil {
			return selection.Policy{}, false, err
		}
		return lease.Policy(), true, nil
	}
	if c.cfg.Policy != nil {
		return c.cfg.Policy.Current(), true, nil
	}
	return selection.Policy{}, false, nil
}

func (c *Coordinator) withPolicyCommit(ctx context.Context, lease policygate.Lease, captured selection.Policy, fn func(selection.Policy) error) error {
	if gate := c.policyGate(); gate != nil {
		return gate.Commit(ctx, lease, fn)
	}
	if c.cfg.Policy != nil && c.cfg.Policy.Current().Revision != captured.Revision {
		return policygate.ErrPolicyChanged
	}
	return fn(captured)
}

func (c *Coordinator) fullPolicy(rev uint64) (attribution.Policy, error) {
	if c.cfg.Attribution != nil {
		return c.cfg.Attribution.LookupPolicy(rev)
	}
	if c.cfg.Policy != nil {
		cur := c.cfg.Policy.Current()
		if cur.Revision == rev {
			return attribution.Policy{Revision: cur.Revision, Collections: slices.Clone(cur.Collections)}, nil
		}
	}
	return attribution.Policy{Revision: rev}, nil
}

func (c *Coordinator) metadataFor(full attribution.Policy, provenance attribution.Provenance) *ingest.AttributionMetadata {
	if c.cfg.Attribution == nil {
		return nil
	}
	return &ingest.AttributionMetadata{StreamID: c.cfg.StreamID, Policy: full, Provenance: provenance}
}

func (c *Coordinator) activeJobCountLocked() int {
	n := c.reservedJobs
	for _, job := range c.jobs {
		if job.Phase.active() {
			n++
		}
	}
	return n
}

func (c *Coordinator) releasePendingGateLocked(did string, gen uint64) {
	if c.pendingGates[did] == gen {
		delete(c.pendingGates, did)
		if c.reservedJobs > 0 {
			c.reservedJobs--
		}
	}
}

// acquireNewGate atomically reserves an exclusive per-DID gate generation and
// an active-job slot, or reports that an active job already gates the DID.
func (c *Coordinator) acquireNewGate(ctx context.Context, did string) (gen uint64, existing bool, err error) {
	return c.acquireNewGateMode(ctx, did, true)
}

func (c *Coordinator) acquireNewGateMode(ctx context.Context, did string, waitPending bool) (gen uint64, existing bool, err error) {
	for {
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
		c.mu.Lock()
		if job := c.jobs[did]; job != nil && job.Phase.active() {
			c.mu.Unlock()
			return 0, true, nil
		}
		if _, pending := c.pendingGates[did]; pending {
			if !waitPending {
				c.mu.Unlock()
				return 0, true, nil
			}
			ch := c.watchLocked(did)
			c.mu.Unlock()
			select {
			case <-ctx.Done():
				return 0, false, ctx.Err()
			case <-ch:
			}
			continue
		}
		if c.activeJobCountLocked() >= c.cfg.MaxActiveJobs {
			ch := c.watchLocked("")
			c.mu.Unlock()
			c.cfg.Metrics.inc(c.cfg.Metrics.BackpressureEvents)
			c.cfg.Logger.WarnContext(ctx, "repair queue at active-job budget; backpressuring ingest",
				"max_active_jobs", c.cfg.MaxActiveJobs)
			select {
			case <-ctx.Done():
				return 0, false, ctx.Err()
			case <-ch:
			}
			continue
		}
		gen = c.nextGenerationLocked(did)
		c.pendingGates[did] = gen
		c.reservedJobs++
		c.mu.Unlock()
		return gen, false, nil
	}
}

func (c *Coordinator) inboxLockFor(did string) *sync.Mutex {
	var h uint32
	for i := 0; i < len(did); i++ {
		h = h*33 + uint32(did[i])
	}
	return &c.inboxLocks[h%uint32(len(c.inboxLocks))]
}

func (c *Coordinator) nextGenerationLocked(did string) uint64 {
	if job := c.jobs[did]; job != nil {
		return job.Generation + 1
	}
	return 1
}

func captureChainData(ctx context.Context, st *syncstate.PebbleStateStore, did, rev string) string {
	if st == nil {
		return ""
	}
	state, err := st.LoadChain(ctx, atmos.DID(did))
	if err != nil || state == nil || state.Rev != rev || !state.Data.Defined() {
		return ""
	}
	return state.Data.String()
}

func (c *Coordinator) stagePath(did string, gen uint64) string {
	return fmt.Sprintf("stage/%s-%020d.bin", didHash(did), gen)
}

func (c *Coordinator) inboxBlobRel(did string, seq int64) string {
	return fmt.Sprintf("inbox/%s/%020d.bin", didHash(did), seq)
}

func (c *Coordinator) waitStageBudget(ctx context.Context) error {
	for {
		c.mu.Lock()
		used := c.stageTotal
		budget := c.cfg.MaxStageBytes
		if used < budget {
			c.mu.Unlock()
			return nil
		}
		ch := c.watchLocked("")
		c.mu.Unlock()
		c.cfg.Metrics.inc(c.cfg.Metrics.BackpressureEvents)
		c.cfg.Logger.WarnContext(ctx, "repair staged-byte budget reached; backpressuring ingest",
			"stage_bytes", used, "budget", budget)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func (c *Coordinator) stageResyncBlob(ctx context.Context, did string, gen uint64, collections []string, iterate func([]string, func(segment.Event) error) error, globalRemaining int64) (string, blobInfo, bool, bool, error) {
	rel := c.stagePath(did, gen)
	bw, err := newBlobWriterLimits(c.fs, c.stageDir(), c.absPath(rel), globalRemaining, c.cfg.MaxStageBytes)
	if err != nil {
		return "", blobInfo{}, false, false, err
	}
	emit := func(row segment.Event) error {
		if row.DID != did {
			return fmt.Errorf("repair: resync row DID mismatch: %s", row.DID)
		}
		return bw.Add(row)
	}
	if err := iterate(collections, emit); err != nil {
		bw.Abort()
		if errors.Is(err, errBlobTooLarge) {
			return "", blobInfo{}, true, false, nil
		}
		if errors.Is(err, errStageBudgetFull) {
			return "", blobInfo{}, false, true, nil
		}
		return "", blobInfo{}, false, false, err
	}
	info, err := bw.Finish()
	if err != nil {
		if errors.Is(err, errBlobTooLarge) {
			return "", blobInfo{}, true, false, nil
		}
		if errors.Is(err, errStageBudgetFull) {
			return "", blobInfo{}, false, true, nil
		}
		return "", blobInfo{}, false, false, err
	}
	return rel, info, false, false, nil
}

// InterceptResync durably journals one full-repo replacement as a repair job
// (or gated inbox sync event when a job already gates the DID) before the
// caller advances its cursor.
func (c *Coordinator) InterceptResync(ctx context.Context, req ResyncRequest) (bool, error) {
	if req.DID == "" || req.Rev == "" || req.Iterate == nil {
		return false, errors.New("repair: invalid resync request")
	}
	for {
		gen, existing, err := c.acquireNewGate(ctx, req.DID)
		if err != nil {
			return false, err
		}
		if existing {
			return c.enqueueResyncInbox(ctx, req)
		}
		handled, retry, err := c.stageNewResyncJob(ctx, req, gen)
		if retry {
			continue
		}
		return handled, err
	}
}

// FetchGateChanges is signalled when a gate closes or a repair job ends, so
// the fetch scheduler can re-check notes deferred behind the gate.
func (c *Coordinator) FetchGateChanges() <-chan struct{} { return c.fetchGateCh }

func (c *Coordinator) notifyFetchGateChange() {
	if c.fetchGateCh == nil {
		return
	}
	select {
	case c.fetchGateCh <- struct{}{}:
	default:
	}
}

// InterceptRepairNeed stages a note-driven repair without the live inbox path.
// If a job or pending gate already owns the DID, it returns (false, nil) so the
// scheduler leaves the note for retry after the gate closes.
func (c *Coordinator) InterceptRepairNeed(ctx context.Context, req ResyncRequest) (bool, error) {
	if req.DID == "" || req.Rev == "" || req.Iterate == nil {
		return false, errors.New("repair: invalid resync request")
	}
	for {
		gen, existing, err := c.acquireNewGateMode(ctx, req.DID, false)
		if err != nil {
			return false, err
		}
		if existing {
			return false, nil
		}
		handled, retry, err := c.stageNewResyncJob(ctx, req, gen)
		if retry {
			continue
		}
		return handled, err
	}
}

func (c *Coordinator) releaseNewGate(did string, gen uint64) {
	c.mu.Lock()
	if c.pendingGates[did] == gen {
		c.releasePendingGateLocked(did, gen)
		c.broadcastLocked(did)
	}
	c.mu.Unlock()
	c.notifyFetchGateChange()
}

func (c *Coordinator) waitStageAttemptSlot(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.waitStageBudget(ctx)
}

func (c *Coordinator) stageAttemptLease(ctx context.Context) (policygate.Lease, selection.Policy, error) {
	lease, policy, err := c.lease(ctx)
	if err != nil {
		return policygate.Lease{}, selection.Policy{}, err
	}
	if policy.Revision == 0 {
		return policygate.Lease{}, selection.Policy{}, errors.New("repair: collection policy revision is zero")
	}
	return lease, policy, nil
}

func (c *Coordinator) waitStageBudgetFull(ctx context.Context, did string, gen uint64, seenTotal int64) error {
	c.mu.Lock()
	if c.pendingGates[did] != gen {
		c.mu.Unlock()
		return errors.New("repair: pending gate reservation lost")
	}
	if c.stageTotal != seenTotal {
		// The budget changed while this attempt was running; retry
		// immediately against the new remaining capacity.
		c.mu.Unlock()
		return nil
	}
	// Part of the budget may be free but not enough for this replacement.
	// Wait for a durable stage change instead of re-projecting and rewriting
	// the temp blob in a hot loop.
	ch := c.watchLocked("")
	c.mu.Unlock()
	c.cfg.Metrics.inc(c.cfg.Metrics.BackpressureEvents)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ch:
		return nil
	}
}

func (c *Coordinator) stageOversizeJob(req ResyncRequest, gen uint64, policy selection.Policy) error {
	now := c.now()
	job := &Job{
		Version: jobSchemaVer, DID: req.DID, Generation: gen,
		Phase: PhaseIncomplete, Source: req.Source, Reason: req.Reason,
		Host: req.Host, PDS: req.PDS, PolicyRevision: policy.Revision,
		Collections: slices.Clone(policy.Collections),
		SnapshotRev: req.Rev, SnapshotData: req.ChainDataCID,
		WitnessedAt: req.WitnessedAt, NoteToken: req.NoteToken,
		FailureCode: "stage_oversize", FailureMessage: "selected replacement exceeds repair stage byte budget",
		CreatedAt: now, UpdatedAt: now, CompletedAt: now,
	}
	c.mu.Lock()
	c.ensureFailureNoteLocked(job, "stage_oversize")
	c.logTerminalFailure(job.DID, "stage_oversize", job.FailureMessage)
	if err := c.putJobLocked(job); err != nil {
		c.mu.Unlock()
		return err
	}
	c.releasePendingGateLocked(req.DID, gen)
	c.cfg.Metrics.failed("stage_oversize")
	c.broadcastLocked(req.DID)
	c.mu.Unlock()
	return nil
}

func (c *Coordinator) buildStagedResyncJob(ctx context.Context, req ResyncRequest, gen uint64, policy selection.Policy, now time.Time, rel string, info blobInfo) *Job {
	job := &Job{
		Version: jobSchemaVer, DID: req.DID, Generation: gen,
		Phase: PhaseStaged, Source: req.Source, Reason: req.Reason,
		Host: req.Host, PDS: req.PDS, PolicyRevision: policy.Revision,
		Collections: slices.Clone(policy.Collections),
		SnapshotRev: req.Rev, SnapshotData: req.ChainDataCID,
		MarkerPayload: append([]byte(nil), req.EnvelopePayload...),
		NoteToken:     req.NoteToken,
		MarkerCursor:  req.MarkerCursor,
		WitnessedAt:   req.WitnessedAt,
		StagePath:     rel, StageSHA256: info.SHA256, StageBytes: info.Bytes,
		RowCount: info.Rows, UnblockChain: req.UnblockChain,
		CreatedAt: now, UpdatedAt: now,
	}
	if job.SnapshotData == "" && c.cfg.SyncStateStore != nil {
		job.SnapshotData = captureChainData(ctx, c.cfg.SyncStateStore, req.DID, req.Rev)
	}
	return job
}

func (c *Coordinator) commitStagedResyncJob(ctx context.Context, lease policygate.Lease, policy selection.Policy, did string, gen uint64, job *Job) error {
	return c.withPolicyCommit(ctx, lease, policy, func(selection.Policy) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.pendingGates[did] != gen {
			return errors.New("repair: pending gate reservation lost")
		}
		if err := c.putJobLocked(job); err != nil {
			return err
		}
		c.releasePendingGateLocked(did, gen)
		c.broadcastLocked(did)
		return nil
	})
}

func (c *Coordinator) stageNewResyncJobAttempt(ctx context.Context, req ResyncRequest, gen uint64) (bool, error) {
	if err := c.waitStageAttemptSlot(ctx); err != nil {
		return false, err
	}
	c.stageMu.Lock()
	lease, policy, err := c.stageAttemptLease(ctx)
	if err != nil {
		c.stageMu.Unlock()
		return false, err
	}
	c.mu.Lock()
	seenTotal := c.stageTotal
	remaining := c.cfg.MaxStageBytes - seenTotal
	c.mu.Unlock()
	rel, info, oversize, budgetFull, err := c.stageResyncBlob(ctx, req.DID, gen, policy.Collections, req.Iterate, remaining)
	if err != nil {
		c.stageMu.Unlock()
		return false, err
	}
	if budgetFull {
		c.stageMu.Unlock()
		return false, c.waitStageBudgetFull(ctx, req.DID, gen, seenTotal)
	}
	if oversize {
		c.stageMu.Unlock()
		if err := c.stageOversizeJob(req, gen, policy); err != nil {
			return false, err
		}
		return true, nil
	}
	job := c.buildStagedResyncJob(ctx, req, gen, policy, c.now(), rel, info)
	err = c.commitStagedResyncJob(ctx, lease, policy, req.DID, gen, job)
	c.stageMu.Unlock()
	if errors.Is(err, policygate.ErrPolicyChanged) {
		_ = removePath(c.fs, c.absPath(rel))
		return false, nil
	}
	if err != nil {
		_ = removePath(c.fs, c.absPath(rel))
		return false, err
	}
	return true, nil
}

func (c *Coordinator) stageNewResyncJob(ctx context.Context, req ResyncRequest, gen uint64) (bool, bool, error) {
	released := false
	release := func() {
		if !released {
			released = true
			c.releaseNewGate(req.DID, gen)
		}
	}
	for {
		done, err := c.stageNewResyncJobAttempt(ctx, req, gen)
		if err != nil {
			release()
			return false, false, err
		}
		if done {
			released = true
			return true, false, nil
		}
	}
}

func (c *Coordinator) inboxDirForDID(did string) string {
	return c.fs.PathJoin(c.inboxDir(), didHash(did))
}

func (c *Coordinator) releaseInboxWriterLocked(did string) {
	if c.inboxWriters[did] > 0 {
		c.inboxWriters[did]--
		if c.inboxWriters[did] == 0 {
			c.broadcastLocked(did)
		}
	}
}

func isBudgetErr(err error) bool {
	return errors.Is(err, errBlobTooLarge) || errors.Is(err, errStageBudgetFull)
}

func (c *Coordinator) enqueueResyncInbox(ctx context.Context, req ResyncRequest) (bool, error) {
	lock := c.inboxLockFor(req.DID)
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		lock.Lock()
		c.mu.Lock()
		live := c.jobs[req.DID]
		if live == nil || !live.Phase.active() {
			c.mu.Unlock()
			lock.Unlock()
			return c.InterceptResync(ctx, req)
		}
		baseRows, baseBytes := live.InboxRows, live.InboxBytes
		maxRows := c.cfg.MaxInboxRows - baseRows
		maxBytes := c.cfg.MaxInboxBytes - baseBytes
		baseOrder := live.InboxOrder
		if maxRows <= 0 || maxBytes <= 0 {
			ch := c.watchLocked(req.DID)
			c.mu.Unlock()
			lock.Unlock()
			c.cfg.Metrics.inc(c.cfg.Metrics.BackpressureEvents)
			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-ch:
			}
			continue
		}
		order := req.MarkerCursor
		if order <= baseOrder {
			order = baseOrder + 1
		}
		c.inboxWriters[req.DID]++
		c.mu.Unlock()

		lease, policy, err := c.lease(ctx)
		if err != nil {
			c.mu.Lock()
			c.releaseInboxWriterLocked(req.DID)
			c.mu.Unlock()
			lock.Unlock()
			return false, err
		}
		chainCID := req.ChainDataCID
		if chainCID == "" && c.cfg.SyncStateStore != nil {
			chainCID = captureChainData(ctx, c.cfg.SyncStateStore, req.DID, req.Rev)
		}
		rel := c.inboxBlobRel(req.DID, order)
		bw, err := newBlobWriterLimits(c.fs, c.inboxDirForDID(req.DID), c.absPath(rel), maxBytes, 0)
		if err != nil {
			c.mu.Lock()
			c.releaseInboxWriterLocked(req.DID)
			c.mu.Unlock()
			lock.Unlock()
			return false, err
		}
		emit := func(row segment.Event) error {
			if row.DID != req.DID {
				return fmt.Errorf("repair: inbox resync row DID mismatch")
			}
			if bw.rows >= maxRows {
				return errStageBudgetFull
			}
			return bw.Add(row)
		}
		iterErr := req.Iterate(policy.Collections, emit)
		if iterErr != nil {
			bw.Abort()
			c.mu.Lock()
			c.releaseInboxWriterLocked(req.DID)
			c.mu.Unlock()
			lock.Unlock()
			if isBudgetErr(iterErr) {
				if err := c.waitBudgetSignal(ctx, req.DID, func(j *Job) bool {
					return j.InboxRows != baseRows || j.InboxBytes != baseBytes || j.InboxOrder != baseOrder
				}); err != nil {
					if errors.Is(err, errRepairGateClosed) {
						return c.InterceptResync(ctx, req)
					}
					return false, err
				}
				continue
			}
			return false, iterErr
		}
		info, err := bw.Finish()
		if err != nil {
			c.mu.Lock()
			c.releaseInboxWriterLocked(req.DID)
			c.mu.Unlock()
			lock.Unlock()
			if isBudgetErr(err) {
				if err := c.waitBudgetSignal(ctx, req.DID, func(j *Job) bool {
					return j.InboxRows != baseRows || j.InboxBytes != baseBytes || j.InboxOrder != baseOrder
				}); err != nil {
					if errors.Is(err, errRepairGateClosed) {
						return c.InterceptResync(ctx, req)
					}
					return false, err
				}
				continue
			}
			return false, err
		}
		now := c.now()
		rec := &InboxRecord{
			Version: jobSchemaVer, DID: req.DID, Seq: order, UpstreamSeq: req.MarkerCursor,
			Kind: "sync", Rev: req.Rev, DataCID: chainCID,
			BlobPath: rel, BlobSHA256: info.SHA256, BlobBytes: info.Bytes, RowCount: info.Rows,
			PolicyRevision: policy.Revision,
			Collections:    slices.Clone(policy.Collections),
			MarkerPayload:  append([]byte(nil), req.EnvelopePayload...),
			WitnessedAt:    req.WitnessedAt,
			EnqueuedAt:     now,
		}
		recBytes, err := encodeInbox(rec)
		if err != nil {
			_ = removePath(c.fs, c.absPath(rel))
			c.mu.Lock()
			c.releaseInboxWriterLocked(req.DID)
			c.mu.Unlock()
			lock.Unlock()
			return false, err
		}
		committed := false
		err = c.withPolicyCommit(ctx, lease, policy, func(selection.Policy) error {
			c.mu.Lock()
			defer c.mu.Unlock()
			live := c.jobs[req.DID]
			if live == nil || !live.Phase.active() {
				return errRepairGateClosed
			}
			if live.InboxRows+rec.rowCharge() > c.cfg.MaxInboxRows || live.InboxBytes+info.Bytes > c.cfg.MaxInboxBytes {
				return errStageBudgetFull
			}
			if live.InboxOrder >= order {
				return errOrderMoved
			}
			batch := c.cfg.Store.NewBatch()
			defer func() { _ = batch.Close() }()
			if err := batch.Set(inboxKey(req.DID, order), recBytes, nil); err != nil {
				return fmt.Errorf("repair: stage inbox sync metadata: %w", err)
			}
			live.InboxRows += rec.rowCharge()
			live.InboxBytes += info.Bytes
			live.InboxOrder = order
			live.UpdatedAt = now
			jb, err := encodeJob(live)
			if err != nil {
				return err
			}
			if err := batch.Set(jobKey(req.DID), jb, nil); err != nil {
				return err
			}
			if err := c.cfg.Store.Commit(batch, store.SyncWrites); err != nil {
				return fmt.Errorf("repair: commit inbox sync record: %w", err)
			}
			committed = true
			c.releaseInboxWriterLocked(req.DID)
			c.broadcastLocked(req.DID)
			return nil
		})
		if err != nil {
			_ = removePath(c.fs, c.absPath(rel))
			c.mu.Lock()
			if !committed {
				c.releaseInboxWriterLocked(req.DID)
			}
			c.mu.Unlock()
			lock.Unlock()
			if errors.Is(err, policygate.ErrPolicyChanged) || errors.Is(err, errOrderMoved) || errors.Is(err, errStageBudgetFull) {
				if errors.Is(err, errStageBudgetFull) {
					if werr := c.waitBudgetSignal(ctx, req.DID, func(j *Job) bool {
						return j.InboxRows != baseRows || j.InboxBytes != baseBytes || j.InboxOrder != baseOrder
					}); werr != nil {
						if errors.Is(werr, errRepairGateClosed) {
							return c.InterceptResync(ctx, req)
						}
						return false, werr
					}
				}
				continue
			}
			if errors.Is(err, errRepairGateClosed) {
				return c.InterceptResync(ctx, req)
			}
			return false, err
		}
		lock.Unlock()
		return true, nil
	}
}

var errOrderMoved = errors.New("repair: inbox order advanced concurrently")

func (c *Coordinator) waitBudgetSignal(ctx context.Context, did string, fits func(*Job) bool) error {
	c.mu.Lock()
	job := c.jobs[did]
	if job == nil || !job.Phase.active() {
		c.mu.Unlock()
		return errRepairGateClosed
	}
	if fits != nil && fits(job) {
		c.mu.Unlock()
		return nil
	}
	ch := c.watchLocked(did)
	c.mu.Unlock()
	c.cfg.Metrics.inc(c.cfg.Metrics.BackpressureEvents)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ch:
		return nil
	}
}

// TryEnqueueInbox atomically captures one validated gated live event without
// ever waiting on repair budgets or workers. Account and identity events are
// always captured even beyond MaxInboxRows/MaxInboxBytes. A commit that does
// not fit, or any commit after one was skipped for this gate, is not archived:
// its durable repair note is booked first and InboxSkippedCommit is returned.
// InboxGateClosed means the caller may archive normally.
func (c *Coordinator) TryEnqueueInbox(ctx context.Context, in InboxInput) (InboxEnqueueOutcome, error) {
	if in.DID == "" || in.Seq <= 0 || in.Kind == "" {
		return InboxGateClosed, errors.New("repair: invalid inbox input")
	}
	lock := c.inboxLockFor(in.DID)
	lock.Lock()
	defer lock.Unlock()
	if err := ctx.Err(); err != nil {
		return InboxGateClosed, err
	}
	c.mu.Lock()
	job := c.jobs[in.DID]
	if job == nil || !job.Phase.active() {
		c.mu.Unlock()
		return InboxGateClosed, nil
	}
	if in.Kind == "account" && in.Seq <= job.InboxAcctSeq {
		c.mu.Unlock()
		return InboxDuplicate, nil
	}
	if in.Kind == "identity" && in.Seq <= job.InboxIdentSeq {
		c.mu.Unlock()
		return InboxDuplicate, nil
	}
	c.inboxWriters[in.DID]++
	c.mu.Unlock()
	released := false
	releaseWriter := func() {
		if released {
			return
		}
		released = true
		c.mu.Lock()
		c.releaseInboxWriterLocked(in.DID)
		c.mu.Unlock()
	}
	defer releaseWriter()

	for {
		if err := ctx.Err(); err != nil {
			return InboxGateClosed, err
		}
		lease, policy, err := c.lease(ctx)
		if err != nil {
			return InboxGateClosed, err
		}
		rows := in.Rows
		if in.Kind == "commit" {
			filtered := make([]segment.Event, 0, len(rows))
			for i := range rows {
				row := rows[i]
				if !slices.Contains(policy.Collections, row.Collection) {
					continue
				}
				if err := segment.ValidateEvent(row); errors.Is(err, segment.ErrFieldTooLong) {
					c.cfg.Logger.Warn("repair: dropped unarchivable gated commit row",
						"did", in.DID, "seq", in.Seq, "kind", row.Kind,
						"rkey_len", len(row.Rkey), "collection_len", len(row.Collection),
						"rev_len", len(row.Rev), "err", err)
					continue
				}
				filtered = append(filtered, row)
			}
			rows = filtered
		}
		var needBytes int64
		if len(rows) > 0 {
			needBytes = blobSizeForRows(rows)
		}
		c.mu.Lock()
		live := c.jobs[in.DID]
		if live == nil || !live.Phase.active() {
			c.mu.Unlock()
			return InboxGateClosed, nil
		}
		if in.Kind == "commit" && (live.SkippedRev != "" || c.inboxCommitDoesNotFit(live, len(rows), needBytes)) {
			c.mu.Unlock()
			return c.bookInboxSkip(in.DID, in.Rev)
		}
		baseOrder := live.InboxOrder
		maxBytes := int64(0)
		if in.Kind == "commit" && len(rows) > 0 {
			maxBytes = c.cfg.MaxInboxBytes - live.InboxBytes
		}
		c.mu.Unlock()

		order := in.Seq
		if order <= baseOrder {
			order = baseOrder + 1
		}
		rel := ""
		var info blobInfo
		if len(rows) > 0 {
			rel = c.inboxBlobRel(in.DID, order)
			bw, werr := newBlobWriterLimits(c.fs, c.inboxDirForDID(in.DID), c.absPath(rel), maxBytes, 0)
			if werr != nil {
				return InboxGateClosed, werr
			}
			for i := range rows {
				if werr := bw.Add(rows[i]); werr != nil {
					bw.Abort()
					if isBudgetErr(werr) {
						_ = removePath(c.fs, c.absPath(rel))
						return c.bookInboxSkip(in.DID, in.Rev)
					}
					return InboxGateClosed, werr
				}
			}
			info, err = bw.Finish()
			if err != nil {
				if isBudgetErr(err) {
					_ = removePath(c.fs, c.absPath(rel))
					return c.bookInboxSkip(in.DID, in.Rev)
				}
				return InboxGateClosed, err
			}
		}
		now := c.now()
		rec := &InboxRecord{
			Version: jobSchemaVer, DID: in.DID, Seq: order, UpstreamSeq: in.Seq,
			Kind: in.Kind, Rev: in.Rev, DataCID: in.DataCID,
			BlobPath: rel, BlobSHA256: info.SHA256, BlobBytes: info.Bytes, RowCount: len(rows),
			PolicyRevision: policy.Revision, Collections: slices.Clone(policy.Collections),
			MarkerPayload: append([]byte(nil), in.MarkerPayload...),
			WitnessedAt:   in.WitnessedAt, EnqueuedAt: now,
		}
		recBytes, err := encodeInbox(rec)
		if err != nil {
			if rel != "" {
				_ = removePath(c.fs, c.absPath(rel))
			}
			return InboxGateClosed, err
		}
		err = c.withPolicyCommit(ctx, lease, policy, func(selection.Policy) error {
			c.mu.Lock()
			defer c.mu.Unlock()
			live := c.jobs[in.DID]
			if live == nil || !live.Phase.active() {
				return errRepairGateClosed
			}
			if in.Kind == "commit" && (live.SkippedRev != "" || c.inboxCommitDoesNotFit(live, len(rows), info.Bytes)) {
				return errInboxCommitSkip
			}
			if live.InboxOrder >= order {
				return errOrderMoved
			}
			batch := c.cfg.Store.NewBatch()
			defer func() { _ = batch.Close() }()
			if err := batch.Set(inboxKey(in.DID, order), recBytes, nil); err != nil {
				return fmt.Errorf("repair: stage inbox metadata: %w", err)
			}
			live.InboxRows += rec.rowCharge()
			live.InboxBytes += info.Bytes
			live.InboxOrder = order
			if in.Kind == "account" && in.Seq > live.InboxAcctSeq {
				live.InboxAcctSeq = in.Seq
			}
			if in.Kind == "identity" && in.Seq > live.InboxIdentSeq {
				live.InboxIdentSeq = in.Seq
			}
			live.UpdatedAt = now
			jb, err := encodeJob(live)
			if err != nil {
				return err
			}
			if err := batch.Set(jobKey(in.DID), jb, nil); err != nil {
				return err
			}
			if err := c.cfg.Store.Commit(batch, store.SyncWrites); err != nil {
				return fmt.Errorf("repair: commit inbox record: %w", err)
			}
			c.broadcastLocked(in.DID)
			return nil
		})
		if err != nil {
			if rel != "" {
				_ = removePath(c.fs, c.absPath(rel))
			}
			if errors.Is(err, policygate.ErrPolicyChanged) || errors.Is(err, errOrderMoved) {
				continue
			}
			if errors.Is(err, errInboxCommitSkip) {
				return c.bookInboxSkip(in.DID, in.Rev)
			}
			if errors.Is(err, errRepairGateClosed) {
				return InboxGateClosed, nil
			}
			return InboxGateClosed, err
		}
		if in.Kind == "account" && accountRowsDeleted(rows) {
			c.markAccountDeleted(in.DID)
			c.abandonNeed(in.DID, "account_deleted")
		}
		return InboxEnqueued, nil
	}
}

func accountRowsDeleted(rows []segment.Event) bool {
	for i := range rows {
		if rows[i].Kind != segment.KindAccount {
			continue
		}
		var account atmosapi.SyncSubscribeRepos_Account
		if err := account.UnmarshalCBOR(rows[i].Payload); err == nil &&
			account.Status.HasVal() && strings.EqualFold(account.Status.Val(), "deleted") {
			return true
		}
	}
	return false
}

func (c *Coordinator) markAccountDeleted(did string) {
	c.mu.Lock()
	if job := c.jobs[did]; job != nil {
		job.AccountDeleted = true
		job.UpdatedAt = c.now()
		_ = c.putJobLocked(job)
		c.broadcastLocked(did)
	}
	c.mu.Unlock()
}

func (c *Coordinator) markNoteAbandoned(did string) {
	c.mu.Lock()
	if job := c.jobs[did]; job != nil && !job.AbandonedNote {
		job.AbandonedNote = true
		job.UpdatedAt = c.now()
		if err := c.putJobLocked(job); err != nil {
			c.cfg.Logger.Warn("repair: persist abandoned note marker", "did", did, "err", err)
		}
		c.broadcastLocked(did)
	}
	c.mu.Unlock()
}

func (c *Coordinator) abandonNeed(did, cause string) {
	abandoned, err := c.needs.AbandonNeed(did, cause)
	if err != nil {
		c.cfg.Logger.Warn("repair: abandon durable repair note failed", "did", did, "cause", cause, "err", err)
		return
	}
	if abandoned {
		c.refreshNeedCount()
	}
}

func (c *Coordinator) inboxCommitDoesNotFit(job *Job, rows int, needBytes int64) bool {
	return job.InboxRows+max(rows, 1) > c.cfg.MaxInboxRows || job.InboxBytes+needBytes > c.cfg.MaxInboxBytes
}

// bookInboxSkip durably books/raises the repair note before the skipped commit
// is reported handled, then persists the gate's skip flag and highest skipped
// rev. A note-booking failure sets the sticky latch and returns the error; the
// consumer must stop without advancing the upstream cursor past this event.
func (c *Coordinator) bookInboxSkip(did, rev string) (InboxEnqueueOutcome, error) {
	c.mu.Lock()
	job := c.jobs[did]
	if job == nil || !job.Phase.active() {
		c.mu.Unlock()
		return InboxGateClosed, nil
	}
	requiredRev := maxRev(job.SkippedRev, rev)
	c.mu.Unlock()
	if err := c.RequireRepair(did, inboxSkipReason, requiredRev); err != nil {
		return InboxSkippedCommit, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	job = c.jobs[did]
	if job == nil || !job.Phase.active() {
		return InboxSkippedCommit, nil
	}
	if requiredRev > job.SkippedRev {
		job.SkippedRev = requiredRev
		job.UpdatedAt = c.now()
		if err := c.putJobLocked(job); err != nil {
			return InboxSkippedCommit, err
		}
		c.broadcastLocked(did)
	}
	return InboxSkippedCommit, nil
}

// Run starts the bounded repair worker pool and blocks until ctx is done.
func (c *Coordinator) Run(ctx context.Context) error {
	for i := 0; i < c.cfg.Workers; i++ {
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			c.worker(ctx)
		}()
	}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				c.refreshMetricsPeriodic()
			}
		}
	}()
	<-ctx.Done()
	c.wg.Wait()
	return nil
}

func stopWorkerTimer(timer *time.Timer) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

func (c *Coordinator) waitForWorkerJob(ctx context.Context) bool {
	delay := c.nextRetryDelay()
	if delay <= 0 {
		select {
		case <-ctx.Done():
			return false
		case <-c.workNotify:
			return true
		}
	}
	timer := time.NewTimer(delay)
	select {
	case <-ctx.Done():
		stopWorkerTimer(timer)
		return false
	case <-c.workNotify:
		stopWorkerTimer(timer)
		return true
	case <-timer.C:
		return true
	}
}

func (c *Coordinator) handleWorkerJobError(ctx context.Context, job *Job, err error) bool {
	if err == nil {
		return false
	}
	if ctx.Err() != nil {
		c.unclaim(job.DID)
		return true
	}
	c.cfg.Logger.ErrorContext(ctx, "repair worker job failed", "did", job.DID, "err", err)
	c.failJob(ctx, job.DID, job.Generation, "worker_error", err.Error())
	return false
}

func (c *Coordinator) worker(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		job, ok := c.claimNext()
		if !ok {
			if !c.waitForWorkerJob(ctx) {
				return
			}
			continue
		}
		releaseHost := c.acquireHost(ctx, job.Host)
		if releaseHost == nil {
			c.unclaim(job.DID)
			return
		}
		err := c.processJob(ctx, job)
		releaseHost()
		if c.handleWorkerJobError(ctx, job, err) {
			return
		}
		c.unclaim(job.DID)
	}
}

func (c *Coordinator) claimNext() (*Job, bool) {
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	var best *Job
	for _, job := range c.jobs {
		if c.claimed[job.DID] || !job.Phase.active() || job.Phase == PhaseExternal {
			continue
		}
		if !job.RetryAt.IsZero() && job.RetryAt.After(now) {
			continue
		}
		if best == nil || job.UpdatedAt.Before(best.UpdatedAt) {
			best = job
		}
	}
	if best == nil {
		c.refreshMetricsLocked()
		return nil, false
	}
	cp := *best
	cp.Collections = slices.Clone(best.Collections)
	c.claimed[best.DID] = true
	return &cp, true
}

// nextRetryDelay reports how long until the earliest durable RetryAt among
// active, unclaimed jobs. Zero means no delayed job is waiting.
func (c *Coordinator) nextRetryDelay() time.Duration {
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	var earliest time.Time
	for _, job := range c.jobs {
		if c.claimed[job.DID] || !job.Phase.active() || job.Phase == PhaseExternal {
			continue
		}
		if job.RetryAt.IsZero() || !job.RetryAt.After(now) {
			continue
		}
		if earliest.IsZero() || job.RetryAt.Before(earliest) {
			earliest = job.RetryAt
		}
	}
	if earliest.IsZero() {
		return 0
	}
	return earliest.Sub(now)
}

func (c *Coordinator) unclaim(did string) {
	c.mu.Lock()
	delete(c.claimed, did)
	c.broadcastLocked(did)
	c.mu.Unlock()
}

func (c *Coordinator) acquireHost(ctx context.Context, host string) func() {
	if host == "" {
		return func() {
			// hypercerts: no host slot was acquired.
		}
	}
	c.mu.Lock()
	ch := c.hostLimits[host]
	if ch == nil {
		ch = make(chan struct{}, c.cfg.HostWorkers)
		c.hostLimits[host] = ch
	}
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil
	case ch <- struct{}{}:
		return func() { <-ch }
	}
}

// Retry bounds for publish and drain worker errors. Five attempts at
// 30s/1m/2m/4m (~7.5m total) give transient storage faults time to clear
// without hot-retrying or blocking other DIDs; Attempts/DrainAttempts and
// RetryAt are durable so the backoff survives restart.
const (
	maxPublishErrorAttempts = 5
	maxDrainErrorAttempts   = 5
)

func jobRetryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	delay := FetchBackoffBase
	for i := 1; i < attempt && delay < FetchBackoffMax; i++ {
		delay *= 2
		if delay > FetchBackoffMax {
			delay = FetchBackoffMax
		}
	}
	return delay
}

func (c *Coordinator) logTerminalFailure(did, code, msg string) {
	if c.terminalFailures != nil {
		c.terminalFailures.log(did, code, msg)
	}
}

func failureNoteDelay(code string) time.Duration {
	switch code {
	case "stage_oversize", "stage_corrupt", "missing_stage", "inbox_corrupt", "inbox_oversized",
		"invalid_chain_data", "invalid_replacement", "marker_unrepresentable", "account_unavailable",
		"chain_blocked", "policy_changed", "publish_failed":
		return FetchHardDelay
	default:
		return 0
	}
}

// ensureFailureNoteLocked guarantees a non-complete job leaves a durable note
// covering the failed snapshot/discarded revs, and reschedules an existing
// note so a misleading fetch "success" cannot leave it parked for ResyncInterval.
// External jobs with no skipped or discarded events keep relying on their own
// retry path and do not create notes. Caller holds c.mu.
func (c *Coordinator) ensureFailureNoteLocked(job *Job, code string) {
	if job == nil || c.needs == nil || job.AccountDeleted || job.AbandonedNote {
		return
	}
	if job.External && job.SkippedRev == "" && job.DiscardedRev == "" {
		return
	}
	requiredRev := maxRev(maxRev(job.SnapshotRev, job.SkippedRev), job.DiscardedRev)
	if requiredRev == "" {
		if existing, ok := c.needs.Get(job.DID); ok {
			requiredRev = existing.RequiredRev
		}
	}
	if requiredRev == "" {
		c.cfg.Logger.Warn("repair: cannot book failure note without a revision", "did", job.DID, "code", code)
		return
	}
	if err := c.RequireRepair(job.DID, code, requiredRev); err != nil {
		c.cfg.Logger.Warn("repair: book failure note failed", "did", job.DID, "code", code, "err", err)
		return
	}
	existing, ok := c.needs.Get(job.DID)
	if !ok {
		return
	}
	if existing.LastError == code && existing.NextAttemptAt.After(c.now()) {
		// Already scheduled in the future for this failure (for example
		// after recovery); do not extend a durable 6h retry on every
		// restart. If the delay has elapsed, this is a fresh failure and
		// must be rescheduled.
		return
	}
	if _, _, err := c.needs.scheduleAfterJobFailure(job.DID, code, failureNoteDelay(code)); err != nil {
		c.cfg.Logger.Warn("repair: schedule failure note failed", "did", job.DID, "code", code, "err", err)
	}
}

func (c *Coordinator) failJob(ctx context.Context, did string, gen uint64, code, msg string) {
	c.mu.Lock()
	job := c.jobs[did]
	if job == nil || job.Generation != gen || !job.Phase.active() {
		c.mu.Unlock()
		return
	}
	if code == "worker_error" {
		switch job.Phase {
		case PhaseQueued, PhaseStaged, PhasePublishing:
			c.schedulePublishRetryLocked(job, msg)
			c.mu.Unlock()
			return
		case PhaseDraining:
			c.handleDrainErrorLocked(job, msg)
			c.mu.Unlock()
			c.notifyFetchGateChange()
			return
		}
	}
	c.markBecameIncompleteLocked(job, code, msg)
	c.mu.Unlock()
	c.notifyFetchGateChange()
}

// schedulePublishRetryLocked backs off a publish-phase worker error durably.
// After the bounded attempts it switches to a terminal discard drain so
// account/identity inbox events are applied and only commits/syncs are dropped.
func (c *Coordinator) schedulePublishRetryLocked(job *Job, msg string) {
	if len(msg) > 512 {
		msg = msg[:512]
	}
	now := c.now()
	job.Attempts++
	job.UpdatedAt = now
	if job.Attempts >= maxPublishErrorAttempts {
		job.Phase = PhaseDraining
		job.FailureCode = "publish_failed"
		job.FailureMessage = msg
		job.TerminalDiscard = true
		job.DrainAttempts = 0
		job.RetryAt = time.Time{}
		_ = c.putJobLocked(job)
		c.broadcastLocked(job.DID)
		return
	}
	job.RetryAt = now.Add(jobRetryDelay(job.Attempts))
	_ = c.putJobLocked(job)
	c.broadcastLocked(job.DID)
}

// handleDrainErrorLocked backs off a drain-phase worker error durably and
// bounds retries. On giving up it switches to terminal discard (or completes
// that discard's giveup) so the job ends incomplete with a repair note.
func (c *Coordinator) handleDrainErrorLocked(job *Job, msg string) {
	if len(msg) > 512 {
		msg = msg[:512]
	}
	now := c.now()
	job.UpdatedAt = now
	job.FailureMessage = msg
	job.DrainAttempts++
	if job.DrainAttempts < maxDrainErrorAttempts {
		job.RetryAt = now.Add(jobRetryDelay(job.DrainAttempts))
		_ = c.putJobLocked(job)
		c.broadcastLocked(job.DID)
		return
	}
	if !job.TerminalDiscard {
		job.TerminalDiscard = true
		job.DrainAttempts = 0
		if job.FailureCode == "" {
			job.FailureCode = "worker_error"
		}
		job.RetryAt = time.Time{}
		_ = c.putJobLocked(job)
		c.broadcastLocked(job.DID)
		return
	}
	if job.FailureCode == "" {
		job.FailureCode = "worker_error"
	}
	// Terminal give-up may discard commit/sync records, but account and
	// identity records must never be stranded. Keep the draining gate active
	// with capped backoff until those records are applied.
	if c.inboxHasAccountIdentity(job.DID) {
		job.RetryAt = now.Add(jobRetryDelay(job.DrainAttempts))
		_ = c.putJobLocked(job)
		c.broadcastLocked(job.DID)
		return
	}
	job.Phase = PhaseIncomplete
	job.CompletedAt = now
	job.RetryAt = time.Time{}
	c.cfg.Metrics.failed(job.FailureCode)
	c.ensureFailureNoteLocked(job, job.FailureCode)
	c.logTerminalFailure(job.DID, job.FailureCode, job.FailureMessage)
	_ = c.putJobLocked(job)
	c.broadcastLocked(job.DID)
}

// inboxHasAccountIdentity reports whether did still has an account or identity
// record queued in the durable inbox. Caller holds c.mu.
func (c *Coordinator) inboxHasAccountIdentity(did string) bool {
	it, err := c.cfg.Store.NewIter(&pebble.IterOptions{
		LowerBound: inboxDIDPrefix(did), UpperBound: store.PrefixUpperBound(inboxDIDPrefix(did)),
	})
	if err != nil {
		// Be conservative: if the scan fails, keep the gate active rather than
		// terminalizing and risking a stranded account/identity record.
		return true
	}
	defer func() { _ = it.Close() }()
	for it.First(); it.Valid(); it.Next() {
		val, err := it.ValueAndErr()
		if err != nil {
			return true
		}
		rec, err := decodeInbox(append([]byte(nil), val...))
		if err != nil {
			continue
		}
		if rec.Kind == "account" || rec.Kind == "identity" {
			return true
		}
	}
	return false
}

func (c *Coordinator) currentJob(did string, gen uint64) *Job {
	c.mu.Lock()
	defer c.mu.Unlock()
	job := c.jobs[did]
	if job == nil || job.Generation != gen {
		return nil
	}
	cp := *job
	cp.Collections = slices.Clone(job.Collections)
	return &cp
}

func unordered(in []string) []string {
	out := slices.Clone(in)
	slices.Sort(out)
	return out
}

func (c *Coordinator) abortPolicyChange(ctx context.Context, did string, gen uint64, message string) {
	c.cfg.Metrics.inc(c.cfg.Metrics.PolicyChanges)
	c.mu.Lock()
	if live := c.jobs[did]; live != nil && live.Generation == gen {
		c.markBecameIncompleteLocked(live, "policy_changed", message)
	}
	c.mu.Unlock()
	if c.cfg.OnPolicyChanged != nil {
		if cbErr := c.cfg.OnPolicyChanged(ctx, did); cbErr != nil {
			c.cfg.Logger.WarnContext(ctx, "request policy-changed repair recovery failed", "did", did, "err", cbErr)
		}
	}
}

func (c *Coordinator) reconcileJobPolicy(ctx context.Context, cur *Job, policy selection.Policy) (bool, error) {
	if slices.Equal(unordered(policy.Collections), unordered(cur.Collections)) && cur.NextRow == 0 {
		cur.PolicyRevision = policy.Revision
		cur.Collections = slices.Clone(policy.Collections)
		cur.UpdatedAt = c.now()
		c.mu.Lock()
		if live := c.jobs[cur.DID]; live != nil && live.Generation == cur.Generation {
			live.PolicyRevision = cur.PolicyRevision
			live.Collections = slices.Clone(cur.Collections)
			live.UpdatedAt = cur.UpdatedAt
			if err := c.putJobLocked(live); err != nil {
				c.mu.Unlock()
				return false, err
			}
		}
		c.mu.Unlock()
		return false, nil
	}
	msg := "collection policy changed while repair was staged"
	if cur.NextRow > 0 {
		msg = policyChangedAfterPartialPublish
	}
	c.abortPolicyChange(ctx, cur.DID, cur.Generation, msg)
	return true, nil
}

func (c *Coordinator) runJobPhase(ctx context.Context, cur *Job, lease policygate.Lease, policy selection.Policy) (bool, error) {
	switch cur.Phase {
	case PhaseQueued, PhaseStaged, PhasePublishing:
		if err := c.publishJob(ctx, cur, lease, policy); err != nil {
			if errors.Is(err, policygate.ErrPolicyChanged) || errors.Is(err, ingest.ErrSnapshotStale) {
				return true, nil
			}
			return false, err
		}
	default:
		return false, nil
	}
	return false, nil
}

func (c *Coordinator) processJobAttempt(ctx context.Context, job *Job) (bool, error) {
	cur := c.currentJob(job.DID, job.Generation)
	if cur == nil || !cur.Phase.active() || cur.Phase == PhaseExternal {
		return false, nil
	}
	if cur.Phase == PhaseDraining {
		return false, c.drainAndFinish(ctx, cur)
	}
	lease, policy, err := c.lease(ctx)
	if err != nil {
		return false, err
	}
	if policy.Revision != cur.PolicyRevision {
		retry, err := c.reconcileJobPolicy(ctx, cur, policy)
		if err != nil || retry {
			return retry, err
		}
	}
	return c.runJobPhase(ctx, cur, lease, policy)
}

func (c *Coordinator) processJob(ctx context.Context, job *Job) error {
	for {
		retry, err := c.processJobAttempt(ctx, job)
		if err != nil {
			return err
		}
		if !retry {
			return nil
		}
	}
}

func (c *Coordinator) writeJobProgress(did string, gen uint64, nextRow int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	job := c.jobs[did]
	if job == nil || job.Generation != gen || !job.Phase.active() {
		return
	}
	job.NextRow = max(job.NextRow, nextRow)
	job.UpdatedAt = c.now()
	if err := c.putJobLocked(job); err != nil {
		c.cfg.Logger.Warn("repair: persist publish progress", "did", did, "err", err)
	}
	c.refreshMetricsLocked()
}

func (c *Coordinator) writer() (*ingest.Writer, error) {
	if c.cfg.Writer != nil {
		if w := c.cfg.Writer(); w != nil {
			return w, nil
		}
	}
	return nil, errors.New("repair: steady writer unavailable")
}

func (c *Coordinator) buildTrailing(job *Job, rows []segment.Event, full attribution.Policy, collections []string, markerPayload []byte, cursor int64) ([]ingest.SnapshotTrailingRow, error) {
	if len(markerPayload) == 0 {
		return nil, nil
	}
	scope := tombstone.SyncScope{Collections: slices.Clone(collections), Paths: []string{}}
	for i := range rows {
		if rows[i].Kind.IsMaterialization() {
			scope.Paths = append(scope.Paths, rows[i].Collection+"/"+rows[i].Rkey)
		}
	}
	scoped, err := tombstone.EncodeScopedSync(markerPayload, scope)
	if err != nil {
		return nil, err
	}
	row := ingest.SnapshotTrailingRow{
		Event: segment.Event{Kind: segment.KindSync, DID: job.DID, Rev: job.SnapshotRev, Payload: scoped, UpstreamRelayCursor: cursor, WitnessedAt: job.WitnessedAt},
	}
	if c.cfg.Attribution != nil {
		row.Metadata = ingest.AttributionMetadata{StreamID: c.cfg.StreamID, Policy: full, Provenance: attribution.ProvenanceLive}
	}
	return []ingest.SnapshotTrailingRow{row}, nil
}

func (c *Coordinator) publishJob(ctx context.Context, job *Job, lease policygate.Lease, policy selection.Policy) error {
	writer, err := c.writer()
	if err != nil {
		return err
	}
	if job.StagePath == "" {
		c.markTerminal(ctx, job.DID, job.Generation, "missing_stage", "repair job has no staged replacement")
		return nil
	}
	rows, info, err := readBlob(c.fs, c.absPath(job.StagePath), job.StageSHA256, c.cfg.MaxStageBytes)
	if err != nil || info.Rows != job.RowCount || info.Bytes != job.StageBytes {
		c.markTerminal(ctx, job.DID, job.Generation, "stage_corrupt", "durable stage blob failed validation")
		return nil
	}
	full, err := c.fullPolicy(job.PolicyRevision)
	if err != nil {
		return err
	}
	snapshot := ingest.Snapshot{
		DID: job.DID, Rev: job.SnapshotRev, Collections: slices.Clone(job.Collections),
		Records: rows, AppendMetadata: c.metadataFor(full, attribution.ProvenanceReconciliation),
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		lease, policy, err = c.lease(ctx)
		if err != nil {
			return err
		}
		c.mu.Lock()
		if live := c.jobs[job.DID]; live != nil && live.Generation == job.Generation {
			job.SkippedRev = maxRev(job.SkippedRev, live.SkippedRev)
		}
		c.mu.Unlock()
		if policy.Revision != job.PolicyRevision {
			if !slices.Equal(unordered(policy.Collections), unordered(job.Collections)) || job.NextRow > 0 {
				msg := "collection policy changed before snapshot publish"
				if job.NextRow > 0 {
					msg = policyChangedAfterPartialPublish
				}
				c.abortPolicyChange(ctx, job.DID, job.Generation, msg)
				return nil
			}
			job.PolicyRevision = policy.Revision
			job.Collections = slices.Clone(policy.Collections)
			c.mu.Lock()
			if live := c.jobs[job.DID]; live != nil && live.Generation == job.Generation {
				live.PolicyRevision = job.PolicyRevision
				live.Collections = slices.Clone(job.Collections)
				live.UpdatedAt = c.now()
				if err := c.putJobLocked(live); err != nil {
					c.mu.Unlock()
					return err
				}
				c.broadcastLocked(job.DID)
			}
			c.mu.Unlock()
		}
		full, err = c.fullPolicy(job.PolicyRevision)
		if err != nil {
			return err
		}
		snapshot.AppendMetadata = c.metadataFor(full, attribution.ProvenanceReconciliation)
		noteFloor := c.noteRequiredRev(job.DID)
		noteBlocksChain := noteFloor != "" && job.SnapshotRev < noteFloor
		chainAllowed := (job.SkippedRev == "" || job.SnapshotRev < job.SkippedRev) && !noteBlocksChain
		canUnblock := job.UnblockChain && job.SkippedRev == "" && !noteBlocksChain
		if c.cfg.SyncStateStore != nil && c.cfg.SyncStateStore.IsChainPromotionBlocked(atmos.DID(job.DID)) {
			if !canUnblock || job.SnapshotData == "" {
				c.markTerminal(ctx, job.DID, job.Generation, "chain_blocked", "chain promotion blocked pending a valid sync with chain data")
				return nil
			}
		}
		if reached, reachErr := writer.SnapshotBoundaryReached(job.DID, job.SnapshotRev, job.Collections); reachErr != nil {
			return reachErr
		} else if reached {
			// The final batch (rows, marker, boundary, chain state) committed
			// before a crash; do not emit its marker or rows again.
			if canUnblock && job.SnapshotData != "" && c.cfg.SyncStateStore != nil {
				c.cfg.SyncStateStore.UnblockChainPromotion(atmos.DID(job.DID))
			}
			c.mu.Lock()
			if live := c.jobs[job.DID]; live != nil && live.Generation == job.Generation {
				live.Phase = PhaseDraining
				live.Published = true
				live.NextRow = live.RowCount
				live.UpdatedAt = c.now()
				if err := c.putJobLocked(live); err != nil {
					c.mu.Unlock()
					return err
				}
				c.broadcastLocked(job.DID)
			}
			c.mu.Unlock()
			return nil
		}
		var chainFinish func(bool)
		var chainStage func(*pebble.Batch) error
		if chainAllowed && job.SnapshotData != "" && c.cfg.SyncStateStore != nil {
			cid, parseErr := cbor.ParseCIDString(job.SnapshotData)
			if parseErr != nil {
				c.markTerminal(ctx, job.DID, job.Generation, "invalid_chain_data", "snapshot chain data CID is invalid")
				return nil
			}
			stage, finish, err := c.cfg.SyncStateStore.StageRepairedChain(ctx, atmos.DID(job.DID), job.SnapshotRev, cid, canUnblock)
			if err != nil {
				if errors.Is(err, syncstate.ErrChainPromotionBlocked) {
					c.markTerminal(ctx, job.DID, job.Generation, "chain_blocked", "chain promotion blocked pending a valid sync")
					return nil
				}
				return err
			}
			chainFinish, chainStage = finish, stage
		}
		plan, err := writer.PrepareSnapshot(ctx, snapshot)
		if err != nil {
			if chainFinish != nil {
				chainFinish(false)
			}
			if errors.Is(err, ingest.ErrSnapshotStale) || errors.Is(err, policygate.ErrPolicyChanged) {
				continue
			}
			if errors.Is(err, ingest.ErrAccountUnavailable) {
				c.markTerminal(ctx, job.DID, job.Generation, "account_unavailable", "account became unavailable during repair")
				return nil
			}
			if errors.Is(err, ingest.ErrSyncRecordMismatch) {
				c.markTerminal(ctx, job.DID, job.Generation, "invalid_replacement", "replacement rows do not match snapshot scope")
				return nil
			}
			return err
		}
		var trailing []ingest.SnapshotTrailingRow
		if !plan.HasSyncMarker(job.SnapshotRev) {
			trailing, err = c.buildTrailing(job, rows, full, job.Collections, job.MarkerPayload, job.MarkerCursor)
			if err != nil {
				_ = plan.Close()
				if chainFinish != nil {
					chainFinish(false)
				}
				c.markTerminal(ctx, job.DID, job.Generation, "marker_unrepresentable", err.Error())
				return nil
			}
		}
		noopResult := false
		chainStaged := chainStage != nil
		chainAdvanced := false
		err = writer.PublishSnapshot(ctx, plan, ingest.SnapshotPublishOptions{
			Gate: c.policyGate(), Lease: lease, ChunkRows: c.cfg.ChunkRows,
			Trailing: trailing,
			FinalizeBatch: func(b *pebble.Batch) error {
				if chainStage != nil {
					return chainStage(b)
				}
				return nil
			},
			OnFinalize: func(committed bool) {
				if chainFinish != nil {
					chainFinish(committed)
				}
				chainAdvanced = committed && chainStaged
			},
			OnNoop: func() { noopResult = true },
			OnChunk: func(n int) error {
				c.cfg.Metrics.inc(c.cfg.Metrics.ChunksPublished)
				if n > job.NextRow {
					job.NextRow = n
				}
				c.writeJobProgress(job.DID, job.Generation, n)
				return nil
			},
		})
		chainFinish, chainStage = nil, nil
		if err == nil {
			c.mu.Lock()
			if live := c.jobs[job.DID]; live != nil && live.Generation == job.Generation {
				job.SkippedRev = maxRev(job.SkippedRev, live.SkippedRev)
			}
			c.mu.Unlock()
			noteFloor = c.noteRequiredRev(job.DID)
			noteBlocksChain = noteFloor != "" && job.SnapshotRev < noteFloor
			canUnblock = job.UnblockChain && job.SkippedRev == "" && !noteBlocksChain
			if canUnblock && chainAdvanced && c.cfg.SyncStateStore != nil {
				c.cfg.SyncStateStore.UnblockChainPromotion(atmos.DID(job.DID))
			}
			c.mu.Lock()
			if live := c.jobs[job.DID]; live != nil && live.Generation == job.Generation {
				live.Phase = PhaseDraining
				live.Published = !noopResult
				if !noopResult {
					live.NextRow = live.RowCount
				}
				live.UpdatedAt = c.now()
				if err := c.putJobLocked(live); err != nil {
					c.mu.Unlock()
					return err
				}
				c.broadcastLocked(job.DID)
			}
			c.mu.Unlock()
			return nil
		}
		if errors.Is(err, policygate.ErrPolicyChanged) || errors.Is(err, ingest.ErrSnapshotStale) {
			// Refresh the policy revision on the local copy before retry.
			if l, p, lerr := c.lease(ctx); lerr == nil {
				lease, policy = l, p
				if policy.Revision != job.PolicyRevision {
					if !slices.Equal(unordered(policy.Collections), unordered(job.Collections)) || job.NextRow > 0 {
						msg := "collection policy changed before snapshot publish"
						if job.NextRow > 0 {
							msg = policyChangedAfterPartialPublish
						}
						c.abortPolicyChange(ctx, job.DID, job.Generation, msg)
						return nil
					}
				}
			}
			continue
		}
		if errors.Is(err, ingest.ErrAccountUnavailable) {
			c.markTerminal(ctx, job.DID, job.Generation, "account_unavailable", "account became unavailable during repair")
			return nil
		}
		if errors.Is(err, ingest.ErrSyncRecordMismatch) {
			c.markTerminal(ctx, job.DID, job.Generation, "invalid_replacement", "replacement rows do not match snapshot scope")
			return nil
		}
		return err
	}
}

func (c *Coordinator) markTerminal(ctx context.Context, did string, gen uint64, code, msg string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	job := c.jobs[did]
	if job == nil || job.Generation != gen || job.Phase.terminal() {
		return
	}
	c.markBecameIncompleteLocked(job, code, msg)
}

func (c *Coordinator) applyDrainTerminalPhase(cur *Job) {
	if cur.FailureCode == "worker_error" && cur.Published && !cur.TerminalDiscard {
		// A transient drain error recovered on retry; specific failure codes
		// (corrupt/oversized/policy/chain) and terminal giveup stay terminal.
		cur.FailureCode = ""
		cur.FailureMessage = ""
	}
	if cur.FailureCode != "" {
		cur.Phase = PhaseIncomplete
		cur.CompletedAt = c.now()
		cur.UpdatedAt = cur.CompletedAt
		cur.RetryAt = time.Time{}
		c.cfg.Metrics.failed(cur.FailureCode)
		c.ensureFailureNoteLocked(cur, cur.FailureCode)
		c.logTerminalFailure(cur.DID, cur.FailureCode, cur.FailureMessage)
		return
	}
	cur.Phase = PhaseComplete
	cur.NextRow = cur.RowCount
	cur.CompletedAt = c.now()
	cur.UpdatedAt = cur.CompletedAt
	cur.RetryAt = time.Time{}
	c.cfg.Metrics.inc(c.cfg.Metrics.JobsCompleted)
}

func (c *Coordinator) removeDrainedStageFile(cur *Job) error {
	if cur.StagePath == "" || cur.FailureCode == "publish_failed" {
		return nil
	}
	if err := removePath(c.fs, c.absPath(cur.StagePath)); err != nil {
		return err
	}
	cur.StagePath = ""
	cur.StageSHA256 = ""
	cur.StageBytes = 0
	return nil
}

func (c *Coordinator) finalizeDrainedJobLocked(cp, cur *Job) error {
	c.applyDrainTerminalPhase(cur)
	if err := c.removeDrainedStageFile(cur); err != nil {
		c.mu.Unlock()
		return err
	}
	if err := c.putJobLocked(cur); err != nil {
		c.mu.Unlock()
		return err
	}
	var clearErr error
	if cur.Phase == PhaseComplete && cur.NoteToken != 0 {
		clearErr = c.clearNoteForJob(cp.DID, cur.SnapshotRev, cur.NoteToken)
	}
	c.pruneTerminalLocked()
	c.broadcastLocked(cp.DID)
	c.mu.Unlock()
	c.notifyFetchGateChange()
	c.removeEmptyInboxDir(cp.DID)
	return clearErr
}

func (c *Coordinator) drainInboxSettled(ctx context.Context, cp *Job) (bool, error) {
	c.mu.Lock()
	cur := c.jobs[cp.DID]
	if cur == nil || cur.Generation != cp.Generation || !cur.Phase.active() {
		c.mu.Unlock()
		return true, nil
	}
	if c.inboxWriters[cp.DID] > 0 {
		ch := c.watchLocked(cp.DID)
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return true, ctx.Err()
		case <-ch:
		}
		return false, nil
	}
	rec, err := c.nextInboxRecord(cp.DID)
	if err != nil {
		c.mu.Unlock()
		return true, err
	}
	if rec != nil {
		// A concurrent enqueue landed after drainInbox observed empty; loop
		// back and drain it instead of waiting for a future wakeup.
		c.mu.Unlock()
		return false, nil
	}
	// No writers and no inbox records: close the gate and write the terminal
	// phase in this same c.mu critical section. New enqueues either wait on
	// c.mu and observe the terminal job (fall back to the normal archive path)
	// or are already counted in inboxWriters.
	return true, c.finalizeDrainedJobLocked(cp, cur)
}

func (c *Coordinator) drainAndFinish(ctx context.Context, job *Job) error {
	c.mu.Lock()
	cur := c.jobs[job.DID]
	if cur == nil || cur.Generation != job.Generation || !cur.Phase.active() {
		c.mu.Unlock()
		return nil
	}
	cp := *cur
	cp.Collections = slices.Clone(cur.Collections)
	c.mu.Unlock()
	advanceChain := cp.FailureCode == "" || cp.FailureCode == "worker_error"
	for {
		if err := c.drainInbox(ctx, &cp, advanceChain); err != nil {
			return err
		}
		done, err := c.drainInboxSettled(ctx, &cp)
		if err != nil || done {
			return err
		}
	}
}

func (c *Coordinator) clearNoteForJob(did, snapshotRev string, token uint64) error {
	if c.needs == nil || token == 0 {
		return nil
	}
	cleared, err := c.needs.clearNeedForJob(did, snapshotRev, token)
	if err != nil {
		return err
	}
	if cleared {
		c.refreshNeedCount()
	}
	return nil
}

func (c *Coordinator) nextInboxRecord(did string) (*InboxRecord, error) {
	it, err := c.cfg.Store.NewIter(&pebble.IterOptions{
		LowerBound: inboxDIDPrefix(did), UpperBound: store.PrefixUpperBound(inboxDIDPrefix(did)),
	})
	if err != nil {
		return nil, fmt.Errorf("repair: open inbox iter: %w", err)
	}
	defer func() { _ = it.Close() }()
	if !it.First() {
		return nil, it.Error()
	}
	val, err := it.ValueAndErr()
	if err != nil {
		return nil, err
	}
	rec, err := decodeInbox(append([]byte(nil), val...))
	if err != nil {
		return nil, err
	}
	if seq, ok := inboxKeySeq(it.Key(), did); !ok || seq != rec.Seq {
		return nil, errors.New("repair: inbox metadata key mismatch")
	}
	return rec, nil
}

func (c *Coordinator) drainInbox(ctx context.Context, job *Job, advanceChain bool) error {
	ctx = withArchiveScanCache(ctx, newArchiveScanCache())
	if job.TerminalDiscard {
		return c.drainTerminalInbox(ctx, job)
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		recs, err := c.peekInboxRecords(job.DID, maxDrainCommitBatchRecords)
		if err != nil {
			return err
		}
		if len(recs) == 0 {
			c.mu.Lock()
			if c.inboxWriters[job.DID] > 0 {
				ch := c.watchLocked(job.DID)
				c.mu.Unlock()
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-ch:
				}
				continue
			}
			c.mu.Unlock()
			return nil
		}
		if recs[0].Kind == "commit" && len(recs) > 1 {
			handled, err := c.tryApplyInboxCommitBatch(ctx, job, recs, advanceChain)
			if err != nil {
				return err
			}
			if handled {
				continue
			}
		}
		if err := c.applyInboxRecord(ctx, job, recs[0], advanceChain); err != nil {
			return err
		}
	}
}

// drainTerminalInbox handles a job whose publish/drain retries are exhausted:
// account and identity records are applied in inbox order, while commit/sync
// records are discarded with a durable note raised to the highest discarded
// rev. Nothing is dropped before the note write is durable.
func (c *Coordinator) drainTerminalInbox(ctx context.Context, job *Job) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec, err := c.nextInboxRecord(job.DID)
		if err != nil {
			return err
		}
		if rec == nil {
			c.mu.Lock()
			if c.inboxWriters[job.DID] > 0 {
				ch := c.watchLocked(job.DID)
				c.mu.Unlock()
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-ch:
				}
				continue
			}
			c.mu.Unlock()
			return nil
		}
		if rec.Kind == "account" || rec.Kind == "identity" {
			if err := c.applyInboxRecord(ctx, job, rec, false); err != nil {
				return err
			}
			continue
		}
		if err := c.discardInboxRecordForFailure(ctx, job, rec); err != nil {
			return err
		}
	}
}

func (c *Coordinator) discardInboxRecordForFailure(ctx context.Context, job *Job, rec *InboxRecord) error {
	if rec.Rev != "" {
		reason := job.FailureCode
		if reason == "" {
			reason = "worker_error"
		}
		if err := c.RequireRepair(job.DID, reason, rec.Rev); err != nil {
			return err
		}
		c.mu.Lock()
		if live := c.jobs[job.DID]; live != nil && live.Generation == job.Generation {
			live.DiscardedRev = maxRev(live.DiscardedRev, rec.Rev)
			live.UpdatedAt = c.now()
			if err := c.putJobLocked(live); err != nil {
				c.mu.Unlock()
				return err
			}
			job.DiscardedRev = maxRev(job.DiscardedRev, rec.Rev)
		}
		c.mu.Unlock()
	}
	return c.dropInboxRecord(ctx, rec)
}

func (c *Coordinator) removeEmptyInboxDir(did string) {
	lock := c.inboxLockFor(did)
	lock.Lock()
	defer lock.Unlock()
	dir := c.inboxDirForDID(did)
	if entries, err := c.fs.List(dir); err == nil && len(entries) == 0 {
		_ = c.fs.Remove(dir)
		_ = syncParent(c.fs, dir)
	}
}

func (c *Coordinator) removeInboxBlob(rec *InboxRecord) {
	if rec == nil || rec.BlobPath == "" {
		return
	}
	lock := c.inboxLockFor(rec.DID)
	lock.Lock()
	defer lock.Unlock()
	if err := removePath(c.fs, c.absPath(rec.BlobPath)); err != nil {
		c.cfg.Logger.Warn("repair: persist inbox blob unlink", "did", rec.DID, "err", err)
	}
	dir := c.inboxDirForDID(rec.DID)
	if entries, err := c.fs.List(dir); err == nil && len(entries) == 0 {
		if err := c.fs.Remove(dir); err != nil {
			c.cfg.Logger.Warn("repair: remove empty inbox dir", "did", rec.DID, "err", err)
		} else if err := syncParent(c.fs, dir); err != nil {
			c.cfg.Logger.Warn("repair: persist inbox dir unlink", "did", rec.DID, "err", err)
		}
	}
}

// quarantineInboxRecord durably removes one irrecoverable inbox record and
// records an explicit failure code without hot-retrying the same record.
func (c *Coordinator) quarantineInboxRecord(rec *InboxRecord, code, msg string) error {
	if len(msg) > 512 {
		msg = msg[:512]
	}
	c.mu.Lock()
	job := c.jobs[rec.DID]
	var commitErr error
	next := (*Job)(nil)
	if job != nil {
		cp := *job
		cp.Collections = slices.Clone(job.Collections)
		cp.InboxRows = max(cp.InboxRows-rec.rowCharge(), 0)
		cp.InboxBytes = max(cp.InboxBytes-rec.BlobBytes, 0)
		cp.DiscardedRev = maxRev(cp.DiscardedRev, rec.Rev)
		if cp.FailureCode == "" || cp.FailureCode == "worker_error" {
			cp.FailureCode = code
			cp.FailureMessage = msg
		}
		if cp.Phase.active() {
			cp.Phase = PhaseDraining
		}
		cp.UpdatedAt = c.now()
		next = &cp
	}
	if next != nil {
		batch := c.cfg.Store.NewBatch()
		if err := batch.Delete(inboxKey(rec.DID, rec.Seq), nil); err != nil {
			_ = batch.Close()
			c.mu.Unlock()
			return err
		}
		jb, err := encodeJob(next)
		if err != nil {
			_ = batch.Close()
			c.mu.Unlock()
			return err
		}
		if err := batch.Set(jobKey(rec.DID), jb, nil); err != nil {
			_ = batch.Close()
			c.mu.Unlock()
			return err
		}
		commitErr = c.cfg.Store.Commit(batch, store.SyncWrites)
		_ = batch.Close()
		if commitErr == nil {
			c.jobs[rec.DID] = next
			c.cfg.Logger.Warn("repair: quarantined inbox record", "did", rec.DID, "seq", rec.Seq, "code", code)
			c.broadcastLocked(rec.DID)
		}
	} else {
		commitErr = c.cfg.Store.Delete(inboxKey(rec.DID, rec.Seq), store.SyncWrites)
	}
	c.mu.Unlock()
	if commitErr != nil {
		return fmt.Errorf("repair: quarantine inbox record: %w", commitErr)
	}
	c.removeInboxBlob(rec)
	return nil
}

func (c *Coordinator) markInboxAttempted(rec *InboxRecord) error {
	rec.Attempted = true
	b, err := encodeInbox(rec)
	if err != nil {
		return err
	}
	if err := c.cfg.Store.Set(inboxKey(rec.DID, rec.Seq), b, store.SyncWrites); err != nil {
		return fmt.Errorf("repair: persist inbox attempt: %w", err)
	}
	return nil
}

func (c *Coordinator) accountInboxRemoved(rec *InboxRecord) {
	c.mu.Lock()
	if job := c.jobs[rec.DID]; job != nil {
		job.InboxRows = max(job.InboxRows-rec.rowCharge(), 0)
		job.InboxBytes = max(job.InboxBytes-rec.BlobBytes, 0)
		job.UpdatedAt = c.now()
		if err := c.putJobLocked(job); err != nil {
			c.cfg.Logger.Warn("repair: persist inbox drain progress", "did", rec.DID, "err", err)
		}
	}
	c.broadcastLocked(rec.DID)
	c.mu.Unlock()
	c.removeInboxBlob(rec)
}

// noteRequiredRev returns the current durable note's requiredRev floor for did.
// Drain/publish chain guards consult it so the "no chain past a missing
// commit" invariant survives a crash between booking the note and persisting
// the job's skippedRev marker.
func (c *Coordinator) noteRequiredRev(did string) string {
	if c.needs == nil {
		return ""
	}
	if need, ok := c.needs.Get(did); ok {
		return need.RequiredRev
	}
	return ""
}

// readInboxBlob reads one durable inbox blob. Account and identity records are
// always captured even when they push the inbox over its byte budget, so their
// own recorded size is allowed as the read bound; commit/sync blobs stay bounded
// by MaxInboxBytes.
func (c *Coordinator) readInboxBlob(rec *InboxRecord) ([]segment.Event, blobInfo, error) {
	limit := c.cfg.MaxInboxBytes
	if (rec.Kind == "account" || rec.Kind == "identity") && rec.BlobBytes > limit {
		limit = rec.BlobBytes
	}
	return readBlob(c.fs, c.absPath(rec.BlobPath), rec.BlobSHA256, limit)
}

func inboxEventPayloadSeq(kind string, payload []byte) int64 {
	switch kind {
	case "account":
		var account atmosapi.SyncSubscribeRepos_Account
		if err := account.UnmarshalCBOR(payload); err == nil {
			return account.Seq
		}
	case "identity":
		var identity atmosapi.SyncSubscribeRepos_Identity
		if err := identity.UnmarshalCBOR(payload); err == nil {
			return identity.Seq
		}
	}
	return 0
}

func inboxRecordUpstreamSeq(rec *InboxRecord, rows []segment.Event) int64 {
	seq := rec.UpstreamSeq
	for i := range rows {
		if rows[i].UpstreamRelayCursor > seq {
			seq = rows[i].UpstreamRelayCursor
		}
	}
	if seq == 0 && len(rows) == 1 {
		if eventSeq := inboxEventPayloadSeq(rec.Kind, rows[0].Payload); eventSeq > seq {
			return eventSeq
		}
	}
	return seq
}

func (c *Coordinator) loadAppliedInboxSeq(ctx context.Context, rec *InboxRecord) (int64, error) {
	did := atmos.DID(rec.DID)
	if rec.Kind == "identity" {
		return c.cfg.SyncStateStore.LoadDurableIdentitySeq(ctx, did)
	}
	applied, err := c.cfg.SyncStateStore.LoadDurableAccountSeq(ctx, did)
	if err != nil {
		return applied, err
	}
	state, err := c.cfg.SyncStateStore.LoadDurableHosting(ctx, did)
	if err != nil {
		return applied, err
	}
	if state != nil && state.Seq > applied {
		applied = state.Seq
	}
	return applied, nil
}

func (c *Coordinator) inboxAccountIdentitySuperseded(ctx context.Context, rec *InboxRecord, rows []segment.Event) (bool, error) {
	if c.cfg.SyncStateStore == nil {
		return false, nil
	}
	seq := inboxRecordUpstreamSeq(rec, rows)
	if seq <= 0 {
		return false, nil
	}
	// Use durable-only applied state: the drain writes the ratchet/hosting
	// state in the same batch as the archived row, so durable state can never
	// be ahead of the archive. Promoted-but-unflushed entries could survive a
	// failed append and must not make the retry treat the row as superseded.
	applied, err := c.loadAppliedInboxSeq(ctx, rec)
	if err != nil {
		return false, fmt.Errorf("repair: load applied %s seq for %s: %w", rec.Kind, rec.DID, err)
	}
	return applied >= seq, nil
}

func (c *Coordinator) discardSupersededInboxRecord(ctx context.Context, job *Job, rec *InboxRecord, requiredRev string) error {
	if err := c.RequireRepair(rec.DID, "roll_forward", requiredRev); err != nil {
		return err
	}
	if _, _, err := c.needs.scheduleAfterJobFailure(rec.DID, "roll_forward", 0); err != nil {
		return err
	}
	c.mu.Lock()
	if live := c.jobs[rec.DID]; live != nil && live.Generation == job.Generation {
		live.DiscardedRev = maxRev(live.DiscardedRev, rec.Rev)
		live.UpdatedAt = c.now()
		if err := c.putJobLocked(live); err != nil {
			c.mu.Unlock()
			return err
		}
		job.DiscardedRev = maxRev(job.DiscardedRev, rec.Rev)
	}
	c.mu.Unlock()
	return c.dropInboxRecord(ctx, rec)
}

// stageInboxAppliedState writes the applied account/identity ratchet (and
// account hosting state) into the same durable batch as the archived inbox
// row. It must run inside the writer's finalize hook so a failed append never
// leaves applied state ahead of the archive.
type inboxAppliedState struct {
	accountSeq  int64
	identitySeq int64
	hostingSeq  int64
	hosting     *atmossync.HostingState
}

func inboxRowSeq(rec *InboxRecord, row segment.Event) int64 {
	seq := row.UpstreamRelayCursor
	if seq <= 0 {
		return rec.UpstreamSeq
	}
	return seq
}

func applyInboxAccountRow(state *inboxAppliedState, rec *InboxRecord, row segment.Event) {
	seq := inboxRowSeq(rec, row)
	if seq > state.accountSeq {
		state.accountSeq = seq
	}
	if seq < state.hostingSeq {
		return
	}
	state.hostingSeq = seq
	var account atmosapi.SyncSubscribeRepos_Account
	if err := account.UnmarshalCBOR(row.Payload); err != nil {
		state.hosting = nil
		return
	}
	hosting := atmossync.HostingState{Active: account.Active, Seq: seq, Time: account.Time}
	if account.Status.HasVal() {
		hosting.Status = account.Status.Val()
	}
	state.hosting = &hosting
}

func applyInboxIdentityRow(state *inboxAppliedState, rec *InboxRecord, row segment.Event) {
	seq := inboxRowSeq(rec, row)
	if seq > state.identitySeq {
		state.identitySeq = seq
	}
}

func collectInboxAppliedState(rec *InboxRecord, rows []segment.Event) inboxAppliedState {
	var state inboxAppliedState
	for i := range rows {
		row := rows[i]
		switch row.Kind {
		case segment.KindAccount:
			applyInboxAccountRow(&state, rec, row)
		case segment.KindIdentity:
			applyInboxIdentityRow(&state, rec, row)
		}
	}
	return state
}

// stageInboxAppliedState writes the applied account/identity ratchet (and
// account hosting state) into the same durable batch as the archived inbox
// row. It must run inside the writer's finalize hook so a failed append never
// leaves applied state ahead of the archive.
func (c *Coordinator) stageInboxAppliedState(b *pebble.Batch, rec *InboxRecord, rows []segment.Event) (func(bool), error) {
	state := collectInboxAppliedState(rec, rows)
	did := atmos.DID(rec.DID)
	switch rec.Kind {
	case "account":
		return c.cfg.SyncStateStore.StageAppliedAccountRow(b, did, state.accountSeq, state.hosting)
	case "identity":
		return c.cfg.SyncStateStore.StageAppliedIdentitySeq(b, did, state.identitySeq)
	default:
		return func(bool) {
			// hypercerts: no applied state to stage for this inbox record.
		}, nil
	}
}

// snapshotCovers reports whether the job's snapshot durably holds everything up
// to rev, so a gated commit at rev may be dropped. A job that failed before
// publishing (for example a failed or interrupted external reconcile) only
// covers what an archive boundary proves. failure is "" for a healthy job.
func snapshotCovers(writer *ingest.Writer, job *Job, rev, failure string) (bool, error) {
	if failure == "" || job.Published {
		return true, nil
	}
	return writer.SnapshotBoundaryReached(job.DID, rev, job.Collections)
}

func (c *Coordinator) applyInboxRecord(ctx context.Context, job *Job, rec *InboxRecord, advanceChain bool) error {
	var rows []segment.Event
	if rec.BlobPath != "" {
		rowsList, info, err := c.readInboxBlob(rec)
		if err != nil || info.Rows != rec.RowCount || info.Bytes != rec.BlobBytes || len(rowsList) != rec.RowCount {
			return c.quarantineInboxRecord(rec, "inbox_corrupt", "durable inbox blob failed validation")
		}
		rows = rowsList
	}
	if rec.Kind == "account" || rec.Kind == "identity" {
		superseded, err := c.inboxAccountIdentitySuperseded(ctx, rec, rows)
		if err != nil {
			return err
		}
		if superseded {
			return c.dropInboxRecord(ctx, rec)
		}
	}
	if rec.Kind == "sync" {
		return c.applyInboxSync(ctx, job, rec, rows, advanceChain)
	}
	writer, err := c.writer()
	if err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		lease, policy, err := c.lease(ctx)
		if err != nil {
			return err
		}
		full, err := c.fullPolicy(policy.Revision)
		if err != nil {
			return err
		}
		c.mu.Lock()
		currentFailure := ""
		skippedRev := job.SkippedRev
		if live := c.jobs[rec.DID]; live != nil {
			currentFailure = live.FailureCode
			if currentFailure == "worker_error" {
				currentFailure = ""
			}
			skippedRev = maxRev(skippedRev, live.SkippedRev)
		}
		c.mu.Unlock()
		floor := skippedRev
		if noteFloor := c.noteRequiredRev(rec.DID); noteFloor != "" && job.SnapshotRev < noteFloor {
			floor = maxRev(floor, noteFloor)
		}
		snapshotCovered := false
		if rec.Kind == "commit" && rec.Rev <= job.SnapshotRev {
			snapshotCovered, err = snapshotCovers(writer, job, rec.Rev, currentFailure)
			if err != nil {
				return err
			}
		}
		skipCommitRows := rec.Kind == "commit" &&
			(snapshotCovered || (floor != "" && rec.Rev >= floor))
		var applyRows []segment.Event
		if !skipCommitRows {
			applyRows = make([]segment.Event, 0, len(rows))
			for i := range rows {
				row := rows[i]
				if row.Kind.IsCommit() && !slices.Contains(policy.Collections, row.Collection) {
					continue
				}
				applyRows = append(applyRows, row)
			}
		}
		priorAttempted := rec.Attempted
		priorRowsPresent := false
		priorRowsChecked := false
		if rec.Kind == "commit" && !skipCommitRows && priorAttempted && len(applyRows) > 0 {
			// A retried append may already have flushed its segment block
			// before the Pebble batch failed. Check membership first so those
			// durable rows are not mistaken for a rollback and discarded with
			// a needless roll_forward note.
			present, checkErr := writer.ArchiveContainsEvents(ctx, rec.DID, applyRows)
			if checkErr != nil {
				if errors.Is(checkErr, ingest.ErrSnapshotStale) {
					continue
				}
				return checkErr
			}
			priorRowsPresent = present
			priorRowsChecked = true
		}
		var archivedLatest map[string]segment.Event
		var archivedMaxRev string
		if rec.Kind == "commit" && !skipCommitRows {
			var archiveErr error
			archivedLatest, archivedMaxRev, archiveErr = c.archiveLatestForInbox(ctx, writer, rec.DID, policy.Collections)
			if archiveErr != nil {
				if errors.Is(archiveErr, ingest.ErrSnapshotStale) {
					continue
				}
				return archiveErr
			}
			if archivedMaxRev > rec.Rev && !priorRowsPresent {
				return c.discardSupersededInboxRecord(ctx, job, rec, archivedMaxRev)
			}
			if len(applyRows) > 0 && len(archivedLatest) > 0 {
				kept := applyRows[:0]
				for i := range applyRows {
					row := applyRows[i]
					if row.Kind.IsCommit() {
						if old, ok := archivedLatest[row.Collection+"/"+row.Rkey]; ok && old.Rev >= row.Rev {
							continue
						}
					}
					kept = append(kept, row)
				}
				applyRows = kept
			}
		}
		advance := advanceChain && currentFailure == ""
		var chainFinish func(bool)
		var finalizeChain func(*pebble.Batch) error
		chainAllowed := floor == "" || rec.Rev < floor
		if archivedMaxRev > rec.Rev {
			chainAllowed = false
		}
		if advance && chainAllowed && rec.Kind == "commit" && !skipCommitRows && rec.DataCID != "" && c.cfg.SyncStateStore != nil && !c.cfg.SyncStateStore.IsChainPromotionBlocked(atmos.DID(rec.DID)) {
			if cid, parseErr := cbor.ParseCIDString(rec.DataCID); parseErr == nil {
				stage, finish, err := c.cfg.SyncStateStore.StageRepairedChain(ctx, atmos.DID(rec.DID), rec.Rev, cid, false)
				if err != nil && !errors.Is(err, syncstate.ErrChainPromotionBlocked) {
					return err
				}
				if err == nil {
					chainFinish, finalizeChain = finish, stage
				}
			}
		}
		skipAppend := len(applyRows) == 0 || priorRowsPresent
		if !skipAppend && !rec.Attempted {
			if err := c.markInboxAttempted(rec); err != nil {
				if chainFinish != nil {
					chainFinish(false)
				}
				return err
			}
		}
		if !skipAppend && priorAttempted && !priorRowsChecked {
			// After a prior attempt, rows may already be durable in the
			// segment block whose Pebble commit failed. Skip re-appending
			// when the archive cut already contains every target row.
			present, err := writer.ArchiveContainsEvents(ctx, rec.DID, applyRows)
			if err != nil {
				if chainFinish != nil {
					chainFinish(false)
				}
				if errors.Is(err, ingest.ErrSnapshotStale) {
					continue
				}
				return err
			}
			if present {
				skipAppend = true
			}
		}
		metadata := c.metadataFor(full, attribution.ProvenanceLive)
		var appliedFinish func(bool)
		finalize := func(b *pebble.Batch) error {
			if err := b.Delete(inboxKey(rec.DID, rec.Seq), nil); err != nil {
				return err
			}
			if finalizeChain != nil {
				if err := finalizeChain(b); err != nil {
					return err
				}
			}
			if c.cfg.SyncStateStore != nil && (rec.Kind == "account" || rec.Kind == "identity") {
				finish, err := c.stageInboxAppliedState(b, rec, applyRows)
				if err != nil {
					return err
				}
				appliedFinish = finish
			}
			return nil
		}
		committed := false
		events := applyRows
		if skipAppend {
			events = nil
		}
		err = c.withPolicyCommit(ctx, lease, policy, func(selection.Policy) error {
			return writer.AppendBatchFinalized(ctx, events, metadata, finalize, func(ok bool) {
				if chainFinish != nil {
					chainFinish(ok)
				}
				if appliedFinish != nil {
					appliedFinish(ok)
				}
				committed = ok
			})
		})
		if err != nil {
			if chainFinish != nil {
				chainFinish(false)
			}
			if errors.Is(err, policygate.ErrPolicyChanged) {
				continue
			}
			if errors.Is(err, ingest.ErrFinalizedBatchTooLarge) {
				return c.quarantineInboxRecord(rec, "inbox_oversized", err.Error())
			}
			return err
		}
		if committed {
			if rec.Kind == "commit" && !skipCommitRows {
				archiveScanCacheFromContext(ctx).applyRows(rec.DID, policy.Collections, applyRows)
			}
			c.accountInboxRemoved(rec)
			if rec.Kind == "account" && accountRowsDeleted(rows) {
				c.markAccountDeleted(rec.DID)
				c.abandonNeed(rec.DID, "account_deleted")
			}
		}
		return nil
	}
}

func (c *Coordinator) applyInboxSync(ctx context.Context, job *Job, rec *InboxRecord, rows []segment.Event, advanceChain bool) error {
	writer, err := c.writer()
	if err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		lease, policy, err := c.lease(ctx)
		if err != nil {
			return err
		}
		c.mu.Lock()
		failureCode := ""
		skippedRev := job.SkippedRev
		if live := c.jobs[rec.DID]; live != nil {
			failureCode = live.FailureCode
			if failureCode == "worker_error" {
				failureCode = ""
			}
			skippedRev = maxRev(skippedRev, live.SkippedRev)
		}
		c.mu.Unlock()
		advance := advanceChain && failureCode == ""
		floor := skippedRev
		if noteFloor := c.noteRequiredRev(rec.DID); noteFloor != "" && job.SnapshotRev < noteFloor {
			floor = maxRev(floor, noteFloor)
		}
		if floor != "" && rec.Rev >= floor {
			return c.dropInboxRecord(ctx, rec)
		}
		chainAllowed := floor == "" || rec.Rev < floor
		// Only legacy records lack a policy revision. An empty collection
		// list on a current record means an empty policy, not "unknown".
		if rec.PolicyRevision != 0 && !slices.Equal(unordered(policy.Collections), unordered(rec.Collections)) {
			return c.quarantineInboxRecord(rec, "policy_changed", "collection policy changed before gated sync drain")
		}
		collectionSet := slices.Clone(policy.Collections)
		full, err := c.fullPolicy(policy.Revision)
		if err != nil {
			return err
		}
		_, archivedMaxRev, archiveErr := c.archiveLatestForInbox(ctx, writer, rec.DID, collectionSet)
		if archiveErr != nil {
			if errors.Is(archiveErr, ingest.ErrSnapshotStale) {
				continue
			}
			return archiveErr
		}
		if archivedMaxRev > rec.Rev {
			return c.discardSupersededInboxRecord(ctx, job, rec, archivedMaxRev)
		}
		snapshot := ingest.Snapshot{
			DID: rec.DID, Rev: rec.Rev, Collections: collectionSet,
			AppendMetadata: c.metadataFor(full, attribution.ProvenanceReconciliation),
		}
		for i := range rows {
			if rows[i].Kind.IsMaterialization() && slices.Contains(collectionSet, rows[i].Collection) {
				snapshot.Records = append(snapshot.Records, rows[i])
			}
		}
		trailingJob := &Job{DID: rec.DID, SnapshotRev: rec.Rev, WitnessedAt: rec.WitnessedAt}
		trailing, err := c.buildTrailing(trailingJob, snapshot.Records, full, collectionSet, rec.MarkerPayload, rec.UpstreamSeq)
		if err != nil {
			return c.quarantineInboxRecord(rec, "marker_unrepresentable", err.Error())
		}
		var chainFinish func(bool)
		var chainStage func(*pebble.Batch) error
		blocked := c.cfg.SyncStateStore != nil && c.cfg.SyncStateStore.IsChainPromotionBlocked(atmos.DID(rec.DID))
		if blocked && !advance {
			return c.quarantineInboxRecord(rec, "chain_blocked", "promotion-blocked gated sync cannot advance chain during failed repair drain")
		}
		if advance && blocked && floor != "" {
			return c.quarantineInboxRecord(rec, "chain_blocked", "promotion-blocked gated sync cannot advance or unblock while a repair note floor exists")
		}
		if advance && blocked && rec.DataCID == "" {
			return c.quarantineInboxRecord(rec, "invalid_chain_data", "promotion-blocked gated sync has no chain data CID")
		}
		// A valid gated sync is authorized to lift a promotion block only
		// after durable chain advancement commits, and never after a skipped
		// commit for this gate.
		if advance && chainAllowed && rec.DataCID != "" && c.cfg.SyncStateStore != nil {
			cid, parseErr := cbor.ParseCIDString(rec.DataCID)
			if parseErr != nil {
				return c.quarantineInboxRecord(rec, "invalid_chain_data", "gated sync chain data CID is invalid")
			}
			stage, finish, err := c.cfg.SyncStateStore.StageRepairedChain(ctx, atmos.DID(rec.DID), rec.Rev, cid, floor == "")
			if err != nil {
				return err
			}
			chainFinish, chainStage = finish, stage
		}
		plan, err := writer.PrepareSnapshot(ctx, snapshot)
		if err != nil {
			if chainFinish != nil {
				chainFinish(false)
			}
			if errors.Is(err, ingest.ErrSnapshotStale) || errors.Is(err, policygate.ErrPolicyChanged) {
				continue
			}
			if errors.Is(err, ingest.ErrAccountUnavailable) {
				return c.dropInboxRecord(ctx, rec)
			}
			if errors.Is(err, ingest.ErrSyncRecordMismatch) {
				return c.quarantineInboxRecord(rec, "invalid_replacement", err.Error())
			}
			return err
		}
		if plan.HasSyncMarker(rec.Rev) {
			trailing = nil
		}
		committed := false
		noop := false
		chainStaged := chainStage != nil
		chainAdvanced := false
		err = writer.PublishSnapshot(ctx, plan, ingest.SnapshotPublishOptions{
			Gate: c.policyGate(), Lease: lease, ChunkRows: c.cfg.ChunkRows,
			Trailing: trailing,
			OnChunk: func(int) error {
				c.cfg.Metrics.inc(c.cfg.Metrics.ChunksPublished)
				return nil
			},
			OnNoop: func() { noop = true },
			FinalizeBatch: func(b *pebble.Batch) error {
				if err := b.Delete(inboxKey(rec.DID, rec.Seq), nil); err != nil {
					return err
				}
				if chainStage != nil {
					return chainStage(b)
				}
				return nil
			},
			OnFinalize: func(ok bool) {
				if chainFinish != nil {
					chainFinish(ok)
				}
				committed = ok
				chainAdvanced = ok && chainStaged
			},
		})
		if err == nil {
			if !noop {
				archiveScanCacheFromContext(ctx).invalidate(rec.DID)
			}
			if noop {
				if err := c.dropInboxRecord(ctx, rec); err != nil {
					return err
				}
			} else if committed {
				c.accountInboxRemoved(rec)
			}
			if chainAdvanced && floor == "" && c.cfg.SyncStateStore != nil {
				c.cfg.SyncStateStore.UnblockChainPromotion(atmos.DID(rec.DID))
			}
			return nil
		}
		if errors.Is(err, policygate.ErrPolicyChanged) || errors.Is(err, ingest.ErrSnapshotStale) {
			continue
		}
		if errors.Is(err, ingest.ErrAccountUnavailable) {
			return c.dropInboxRecord(ctx, rec)
		}
		if errors.Is(err, ingest.ErrSyncRecordMismatch) {
			return c.quarantineInboxRecord(rec, "invalid_replacement", err.Error())
		}
		if errors.Is(err, ingest.ErrFinalizedBatchTooLarge) {
			return c.quarantineInboxRecord(rec, "inbox_oversized", err.Error())
		}
		return err
	}
}

func (c *Coordinator) dropInboxRecord(ctx context.Context, rec *InboxRecord) error {
	writer, err := c.writer()
	if err != nil {
		return err
	}
	for {
		lease, policy, err := c.lease(ctx)
		if err != nil {
			return err
		}
		committed := false
		err = c.withPolicyCommit(ctx, lease, policy, func(selection.Policy) error {
			return writer.AppendBatchFinalized(ctx, nil, nil, func(b *pebble.Batch) error {
				return b.Delete(inboxKey(rec.DID, rec.Seq), nil)
			}, func(ok bool) { committed = ok })
		})
		if errors.Is(err, policygate.ErrPolicyChanged) {
			continue
		}
		if err != nil {
			return err
		}
		if committed {
			c.accountInboxRemoved(rec)
		}
		return nil
	}
}
