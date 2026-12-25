package live

import (
	"context"
	"fmt"
	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"log/slog"
	"math"
	"time"

	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/jcalabro/atmos/streaming"
	atmossync "github.com/jcalabro/atmos/sync"
)

// Pebble keys used by the live consumer. Exported so the orchestrator
// can wire bootstrap-time and steady-state consumers to the right
// counters without duplicating the literals.
const (
	// BootstrapSeqKey holds the throwaway seq counter for the
	// live_segments/ tree written during bootstrap. Disjoint from
	// SteadySeqKey so the bootstrap-time consumer cannot collide
	// with the backfill writer's seq allocator on the segments/ tree.
	BootstrapSeqKey = "live_segments/seq/next"

	// SteadySeqKey is the seq counter for segments/. Shared with the
	// backfill writer; the steady-state consumer resumes from where
	// backfill left off.
	SteadySeqKey = "seq/next"

	// CursorKey is the persisted upstream relay firehose cursor.
	// Shared across phases: bootstrap writes into it, steady-state
	// resumes from it, and the merge step will not rewrite it.
	CursorKey = "relay/cursor"
)

// hypercerts: RepairBooking is the narrow repair dependency the live consumer needs in
// both bootstrap and steady state: latch inspection and exact-rev booking.
type RepairBooking interface {
	BookingFailed() error
	RequireRepair(did, reason, requiredRev string) error
}

// hypercerts: RepairInbox is the steady-state repair dependency available to the live
// consumer: gate inspection and non-blocking inbox capture. It deliberately
// excludes resync admission and any waiting/budget operations.
type RepairInbox interface {
	IsGated(did string) bool
	TryEnqueueInbox(ctx context.Context, in repair.InboxInput) (repair.InboxEnqueueOutcome, error)
}

// hypercerts: RepairCoordinator is the complete repair dependency the live consumer may
// hold in steady state.
type RepairCoordinator interface {
	RepairBooking
	RepairInbox
}

// Config controls Consumer behavior.
type Config struct {
	// hypercerts: Filter record materialization with the shared durable policy.
	CollectionPolicy *selection.Manager
	// hypercerts: Scope syncs after direct-PDS snapshot boundaries.
	ReconcileSnapshot    func(context.Context, ingest.Snapshot) error
	SnapshotSelector     ingest.SnapshotArchiveSelector
	SnapshotRewriteGuard ingest.SnapshotRewriteGuard
	PolicyGate           *policygate.Gate
	Attribution          *attribution.Manager
	AttributionDomain    string
	AttributionStreamID  string
	InitializePolicyGate func(*ingest.Writer) (*policygate.Gate, error)
	// DataDir is the root jetstream data directory. Optional outside the
	// production orchestrator; forwarded to ingest.Writer for fatal
	// persistence error context.
	DataDir string

	// SegmentsDir is where the consumer writes seg_*.jss files.
	// For bootstrap phase this is "<data-dir>/backfill/live_segments".
	// Once the merge step lands, steady-state callers point this at
	// "<data-dir>/segments".
	SegmentsDir string

	// FS is the filesystem used for segment I/O. Nil uses the host OS
	// filesystem.
	FS vfs.FS

	// Store is the shared metadata pebble db.
	Store *store.Store

	// SeqKey is the pebble key used by the underlying ingest.Writer
	// for its seq counter. Bootstrap uses "live_segments/seq/next";
	// steady state uses "seq/next".
	SeqKey string

	// CursorKey is the pebble key for the upstream relay cursor.
	// Both phases use "relay/cursor" (the merge step will hand
	// cursor ownership over without renaming the key).
	CursorKey string

	// RelayURL is the upstream relay HTTP base URL — the same value
	// the operator passes via --relay-url. The consumer derives the
	// WebSocket URL from this internally.
	RelayURL string

	// Logger is required.
	Logger *slog.Logger

	// Metrics is optional; nil means no /metrics counters incrementing.
	Metrics *Metrics

	// DropMetrics is the shared ingest drop counter family, labeled
	// by (source, reason). Optional; nil skips counting.
	DropMetrics *ingest.DropMetrics

	// DroppedEvents, when set, is called once per verify-queue overflow with the
	// DID whose events were shed and how many were lost. It runs on the ingestion
	// path and must not block. The count is diagnostic only: recovery is scoped
	// by DID, not by event count.
	DroppedEvents func(did string, dropped uint64)

	// WriterMetrics flows through to the consumer's internal ingest.Writer.
	// Steady-state callers pass the canonical ingest metrics for the durable
	// archive; bootstrap-time live_segments callers leave it nil because that
	// writer has a throwaway seq space.
	WriterMetrics *ingest.Metrics

	// Verifier runs Sync 1.1 verification on every #commit and #sync
	// before the consumer's Operations() iterator yields ops to the
	// converter. Required.
	//
	// Construct via sync.NewVerifier in the cmd boundary; livestream
	// does not own verifier lifecycle (the verifier's resync worker
	// pool is a process-wide resource and is reusable across a
	// future steady-state consumer).
	Verifier *atmossync.Verifier

	// hypercerts: OnResyncThrottled is called when streaming.Client surfaces a
	// *atmossync.ResyncRateLimitedError from verifier.AsyncErrors() instead of
	// the runtime drain (TECH-1011). Optional.
	OnResyncThrottled func()

	// SyncStateStore is the verifier state store when it supports staged
	// durability. If set, Consumer commits its staged chain/hosting writes in
	// the same pebble batch as the relay cursor after a segment block fsyncs.
	SyncStateStore *syncstate.PebbleStateStore

	// hypercerts: Repair owns durable per-DID repair jobs, gates, and inbox
	// capture for live events during a repair. Steady-state only; bootstrap
	// passes RepairBooking instead.
	Repair RepairCoordinator
	// hypercerts: RepairBooking is the narrow booking dependency used in both
	// bootstrap and steady state (durable need booking and its fatal latch).
	// When Repair is set it is used automatically.
	RepairBooking RepairBooking

	// Tombstones, when set, is updated after each event is durably appended
	// and assigned a seq. Steady-state passes use it as their live in-memory
	// tombstone source; bootstrap leaves it nil because live_segments are
	// re-sequenced during merge.
	Tombstones *tombstone.Set

	// TombstoneCap triggers an early compaction signal when Tombstones reaches
	// or exceeds the cap. Zero disables cap-triggered signaling.
	TombstoneCap int

	// CompactionTrigger receives a non-blocking signal when the tombstone cap
	// is crossed. The receiver should use a size-1 channel to coalesce bursts.
	CompactionTrigger chan<- struct{}

	// OnCompactionTriggerCoalesced is called when CompactionTrigger is already
	// full and an additional cap-triggered compaction signal is coalesced.
	OnCompactionTriggerCoalesced func()

	// MaxSegmentBytes / MaxEventsPerBlock forward to ingest.Config.
	// Zero means use ingest defaults.
	MaxSegmentBytes       int64
	MaxEventsPerBlock     int
	ReadLogRetentionBytes int64

	// SegmentMetrics flows through the consumer's internal *ingest.Writer
	// to every segment.New it makes. Optional.
	SegmentMetrics segment.SealObserver

	// TimestampStamper flows through to the consumer's internal ingest.Writer.
	// Optional; nil means no imported indexed_at rules are active.
	TimestampStamper ingest.TimestampStamper

	// SegmentIOFaultInjector is a test-only seam forwarded to segment.Writer.
	// Nil in production.
	SegmentIOFaultInjector segment.IOFaultInjector

	// OnEvent is called once per segment.Event after it has been
	// durably appended to the writer. The event passed in carries
	// its assigned Seq.
	//
	// Optional. If nil, Consumer is a pure archive-only sink. If set,
	// OnEvent must be non-blocking and goroutine-safe; the caller is
	// expected to be a fan-out broadcaster that protects itself with
	// bounded buffers.
	//
	// OnEvent runs synchronously in the per-batch loop, so a slow
	// OnEvent will throttle the upstream firehose. Don't block here.
	//
	// Aliasing: the *segment.Event passed in points into processBatch's
	// local slice. The hook MUST NOT retain the pointer past return —
	// it must dereference and forward a fresh value (or copy) to any
	// longer-lived consumer.
	OnEvent func(*segment.Event)

	// OnUpstreamEventSeen is called when this consumer observes a normal
	// upstream subscribeRepos event. The orchestrator wires this only for the
	// steady-state live consumer; bootstrap-live capture deliberately leaves it
	// nil so freshness metrics reflect normal relay interaction only.
	//
	// Synthetic verifier resync events and upstream #sync resync deliveries do
	// not trigger this hook.
	OnUpstreamEventSeen func(time.Time)

	// OnAfterSeal is forwarded to the inner ingest.Writer's
	// Config.OnAfterSeal. See internal/ingest.Config.OnAfterSeal for
	// the full contract. Optional.
	OnAfterSeal func(idx uint64, path string) error

	// OnUpstreamLoss is called synchronously, before the durable loss
	// marker is written, when a selection-enabled consumer loses upstream
	// continuity. It must fail readiness immediately and must not block
	// on writer or compactor shutdown.
	OnUpstreamLoss func(UpstreamLoss)

	// now is overridable for tests; production uses time.Now.
	now func() time.Time

	// ReconnectBackoff overrides atmos's subscribeRepos reconnect backoff.
	// Nil preserves atmos defaults. This is intended for deterministic
	// integration harnesses that inject disconnects without paying
	// production-scale sleeps.
	ReconnectBackoff *streaming.BackoffPolicy

	// Dial overrides atmos's websocket dial. Nil uses the real socket.
	// Intended for deterministic harnesses that feed the firehose over an
	// in-memory connection.
	Dial streaming.DialFunc

	// hypercerts: VerifyParallelism is the number of atmos verification
	// workers. atmos caps each DID's verify queue at twice this value and
	// drops events beyond it. Zero selects DefaultVerifyParallelism; 1 gives
	// strict ordering with an unbounded queue and full backpressure.
	VerifyParallelism int

	// hypercerts: UpstreamReadRate paces upstream frame reads, in frames per
	// second, so catch-up cannot outrun verification. Zero disables pacing.
	UpstreamReadRate float64

	// hypercerts: UpstreamReadBurst is the number of frames that may be read
	// without waiting. Zero selects VerifyParallelism (half the per-DID queue).
	UpstreamReadBurst int
}

func (c *Config) validate() error {
	if c.SegmentsDir == "" {
		return fmt.Errorf("%w: SegmentsDir is required", ErrInvalidConfig)
	}
	if c.Store == nil {
		return fmt.Errorf("%w: Store is required", ErrInvalidConfig)
	}
	if c.SeqKey == "" {
		return fmt.Errorf("%w: SeqKey is required", ErrInvalidConfig)
	}
	if c.CursorKey == "" {
		return fmt.Errorf("%w: CursorKey is required", ErrInvalidConfig)
	}
	if c.RelayURL == "" {
		return fmt.Errorf("%w: RelayURL is required", ErrInvalidConfig)
	}
	if c.Logger == nil {
		return fmt.Errorf("%w: Logger is required", ErrInvalidConfig)
	}
	if c.Attribution != nil && (c.AttributionDomain == "" || c.AttributionStreamID == "" || (c.PolicyGate == nil && c.InitializePolicyGate == nil) || c.CollectionPolicy == nil) {
		return fmt.Errorf("%w: managed attribution requires domain, stream ID, policy, and gate", ErrInvalidConfig)
	}
	if c.Verifier == nil {
		return fmt.Errorf("%w: Verifier is required", ErrInvalidConfig)
	}
	if c.VerifyParallelism < 0 {
		return fmt.Errorf("%w: VerifyParallelism must not be negative", ErrInvalidConfig)
	}
	if c.UpstreamReadRate < 0 || math.IsNaN(c.UpstreamReadRate) || math.IsInf(c.UpstreamReadRate, 0) {
		return fmt.Errorf("%w: UpstreamReadRate must be a finite non-negative number", ErrInvalidConfig)
	}
	if c.UpstreamReadBurst < 0 {
		return fmt.Errorf("%w: UpstreamReadBurst must not be negative", ErrInvalidConfig)
	}
	return nil
}

func (c *Config) applyDefaults() {
	if c.now == nil {
		c.now = time.Now
	}
	if c.VerifyParallelism == 0 {
		c.VerifyParallelism = DefaultVerifyParallelism
	}
	if c.UpstreamReadBurst == 0 {
		c.UpstreamReadBurst = c.VerifyParallelism
	}
}
