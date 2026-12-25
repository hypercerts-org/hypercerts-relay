// Package jetstreamd builds and runs the jetstream service graph used by
// cmd/jetstream and integration tests.
package jetstreamd

import (
	"context"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/bluesky-social/jetstream/internal/crashpoint"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/backfill"
	"github.com/bluesky-social/jetstream/internal/ingest/live"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/streaming"
)

const (
	DefaultBackfillGlobalDownloads    = 256
	DefaultBackfillHostWorkers        = 32
	DefaultBackfillMaxActiveHosts     = 512
	DefaultBackfillMaxHosts           = 50_000
	DefaultBackfillBatchSize          = 5_000
	DefaultBackfillAsyncFlushWorkers  = 4
	DefaultFailedRepoRetryInterval    = backfill.DefaultFailedRepoRetryInterval
	DefaultFailedRepoRetryWorkers     = backfill.DefaultFailedRepoRetryWorkers
	DefaultFailedRepoRetryHostWorkers = backfill.DefaultFailedRepoRetryHostWorkers
	DefaultFailedRepoRetryMaxDelay    = backfill.DefaultFailedRepoRetryMaxDelay
	// hypercerts: Ported from upstream 3f562de + 3b2e5b2 (TECH-1011):
	// DefaultResyncInterval is how often the verifier may full-repo resync
	// any one DID; see Options.ResyncInterval. Each resync re-archives
	// every record in the repo, so a repo that keeps failing verification
	// must not draw a resync per failure.
	DefaultResyncInterval = 10 * time.Minute
	// hypercerts: Live ingestion verify sizing and read pacing (TECH-883).
	DefaultLiveVerifyParallelism = live.DefaultVerifyParallelism
	DefaultLiveUpstreamReadRate  = live.DefaultUpstreamReadRate
	// hypercerts: Bounded repair fetch pool size when collection selection is
	// on (TECH-1171). With selection off, atmos keeps its fixed 32-worker
	// async resync pool regardless of this option.
	DefaultResyncWorkers = 4
	MaxResyncWorkers     = 32
	DefaultResyncTimeout = 2 * time.Minute
	MinResyncTimeout     = time.Second
	MaxResyncTimeout     = 10 * time.Minute
	// hypercerts: Repositories one direct-PDS backfill job acquires at once (TECH-901).
	DefaultPDSJobRepoWorkers = 2
	MaxPDSJobRepoWorkers     = 32
)

// PhaseBarrier is a test hook that can pause execution after a major
// lifecycle phase before the daemon advances to the next phase.
type PhaseBarrier func(context.Context) error

type CompactionPassResult struct {
	Watermark uint64
	Err       error
}

// Options is the typed runtime configuration for one jetstream daemon
// instance, after CLI and environment inputs have been resolved.
type Options struct {
	// hypercerts: Explicit initial direct-PDS sources get durable jobs, even when quiet.
	InitialPDSSources []string
	// hypercerts: PDSJobRepoWorkers bounds concurrent repository downloads
	// within one direct-PDS job. Zero uses DefaultPDSJobRepoWorkers.
	PDSJobRepoWorkers int
	// hypercerts: Private service credential, loaded from a mounted secret file by the CLI.
	ControlToken string
	// ArchiveKeyAuthEnabled enables Hypercerts archive key enforcement and the private key lifecycle API.
	ArchiveKeyAuthEnabled bool
	// hypercerts: The CLI always enables policy; initial collections apply only to new state.
	CollectionSelection bool
	// RequirePolicyAdoption gates managed policy mutation until steady-state binding.
	RequirePolicyAdoption bool
	InitialCollections    []string
	PublicAddr            string
	DebugAddr             string
	// hypercerts: Explicitly opt in to profiling on the private listener.
	EnablePprof bool
	// AcceptancePrivateHosts activates disposable fixture behavior only when the
	// binary was built with the acceptance tag. Production builds ignore it.
	AcceptancePrivateHosts bool
	DataDir                string
	// StorageFS is the filesystem for Jetstream-owned durable storage under
	// DataDir (segments + Pebble). Nil uses the host OS filesystem.
	StorageFS vfs.FS
	RelayURL  string
	// RelayControlURL and RelayControlToken are the private Plan 004 receipt
	// seam. Both must be configured together; the CLI reads the token from a
	// mounted file rather than accepting a command-line secret.
	RelayControlURL    string
	RelayControlToken  string
	PLCURL             string
	OTelServiceName    string
	LogLevel           string
	LogFormat          string
	LogOutput          io.Writer
	ShutdownTimeout    time.Duration
	ClientDrainTimeout time.Duration

	MaxBackfillRepos               int
	BackfillGlobalDownloads        int
	BackfillHostWorkers            int
	BackfillMaxActiveHosts         int
	BackfillMaxHosts               int
	BackfillBatchSize              int
	BackfillWorkers                int // retired; non-zero is warned and ignored
	BackfillAsyncFlushWorkers      int
	BootstrapLiveMaxSegmentBytes   int64
	BootstrapLiveMaxEventsPerBlock int
	BackfillRepos                  []atmos.DID
	SkipMergeDiscovery             bool
	FailedRepoRetryInterval        time.Duration
	FailedRepoRetryWorkers         int
	FailedRepoRetryHostWorkers     int
	FailedRepoRetryMaxDelay        time.Duration
	// hypercerts: Ported from upstream 3b2e5b2 (TECH-1011).
	// ResyncInterval is the minimum interval between full-repo resyncs of
	// any one DID. With collection selection on the repair scheduler enforces
	// it across note deletion/recreation via a durable last-attempt record
	// and floors retry backoff; selection-off enforces it in the verifier.
	// Zero is DefaultResyncInterval; negative is rejected at Build.
	ResyncInterval time.Duration

	// hypercerts: UnlimitedResyncs lifts the verifier's per-DID resync
	// budget (ResyncInterval). Production leaves it false; oracle traffic
	// resyncs one DID many times within seconds and expects every resync
	// to run. Matches upstream 3f562de (TECH-1011).
	UnlimitedResyncs bool

	// hypercerts: ResyncWorkers bounds the durable repair fetch pool when
	// collection selection is on (TECH-1171). Zero uses DefaultResyncWorkers
	// (4); negative or above MaxResyncWorkers is rejected. With selection off
	// atmos keeps its fixed 32-worker async resync pool.
	ResyncWorkers int
	// hypercerts: ResyncTimeout bounds one coordinator-mode repair fetch
	// (TECH-1171). Selection-off ingestion keeps atmos's 5m default. Zero uses
	// DefaultResyncTimeout; out-of-range values are rejected.
	ResyncTimeout time.Duration

	// hypercerts: Durable repair pipeline budgets (TECH-1171). Zero uses the
	// conservative defaults in internal/ingest/repair.
	RepairMaxActiveJobs int
	RepairMaxStageBytes int64
	RepairMaxInboxRows  int
	RepairMaxInboxBytes int64
	RepairChunkRows     int

	// DisableRepoActionRateLimits disables the per-source-IP limiter for
	// expensive operator-triggered repo actions on the status UI.
	DisableRepoActionRateLimits bool

	// BackfillRetryBaseDelay, when > 0, overrides the bootstrap backfill
	// engine's initial retry backoff (atmos default 1s). Used by the
	// oracle fault-injection harness to keep injected transient getRepo
	// faults fast; production leaves it 0.
	BackfillRetryBaseDelay time.Duration

	// LiveReconnectBackoff, when non-nil, overrides atmos's subscribeRepos
	// reconnect backoff for internal integration harnesses. Production
	// leaves it nil.
	LiveReconnectBackoff *streaming.BackoffPolicy

	// LiveDial, when non-nil, overrides atmos's websocket dial for the live
	// consumer. Production leaves it nil; deterministic harnesses feed the
	// firehose over an in-memory connection.
	LiveDial streaming.DialFunc

	// hypercerts: LiveVerifyParallelism, LiveUpstreamReadRate and
	// LiveUpstreamReadBurst size atmos's verify workers and pace upstream
	// reads for both live consumers. See live.Config for zero-value meaning.
	LiveVerifyParallelism int
	LiveUpstreamReadRate  float64
	LiveUpstreamReadBurst int

	// HTTPTransport, when non-nil, is the RoundTripper for every outbound
	// HTTP client (backfill getRepo/listRepos, identity/PLC resolution).
	// Production leaves it nil (real sockets); deterministic harnesses serve
	// the simulator in-process so no socket is involved.
	HTTPTransport http.RoundTripper

	// Headless, when true, skips the public/debug HTTP server (no TCP
	// listener). The ingestion path runs unchanged. Production leaves it
	// false; the synctest oracle tier uses it to run with no sockets.
	Headless bool

	// PublicListener and DebugListener, when non-nil, are served by the
	// public/debug HTTP servers instead of binding TCP. Production leaves
	// them nil; the in-process oracle harness passes pipe-backed listeners
	// so the full runtime (including its public surface) runs with no socket
	// inside a synctest bubble. Ignored when Headless is true.
	PublicListener net.Listener
	DebugListener  net.Listener

	CursorLookback                 time.Duration
	SegmentCacheMaxAge             time.Duration
	PlanMaxDIDs                    int
	PlanMaxCollections             int
	PlanMaxEntries                 int
	PlanWholeSegmentThreshold      float64
	SubscribeReadLogRetentionBytes int
	SubscribeBlockCacheBytes       int
	SubscribeReadBatch             int
	SubscribeSlowWindow            time.Duration
	SubscribeSlowMinRate           float64
	CursorBlockIndexCacheSize      int
	CompactionInterval             time.Duration
	CompactionTombstoneCap         int
	CompactionRewriteWorkers       int

	// TimestampImportToken is the bearer token gating the timestamp-import
	// XRPC endpoints. Empty disables import (endpoints return 401).
	TimestampImportToken string
	// TimestampImportDir confines the CSV paths the import endpoint may read.
	// Empty resolves to <DataDir>/imports.
	TimestampImportDir     string
	BarrierBeforeCutover   PhaseBarrier
	BarrierAfterBootstrap  PhaseBarrier
	BarrierAfterMerge      PhaseBarrier
	OnCompactionPass       func(CompactionPassResult)
	OnBeforeCompactionPass func(targetWatermark uint64)
	AfterRepoComplete      func(context.Context, atmos.DID) error
	CrashInjector          crashpoint.Injector
	// StoreFaultInjector is a test-only deterministic metadata-store write
	// fault seam (store.FaultInjector). nil in production, where it is never
	// installed on the store, so the fault path is unreachable. Used by the
	// oracle store-fault tier to fail selected persistence ops by name and
	// ordinal and assert the system fails loud rather than swallowing the
	// error. Mirrors CrashInjector's nil-in-prod contract.
	StoreFaultInjector store.FaultInjector
	// SegmentIOFaultInjector is a test-only deterministic segment-file I/O
	// fault seam (segment.IOFaultInjector), forwarded to the orchestrator so
	// every segment writer plus the compaction-rewrite and import-patch paths
	// consult it before each write/fsync/rename. nil in production. Used by
	// the oracle segment-fault tier to fail selected segment I/O ops by op
	// kind and ordinal and assert the system fails loud rather than
	// swallowing the error. Mirrors CrashInjector's nil-in-prod contract.
	SegmentIOFaultInjector segment.IOFaultInjector
	OnBootstrapLiveEvent   func(*segment.Event)
	OnSteadyStateEvent     func(*segment.Event)
	// hypercerts: Integration fixtures can seal a real archive boundary deterministically.
	OnSteadyStateWriter func(*ingest.Writer)
}

// hypercerts: effectiveResyncInterval resolves Options.ResyncInterval (TECH-1011):
// zero is the production default; a negative value never reaches here (Build rejects it).
func (o Options) effectiveResyncInterval() time.Duration {
	if o.ResyncInterval > 0 {
		return o.ResyncInterval
	}
	return DefaultResyncInterval
}

// hypercerts: effective repair fetch pool size (TECH-1171).
func (o Options) effectiveResyncWorkers() int {
	if o.ResyncWorkers > 0 {
		return o.ResyncWorkers
	}
	return DefaultResyncWorkers
}

// hypercerts: effective repair fetch timeout (TECH-1171).
func (o Options) effectiveResyncTimeout() time.Duration {
	if o.ResyncTimeout > 0 {
		return o.ResyncTimeout
	}
	return DefaultResyncTimeout
}

func (o Options) effectiveBackfillGlobalDownloads() int {
	if o.BackfillGlobalDownloads > 0 {
		return o.BackfillGlobalDownloads
	}
	return DefaultBackfillGlobalDownloads
}
func (o Options) effectiveBackfillHostWorkers() int {
	if o.BackfillHostWorkers > 0 {
		return o.BackfillHostWorkers
	}
	return DefaultBackfillHostWorkers
}
func (o Options) effectiveBackfillMaxActiveHosts() int {
	if o.BackfillMaxActiveHosts > 0 {
		return o.BackfillMaxActiveHosts
	}
	return DefaultBackfillMaxActiveHosts
}
func (o Options) effectiveBackfillMaxHosts() int {
	if o.BackfillMaxHosts > 0 {
		return o.BackfillMaxHosts
	}
	return DefaultBackfillMaxHosts
}

// hypercerts: Values above the maximum are capped; the CLI rejects them.
func (o Options) effectivePDSJobRepoWorkers() int {
	if o.PDSJobRepoWorkers > 0 {
		return min(o.PDSJobRepoWorkers, MaxPDSJobRepoWorkers)
	}
	return DefaultPDSJobRepoWorkers
}

func (o Options) effectiveBackfillBatchSize() int {
	if o.BackfillBatchSize > 0 {
		return o.BackfillBatchSize
	}
	return DefaultBackfillBatchSize
}

func (o Options) effectiveSubscribeReadLogRetentionBytes() int {
	if o.SubscribeReadLogRetentionBytes > 0 {
		return o.SubscribeReadLogRetentionBytes
	}
	return int(ingest.DefaultReadLogRetentionBytes)
}
