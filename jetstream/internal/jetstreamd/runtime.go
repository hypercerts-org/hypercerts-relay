package jetstreamd

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/archivekeys"
	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/control"
	"github.com/bluesky-social/jetstream/internal/hypercerts/jobs"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	identcache "github.com/bluesky-social/jetstream/internal/identity"
	"github.com/bluesky-social/jetstream/internal/importer"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/backfill"
	"github.com/bluesky-social/jetstream/internal/ingest/live"
	"github.com/bluesky-social/jetstream/internal/ingest/orchestrator"
	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/lifecycle"
	"github.com/bluesky-social/jetstream/internal/manifest"
	"github.com/bluesky-social/jetstream/internal/obs"
	"github.com/bluesky-social/jetstream/internal/repoexport"
	"github.com/bluesky-social/jetstream/internal/server"
	"github.com/bluesky-social/jetstream/internal/status"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/internal/subscribe"
	"github.com/bluesky-social/jetstream/internal/timestamp"
	"github.com/bluesky-social/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream/internal/version"
	"github.com/bluesky-social/jetstream/internal/web"
	"github.com/bluesky-social/jetstream/internal/xrpcapi"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/identity"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/jcalabro/gt"
	"github.com/jcalabro/jttp"
	"golang.org/x/sync/errgroup"
)

const selectedAttributionDomain = "selected-stream"

// Runtime is one fully constructed jetstream daemon instance.
type Runtime struct {
	// hypercerts: Durable scoped backfill jobs share the process lifecycle.
	BackfillJobs *jobs.Manager
	jobProcessor jobs.Processor
	// hypercerts: Runtime-owned durable policy is shared by every acquisition writer.
	CollectionPolicy *selection.Manager
	opts             Options

	processLogger *slog.Logger
	logger        *slog.Logger

	tracerShutdown obs.TracerShutdown
	cancelManifest context.CancelFunc
	metaStore      *store.Store
	importRules    *timestamp.RuleStore
	manifest       *manifest.Manifest
	tail           *subscribe.Tail
	verifier       *atmossync.Verifier
	// hypercerts: verifyFailures summarises repeated verification failure log lines.
	verifyFailures *verifyFailureLog
	// hypercerts: verifierMetrics exposes verifier failure and throttled-resync counters (TECH-1011).
	verifierMetrics *obs.VerifierMetrics
	// recovery books durable jobs for events shed by the verify queue.
	recovery *recoveryCoalescer
	// hypercerts: Durable bounded per-DID repair pipeline (TECH-1171).
	repair           *repair.Coordinator
	directory        *identity.Directory
	repairSyncClient *atmossync.Client
	orchestrator     *orchestrator.Orchestrator
	importer         *importer.Manager
	importRunCtx     context.Context
	cancelImport     context.CancelFunc
	steadyReady      chan struct{}
	steadyReadyOnce  sync.Once
	server           *server.Server

	runMu     sync.Mutex
	runCancel context.CancelFunc
	runDone   chan struct{}
	// cancelRun lets a lost upstream path stop the runtime before writer or
	// compactor shutdown completes. It is set when Run starts.
	cancelRun atomic.Pointer[context.CancelFunc]

	closeMu sync.Mutex

	jobsRunCancel context.CancelFunc
	jobsRunDone   chan struct{}
}

// Build constructs the production service graph without starting listeners or
// ingestion. Call Run to drive the graph, then Close during shutdown.
func Build(ctx context.Context, opts Options) (*Runtime, error) {
	// hypercerts: The archive must remain provisionable and revocable when auth is enabled.
	if opts.ArchiveKeyAuthEnabled && opts.ControlToken == "" {
		return nil, errors.New("archive key auth requires a private control token and listener")
	}
	// hypercerts: Reject an ineffective profiling request before opening persistent state.
	if opts.EnablePprof && opts.DebugAddr == "" && opts.DebugListener == nil {
		return nil, errors.New("profiling requires a private debug listener")
	}
	if (opts.RelayControlURL == "") != (opts.RelayControlToken == "") {
		return nil, errors.New("relay control URL and token must be configured together")
	}
	// hypercerts: Never send recovery bearer credentials to public plaintext HTTP.
	if opts.RelayControlURL != "" {
		if err := validateRelayControlURL(opts.RelayControlURL, os.Getenv("HC_RAILWAY_STARTUP") == "1"); err != nil {
			return nil, err
		}
	}
	if opts.SegmentCacheMaxAge < 0 {
		return nil, fmt.Errorf("serve: --segment-cache-max-age must be >= 0 (SegmentCacheMaxAge must be >= 0), got %s", opts.SegmentCacheMaxAge)
	}
	if opts.CompactionInterval < 0 {
		return nil, fmt.Errorf("serve: --compaction-interval must be >= 0 (CompactionInterval must be >= 0), got %s", opts.CompactionInterval)
	}
	if opts.CompactionTombstoneCap < 0 {
		return nil, fmt.Errorf("serve: --compaction-tombstone-cap must be >= 0 (CompactionTombstoneCap must be >= 0), got %d", opts.CompactionTombstoneCap)
	}
	for name, value := range map[string]int{"backfill-global-downloads": opts.BackfillGlobalDownloads, "backfill-host-workers-max": opts.BackfillHostWorkers, "backfill-max-active-hosts": opts.BackfillMaxActiveHosts, "backfill-max-hosts": opts.BackfillMaxHosts} {
		if value < 0 {
			return nil, fmt.Errorf("serve: --%s must be >= 0, got %d", name, value)
		}
	}
	if opts.BackfillBatchSize < 0 {
		return nil, fmt.Errorf("serve: --backfill-batch-size must be >= 0 (BackfillBatchSize must be >= 0), got %d", opts.BackfillBatchSize)
	}
	if opts.BackfillAsyncFlushWorkers < 0 {
		return nil, fmt.Errorf("serve: --backfill-async-flush-workers must be >= 0 (BackfillAsyncFlushWorkers must be >= 0), got %d", opts.BackfillAsyncFlushWorkers)
	}
	if opts.BootstrapLiveMaxSegmentBytes < 0 {
		return nil, fmt.Errorf("serve: BootstrapLiveMaxSegmentBytes must be >= 0, got %d", opts.BootstrapLiveMaxSegmentBytes)
	}
	if opts.BootstrapLiveMaxEventsPerBlock < 0 {
		return nil, fmt.Errorf("serve: BootstrapLiveMaxEventsPerBlock must be >= 0, got %d", opts.BootstrapLiveMaxEventsPerBlock)
	}
	if opts.FailedRepoRetryInterval < 0 {
		return nil, fmt.Errorf("serve: --failed-repo-retry-interval must be >= 0 (FailedRepoRetryInterval must be >= 0), got %s", opts.FailedRepoRetryInterval)
	}
	if opts.FailedRepoRetryWorkers < 0 {
		return nil, fmt.Errorf("serve: --failed-repo-retry-workers must be >= 0 (FailedRepoRetryWorkers must be >= 0), got %d", opts.FailedRepoRetryWorkers)
	}
	if opts.FailedRepoRetryHostWorkers < 0 {
		return nil, fmt.Errorf("serve: --failed-repo-retry-host-workers must be >= 0 (FailedRepoRetryHostWorkers must be >= 0), got %d", opts.FailedRepoRetryHostWorkers)
	}
	if opts.FailedRepoRetryMaxDelay < 0 {
		return nil, fmt.Errorf("serve: --failed-repo-retry-max-delay must be >= 0 (FailedRepoRetryMaxDelay must be >= 0), got %s", opts.FailedRepoRetryMaxDelay)
	}
	// hypercerts: reject negative ResyncInterval at Build (TECH-1011, upstream 3b2e5b2).
	if opts.ResyncInterval < 0 {
		return nil, fmt.Errorf("serve: --resync-interval must be >= 0 (ResyncInterval must be >= 0), got %s", opts.ResyncInterval)
	}
	// hypercerts: validate repair fetch pool workers and timeout (TECH-1171).
	if opts.ResyncWorkers < 0 || opts.ResyncWorkers > MaxResyncWorkers {
		return nil, fmt.Errorf("serve: --resync-workers must be in 0..%d (ResyncWorkers), got %d", MaxResyncWorkers, opts.ResyncWorkers)
	}
	if opts.ResyncTimeout < 0 || (opts.ResyncTimeout > 0 && (opts.ResyncTimeout < MinResyncTimeout || opts.ResyncTimeout > MaxResyncTimeout)) {
		return nil, fmt.Errorf("serve: --resync-timeout must be 0 or in %s..%s (ResyncTimeout), got %s", MinResyncTimeout, MaxResyncTimeout, opts.ResyncTimeout)
	}
	for name, value := range map[string]int64{
		"repair-max-active-jobs": int64(opts.RepairMaxActiveJobs),
		"repair-max-stage-bytes": opts.RepairMaxStageBytes,
		"repair-max-inbox-rows":  int64(opts.RepairMaxInboxRows),
		"repair-max-inbox-bytes": opts.RepairMaxInboxBytes,
		"repair-chunk-rows":      int64(opts.RepairChunkRows),
	} {
		if value < 0 {
			return nil, fmt.Errorf("serve: --%s must be >= 0, got %d", name, value)
		}
	}
	if opts.CompactionRewriteWorkers < 0 {
		return nil, fmt.Errorf("serve: --compaction-rewrite-workers must be >= 0 (CompactionRewriteWorkers must be >= 0), got %d", opts.CompactionRewriteWorkers)
	}
	if opts.PlanMaxDIDs < 0 {
		return nil, fmt.Errorf("serve: --plan-max-dids must be >= 0 (PlanMaxDIDs must be >= 0), got %d", opts.PlanMaxDIDs)
	}
	if opts.PlanMaxDIDs > xrpcapi.DefaultPlanMaxDIDs {
		return nil, fmt.Errorf("serve: --plan-max-dids must be <= %d (PlanMaxDIDs must be <= %d), got %d", xrpcapi.DefaultPlanMaxDIDs, xrpcapi.DefaultPlanMaxDIDs, opts.PlanMaxDIDs)
	}
	if opts.PlanMaxCollections < 0 {
		return nil, fmt.Errorf("serve: --plan-max-collections must be >= 0 (PlanMaxCollections must be >= 0), got %d", opts.PlanMaxCollections)
	}
	if opts.PlanMaxCollections > xrpcapi.DefaultPlanMaxCollections {
		return nil, fmt.Errorf("serve: --plan-max-collections must be <= %d (PlanMaxCollections must be <= %d), got %d", xrpcapi.DefaultPlanMaxCollections, xrpcapi.DefaultPlanMaxCollections, opts.PlanMaxCollections)
	}
	if opts.PlanMaxEntries < 0 {
		return nil, fmt.Errorf("serve: --plan-max-entries must be >= 0 (PlanMaxEntries must be >= 0), got %d", opts.PlanMaxEntries)
	}
	if opts.PlanWholeSegmentThreshold <= 0 || opts.PlanWholeSegmentThreshold > 1 {
		return nil, fmt.Errorf("serve: --plan-whole-segment-threshold must be > 0 and <= 1 (PlanWholeSegmentThreshold must be > 0 and <= 1), got %g", opts.PlanWholeSegmentThreshold)
	}

	processLogger, err := obs.BuildLoggerFromStrings(opts.LogOutput, opts.LogLevel, opts.LogFormat)
	if err != nil {
		return nil, err
	}
	// processLogger is the bare per-process logger; downstream
	// subsystems (orchestrator, server, verifier callback) receive it
	// AS-IS so each can set its own `component` without slog stacking
	// duplicate keys (slog.With appends rather than replacing).
	//
	// logger is a component=main wrapper for runtime-level log lines.
	logger := processLogger.With(slog.String("component", "main"))
	slog.SetDefault(logger)

	info := version.Get()
	logger.Info("startup",
		"version", info.Version,
		"commit", info.Commit,
		"built", info.Date,
	)

	rt := &Runtime{
		opts:          opts,
		processLogger: processLogger,
		logger:        logger,
		steadyReady:   make(chan struct{}),
	}
	cleanupTimeout := opts.ShutdownTimeout
	if cleanupTimeout <= 0 {
		cleanupTimeout = 30 * time.Second
	}
	fail := func(err error) (*Runtime, error) {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		rt.closeWithLogging(cleanupCtx)
		return nil, err
	}

	tracerShutdown, err := obs.SetupTracing(ctx, obs.TracingConfig{
		ServiceName: opts.OTelServiceName,
	})
	if err != nil {
		return nil, fmt.Errorf("setup tracing: %w", err)
	}
	rt.tracerShutdown = tracerShutdown

	metrics := obs.NewMetrics()
	storeMetrics := store.NewMetrics(metrics.Registry)
	segmentMetrics := obs.NewSegmentMetrics(metrics.Registry)
	verifierMetrics := obs.NewVerifierMetrics(metrics.Registry)
	subscribeMetrics := subscribe.NewMetrics(metrics.Registry)
	manifestMetrics := manifest.NewMetrics(metrics.Registry)
	liveMetrics := live.NewMetrics(metrics.Registry)

	if err := mkdirAllRuntimeFS(opts.StorageFS, opts.DataDir, 0o755); err != nil {
		return fail(fmt.Errorf("serve: create data dir %s: %w", opts.DataDir, err))
	}
	obs.RegisterDataDirFreeBytes(metrics.Registry, opts.DataDir)

	segmentsDir := filepath.Join(opts.DataDir, "segments")
	if err := mkdirAllRuntimeFS(opts.StorageFS, segmentsDir, 0o755); err != nil {
		return fail(fmt.Errorf("serve: create segments dir %s: %w", segmentsDir, err))
	}

	metaStore, err := store.Open(opts.DataDir, storeMetrics,
		store.WithFS(opts.StorageFS),
		store.WithFaultInjector(opts.StoreFaultInjector),
	)
	if err != nil {
		return fail(err)
	}
	rt.metaStore = metaStore
	// hypercerts: Restore policy before any archive producer starts.
	var selectedStreamID string
	var eventAttribution *attribution.Manager
	var bootstrapAttribution *attribution.Manager
	if opts.CollectionSelection {
		selectedStreamID, err = attribution.OpenSelectedStreamIdentity(metaStore)
		if err != nil {
			return fail(fmt.Errorf("serve: initialize selected stream identity: %w", err))
		}
		rt.CollectionPolicy, err = selection.Open(metaStore, opts.InitialCollections)
		if err != nil {
			return fail(err)
		}
		rt.BackfillJobs, err = jobs.Open(metaStore, rt.CollectionPolicy)
		if err != nil {
			return fail(err)
		}
		rt.BackfillJobs.AddRequirePolicyAdoption(opts.RequirePolicyAdoption)
		if err := rt.BackfillJobs.SeedSources(opts.InitialPDSSources); err != nil {
			return fail(err)
		}
		eventAttribution, err = attribution.Open(metaStore, selectedStreamID, selectedAttributionDomain)
		if err != nil {
			return fail(fmt.Errorf("serve: open selected stream attribution: %w", err))
		}
		bootstrapAttribution, err = attribution.Open(metaStore, selectedStreamID, "bootstrap-live")
		if err != nil {
			return fail(fmt.Errorf("serve: open bootstrap-live attribution: %w", err))
		}
	}

	importRules, err := timestamp.OpenRuleStore(timestamp.RuleStoreConfig{
		DataDir: opts.DataDir,
		FS:      opts.StorageFS,
	})
	if err != nil {
		return fail(fmt.Errorf("serve: open timestamp import rule store: %w", err))
	}
	rt.importRules = importRules

	manifestCtx, cancelManifest := context.WithCancel(ctx)
	rt.cancelManifest = cancelManifest
	mft, err := manifest.OpenBackground(manifestCtx, manifest.Options{
		SegmentsDir:         segmentsDir,
		FS:                  opts.StorageFS,
		BlockIndexCacheSize: opts.CursorBlockIndexCacheSize,
		Logger:              processLogger,
		Metrics:             manifestMetrics,
	})
	if err != nil {
		return fail(fmt.Errorf("serve: open manifest: %w", err))
	}
	rt.manifest = mft

	// writerPtr is published by the orchestrator once the steady-state
	// live consumer opens its ingest.Writer; the cursor handler reads it
	// atomically. Before steady-state the lifecycle.IsSteadyState gate
	// returns 503, so the nil-pointer window is harmless.
	var writerPtr atomic.Pointer[ingest.Writer]
	// hypercerts: An upstream continuity loss is logged and recorded by the
	// consumer, which then skips past it. It must not fail readiness, close
	// selected sockets, or stop the process.
	onUpstreamLoss := func(loss live.UpstreamLoss) {
		processLogger.Error("upstream continuity loss skipped",
			"reason", loss.Reason,
			"cursor_key", loss.CursorKey,
			"safe_cursor", loss.SafeCursor,
			"expected", loss.Expected,
			"got", loss.Got,
		)
	}

	// Verifier setup (shared across phases). The verifier itself is
	// owned by the orchestrator's per-phase live consumers, but we
	// construct it here because its async-error drain is a sibling
	// goroutine in the top-level errgroup -- it's a process-wide
	// observability concern.
	relayHTTPURL, err := live.DeriveRelayHTTPURL(opts.RelayURL)
	if err != nil {
		return fail(fmt.Errorf("serve: derive relay HTTP URL: %w", err))
	}

	// transportOpt, when an in-process transport is injected, routes every
	// jttp client through it instead of a real socket (deterministic harness).
	var transportOpt []jttp.Option
	if opts.HTTPTransport != nil {
		transportOpt = []jttp.Option{jttp.WithTransport(opts.HTTPTransport)}
	}
	// Private origins are accepted only by an acceptance-tag binary whose
	// operator explicitly opted into private fixture hosts. Ordinary production
	// and development builds retain jttp's redirect SSRF protection.
	allowAcceptancePrivateSources := opts.AcceptancePrivateHosts && acceptancePrivateSourcesEnabled()
	sourceTransportOpt := transportOpt
	if allowAcceptancePrivateSources {
		sourceTransportOpt = append(sourceTransportOpt, jttp.WithAllowPrivateRedirects())
	}

	backfillMetrics := backfill.NewMetrics(metrics.Registry)
	xrpcClient := &xrpc.Client{
		Host:       relayHTTPURL,
		HTTPClient: gt.Some(jttp.New(append(xrpc.BulkDownloadOpts(), sourceTransportOpt...)...)),
	}

	resolver := &identity.DefaultResolver{}
	if opts.PLCURL != "" {
		resolver.PLCURL = gt.Some(opts.PLCURL)
	}
	if opts.PLCURL != "" || opts.HTTPTransport != nil || allowAcceptancePrivateSources {
		// atmos's default resolver client enables jttp.WithStrictSSRFProtection,
		// which refuses loopback even on the initial request. When the
		// operator points us at a local PLC (e.g. the dev simulator at
		// http://localhost:7777), use a non-strict client so the dial
		// succeeds. We also install this client whenever an in-process
		// HTTPTransport is injected (even with the default PLC URL): the
		// transport is the RoundTripper for every outbound client per
		// Options.HTTPTransport, so identity/PLC resolution must route
		// through it too -- otherwise a "socket-free" runtime silently
		// dials the real network for resolution.
		resolver.HTTPClient = gt.Some(jttp.New(append(xrpc.ATProtoOpts(10*time.Second), sourceTransportOpt...)...))
	}
	directory := &identity.Directory{
		Resolver:               resolver,
		Cache:                  identcache.New(metaStore, identcache.DefaultTTL),
		SkipHandleVerification: true,
	}
	rt.directory = directory // hypercerts: repair fetch and policy recovery share the identity directory (TECH-1171).

	stateStore := syncstate.New(metaStore)
	tombstones := tombstone.New()

	// hypercerts: Durable per-DID repair pipeline shared by steady live ingest,
	// failed-repo retries, and direct-PDS jobs (TECH-1171). It requires the
	// durable collection policy/attribution opened only under selection. Opened
	// before the verifier so coordinator mode can wire PolicyError and durable
	// booking into the verifier options.
	if opts.CollectionSelection {
		repairCoordinator, err := repair.Open(repair.Config{
			Store:          metaStore,
			DataDir:        opts.DataDir,
			FS:             opts.StorageFS,
			Policy:         rt.CollectionPolicy,
			Writer:         func() *ingest.Writer { return writerPtr.Load() },
			Attribution:    eventAttribution,
			StreamID:       selectedStreamID,
			SyncStateStore: stateStore,
			Logger:         processLogger,
			Metrics:        repair.NewMetrics(metrics.Registry),
			MaxActiveJobs:  opts.RepairMaxActiveJobs,
			MaxStageBytes:  opts.RepairMaxStageBytes,
			MaxInboxRows:   opts.RepairMaxInboxRows,
			MaxInboxBytes:  opts.RepairMaxInboxBytes,
			ChunkRows:      opts.RepairChunkRows,
			OnPolicyChanged: func(ctx context.Context, did string) error {
				if rt.BackfillJobs == nil {
					return errors.New("repair policy-changed recovery requires backfill jobs")
				}
				ident, err := directory.LookupDID(ctx, atmos.DID(did))
				if err != nil {
					return err
				}
				if ident == nil || ident.PDSEndpoint() == "" {
					return errors.New("repair policy-changed DID has no PDS endpoint")
				}
				_, err = rt.BackfillJobs.RequestRepositoryRecovery(ident.PDSEndpoint(), []string{did}, "")
				return err
			},
		})
		if err != nil {
			return fail(fmt.Errorf("serve: open repair coordinator: %w", err))
		}
		rt.repair = repairCoordinator
		// Repair fetches use their own plain sync client so they never pass
		// through the verifier's #sync intercepting transport.
		rt.repairSyncClient = atmossync.NewClient(atmossync.Options{Client: xrpcClient})
	}

	coldRd := subscribe.NewColdReader(subscribe.ColdReaderConfig{
		Manifest:        mft,
		WriterRef:       &writerPtr,
		FS:              opts.StorageFS,
		BlockCacheBytes: opts.SubscribeBlockCacheBytes,
	})
	tail, err := subscribe.New(subscribe.Config{
		Logger:      processLogger,
		Metrics:     subscribeMetrics,
		ReadBatch:   opts.SubscribeReadBatch,
		SlowWindow:  opts.SubscribeSlowWindow,
		SlowMinRate: opts.SubscribeSlowMinRate,
	}, coldRd.Read, func() uint64 {
		if w := writerPtr.Load(); w != nil {
			return w.NextSeq()
		}
		return 0
	})
	if err != nil {
		return fail(fmt.Errorf("serve: build subscribe tail: %w", err))
	}
	rt.tail = tail

	verifierLogger := processLogger.With(slog.String("component", "verifier"))
	// hypercerts: Repeated failures for one DID are summarised rather than
	// logged per commit; the failure metric still counts every one (TECH-883).
	verifyFailures := newVerifyFailureLog(verifierLogger)
	rt.verifyFailures = verifyFailures
	rt.verifierMetrics = verifierMetrics
	// hypercerts: coordinator-mode verifier wiring lives in verifier.go (TECH-1171).
	verifier, err := newRuntimeVerifier(verifierBuildConfig{
		opts:            opts,
		directory:       directory,
		stateStore:      stateStore,
		relayClient:     xrpcClient,
		repair:          rt.repair,
		verifierMetrics: verifierMetrics,
		verifyFailures:  verifyFailures,
	})
	if err != nil {
		return fail(fmt.Errorf("serve: build verifier: %w", err))
	}
	rt.verifier = verifier

	// The orchestrator owns all ingestion-lifecycle subsystems
	// (backfill engine, bootstrap-time live consumer, steady-state
	// live consumer). The runtime is no longer phase-aware.
	//
	// The /subscribe tail reads the steady writer's readable log (wired in
	// OnSteadyStateWriter below), not the live consumer's OnEvent hook: every
	// producer sharing the steady writer — the live consumer AND the failed-repo
	// retry runner — must become visible through the writer-owned seq stream.
	// OnEvent remains the live-consumer-only observation hook for tests/oracle.
	onSteadyStateEvent := func(ev *segment.Event) {
		if opts.OnSteadyStateEvent != nil {
			opts.OnSteadyStateEvent(ev)
		}
	}
	onSegmentCompacted := func(idx uint64, path string) error {
		if err := mft.OnSegmentCompacted(idx, path); err != nil {
			return err
		}
		coldRd.InvalidateSegment(idx)
		return nil
	}
	onCompactionPass := func(result orchestrator.CompactionPassResult) {
		if opts.OnCompactionPass != nil {
			opts.OnCompactionPass(CompactionPassResult{Watermark: result.Watermark, Err: result.Err})
		}
	}
	var backfillNewHostClient func(string) (*atmossync.Client, error)
	// hypercerts: backfillNewHostXRPCClient backs the retry runner's
	// PDS-confirmed unserved-record check (TECH-1011); the same transport
	// branches as the getRepo builder, so in-process harnesses stay
	// socket-free and acceptance builds keep their private-source rules.
	var backfillNewHostXRPCClient func(string) (*xrpc.Client, error)
	newDirectXRPCClient := func(scheme, hostname string) *xrpc.Client {
		return &xrpc.Client{
			Host:       scheme + "://" + hostname,
			HTTPClient: xrpcClient.HTTPClient,
			Retry:      gt.Some(xrpc.RetryPolicy{MaxAttempts: gt.Some(1)}),
		}
	}
	if opts.HTTPTransport != nil {
		backfillNewHostClient = func(hostname string) (*atmossync.Client, error) {
			return atmossync.NewClient(atmossync.Options{Client: newDirectXRPCClient("http", hostname)}), nil
		}
		backfillNewHostXRPCClient = func(hostname string) (*xrpc.Client, error) {
			return newDirectXRPCClient("http", hostname), nil
		}
	} else if allowAcceptancePrivateSources {
		hardened := backfill.NewHostClientBuilder(opts.RelayURL, xrpcClient.HTTPClient.Val())
		backfillNewHostClient = func(hostname string) (*atmossync.Client, error) {
			if !isAcceptancePrivateSource(hostname) {
				return hardened(hostname)
			}
			return atmossync.NewClient(atmossync.Options{Client: newDirectXRPCClient("https", hostname)}), nil
		}
		recordBuilder := backfill.NewHostXRPCClientBuilder(opts.RelayURL, xrpcClient.HTTPClient.Val())
		backfillNewHostXRPCClient = func(hostname string) (*xrpc.Client, error) {
			if !isAcceptancePrivateSource(hostname) {
				return recordBuilder(hostname)
			}
			return newDirectXRPCClient("https", hostname), nil
		}
	}
	// hypercerts: A verify-queue overflow is permanent loss, so a shed DID is
	// booked as a durable repository-scoped recovery job. The coalescer only
	// accumulates on the ingestion path; resolution and booking run on its own
	// goroutine started in Run.
	var recovery *recoveryCoalescer
	if rt.BackfillJobs != nil {
		recovery = &recoveryCoalescer{
			jobs:     rt.BackfillJobs,
			logger:   processLogger.With(slog.String("component", "recovery")),
			interval: recoveryFlushInterval,
			pending:  map[string]struct{}{},
			// Attribute a shed DID to its current PDS. The job manager normalizes
			// the endpoint, so this returns the identity directory's value.
			// An unsupported DID method or an identity without a PDS endpoint is
			// terminal. Other lookup errors, including network failures that the
			// resolver reports as not found, are retried by the coalescer.
			resolve: func(ctx context.Context, did string) (string, error) {
				ident, err := directory.LookupDID(ctx, atmos.DID(did))
				if errors.Is(err, identity.ErrUnsupportedDIDMethod) {
					return "", nil
				}
				if err != nil {
					return "", err
				}
				if ident == nil {
					return "", nil
				}
				return ident.PDSEndpoint(), nil
			},
		}
		rt.recovery = recovery
	}
	orch, err := orchestrator.New(orchestrator.Config{
		// hypercerts: A single policy owner spans bootstrap, live, retries and restart.
		CollectionPolicy:           rt.CollectionPolicy,
		Repair:                     rt.repair, // hypercerts: TECH-1171
		DroppedEvents:              recoverySink(recovery),
		BackfillJobs:               rt.BackfillJobs,
		Attribution:                eventAttribution,
		AttributionDomain:          selectedAttributionDomain,
		AttributionStreamID:        selectedStreamID,
		BootstrapAttribution:       bootstrapAttribution,
		BootstrapAttributionDomain: "bootstrap-live",
		PolicyGate:                 nil,
		InitializePolicyGate: func(w *ingest.Writer) (*policygate.Gate, error) {
			if rt.CollectionPolicy == nil {
				return policygate.New(nil, w, selectedAttributionDomain), nil
			}
			if eventAttribution == nil {
				return nil, fmt.Errorf("selected-stream attribution unavailable")
			}
			gate := policygate.New(rt.CollectionPolicy, w, selectedAttributionDomain)
			if err := gate.Adopt(ctx, selectedAttributionDomain, func(boundary *uint64) error {
				current := rt.CollectionPolicy.Current()
				return eventAttribution.EnsureInitialPolicyHistory(attribution.Policy{
					Revision: current.Revision, Collections: current.Collections,
				}, boundary)
			}); err != nil {
				return nil, fmt.Errorf("initialize selected-stream policy history: %w", err)
			}
			if rt.BackfillJobs != nil {
				rt.BackfillJobs.BindPolicyAdoption(gate, eventAttribution, selectedAttributionDomain)
			}
			return gate, nil
		},
		DataDir:        opts.DataDir,
		FS:             opts.StorageFS,
		Store:          metaStore,
		RelayURL:       opts.RelayURL,
		HTTPClient:     xrpcClient.HTTPClient.Val(),
		Directory:      directory,
		Verifier:       verifier,
		SyncStateStore: stateStore,
		Tombstones:     tombstones,
		// Bare logger; orchestrator.New attaches component=orchestrator
		// itself, and its children (live, ingest, backfill) attach
		// their own component on top of the bare parent.
		Logger:                         processLogger,
		Metrics:                        orchestrator.NewMetrics(metrics.Registry, tombstones),
		IngestMetrics:                  ingest.NewMetrics(metrics.Registry),
		LiveMetrics:                    liveMetrics,
		OnResyncThrottled:              verifierMetrics.IncResyncThrottled, // hypercerts: TECH-1011
		DropMetrics:                    ingest.NewDropMetrics(metrics.Registry),
		BackfillMetrics:                backfillMetrics,
		SegmentMetrics:                 segmentMetrics,
		OnEvent:                        onSteadyStateEvent,
		OnBootstrapLiveEvent:           opts.OnBootstrapLiveEvent,
		MaxBackfillRepos:               opts.MaxBackfillRepos,
		BackfillGlobalDownloads:        opts.effectiveBackfillGlobalDownloads(),
		BackfillHostWorkers:            opts.effectiveBackfillHostWorkers(),
		BackfillMaxActiveHosts:         opts.effectiveBackfillMaxActiveHosts(),
		BackfillMaxHosts:               opts.effectiveBackfillMaxHosts(),
		BackfillWorkers:                opts.BackfillWorkers,
		BackfillNewHostClient:          backfillNewHostClient,
		BackfillNewHostXRPCClient:      backfillNewHostXRPCClient, // hypercerts: TECH-1011
		BackfillBatchSize:              opts.effectiveBackfillBatchSize(),
		BackfillAsyncFlushWorkers:      opts.BackfillAsyncFlushWorkers,
		ReadLogRetentionBytes:          int64(opts.effectiveSubscribeReadLogRetentionBytes()),
		BootstrapLiveMaxSegmentBytes:   opts.BootstrapLiveMaxSegmentBytes,
		BootstrapLiveMaxEventsPerBlock: opts.BootstrapLiveMaxEventsPerBlock,
		BackfillRepos:                  opts.BackfillRepos,
		SkipMergeDiscovery:             opts.SkipMergeDiscovery,
		BackfillRetryBaseDelay:         opts.BackfillRetryBaseDelay,
		FailedRepoRetryInterval:        opts.FailedRepoRetryInterval,
		FailedRepoRetryWorkers:         opts.FailedRepoRetryWorkers,
		FailedRepoRetryHostWorkers:     opts.FailedRepoRetryHostWorkers,
		FailedRepoRetryMaxDelay:        opts.FailedRepoRetryMaxDelay,
		LiveReconnectBackoff:           opts.LiveReconnectBackoff,
		LiveDial:                       opts.LiveDial,
		LiveVerifyParallelism:          opts.LiveVerifyParallelism,
		LiveUpstreamReadRate:           opts.LiveUpstreamReadRate,
		LiveUpstreamReadBurst:          opts.LiveUpstreamReadBurst,
		IngestOnAfterSeal:              mft.OnSegmentSealed,
		OnSegmentCompacted:             onSegmentCompacted,
		SegmentManifestChecksums:       mft.SegmentChecksums,
		ImportSelector:                 mft,
		SnapshotSelector:               newManifestSnapshotSelector(mft),
		ImportMetrics:                  orchestrator.NewImportMetrics(metrics.Registry),
		ImportRules:                    importRules,
		TimestampStamper:               importRules,
		CompactionInterval:             opts.CompactionInterval,
		CompactionTombstoneCap:         opts.CompactionTombstoneCap,
		CompactionRewriteWorkers:       opts.CompactionRewriteWorkers,
		OnCompactionPass:               onCompactionPass,
		OnBeforeCompactionPass:         opts.OnBeforeCompactionPass,
		BarrierBeforeCutover:           phaseBarrier(opts.BarrierBeforeCutover),
		BarrierAfterBootstrap:          phaseBarrier(opts.BarrierAfterBootstrap),
		BarrierAfterMerge:              phaseBarrier(opts.BarrierAfterMerge),
		AfterRepoComplete:              opts.AfterRepoComplete,
		CrashInjector:                  opts.CrashInjector,
		SegmentIOFaultInjector:         opts.SegmentIOFaultInjector,
		OnUpstreamLoss:                 onUpstreamLoss,
		OnSteadyStateWriter: func(w *ingest.Writer) {
			// hypercerts: Expose the ready writer to deterministic integration fixtures.
			if opts.OnSteadyStateWriter != nil {
				opts.OnSteadyStateWriter(w)
			}
			// Fires after the steady writer opens and before any producer
			// (live consumer, retry runner, compactor) starts, so subscribers
			// read the writer-owned log from its first event.
			tail.SetReadLogSource(func() *ingest.ReadableLog { return w.ReadLog() })
			writerPtr.Store(w)
			rt.steadyReadyOnce.Do(func() { close(rt.steadyReady) })
		},
	})
	if err != nil {
		return fail(fmt.Errorf("serve: build orchestrator: %w", err))
	}
	rt.orchestrator = orch
	// hypercerts: Snapshots use the same identity directory and direct-PDS HTTP client.
	if rt.BackfillJobs != nil {
		rt.jobProcessor = jobs.PDSProcessor{
			Manager:     rt.BackfillJobs,
			HTTPClient:  xrpcClient.HTTPClient.Val(),
			Directory:   directory,
			Reconcile:   orch.ReconcileSnapshot,
			RepoWorkers: opts.effectivePDSJobRepoWorkers(), // hypercerts: per-job repository concurrency (TECH-901).
			Limits:      jobs.NewPDSWorkerLimits(),         // hypercerts: in-memory per-PDS 429 backoff.
		}.Run
		if opts.RelayControlURL != "" {
			receiver := jobs.RelayReceiptSender{URL: opts.RelayControlURL, Token: opts.RelayControlToken, Client: xrpcClient.HTTPClient.Val()}
			rt.BackfillJobs.SetReceiptSender(receiver.Send)
			rt.BackfillJobs.SetPolicyAdvanceSender(receiver.AdvancePolicy)
		}
	}

	// Timestamp-import job manager (design §8 M6). Always constructed so the
	// endpoints exist and return a secure-by-default 401 when no token is set;
	// the manager confines CSV paths to the import dir and shares the
	// orchestrator's rewrite lock via RunImport. The import dir defaults to
	// <data-dir>/imports; per-job scratch (offset files) lives under
	// <data-dir>/import-scratch, kept separate from the operator's staged CSVs.
	importDir := opts.TimestampImportDir
	if importDir == "" {
		importDir = filepath.Join(opts.DataDir, "imports")
	}
	if err := mkdirAllRuntimeFS(opts.StorageFS, importDir, 0o755); err != nil {
		return fail(fmt.Errorf("serve: create import dir %s: %w", importDir, err))
	}
	importRunCtx, cancelImport := context.WithCancel(context.Background())
	rt.importRunCtx = importRunCtx
	rt.cancelImport = cancelImport
	importMgr, err := importer.New(importer.Config{
		Store:      metaStore,
		Runner:     orch,
		ImportDir:  importDir,
		ScratchDir: filepath.Join(opts.DataDir, "import-scratch"),
		Ready: func() error {
			if !lifecycle.IsSteadyState(metaStore) || writerPtr.Load() == nil {
				return importer.ErrNotReady
			}
			return nil
		},
		Logger: processLogger,
	})
	if err != nil {
		return fail(fmt.Errorf("serve: build import manager: %w", err))
	}
	rt.importer = importMgr

	// hypercerts: Archive API-key auth remains opt-in until operators provision consumer keys.
	var archiveKeys *archivekeys.Manager
	if opts.ArchiveKeyAuthEnabled {
		archiveKeys, err = archivekeys.Open(metaStore)
		if err != nil {
			return fail(fmt.Errorf("serve: open archive keys: %w", err))
		}
	}

	// Status collector + handler are built here (after the import manager) so
	// the status page can surface the current import job.
	statusIdentityResolver := repoexport.NewStatusResolver(opts.PLCURL, opts.HTTPTransport)
	statusCollector, err := status.New(status.Options{
		Store:          metaStore,
		DataDir:        opts.DataDir,
		Manifest:       mft,
		CursorLookback: opts.CursorLookback,
		// hypercerts: the status page is anonymous; its handle and DID lookups
		// use the same public-address-only resolver as repo verification.
		IdentityResolver:      statusIdentityResolver,
		ImportReporter:        importReporter{mgr: importMgr},
		CoverageReporter:      coverageReporter{source: rt.BackfillJobs},
		LastSeenUpstreamEvent: liveMetrics.LastSeenUpstreamEvent,
	})
	if err != nil {
		return fail(fmt.Errorf("serve: build status collector: %w", err))
	}
	statusHandler, err := web.New(web.Options{
		Snapshotter: statusCollector,
		// hypercerts: anonymous /status verification resolves account-chosen
		// DIDs, so it gets its own public-address-only resolver rather than the
		// ingest resolver, which may be relaxed for an operator PLC.
		RepoActions:                web.NewRepoActions(opts.DataDir, statusIdentityResolver, newManifestSelector(mft), pendingEventsForDID(&writerPtr)),
		DisableRepoActionRateLimit: opts.DisableRepoActionRateLimits,
		Logger:                     processLogger,
	})
	if err != nil {
		return fail(fmt.Errorf("serve: build status handler: %w", err))
	}

	// hypercerts: Private API is opt-in and requires both a credential and an operations listener.
	var controlHandler http.Handler
	if opts.ControlToken != "" {
		if opts.DebugAddr == "" && opts.DebugListener == nil {
			return fail(errors.New("control API requires a private debug listener"))
		}
		h, err := control.NewWithArchiveKeys(opts.ControlToken, rt.BackfillJobs, rt.CollectionPolicy, archiveKeys)
		if err != nil {
			return fail(err)
		}
		controlHandler = h
	}
	srv := server.New(server.Config{
		PrivateControlHandler: controlHandler,
		EnablePprof:           opts.EnablePprof,
		PublicAddr:            opts.PublicAddr,
		DebugAddr:             opts.DebugAddr,
		ShutdownTimeout:       opts.ShutdownTimeout,
		StatusHandler:         statusHandler,
		PublicListener:        opts.PublicListener,
		DebugListener:         opts.DebugListener,
	}, processLogger, metrics)
	// hypercerts: The disposable acceptance binary needs an explicit archive
	// boundary; production builds do not register this route.
	if opts.AcceptancePrivateHosts && acceptanceSealingEnabled() {
		srv.RegisterPublicRoute("POST /hypercerts/acceptance/seal", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writer := writerPtr.Load()
			if writer == nil {
				http.Error(w, "steady-state writer is not ready", http.StatusServiceUnavailable)
				return
			}
			if err := writer.ForceRotate(r.Context()); err != nil {
				http.Error(w, "failed to seal acceptance archive", http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}))
	}

	selectedProvider := subscribe.SelectedConfigProvider(nil)
	if opts.CollectionSelection {
		selectedProvider = subscribe.SelectedConfigProviderFunc(func() (subscribe.SelectedConfig, error) {
			writer := writerPtr.Load()
			if writer == nil || rt.CollectionPolicy == nil || eventAttribution == nil {
				return subscribe.SelectedConfig{}, errors.New("selected stream not ready")
			}
			policy, history, err := selectedPolicySnapshot(rt.CollectionPolicy.Current, eventAttribution.ReadPolicyHistory)
			if err != nil {
				return subscribe.SelectedConfig{}, err
			}
			readLog := writer.ReadLog()
			durable := readLog.DurableSeq()
			tip := uint64(0)
			if durable > 0 {
				tip = durable - 1
			}
			var replayFloor *uint64
			if opts.CursorLookback > 0 {
				floor := uint64(0)
				floor, _ = mft.LookbackFloor(opts.CursorLookback)
				// The active segment and hot readable log may contain
				// committed events newer than the last sealed manifest
				// entry. Never advertise durable-next as a replay floor:
				// it would exclude those events while they remain replayable.
				if _, ok := mft.SegmentForSeq(floor); !ok {
					if durable == 0 {
						floor = 0
					} else if floor >= durable {
						floor = durable - 1
					}
				}
				replayFloor = &floor
			}
			effectiveAfter := history[len(history)-1].EffectiveAfterSeq
			activation, err := eventAttribution.ActivationSeq()
			if err != nil {
				return subscribe.SelectedConfig{}, err
			}
			return subscribe.ApplySelectedReplayBoundary(subscribe.SelectedConfig{StreamID: selectedStreamID, PolicyRevision: policy.Revision, PolicyEffectiveAfterSeq: effectiveAfter, Collections: policy.Collections, EffectiveAfterSeq: effectiveAfter, ReplayFloor: replayFloor, CurrentSeq: tip, ReplayEnabled: opts.CursorLookback > 0, HistoryMode: "materialized", Coverage: "unknown", Gaps: subscribe.PolicyGaps(history)}, activation), nil
		})
	}
	// HandlerDeps.WriterRef is read at request time via writerPtr.Load();
	// before steady-state, lifecycle.IsSteadyState gates with 503 so
	// nil-pointer reads are harmless.
	srv.RegisterPublicRoute("GET /subscribe", subscribe.NewHandler(subscribe.Subscription{
		Tail:      tail,
		Store:     metaStore,
		Manifest:  mft,
		FS:        opts.StorageFS,
		WriterRef: &writerPtr,
		Logger:    processLogger,
		Metrics:   subscribeMetrics,
		Lookback:  opts.CursorLookback,
	}))
	// The v2 stream serves at its lexicon-canonical XRPC path (proposal
	// 0015; #318). The Go 1.22 mux prefers this exact pattern over the
	// "/xrpc/" xrpcserver subtree registered below, so the bespoke
	// handler owns this one NSID while atmos xrpcserver keeps the rest.
	srv.RegisterPublicRoute("GET /xrpc/network.bsky.jetstream.subscribeEvents", subscribe.NewHandler(subscribe.Subscription{
		Tail:                tail,
		Store:               metaStore,
		Manifest:            mft,
		FS:                  opts.StorageFS,
		WriterRef:           &writerPtr,
		Logger:              processLogger,
		Metrics:             subscribeMetrics,
		Lookback:            opts.CursorLookback,
		V2:                  true,
		SelectedConfig:      selectedProvider,
		SelectedAttribution: eventAttribution,
		SelectedPolicy:      rt.CollectionPolicy,
		SelectedStreamID:    selectedStreamID,
	}))

	// XRPC surface: whole-file segment download + listing. The atmos
	// xrpcserver routes /xrpc/{nsid}; mounting at the "/xrpc/" subtree
	// lets it own every jetstream NSID. Backed by the in-memory manifest,
	// which only tracks sealed (immutable) segments.
	xrpcMetrics := xrpcapi.NewMetrics(metrics.Registry)
	xrpcSrv := xrpcapi.New(xrpcapi.Config{
		Src:    mft,
		Logger: processLogger,
		Ready: func(ctx context.Context) error {
			if !lifecycle.IsSteadyState(metaStore) {
				return errors.New("bootstrap in progress")
			}
			if err := mft.Wait(ctx); err != nil {
				return fmt.Errorf("manifest warming up: %w", err)
			}
			return nil
		},
		CacheMaxAge: opts.SegmentCacheMaxAge,
		Plan: xrpcapi.PlanConfig{
			MaxDIDs:               opts.PlanMaxDIDs,
			MaxCollections:        opts.PlanMaxCollections,
			MaxEntries:            opts.PlanMaxEntries,
			WholeSegmentThreshold: opts.PlanWholeSegmentThreshold,
		},
		Metrics:     xrpcMetrics,
		Tracer:      obs.Tracer("xrpcapi"),
		ArchiveKeys: archiveKeys,
		Import: xrpcapi.ImportConfig{
			Manager: importMgr,
			Token:   opts.TimestampImportToken,
			RunCtx:  importRunCtx,
		},
		Dictionary: xrpcapi.DictionaryConfig{
			ID:    subscribe.DictionaryV2ID,
			Bytes: subscribe.DictionaryV2(),
		},
	})
	srv.RegisterPublicRoute("/xrpc/", xrpcSrv.Handler())
	rt.server = srv

	return rt, nil
}

var railwayPrivateHostname = regexp.MustCompile(`^[a-z0-9-]+\.railway\.internal$`)

func validateRelayControlURL(raw string, railwayPrivateNetwork bool) error {
	controlURL, err := url.Parse(raw)
	if err != nil || strings.Contains(raw, "#") || !isControlOrigin(controlURL) {
		return errors.New("relay control URL must be an HTTP(S) origin without credentials, path, query, or fragment")
	}
	switch strings.ToLower(controlURL.Scheme) {
	case "https":
		return nil
	case "http":
		if allowedControlHTTPHost(controlURL.Hostname(), railwayPrivateNetwork) {
			return nil
		}
	}
	return errors.New("relay control URL requires HTTPS except loopback or enabled Railway private HTTP")
}

func isControlOrigin(controlURL *url.URL) bool {
	return controlURL != nil && controlURL.Host != "" && controlURL.User == nil && (controlURL.Path == "" || controlURL.Path == "/") && controlURL.RawPath == "" && controlURL.RawQuery == "" && !controlURL.ForceQuery && controlURL.Fragment == ""
}

func allowedControlHTTPHost(hostname string, railwayPrivateNetwork bool) bool {
	hostname = strings.ToLower(hostname)
	if hostname == "localhost" || net.ParseIP(hostname).IsLoopback() {
		return true
	}
	return railwayPrivateNetwork && railwayPrivateHostname.MatchString(hostname)
}

// PublicAddr returns the bound public listener address, or "" before Run binds.
// recoverySink adapts the coalescer to the live consumer's drop callback. It is
// nil when no jobs manager exists, so the consumer simply does not report.
func recoverySink(c *recoveryCoalescer) func(did string, dropped uint64) {
	if c == nil {
		return nil
	}
	return c.observe
}

func (r *Runtime) PublicAddr() string {
	if r == nil || r.server == nil {
		return ""
	}
	return r.server.PublicAddr()
}

// WaitSteadyState blocks until the steady-state writer has been published.
func (r *Runtime) WaitSteadyState(ctx context.Context) error {
	if r == nil || r.steadyReady == nil {
		return errors.New("runtime: not built")
	}
	select {
	case <-r.steadyReady:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// hypercerts: newRepairFetchScheduler builds the steady-state repair fetch pool. Fetching
// passes nil Collections so the fetcher resolves the coordinator's active
// collection policy at fetch time; staging re-projects retained ops under the
// policy current at staging.
func (r *Runtime) newRepairFetchScheduler() (*repair.FetchScheduler, error) {
	if r.repair == nil || r.directory == nil || r.repairSyncClient == nil {
		return nil, errors.New("runtime: repair fetch scheduler requires repair, identity directory, and sync client")
	}
	fetcher, err := repair.NewResyncNoteFetcher(repair.ResyncNoteFetcherConfig{
		Directory:   r.directory,
		SyncClient:  r.repairSyncClient,
		Coordinator: r.repair,
		Collections: nil,
		Timeout:     r.opts.effectiveResyncTimeout(),
	})
	if err != nil {
		return nil, err
	}
	return repair.NewFetchScheduler(repair.FetchSchedulerConfig{
		Needs:            r.repair.Needs(),
		Fetcher:          fetcher,
		Workers:          r.opts.effectiveResyncWorkers(),
		ResyncInterval:   r.opts.effectiveResyncInterval(),
		UnlimitedResyncs: r.opts.UnlimitedResyncs,
		Skip:             r.repair.FetchSkipped,
		GateChanges:      r.repair.FetchGateChanges(),
		Logger:           r.processLogger,
	})
}

// Run starts the constructed service graph and blocks until shutdown or a
// fatal subsystem error.
func (r *Runtime) Run(ctx context.Context) (runErr error) {
	runCtx, cancelRun := context.WithCancel(ctx)
	r.cancelRun.Store(&cancelRun)
	defer r.cancelRun.Store(nil)
	runDone := make(chan struct{})
	r.runMu.Lock()
	if r.runDone != nil {
		r.runMu.Unlock()
		cancelRun()
		return errors.New("runtime: Run called more than once")
	}
	r.runCancel = cancelRun
	r.runDone = runDone
	r.runMu.Unlock()
	defer func() {
		cancelRun()
		r.runMu.Lock()
		r.runCancel = nil
		close(runDone)
		r.runMu.Unlock()
	}()

	g, gctx := errgroup.WithContext(runCtx)

	g.Go(r.goroutineRoot("manifest_cancel", func() error {
		<-gctx.Done()
		r.cancelManifestLoad()
		return nil
	}))

	g.Go(r.goroutineRoot("manifest_wait", func() error {
		if err := r.manifest.Wait(gctx); err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return fmt.Errorf("manifest load: %w", err)
		}
		return nil
	}))

	if !r.opts.Headless {
		g.Go(r.goroutineRoot("http_server", func() error {
			return r.server.Run(gctx)
		}))
	}

	// hypercerts: Flush verification failure log summaries (TECH-883).
	if r.verifyFailures != nil {
		g.Go(r.goroutineRoot("verify_failure_log", func() error {
			return r.verifyFailures.run(gctx)
		}))
	}

	// hypercerts: Start the recovery coalescer before the orchestrator opens the
	// live consumer, so the first bootstrap-phase drops reach a running sink.
	if r.recovery != nil {
		g.Go(r.goroutineRoot("recovery", func() error {
			return r.recovery.run(gctx)
		}))
	}

	g.Go(r.goroutineRoot("orchestrator", func() error {
		return r.orchestrator.Run(gctx)
	}))

	// hypercerts: run the durable repair coordinator and fetch scheduler after steady state (TECH-1171).
	if r.repair != nil {
		g.Go(r.goroutineRoot("repair", func() error {
			if err := r.WaitSteadyState(gctx); err != nil {
				return err
			}
			return r.repair.Run(gctx)
		}))
		g.Go(r.goroutineRoot("repair_fetch", func() error {
			if err := r.WaitSteadyState(gctx); err != nil {
				return err
			}
			scheduler, err := r.newRepairFetchScheduler()
			if err != nil {
				return err
			}
			return scheduler.Run(gctx)
		}))
	}

	// hypercerts: Resume durable scoped jobs only after the steady-state writer is ready.
	if r.BackfillJobs != nil {
		g.Go(r.goroutineRoot("scoped_backfill", func() error {
			if err := r.WaitSteadyState(gctx); err != nil {
				return err
			}
			jobsCtx, cancel := context.WithCancel(gctx)
			jobsDone := make(chan struct{})
			r.runMu.Lock()
			r.jobsRunCancel, r.jobsRunDone = cancel, jobsDone
			r.runMu.Unlock()
			defer close(jobsDone)
			return r.BackfillJobs.Run(jobsCtx, r.jobProcessor)
		}))
	}

	// Auto-resume a timestamp-import job that a prior process left incomplete
	// (design Q-RESUME), but only after the steady-state writer is published:
	// imports are steady-state-only and the resume path should not turn a boot
	// ordering race into a terminal failed job. Best-effort: a resume failure is
	// logged, not fatal — the archive still serves, and the operator can
	// re-submit. The job's background run is rooted at importRunCtx (cancelled
	// in Close), not gctx.
	if r.importer != nil {
		g.Go(r.goroutineRoot("import_resume", func() error {
			select {
			case <-r.steadyReady:
			case <-gctx.Done():
				return nil
			}
			if err := r.importer.ResumeIncomplete(r.importRunCtx); err != nil {
				r.logger.Warn("resume incomplete import failed", "err", err)
			}
			return nil
		}))
	}

	// Graceful client drain. Live websocket subscribers are hijacked
	// connections, so http.Server.Shutdown neither tracks nor closes
	// them -- without this they'd be severed abruptly (no close frame) on
	// process exit. On shutdown we send each subscriber a StatusGoingAway
	// close frame and wait up to ClientDrainTimeout for them to leave
	// cleanly. We keep this in the errgroup so g.Wait() blocks on the
	// drain: the process must not exit out from under a half-sent close
	// handshake. The drain context is rooted at Background (not gctx,
	// which is already cancelled by the time we drain) and bounded by the
	// option, so a wedged client can't delay exit past the budget.
	g.Go(r.goroutineRoot("client_drain", func() error {
		<-gctx.Done()
		drainCtx, drainCancel := context.WithTimeout(context.Background(), r.opts.ClientDrainTimeout)
		defer drainCancel()
		if err := r.tail.Shutdown(drainCtx); err != nil {
			r.logger.Warn("client drain did not complete within budget; severing remaining subscribers", "err", err)
		}
		return nil
	}))

	verifierLogger := r.processLogger.With(slog.String("component", "verifier"))
	g.Go(r.goroutineRoot("verifier_async_errors", func() error {
		return r.drainVerifierAsyncErrors(gctx, verifierLogger)
	}))

	// Graceful shutdown surfaces as context.Canceled from the errgroup: the
	// orchestrator's steady-state consumer and the HTTP server both return
	// ctx.Err(). Suppress cancellation only when it came from the runtime's run
	// context, either caller cancellation or Runtime.Close.
	runErr = g.Wait()
	if errors.Is(runErr, context.Canceled) && runCtx.Err() != nil {
		runErr = nil
	}
	return runErr
}

// hypercerts: drainVerifierAsyncErrors extracts the verifier async-error loop
// so ResyncRateLimitedError handling is unit-testable (TECH-1011, upstream 3f562de).
// Verification failures are diagnostic, not fatal -- they typically reflect
// adversarial or malformed PDS input, not a jetstream bug.
func (r *Runtime) drainVerifierAsyncErrors(ctx context.Context, verifierLogger *slog.Logger) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case err, ok := <-r.verifier.AsyncErrors():
			if !ok {
				return nil
			}
			// hypercerts: The budget refuses every failure a throttled
			// DID keeps raising; the verification failure that caused
			// the resync was already logged, so a throttled resync is
			// counted, not logged one by one (upstream 3f562de,
			// TECH-1011).
			if _, throttled := errors.AsType[*atmossync.ResyncRateLimitedError](err); throttled {
				r.verifierMetrics.IncResyncThrottled()
				continue
			}
			verifierLogger.Warn("async error", "err", err)
		}
	}
}

func (r *Runtime) goroutineRoot(name string, fn func() error) func() error {
	return func() error {
		defer func() {
			if rec := recover(); rec != nil {
				info := version.Get()
				logger := slog.Default()
				if r != nil && r.logger != nil {
					logger = r.logger
				}
				logger.Error("panic in runtime goroutine",
					"goroutine", name,
					"panic", fmt.Sprint(rec),
					"panic_type", fmt.Sprintf("%T", rec),
					"stack", string(debug.Stack()),
					"go_version", runtime.Version(),
					"version", info.Version,
					"commit", info.Commit,
					"built", info.Date,
				)
				panic(rec)
			}
		}()
		return fn()
	}
}

// Close tears down resources owned by the runtime. It cancels and drains Run
// before closing shared stores; repeated calls are ignored for already-closed
// fields.
func (r *Runtime) Close(ctx context.Context) error {
	r.cancelManifestLoad()
	r.cancelImportRun()

	var errs []error

	runDrained := true
	if err := r.stopRun(ctx); err != nil {
		runDrained = false
		r.logger.Error("runtime run did not drain within budget; leaving shared stores open", "err", err)
		errs = append(errs, fmt.Errorf("runtime run drain: %w", err))
	}

	r.closeMu.Lock()
	defer r.closeMu.Unlock()

	// Drain any in-flight timestamp-import job BEFORE
	// closing the metadata store: the manager writes job records + checkpoints
	// to the store from its background run, and a write after Close would panic
	// (pebble: closed). A cancelled run pauses (stays resumable), so the next
	// boot picks it up.
	importDrained := true
	if r.importer != nil {
		if err := r.importer.Wait(ctx); err != nil {
			// The import goroutine may still be about to write a checkpoint.
			// Closing pebble under it converts a slow shutdown into a panic,
			// so we leave the store open and let process exit tear it down —
			// pebble's WAL recovers cleanly on the next boot.
			importDrained = false
			r.logger.Error("import drain did not complete within budget; leaving metadata store open", "err", err)
			errs = append(errs, fmt.Errorf("import drain: %w", err))
		} else {
			// Only forget the importer once it actually drained: a repeated
			// Close must re-wait, not skip straight to closing the store.
			r.importer = nil
		}
	}

	if r.verifier != nil && runDrained {
		if err := r.verifier.Close(); err != nil {
			r.logger.Error("verifier close", "err", err)
			errs = append(errs, fmt.Errorf("verifier close: %w", err))
		}
		r.verifier = nil
	}
	if r.importRules != nil && runDrained && importDrained {
		if err := r.importRules.Close(); err != nil {
			r.logger.Error("close timestamp import rule store", "err", err)
			errs = append(errs, fmt.Errorf("close timestamp import rule store: %w", err))
		}
		r.importRules = nil
	}
	// Note: promoted sync state is NOT flushed here. The consumer's own
	// Close flushes it after its writer has durably fsynced every
	// appended row; flushing from Runtime.Close would commit promoted
	// state even when the consumer's writer.Close failed, letting
	// verifier state run ahead of the archive. Pending (unpromoted)
	// entries are deliberately dropped — their events' rows were never
	// archived and redelivery re-verifies them.
	if r.metaStore != nil && runDrained && importDrained {
		if err := r.metaStore.Close(); err != nil {
			r.logger.Error("close metadata store", "err", err)
			errs = append(errs, fmt.Errorf("close metadata store: %w", err))
		}
		r.metaStore = nil
	}
	if r.tracerShutdown != nil && runDrained && importDrained {
		if err := r.tracerShutdown(ctx); err != nil {
			r.logger.Error("tracer shutdown failed", "err", err)
			errs = append(errs, fmt.Errorf("tracer shutdown: %w", err))
		}
		r.tracerShutdown = nil
	}
	return errors.Join(errs...)
}

func (r *Runtime) stopRun(ctx context.Context) error {
	r.runMu.Lock()
	cancel := r.runCancel
	done := r.runDone
	jobsCancel, jobsDone := r.jobsRunCancel, r.jobsRunDone
	r.runMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if jobsCancel != nil {
		jobsCancel()
	}
	if done == nil {
		return nil
	}
	select {
	case <-done:
		if jobsDone != nil {
			select {
			case <-jobsDone:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Runtime) cancelImportRun() {
	r.closeMu.Lock()
	cancel := r.cancelImport
	r.cancelImport = nil
	r.closeMu.Unlock()
	if cancel != nil {
		cancel()
	}
	r.runMu.Lock()
	jobsCancel := r.jobsRunCancel
	r.runMu.Unlock()
	if jobsCancel != nil {
		jobsCancel()
	}
}

func (r *Runtime) closeWithLogging(ctx context.Context) {
	if err := r.Close(ctx); err != nil {
		r.logger.Error("runtime cleanup failed", "err", err)
	}
}

func (r *Runtime) cancelManifestLoad() {
	r.closeMu.Lock()
	cancel := r.cancelManifest
	r.cancelManifest = nil
	r.closeMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// importReporter adapts *importer.Manager to status.ImportReporter, translating
// the importer's Record into the status package's rendering view so status
// stays decoupled from the importer's concrete types.
type importReporter struct{ mgr *importer.Manager }

func (r importReporter) CurrentImport() (status.ImportInfo, bool) {
	rec, ok := r.mgr.Current()
	if !ok {
		return status.ImportInfo{}, false
	}
	return status.ImportInfo{
		JobID:                 rec.ID,
		State:                 string(rec.State),
		Phase:                 string(rec.Phase),
		Error:                 rec.Error,
		SubmittedAt:           rec.SubmittedAt,
		FinishedAt:            rec.FinishedAt,
		Bucketed:              rec.Bucketed,
		SegmentsToApply:       rec.SegmentsToApply,
		SegmentsApplied:       rec.SegmentsApplied,
		RowsTotal:             rec.RowsTotal,
		RowsValid:             rec.RowsValid,
		RowsRejected:          rec.RowsRejected,
		SegmentsExamined:      rec.SegmentsExamined,
		SegmentsPatched:       rec.SegmentsPatched,
		RowsMutated:           rec.RowsMutated,
		RowsMatchedSpecific:   rec.RowsMatchedSpecific,
		SpecificCIDsUnmatched: rec.SpecificCIDsUnmatched,
		RowsCorruptOffset:     rec.RowsCorruptOffset,
	}, true
}

func phaseBarrier(barrier PhaseBarrier) orchestrator.PhaseBarrier {
	if barrier == nil {
		return nil
	}
	return func(ctx context.Context) error {
		return barrier(ctx)
	}
}
