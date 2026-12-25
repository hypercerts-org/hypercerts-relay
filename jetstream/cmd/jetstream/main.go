// Command jetstream is the entry point for the jetstream process.
//
// # Configuration surface
//
// All flags can be set via the matching JETSTREAM_* env var (see Sources on
// each flag below). On top of those, the OpenTelemetry SDK reads a number of
// standard OTEL_* env vars directly — we don't wrap them as flags because
// they are well-defined by the OTEL spec and the exporter library already
// reads them. The most useful ones are listed below; the full set is
// documented at https://opentelemetry.io/docs/specs/otel/configuration/sdk-environment-variables/
//
// Endpoint and transport (read by otlptracehttp at construction time):
//
//	OTEL_EXPORTER_OTLP_ENDPOINT          base endpoint for all OTLP signals.
//	                                     Setting either this or the traces-
//	                                     specific variant is what activates
//	                                     a real exporter; if neither is set
//	                                     we install a no-op tracer provider.
//	                                     Example: https://otel-collector:4318
//	OTEL_EXPORTER_OTLP_TRACES_ENDPOINT   traces-only override.
//	OTEL_EXPORTER_OTLP_PROTOCOL          http/protobuf (default) or http/json.
//	OTEL_EXPORTER_OTLP_HEADERS           comma-separated key=value pairs
//	                                     attached to every export request,
//	                                     e.g. for vendor auth tokens.
//	OTEL_EXPORTER_OTLP_TRACES_HEADERS    traces-only override.
//	OTEL_EXPORTER_OTLP_COMPRESSION       gzip or none.
//	OTEL_EXPORTER_OTLP_TIMEOUT           per-export timeout, default 10s.
//	OTEL_EXPORTER_OTLP_INSECURE          true to skip TLS (dev/local only).
//	OTEL_EXPORTER_OTLP_CERTIFICATE       path to a CA cert for verifying
//	                                     the collector.
//
// Sampling and resource attributes (read by the SDK):
//
//	OTEL_TRACES_SAMPLER                  parentbased_always_on (default),
//	                                     parentbased_traceidratio, etc.
//	OTEL_TRACES_SAMPLER_ARG              ratio for ratio-based samplers,
//	                                     e.g. 0.05 for 5% sampling.
//	OTEL_RESOURCE_ATTRIBUTES             comma-separated key=value pairs
//	                                     merged into the resource alongside
//	                                     service.name. Common keys:
//	                                     deployment.environment,
//	                                     service.namespace, service.instance.id.
//	OTEL_SERVICE_NAME                    overrides the --otel-service-name
//	                                     flag's default.
//
// Batching (read by the batch span processor):
//
//	OTEL_BSP_SCHEDULE_DELAY              ms between batched exports, default
//	                                     5000.
//	OTEL_BSP_MAX_QUEUE_SIZE              max in-memory spans before drop,
//	                                     default 2048.
//	OTEL_BSP_MAX_EXPORT_BATCH_SIZE       max spans per export, default 512.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/internal/jetstreamd"
	"github.com/bluesky-social/jetstream/internal/version"
	"github.com/bluesky-social/jetstream/internal/xrpcapi"
	"github.com/jcalabro/atmos"
	"github.com/urfave/cli/v3"
)

const jetstreamEnvPrefix = "JETSTREAM_"

var knownForeignJetstreamEnvPrefixes = []string{
	// auto-injected by kubernetes
	"JETSTREAM_APP_",

	// cmd/simulator binary
	"JETSTREAM_SIM_",

	// client api keys, which might just be set ambiently in dev environments perhaps
	"JETSTREAM_API_KEY",
}

func main() {
	if err := newApp().Run(context.Background(), os.Args); err != nil {
		// Errors are already logged at the point they originate; this is
		// just the last-resort exit. We write to stderr without slog to
		// avoid double-formatting.
		fmt.Fprintln(os.Stderr, "jetstream:", err)
		os.Exit(1)
	}
}

// newApp builds the root command tree. Split out from main so tests can
// invoke it without going through os.Exit.
//
// Process-wide concerns (log level, log format) live on the root command as
// persistent flags so every present and future subcommand inherits them.
// urfave/cli v3 makes root flags persistent by default; subcommand actions
// can read them with cmd.String(...) the same way they read local flags.
// Concretely this means both `jetstream --log-level=debug serve` and
// `JETSTREAM_LOG_LEVEL=debug jetstream serve` work.
func newApp() *cli.Command {
	return newAppWithEnviron(os.Environ)
}

func newAppWithEnviron(environ func() []string) *cli.Command {
	if environ == nil {
		environ = os.Environ
	}
	info := version.Get()
	return &cli.Command{
		Name:    "jetstream",
		Usage:   "Full-network archive and streaming service for atproto",
		Version: fmt.Sprintf("%s (commit %s, built %s)", info.Version, info.Commit, info.Date),
		Before: func(ctx context.Context, cmd *cli.Command) (context.Context, error) {
			return ctx, rejectUnknownJetstreamEnvVars(cmd.Root(), environ())
		},
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:    "log-level",
				Usage:   "Log level (debug|info|warn|error)",
				Sources: cli.EnvVars("JETSTREAM_LOG_LEVEL"),
				Value:   "info",
			},
			&cli.StringFlag{
				Name:    "log-format",
				Usage:   "Log handler format (text|json)",
				Sources: cli.EnvVars("JETSTREAM_LOG_FORMAT"),
				Value:   "json",
			},
		},
		Commands: []*cli.Command{
			serveCommand(),
			versionCommand(),
			inspectSegmentCommand(),
			inspectAllCommand(),
		},
	}
}

// versionCommand prints the same build metadata that --version emits, but as
// a real subcommand. Two reasons this is worth its own command:
//
//  1. Composability. `jetstream version | jq` and similar patterns are
//     awkward when the only way to print the version is a flag — flags get
//     intercepted before our action runs, and v3 sends --version to its
//     own VersionPrinter which always writes to stderr-ish formatting.
//
//  2. Future-proofing. When we want machine-readable output (`--format=json`
//     for CI to ingest), or to print version info plus runtime metadata
//     (Go version, GOOS/GOARCH, etc.), having a real command gives us a
//     place to add flags without overloading the root.
func versionCommand() *cli.Command {
	return &cli.Command{
		Name:  "version",
		Usage: "Print build version information",
		Action: func(_ context.Context, cmd *cli.Command) error {
			info := version.Get()
			_, err := fmt.Fprintf(
				cmd.Root().Writer,
				"jetstream version %s (commit %s, built %s)\n",
				info.Version,
				info.Commit,
				info.Date,
			)
			return err
		},
	}
}

func serveCommand() *cli.Command {
	return &cli.Command{
		Name:  "serve",
		Usage: "Run the jetstream HTTP server",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:    "addr",
				Usage:   "Bind address for the public HTTP listener",
				Sources: cli.EnvVars("JETSTREAM_ADDR"),
				Value:   ":8080",
			},
			// hypercerts: Control and metrics do not require profiling endpoints.
			&cli.BoolFlag{Name: "enable-pprof", Usage: "Explicitly enable profiling on the private debug listener", Sources: cli.EnvVars("JETSTREAM_ENABLE_PPROF")},
			&cli.StringFlag{
				Name:    "debug-addr",
				Usage:   "Bind address for the private HTTP listener (metrics, control, health). Empty disables it.",
				Sources: cli.EnvVars("JETSTREAM_DEBUG_ADDR"),
				Value:   "",
			},
			&cli.StringFlag{
				Name:    "otel-service-name",
				Usage:   "Resource service.name attribute for emitted spans",
				Sources: cli.EnvVars("OTEL_SERVICE_NAME"),
				Value:   "jetstream",
			},
			&cli.DurationFlag{
				Name:    "shutdown-timeout",
				Usage:   "Maximum time allowed for graceful shutdown after a signal is received",
				Sources: cli.EnvVars("JETSTREAM_SHUTDOWN_TIMEOUT"),
				Value:   5 * time.Second,
			},
			&cli.DurationFlag{
				Name:    "client-drain-timeout",
				Usage:   "Maximum time allowed for in-progress websocket subscribers to receive a clean close frame and disconnect before the process exits",
				Sources: cli.EnvVars("JETSTREAM_CLIENT_DRAIN_TIMEOUT"),
				Value:   10 * time.Second,
			},
			// hypercerts: Explicit source origins schedule quiet-PDS backfill.
			// hypercerts: Credentials come from mounted files, never command-line values.
			&cli.StringFlag{Name: "control-token-file", Usage: "Mounted secret file for the private service API; requires debug-addr", Sources: cli.EnvVars("JETSTREAM_CONTROL_TOKEN_FILE")},
			&cli.BoolFlag{Name: "archive-key-auth-enabled", Usage: "Require managed bearer API keys for archive planning and downloads", Sources: cli.EnvVars("JETSTREAM_ARCHIVE_KEY_AUTH_ENABLED")},
			&cli.StringFlag{Name: "relay-control-url", Usage: "Private Relay control base URL used only for completed recovery receipts", Sources: cli.EnvVars("JETSTREAM_RELAY_CONTROL_URL")},
			&cli.StringFlag{Name: "relay-control-token-file", Usage: "Mounted Relay private-control credential for recovery receipts", Sources: cli.EnvVars("JETSTREAM_RELAY_CONTROL_TOKEN_FILE")},
			&cli.StringSliceFlag{Name: "pds-sources", Usage: "Initial admitted direct-PDS HTTPS origins to backfill; comma-separated", Sources: cli.EnvVars("JETSTREAM_PDS_SOURCES")},
			// hypercerts: Repositories one direct-PDS backfill job acquires at once (TECH-901).
			&cli.IntFlag{Name: "pds-job-repo-workers", Usage: fmt.Sprintf("Repositories one direct-PDS backfill job downloads at once (1-%d); each can hold up to 64 MiB", jetstreamd.MaxPDSJobRepoWorkers), Sources: cli.EnvVars("JETSTREAM_PDS_JOB_REPO_WORKERS"), Value: jetstreamd.DefaultPDSJobRepoWorkers},
			// hypercerts: Seed new archives with bundled record NSIDs unless explicitly overridden.
			&cli.StringSliceFlag{Name: "collections", Usage: "Initial exact collection NSIDs, overriding the bundled seed; empty stores no records. Existing persisted policy wins.", Sources: cli.EnvVars("JETSTREAM_COLLECTIONS")},
			&cli.BoolFlag{Name: "disable-collection-seed", Usage: "Disable bundled Hypercerts/Certified collection seeding for a new data directory; explicit collections still apply", Sources: cli.EnvVars("JETSTREAM_DISABLE_COLLECTION_SEED")},
			// This is inert in production builds. Acceptance builds use it with fixed
			// fixture origins that resolve inside a Docker network.
			&cli.BoolFlag{Name: "acceptance-private-hosts", Usage: "Allow acceptance-only private fixture hosts when built with the acceptance tag", Sources: cli.EnvVars("JETSTREAM_ACCEPTANCE_PRIVATE_HOSTS")},
			&cli.StringFlag{
				Name:    "relay-url",
				Usage:   "Base URL of the upstream relay",
				Sources: cli.EnvVars("JETSTREAM_RELAY_URL"),
				Value:   "https://bsky.network",
			},
			&cli.StringFlag{
				Name:    "plc-url",
				Usage:   "Base URL of the PLC directory; empty uses atmos's default (https://plc.directory)",
				Sources: cli.EnvVars("JETSTREAM_PLC_URL"),
				Value:   "",
			},
			&cli.StringFlag{
				Name:    "data-dir",
				Usage:   "Path to the data directory; the metadata store lives at <data-dir>/meta.pebble",
				Sources: cli.EnvVars("JETSTREAM_DATA_DIR"),
				Value:   "./data",
			},
			&cli.IntFlag{
				Name:    "max-backfill-repos",
				Usage:   "DEBUG ONLY: select and download up to N repos from listRepos and proceed to merge. 0 = unlimited (production default).",
				Sources: cli.EnvVars("JETSTREAM_MAX_BACKFILL_REPOS"),
				Value:   0,
			},
			&cli.IntFlag{
				Name:    "backfill-workers",
				Usage:   "Deprecated and ignored; use the fleet concurrency flags.",
				Sources: cli.EnvVars("JETSTREAM_BACKFILL_WORKERS"),
				Hidden:  true,
			},
			&cli.IntFlag{
				Name: "backfill-global-downloads", Usage: "Fleet-wide in-flight direct-PDS getRepo limit.",
				Sources: cli.EnvVars("JETSTREAM_BACKFILL_GLOBAL_DOWNLOADS"), Value: jetstreamd.DefaultBackfillGlobalDownloads,
			},
			&cli.IntFlag{
				Name: "backfill-host-workers-max", Usage: "Maximum direct-PDS download workers per host.",
				Sources: cli.EnvVars("JETSTREAM_BACKFILL_HOST_WORKERS_MAX"), Value: jetstreamd.DefaultBackfillHostWorkers,
			},
			&cli.IntFlag{
				Name: "backfill-max-active-hosts", Usage: "Maximum concurrently active PDS listRepos loops.",
				Sources: cli.EnvVars("JETSTREAM_BACKFILL_MAX_ACTIVE_HOSTS"), Value: jetstreamd.DefaultBackfillMaxActiveHosts,
			},
			&cli.IntFlag{
				Name: "backfill-max-hosts", Usage: "Maximum accepted listHosts roster entries.",
				Sources: cli.EnvVars("JETSTREAM_BACKFILL_MAX_HOSTS"), Value: jetstreamd.DefaultBackfillMaxHosts,
			},
			&cli.IntFlag{
				Name:    "backfill-batch-size",
				Usage:   "Per-host listRepos checkpoint granularity. 0 uses the production default.",
				Sources: cli.EnvVars("JETSTREAM_BACKFILL_BATCH_SIZE"),
				Value:   jetstreamd.DefaultBackfillBatchSize,
			},
			&cli.IntFlag{
				Name:    "backfill-async-flush-workers",
				Usage:   "Async compression workers for bootstrap backfill segment flushes. 0 disables async flushing.",
				Sources: cli.EnvVars("JETSTREAM_BACKFILL_ASYNC_FLUSH_WORKERS"),
				Value:   jetstreamd.DefaultBackfillAsyncFlushWorkers,
			},
			&cli.StringFlag{
				Name:    "backfill-repos",
				Usage:   "DEBUG ONLY: comma-separated DID list to backfill instead of walking listRepos. Empty = normal production behavior.",
				Sources: cli.EnvVars("JETSTREAM_BACKFILL_REPOS"),
				Value:   "",
			},
			&cli.BoolFlag{
				Name:    "skip-merge-discovery",
				Usage:   "DEBUG ONLY: skip the end-of-merge listRepos rescan that discovers accounts created during the merge phase. Automatically enabled by --max-backfill-repos and --backfill-repos for fast local iteration.",
				Sources: cli.EnvVars("JETSTREAM_SKIP_MERGE_DISCOVERY"),
				Value:   false,
			},
			&cli.DurationFlag{
				Name:    "failed-repo-retry-interval",
				Usage:   "Steady-state interval for scanning and retrying repos that failed initial backfill. 0 disables background failed-repo retry.",
				Sources: cli.EnvVars("JETSTREAM_FAILED_REPO_RETRY_INTERVAL"),
				Value:   jetstreamd.DefaultFailedRepoRetryInterval,
			},
			// hypercerts: Ported from upstream 3b2e5b2 (TECH-1011).
			&cli.DurationFlag{
				Name:    "resync-interval",
				Usage:   "Minimum time between full-repo resyncs of any one DID, including across repair-note deletion/recreation (durable last-attempt record), and floors repair retry backoff unless --unlimited-resyncs is set. Each resync re-archives the whole repo. 0 uses the production default.",
				Sources: cli.EnvVars("JETSTREAM_RESYNC_INTERVAL"),
				Value:   jetstreamd.DefaultResyncInterval,
			},
			// hypercerts: Durable repair pipeline limits (TECH-1171).
			&cli.IntFlag{
				Name:    "repair-max-active-jobs",
				Usage:   "Maximum durable per-DID repair jobs active at once. 0 uses the production default.",
				Sources: cli.EnvVars("JETSTREAM_REPAIR_MAX_ACTIVE_JOBS"),
				Value:   repair.DefaultMaxActiveJobs,
			},
			&cli.Int64Flag{
				Name:    "repair-max-stage-bytes",
				Usage:   "Global durable repair stage byte budget (and per-job cap). 0 uses the production default.",
				Sources: cli.EnvVars("JETSTREAM_REPAIR_MAX_STAGE_BYTES"),
				Value:   repair.DefaultMaxStageBytes,
			},
			&cli.IntFlag{
				Name:    "repair-max-inbox-rows",
				Usage:   "Per-DID durable gated inbox row budget. 0 uses the production default.",
				Sources: cli.EnvVars("JETSTREAM_REPAIR_MAX_INBOX_ROWS"),
				Value:   repair.DefaultMaxInboxRows,
			},
			&cli.Int64Flag{
				Name:    "repair-max-inbox-bytes",
				Usage:   "Per-DID durable gated inbox byte budget. 0 uses the production default.",
				Sources: cli.EnvVars("JETSTREAM_REPAIR_MAX_INBOX_BYTES"),
				Value:   repair.DefaultMaxInboxBytes,
			},
			&cli.IntFlag{
				Name:    "repair-chunk-rows",
				Usage:   "Replacement rows published per bounded chunk between live writes. 0 uses the production default.",
				Sources: cli.EnvVars("JETSTREAM_REPAIR_CHUNK_ROWS"),
				Value:   repair.DefaultChunkRows,
			},
			&cli.IntFlag{
				Name:    "resync-workers",
				Usage:   "Repair fetch worker pool size when collection selection is on. 0 uses the default (4); max 32. Lower values use less memory. With selection off, atmos keeps its fixed 32 async resync workers.",
				Sources: cli.EnvVars("JETSTREAM_RESYNC_WORKERS"),
				Value:   jetstreamd.DefaultResyncWorkers,
			},
			&cli.DurationFlag{
				Name:    "resync-timeout",
				Usage:   "Wall-clock timeout for one coordinator-mode full-repo repair fetch (selection-off keeps atmos's 5m default). 0 uses the production default (2m); range 1s..10m.",
				Sources: cli.EnvVars("JETSTREAM_RESYNC_TIMEOUT"),
				Value:   jetstreamd.DefaultResyncTimeout,
			},
			&cli.IntFlag{
				Name:    "failed-repo-retry-workers",
				Usage:   "Global worker count for steady-state failed-repo retry. 0 uses the production default.",
				Sources: cli.EnvVars("JETSTREAM_FAILED_REPO_RETRY_WORKERS"),
				Value:   jetstreamd.DefaultFailedRepoRetryWorkers,
			},
			&cli.IntFlag{
				Name:    "failed-repo-retry-host-workers",
				Usage:   "Maximum concurrent failed-repo retry requests per known PDS host. 0 uses the production default.",
				Sources: cli.EnvVars("JETSTREAM_FAILED_REPO_RETRY_HOST_WORKERS"),
				Value:   jetstreamd.DefaultFailedRepoRetryHostWorkers,
			},
			&cli.DurationFlag{
				Name:    "failed-repo-retry-max-delay",
				Usage:   "Maximum per-repo failed-repo retry backoff delay.",
				Sources: cli.EnvVars("JETSTREAM_FAILED_REPO_RETRY_MAX_DELAY"),
				Value:   jetstreamd.DefaultFailedRepoRetryMaxDelay,
			},
			&cli.BoolFlag{
				Name:    "disable-repo-action-rate-limits",
				Usage:   "Disable per-source-IP rate limits for expensive status-page repo actions such as repo verification.",
				Sources: cli.EnvVars("JETSTREAM_DISABLE_REPO_ACTION_RATE_LIMITS"),
				Value:   false,
			},
			&cli.DurationFlag{
				Name:    "cursor-lookback",
				Usage:   "Maximum age for ?cursor= replay. Cursors older than this are clamped to the floor. 0 disables cursor lookback (cursor query parameter resolves to live tip).",
				Sources: cli.EnvVars("JETSTREAM_CURSOR_LOOKBACK"),
				Value:   36 * time.Hour,
			},
			&cli.DurationFlag{
				Name: "segment-cache-max-age",
				Usage: "Cache-Control max-age for XRPC segment downloads. 0 requires caches to revalidate every request. " +
					"End-to-end deletion-compliance latency is the compaction watermark lag plus this value, so keep it " +
					"well under --compaction-interval (or wire a CDN purge into the post-rewrite hook).",
				Sources: cli.EnvVars("JETSTREAM_SEGMENT_CACHE_MAX_AGE"),
				Value:   0,
			},
			&cli.IntFlag{
				Name:    "plan-max-dids",
				Usage:   "Maximum distinct DIDs accepted by planSnapshot. 0 disables non-empty DID filters.",
				Sources: cli.EnvVars("JETSTREAM_PLAN_MAX_DIDS"),
				Value:   xrpcapi.DefaultPlanMaxDIDs,
			},
			&cli.IntFlag{
				Name:    "plan-max-collections",
				Usage:   "Maximum distinct collections accepted by planSnapshot. 0 disables non-empty collection filters.",
				Sources: cli.EnvVars("JETSTREAM_PLAN_MAX_COLLECTIONS"),
				Value:   xrpcapi.DefaultPlanMaxCollections,
			},
			&cli.IntFlag{
				Name:    "plan-max-entries",
				Usage:   "Maximum response work entries a single planSnapshot page may contain. When matched work exceeds it the plan is truncated at a work-unit boundary and the caller paginates via plannedThroughSeq. 0 disables pagination (one unbounded page).",
				Sources: cli.EnvVars("JETSTREAM_PLAN_MAX_ENTRIES"),
				Value:   xrpcapi.DefaultPlanMaxEntries,
			},
			&cli.FloatFlag{
				Name:    "plan-whole-segment-threshold",
				Usage:   "Selected-block density at or above which planSnapshot returns a whole segment instead of block ranges.",
				Sources: cli.EnvVars("JETSTREAM_PLAN_WHOLE_SEGMENT_THRESHOLD"),
				Value:   xrpcapi.DefaultPlanWholeSegmentThreshold,
			},
			&cli.IntFlag{
				Name:    "subscribe-read-log-retention-bytes",
				Usage:   "Byte budget of the writer readable log retained for /subscribe clients.",
				Sources: cli.EnvVars("JETSTREAM_SUBSCRIBE_READ_LOG_RETENTION_BYTES"),
				Value:   256 << 20,
			},
			&cli.IntFlag{
				Name:    "subscribe-block-cache-bytes",
				Usage:   "Decoded-byte budget of the shared cold-path block cache (sealed + flushed blocks).",
				Sources: cli.EnvVars("JETSTREAM_SUBSCRIBE_BLOCK_CACHE_BYTES"),
				Value:   64 << 20,
			},
			&cli.IntFlag{
				Name:    "subscribe-read-batch",
				Usage:   "Max events returned per ReadFrom call to a /subscribe client.",
				Sources: cli.EnvVars("JETSTREAM_SUBSCRIBE_READ_BATCH"),
				Value:   1024,
			},
			&cli.DurationFlag{
				Name:    "subscribe-slow-window",
				Usage:   "Sustained window over which an adversarially-slow /subscribe client is judged before being dropped.",
				Sources: cli.EnvVars("JETSTREAM_SUBSCRIBE_SLOW_WINDOW"),
				Value:   60 * time.Second,
			},
			&cli.FloatFlag{
				Name:    "subscribe-slow-min-rate",
				Usage:   "Events/sec floor below which a far-behind /subscribe client is considered adversarially slow.",
				Sources: cli.EnvVars("JETSTREAM_SUBSCRIBE_SLOW_MIN_RATE"),
				Value:   5,
			},
			// hypercerts: Size the upstream verify queue and pace catch-up reads
			// so a restart backlog cannot overflow it (TECH-883).
			&cli.IntFlag{
				Name: "live-verify-parallelism",
				Usage: "Upstream verification workers. Each DID's verify queue holds twice this many events; " +
					"events beyond it are dropped and repaired by repository recovery. 1 gives strict ordering with full backpressure.",
				Sources: cli.EnvVars("JETSTREAM_LIVE_VERIFY_PARALLELISM"),
				Value:   jetstreamd.DefaultLiveVerifyParallelism,
			},
			&cli.FloatFlag{
				Name:    "live-upstream-read-rate",
				Usage:   "Maximum upstream subscribeRepos frames read per second, so catch-up cannot outrun verification. 0 disables pacing.",
				Sources: cli.EnvVars("JETSTREAM_LIVE_UPSTREAM_READ_RATE"),
				Value:   jetstreamd.DefaultLiveUpstreamReadRate,
			},
			&cli.IntFlag{
				Name:    "live-upstream-read-burst",
				Usage:   "Upstream frames that may be read without waiting for pacing. 0 uses --live-verify-parallelism.",
				Sources: cli.EnvVars("JETSTREAM_LIVE_UPSTREAM_READ_BURST"),
				Value:   0,
			},
			&cli.IntFlag{
				Name:    "cursor-block-index-cache-size",
				Usage:   "Deprecated compatibility no-op: sealed segment metadata is always resident in the manifest.",
				Sources: cli.EnvVars("JETSTREAM_CURSOR_BLOCK_INDEX_CACHE_SIZE"),
				Value:   32,
			},
			&cli.DurationFlag{
				Name:    "compaction-interval",
				Usage:   "Interval between steady-state delete/update compaction passes. 0 disables compaction, including the merge-tail pass.",
				Sources: cli.EnvVars("JETSTREAM_COMPACTION_INTERVAL"),
				Value:   4 * time.Hour,
			},
			&cli.IntFlag{
				Name:    "compaction-tombstone-cap",
				Usage:   "Maximum tombstone entries retained before an early compaction pass is triggered.",
				Sources: cli.EnvVars("JETSTREAM_COMPACTION_TOMBSTONE_CAP"),
				Value:   32_000_000,
			},
			&cli.IntFlag{
				Name:    "compaction-rewrite-workers",
				Usage:   "Maximum sealed segments rewritten concurrently during compaction. 0 uses min(NumCPU, 8).",
				Sources: cli.EnvVars("JETSTREAM_COMPACTION_REWRITE_WORKERS"),
				Value:   0,
			},
			&cli.StringFlag{
				Name:    "timestamp-import-token",
				Usage:   "Bearer token gating the timestamp-import XRPC endpoints. Empty (default) disables import: the endpoints always return 401. Front the endpoint with TLS (terminated by your proxy); the token is a bearer secret.",
				Sources: cli.EnvVars("JETSTREAM_TIMESTAMP_IMPORT_TOKEN"),
				Value:   "",
			},
			&cli.StringFlag{
				Name:    "timestamp-import-dir",
				Usage:   "Directory the timestamp-import endpoint may read staged CSVs from. Submitted paths are confined here (.. and symlink escapes rejected). Empty uses <data-dir>/imports.",
				Sources: cli.EnvVars("JETSTREAM_TIMESTAMP_IMPORT_DIR"),
				Value:   "",
			},
		},
		Action: runServe,
	}
}

func readControlTokenFile(path, name string) (string, error) {
	if path == "" {
		return "", nil
	}
	file, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("cannot open %s token file", name)
	}
	defer file.Close()
	contents, err := io.ReadAll(io.LimitReader(file, 4097))
	if err != nil || len(contents) > 4096 {
		return "", fmt.Errorf("cannot read bounded %s token file", name)
	}
	token := strings.TrimSpace(string(contents))
	if len(token) < 32 {
		return "", fmt.Errorf("%s token must contain at least 32 bytes", name)
	}
	return token, nil
}

func serveOptionsFromCommand(cmd *cli.Command) (jetstreamd.Options, error) {
	// hypercerts: Read bounded secrets without printing their contents on errors.
	controlToken, err := readControlTokenFile(cmd.String("control-token-file"), "control")
	if err != nil {
		return jetstreamd.Options{}, err
	}
	relayControlToken, err := readControlTokenFile(cmd.String("relay-control-token-file"), "relay control")
	if err != nil {
		return jetstreamd.Options{}, err
	}
	backfillRepos, err := parseBackfillRepos(cmd.String("backfill-repos"))
	if err != nil {
		return jetstreamd.Options{}, err
	}
	maxBackfillRepos := cmd.Int("max-backfill-repos")
	if len(backfillRepos) > 0 && maxBackfillRepos > 0 {
		return jetstreamd.Options{}, fmt.Errorf("serve: --backfill-repos cannot be combined with --max-backfill-repos")
	}

	// hypercerts: Bound per-job PDS concurrency before any job can start.
	pdsJobRepoWorkers := cmd.Int("pds-job-repo-workers")
	if pdsJobRepoWorkers < 1 || pdsJobRepoWorkers > jetstreamd.MaxPDSJobRepoWorkers {
		return jetstreamd.Options{}, fmt.Errorf("serve: --pds-job-repo-workers must be between 1 and %d", jetstreamd.MaxPDSJobRepoWorkers)
	}

	skipMergeDiscovery := cmd.Bool("skip-merge-discovery")
	if maxBackfillRepos > 0 || len(backfillRepos) > 0 {
		skipMergeDiscovery = true
	}
	// hypercerts: Only initial policy defaults are seeded; durable policy always wins.
	initialCollections := cmd.StringSlice("collections")
	if !cmd.IsSet("collections") && !cmd.Bool("disable-collection-seed") {
		initialCollections = selection.DefaultCollections()
	} else if len(initialCollections) == 1 && initialCollections[0] == "" {
		initialCollections = nil // Explicit --collections= opts out without an invalid empty NSID.
	}

	return jetstreamd.Options{
		ControlToken:           controlToken,
		ArchiveKeyAuthEnabled:  cmd.Bool("archive-key-auth-enabled"),
		PublicAddr:             cmd.String("addr"),
		DebugAddr:              cmd.String("debug-addr"),
		EnablePprof:            cmd.Bool("enable-pprof"),
		AcceptancePrivateHosts: cmd.Bool("acceptance-private-hosts"),
		DataDir:                cmd.String("data-dir"),
		// hypercerts: Production serve always enforces the durable collection policy.
		CollectionSelection:            true,
		RequirePolicyAdoption:          true,
		InitialPDSSources:              cmd.StringSlice("pds-sources"),
		PDSJobRepoWorkers:              pdsJobRepoWorkers, // hypercerts: validated per-job direct-PDS repository concurrency.
		InitialCollections:             initialCollections,
		RelayURL:                       cmd.String("relay-url"),
		RelayControlURL:                cmd.String("relay-control-url"),
		RelayControlToken:              relayControlToken,
		PLCURL:                         cmd.String("plc-url"),
		OTelServiceName:                cmd.String("otel-service-name"),
		LogLevel:                       cmd.String("log-level"),
		LogFormat:                      cmd.String("log-format"),
		LogOutput:                      os.Stderr,
		ShutdownTimeout:                cmd.Duration("shutdown-timeout"),
		ClientDrainTimeout:             cmd.Duration("client-drain-timeout"),
		MaxBackfillRepos:               maxBackfillRepos,
		BackfillWorkers:                cmd.Int("backfill-workers"),
		BackfillGlobalDownloads:        cmd.Int("backfill-global-downloads"),
		BackfillHostWorkers:            cmd.Int("backfill-host-workers-max"),
		BackfillMaxActiveHosts:         cmd.Int("backfill-max-active-hosts"),
		BackfillMaxHosts:               cmd.Int("backfill-max-hosts"),
		BackfillBatchSize:              cmd.Int("backfill-batch-size"),
		BackfillAsyncFlushWorkers:      cmd.Int("backfill-async-flush-workers"),
		BackfillRepos:                  backfillRepos,
		SkipMergeDiscovery:             skipMergeDiscovery,
		FailedRepoRetryInterval:        cmd.Duration("failed-repo-retry-interval"),
		ResyncInterval:                 cmd.Duration("resync-interval"),     // hypercerts: TECH-1011
		ResyncWorkers:                  cmd.Int("resync-workers"),           // hypercerts: TECH-1171
		ResyncTimeout:                  cmd.Duration("resync-timeout"),      // hypercerts: TECH-1171
		RepairMaxActiveJobs:            cmd.Int("repair-max-active-jobs"),   // hypercerts: TECH-1171
		RepairMaxStageBytes:            cmd.Int64("repair-max-stage-bytes"), // hypercerts: TECH-1171
		RepairMaxInboxRows:             cmd.Int("repair-max-inbox-rows"),    // hypercerts: TECH-1171
		RepairMaxInboxBytes:            cmd.Int64("repair-max-inbox-bytes"), // hypercerts: TECH-1171
		RepairChunkRows:                cmd.Int("repair-chunk-rows"),        // hypercerts: TECH-1171
		FailedRepoRetryWorkers:         cmd.Int("failed-repo-retry-workers"),
		FailedRepoRetryHostWorkers:     cmd.Int("failed-repo-retry-host-workers"),
		FailedRepoRetryMaxDelay:        cmd.Duration("failed-repo-retry-max-delay"),
		DisableRepoActionRateLimits:    cmd.Bool("disable-repo-action-rate-limits"),
		CursorLookback:                 cmd.Duration("cursor-lookback"),
		SegmentCacheMaxAge:             cmd.Duration("segment-cache-max-age"),
		PlanMaxDIDs:                    cmd.Int("plan-max-dids"),
		PlanMaxCollections:             cmd.Int("plan-max-collections"),
		PlanMaxEntries:                 cmd.Int("plan-max-entries"),
		PlanWholeSegmentThreshold:      cmd.Float("plan-whole-segment-threshold"),
		SubscribeReadLogRetentionBytes: cmd.Int("subscribe-read-log-retention-bytes"),
		SubscribeBlockCacheBytes:       cmd.Int("subscribe-block-cache-bytes"),
		SubscribeReadBatch:             cmd.Int("subscribe-read-batch"),
		SubscribeSlowWindow:            cmd.Duration("subscribe-slow-window"),
		SubscribeSlowMinRate:           cmd.Float("subscribe-slow-min-rate"),
		LiveVerifyParallelism:          cmd.Int("live-verify-parallelism"),
		LiveUpstreamReadRate:           cmd.Float("live-upstream-read-rate"),
		LiveUpstreamReadBurst:          cmd.Int("live-upstream-read-burst"),
		CursorBlockIndexCacheSize:      cmd.Int("cursor-block-index-cache-size"),
		CompactionInterval:             cmd.Duration("compaction-interval"),
		CompactionTombstoneCap:         cmd.Int("compaction-tombstone-cap"),
		CompactionRewriteWorkers:       cmd.Int("compaction-rewrite-workers"),
		TimestampImportToken:           cmd.String("timestamp-import-token"),
		TimestampImportDir:             cmd.String("timestamp-import-dir"),
	}, nil
}

func parseBackfillRepos(raw string) ([]atmos.DID, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	out := make([]atmos.DID, 0, len(parts))
	seen := make(map[atmos.DID]struct{}, len(parts))
	for i, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" {
			return nil, fmt.Errorf("serve: --backfill-repos contains empty entry at position %d", i+1)
		}
		did, err := atmos.ParseDID(trimmed)
		if err != nil {
			return nil, fmt.Errorf("serve: --backfill-repos entry %d: %w", i+1, err)
		}
		if _, ok := seen[did]; ok {
			return nil, fmt.Errorf("serve: --backfill-repos duplicate DID %s", did)
		}
		seen[did] = struct{}{}
		out = append(out, did)
	}
	return out, nil
}

func runServe(ctx context.Context, cmd *cli.Command) error {
	runCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	opts, err := serveOptionsFromCommand(cmd)
	if err != nil {
		return err
	}
	rt, err := jetstreamd.Build(runCtx, opts)
	if err != nil {
		return err
	}
	runErr := rt.Run(runCtx)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cmd.Duration("shutdown-timeout"))
	defer cancel()
	// Run suppresses caller-driven cancellation to nil, so on a clean signal
	// shutdown Close's error (e.g. a failed import drain) is the only failure
	// signal left — it must reach the exit status, not be swallowed.
	closeErr := rt.Close(shutdownCtx)
	if runErr != nil {
		return runErr
	}
	return closeErr
}

func rejectUnknownJetstreamEnvVars(root *cli.Command, environ []string) error {
	unknown := unknownJetstreamEnvVars(root, environ)
	switch len(unknown) {
	case 0:
		return nil
	case 1:
		return fmt.Errorf("unrecognized %s environment variable %s", jetstreamEnvPrefix, unknown[0])
	default:
		return fmt.Errorf("unrecognized %s environment variables: %s", jetstreamEnvPrefix, strings.Join(unknown, ", "))
	}
}

func unknownJetstreamEnvVars(root *cli.Command, environ []string) []string {
	known := knownEnvVars(root)
	seen := make(map[string]struct{})
	var unknown []string
	for _, entry := range environ {
		key, _, _ := strings.Cut(entry, "=")
		if !strings.HasPrefix(key, jetstreamEnvPrefix) {
			continue
		}
		if hasAnyPrefix(key, knownForeignJetstreamEnvPrefixes) {
			continue
		}
		if _, ok := known[key]; ok {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		unknown = append(unknown, key)
	}
	sort.Strings(unknown)
	return unknown
}

func hasAnyPrefix(key string, prefixes []string) bool {
	for _, prefix := range prefixes {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

func knownEnvVars(root *cli.Command) map[string]struct{} {
	out := make(map[string]struct{})
	walkCommands(root, func(cmd *cli.Command) {
		for _, flag := range cmd.Flags {
			docFlag, ok := flag.(cli.DocGenerationFlag)
			if !ok {
				continue
			}
			for _, key := range docFlag.GetEnvVars() {
				out[key] = struct{}{}
			}
		}
	})
	return out
}

func walkCommands(cmd *cli.Command, visit func(*cli.Command)) {
	visit(cmd)
	for _, sub := range cmd.Commands {
		walkCommands(sub, visit)
	}
}
