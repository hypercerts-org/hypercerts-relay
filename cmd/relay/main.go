package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "net/http/pprof"

	_ "github.com/joho/godotenv/autoload"
	_ "go.uber.org/automaxprocs"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/cmd/relay/relay"
	"github.com/bluesky-social/indigo/cmd/relay/stream/eventmgr"
	"github.com/bluesky-social/indigo/cmd/relay/stream/persist/diskpersist"
	"github.com/bluesky-social/indigo/hypercerts/version"
	"github.com/bluesky-social/indigo/util/cliutil"
	"github.com/bluesky-social/indigo/util/ssrf"
	"github.com/urfave/cli/v3"
	"golang.org/x/time/rate"
	"gorm.io/plugin/opentelemetry/tracing"
)

func main() {
	if err := run(os.Args); err != nil {
		slog.Error("exiting process", "err", err.Error())
		os.Exit(-1)
	}
}

const shutdownErrorMessage = "error during shutdown"

// hypercerts: bounds shutdown after a failure, so a hung cleanup cannot keep a
// dead relay alive and unrestarted.
const failureExitTimeout = 30 * time.Second

// awaitRelayStop blocks until the relay has to stop. It returns nil for an
// operator signal and an error for a failure, so that the process exits non-zero
// and a restart-on-failure supervisor starts it again.
func awaitRelayStop(signals <-chan os.Signal, svcErr, admissionErr <-chan error, logger *slog.Logger) error {
	select {
	case <-signals:
		logger.Info("received shutdown signal")
	case err := <-svcErr:
		// hypercerts: upstream logs this and exits 0. svc.Shutdown does not close
		// the HTTP server, so anything received here is an unplanned stop.
		if err != nil {
			logger.Error("error during startup", "err", err)
			return fmt.Errorf("relay API server stopped unexpectedly (it could not listen or serve); shutting down and exiting non-zero so the supervisor can restart the relay: %w", err)
		}
	case err := <-admissionErr:
		logger.Error("lost single-process rate admission; stopping source reads", "err", err)
		// hypercerts: ErrRateAdmissionHeld also covers our own expired lease.
		return fmt.Errorf("lost single-process rate admission (the lease expired, is held by another relay process, or could not be renewed); shutting down and exiting non-zero so the supervisor can restart the relay, which must reacquire the lease: %w", err)
	}
	return nil
}

func monitorRateAdmission(ctx context.Context, renew func(context.Context) error, ttl time.Duration, lost func(error), logger *slog.Logger) {
	ticker := time.NewTicker(ttl / 3)
	defer ticker.Stop()

	// hypercerts: a renewal can hang in the pool or driver despite ctx, so loss
	// is also reported from a timer that does not depend on renew returning.
	// lost must not block and may be called more than once.
	expiry := time.AfterFunc(ttl, func() {
		if ctx.Err() == nil {
			lost(fmt.Errorf("no successful rate admission renewal within %s (the database call may be hung; check database health): %w", ttl, context.DeadlineExceeded))
		}
	})
	defer expiry.Stop()
	// The defer above cannot run while renew is blocked.
	defer context.AfterFunc(ctx, func() { expiry.Stop() })()

	failures := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// hypercerts: the lease deadline counts from when renewal started.
			start := time.Now()
			err := renew(ctx)
			if ctx.Err() != nil {
				return
			}
			if err == nil {
				failures = 0
				expiry.Reset(time.Until(start.Add(ttl)))
				continue
			}
			if errors.Is(err, relay.ErrRateAdmissionHeld) {
				lost(err)
				return
			}
			failures++
			logger.Warn("renewing rate admission failed", "err", err, "failures", failures)
			if failures >= 2 {
				lost(err)
				return
			}
		}
	}
}

func logShutdownErrors(errs []error, logger *slog.Logger) {
	for _, err := range errs {
		logger.Error(shutdownErrorMessage, "err", err)
	}
}

func run(args []string) error {

	app := cli.Command{
		Name:    "relay",
		Usage:   "atproto relay daemon",
		Version: version.Version,
	}
	app.Flags = []cli.Flag{
		&cli.StringSliceFlag{
			Name:    "admin-password",
			Usage:   "secret password/token for accessing admin endpoints (multiple values allowed)",
			Sources: cli.EnvVars("RELAY_ADMIN_PASSWORD", "RELAY_ADMIN_KEY"),
		},
		&cli.StringFlag{
			Name:    "plc-host",
			Usage:   "method, hostname, and port of PLC registry",
			Value:   "https://plc.directory",
			Sources: cli.EnvVars("RELAY_PLC_HOST", "ATP_PLC_HOST"),
		},
		&cli.StringFlag{
			Name:    "log-level",
			Usage:   "log verbosity level (eg: warn, info, debug)",
			Sources: cli.EnvVars("RELAY_LOG_LEVEL", "GO_LOG_LEVEL", "LOG_LEVEL"),
		},
	}
	app.Commands = []*cli.Command{
		&cli.Command{
			Name:   "serve",
			Usage:  "run the relay daemon",
			Action: runRelay,
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:    "db-url",
					Usage:   "database connection string for relay database",
					Value:   "sqlite://data/relay/relay.sqlite",
					Sources: cli.EnvVars("DATABASE_URL"),
				},
				&cli.IntFlag{
					Name:    "max-db-conn",
					Usage:   "limit on size of database connection pool",
					Sources: cli.EnvVars("MAX_DB_CONNECTIONS", "MAX_METADB_CONNECTIONS"),
					Value:   40,
				},
				&cli.StringFlag{
					Name:    "jetstream-control-url",
					Usage:   "private Jetstream control API base URL",
					Sources: cli.EnvVars("JETSTREAM_CONTROL_URL"),
				},
				&cli.StringFlag{
					Name:    "jetstream-control-token",
					Usage:   "private Jetstream control API bearer token",
					Sources: cli.EnvVars("JETSTREAM_CONTROL_TOKEN"),
				},
				&cli.StringFlag{
					Name:    "bind",
					Usage:   "IP or address, and port, to listen on for HTTP APIs (including firehose)",
					Value:   ":2470",
					Sources: cli.EnvVars("RELAY_API_BIND", "RELAY_API_LISTEN"),
				},
				&cli.StringFlag{
					Name:    "persist-dir",
					Usage:   "local folder to store firehose playback files",
					Value:   "data/relay/persist",
					Sources: cli.EnvVars("RELAY_PERSIST_DIR", "RELAY_PERSISTER_DIR"),
				},
				&cli.DurationFlag{
					Name:    "replay-window",
					Usage:   "retention duration for firehose playback",
					Sources: cli.EnvVars("RELAY_REPLAY_WINDOW", "RELAY_EVENT_PLAYBACK_TTL"),
					Value:   72 * time.Hour,
				},
				&cli.IntFlag{
					Name:    "host-concurrency",
					Usage:   "number of concurrent worker routines per upstream host",
					Sources: cli.EnvVars("RELAY_HOST_CONCURRENCY", "RELAY_CONCURRENCY_PER_PDS"),
					Value:   40,
				},
				&cli.Int64Flag{
					Name:    "default-account-limit",
					Value:   100,
					Usage:   "max number of active accounts for new upstream hosts",
					Sources: cli.EnvVars("RELAY_DEFAULT_ACCOUNT_LIMIT", "RELAY_DEFAULT_REPO_LIMIT"),
				},
				&cli.Int64Flag{
					Name:    "new-hosts-per-day-limit",
					Value:   50,
					Usage:   "max number of new upstream hosts subscribed per day via public requestCrawl",
					Sources: cli.EnvVars("RELAY_NEW_HOSTS_PER_DAY_LIMIT"),
				},
				&cli.IntFlag{
					Name:    "ident-cache-size",
					Value:   5_000_000,
					Usage:   "size of in-process identity cache (eg, DID docs)",
					Sources: cli.EnvVars("RELAY_IDENT_CACHE_SIZE", "RELAY_DID_CACHE_SIZE"),
				},
				&cli.BoolFlag{
					Name:    "disable-request-crawl",
					Usage:   "don't process public (un-authenticated) com.atproto.sync.requestCrawl",
					Sources: cli.EnvVars("RELAY_DISABLE_REQUEST_CRAWL"),
				},
				&cli.BoolFlag{
					Name:    "allow-insecure-hosts",
					Usage:   "deprecated and disabled: PDS sources require HTTPS",
					Sources: cli.EnvVars("RELAY_ALLOW_INSECURE_HOSTS"),
				},
				&cli.BoolFlag{
					Name:    "lenient-sync-validation",
					Usage:   "when messages fail atproto 'Sync 1.1' validation, just log, don't drop",
					Sources: cli.EnvVars("RELAY_LENIENT_SYNC_VALIDATION"),
				},
				&cli.Int64Flag{
					Name:    "initial-seq-number",
					Usage:   "output firehose seq will be greater or equal than this number (will jump ahead if needed)",
					Value:   1,
					Sources: cli.EnvVars("RELAY_INITIAL_SEQ_NUMBER"),
				},
				&cli.StringSliceFlag{
					Name:    "sibling-relays",
					Usage:   "servers (eg https://example.com) to forward admin state changes to; multiple allowed",
					Sources: cli.EnvVars("RELAY_SIBLING_RELAYS"),
				},
				&cli.StringSliceFlag{
					Name:    "trusted-domains",
					Usage:   "domain names which mark trusted hosts; use wildcard prefix to match suffixes",
					Value:   []string{"*.host.bsky.network"},
					Sources: cli.EnvVars("RELAY_TRUSTED_DOMAINS"),
				},
				&cli.StringFlag{
					Name:    "env",
					Value:   "dev",
					Sources: cli.EnvVars("ENVIRONMENT"),
					Usage:   "declared hosting environment (prod, qa, etc); used in metrics",
				},
				&cli.Float64Flag{
					Name:    "account-limit-alert-threshold",
					Value:   0.80,
					Sources: cli.EnvVars("RELAY_ACCOUNT_LIMIT_ALERT_THRESHOLD"),
					Usage:   "fraction of a PDS repo limit that triggers an alert",
				},
				&cli.DurationFlag{
					Name:    "account-limit-alert-interval",
					Value:   5 * time.Minute,
					Sources: cli.EnvVars("RELAY_ACCOUNT_LIMIT_ALERT_INTERVAL"),
					Usage:   "how often to check for PDS hosts approaching their repo limits",
				},
				&cli.DurationFlag{
					Name:    "account-limit-alert-repeat-interval",
					Value:   6 * time.Hour,
					Sources: cli.EnvVars("RELAY_ACCOUNT_LIMIT_ALERT_REPEAT_INTERVAL"),
					Usage:   "minimum interval between repeated alerts for a PDS host that remains over the alert threshold",
				},
				&cli.StringFlag{
					Name:    "account-limit-alert-dashboard-url",
					Sources: cli.EnvVars("RELAY_ACCOUNT_LIMIT_ALERT_DASHBOARD_URL", "RELAY_ALERT_DASHBOARD_URL"),
					Usage:   "optional absolute URL to include as a relay dashboard button in account-limit alerts",
				},
				&cli.StringFlag{
					Name:    "slack-alert-channel",
					Sources: cli.EnvVars("RELAY_SLACK_ALERT_CHANNEL", "RELAY_ALERT_SLACK_CHANNEL"),
					Usage:   "Slack channel ID or name for PDS repo-limit alerts",
				},
				&cli.StringFlag{
					Name:    "slack-alert-token",
					Sources: cli.EnvVars("RELAY_SLACK_ALERT_TOKEN", "RELAY_ALERT_SLACK_TOKEN"),
					Usage:   "Slack bot token for PDS repo-limit alerts; environment variables are recommended",
				},
				&cli.BoolFlag{
					Name: "enable-db-tracing",
				},
				&cli.BoolFlag{
					Name: "enable-jaeger-tracing",
				},
				&cli.BoolFlag{
					Name: "enable-otel-tracing",
				},
				&cli.StringFlag{
					Name:    "metrics-listen",
					Usage:   "IP or address, and port, to listen on for prometheus metrics",
					Value:   ":2471",
					Sources: cli.EnvVars("RELAY_METRICS_LISTEN"),
				},
				&cli.StringFlag{
					Name:    "otel-exporter-otlp-endpoint",
					Value:   "http://localhost:4328",
					Sources: cli.EnvVars("OTEL_EXPORTER_OTLP_ENDPOINT"),
				},
			},
		},
		// additional commands defined in pull.go
		cmdPullHosts,
	}
	return app.Run(context.Background(), args)

}

func configLogger(cmd *cli.Command, writer io.Writer) *slog.Logger {
	var level slog.Level
	switch strings.ToLower(cmd.String("log-level")) {
	case "error":
		level = slog.LevelError
	case "warn":
		level = slog.LevelWarn
	case "info":
		level = slog.LevelInfo
	case "debug":
		level = slog.LevelDebug
	default:
		level = slog.LevelInfo
	}
	logger := slog.New(slog.NewJSONHandler(writer, &slog.HandlerOptions{
		Level: level,
	}))
	slog.SetDefault(logger)
	return logger
}

func safeDatabaseURLForLog(dburl string) string {
	if strings.HasPrefix(dburl, "sqlite://") || strings.HasPrefix(dburl, "sqlite=") {
		return dburl
	}
	if strings.HasPrefix(dburl, "postgres=") {
		return "postgres=<redacted>"
	}

	u, err := url.Parse(dburl)
	if err != nil || u.Scheme == "" {
		return "<redacted>"
	}
	if u.User != nil {
		username := u.User.Username()
		if username == "" {
			u.User = url.UserPassword("xxxxx", "xxxxx")
		} else {
			u.User = url.UserPassword(username, "xxxxx")
		}
	}
	if u.RawQuery != "" {
		q := u.Query()
		for k := range q {
			lowerKey := strings.ToLower(k)
			if strings.Contains(lowerKey, "pass") || strings.Contains(lowerKey, "token") || strings.Contains(lowerKey, "secret") {
				q.Set(k, "xxxxx")
			}
		}
		u.RawQuery = q.Encode()
	}
	return u.String()
}

func configureAccountLimitAlertMonitor(cmd *cli.Command, logger *slog.Logger, r *relay.Relay, sentCallback func(context.Context, AccountLimitAlertSentState)) (*AccountLimitAlertMonitor, error) {
	slackToken := strings.TrimSpace(cmd.String("slack-alert-token"))
	slackChannel := strings.TrimSpace(cmd.String("slack-alert-channel"))
	if slackToken == "" && slackChannel == "" {
		return nil, nil
	}
	if slackToken == "" || slackChannel == "" {
		return nil, fmt.Errorf("both slack alert token and slack alert channel are required when relay account-limit alerting is configured")
	}

	alerter, err := NewSlackAlerter(slackToken, slackChannel)
	if err != nil {
		return nil, err
	}
	config := DefaultAccountLimitAlertMonitorConfig()
	config.Threshold = cmd.Float64("account-limit-alert-threshold")
	config.CheckInterval = cmd.Duration("account-limit-alert-interval")
	config.RepeatInterval = cmd.Duration("account-limit-alert-repeat-interval")
	config.Environment = cmd.String("env")
	config.DashboardURL = strings.TrimSpace(cmd.String("account-limit-alert-dashboard-url"))
	config.SentCallback = sentCallback

	monitor, err := NewAccountLimitAlertMonitor(logger, r, alerter, config)
	if err != nil {
		return nil, err
	}
	return monitor, nil
}

func runRelay(ctx context.Context, cmd *cli.Command) error {
	logger := configLogger(cmd, os.Stdout)
	// hypercerts: Production PDS transport cannot be downgraded by legacy configuration.
	if cmd.Bool("allow-insecure-hosts") {
		return fmt.Errorf("allow-insecure-hosts is disabled: PDS sources require HTTPS")
	}

	// Trap SIGINT to trigger a shutdown.
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)

	dburl := cmd.String("db-url")
	maxConn := cmd.Int("max-db-conn")
	logger.Info("configuring database", "url", safeDatabaseURLForLog(dburl), "maxConn", maxConn)
	db, err := cliutil.SetupDatabase(dburl, maxConn)
	if err != nil {
		return err
	}

	// TODO: add shared external cache
	// hypercerts: did:web documents are fetched from operator-uncontrolled
	// hosts, sized by the document itself, and cached for 24h. A modest global
	// budget on those fetches bounds how fast unauthenticated resolution
	// (public getRepo, firehose events) can fill the identity cache. A request
	// over the budget is rejected immediately rather than queued, so callers
	// cannot accumulate behind the limiter, and the rejection is not cached.
	webDIDBudget := rate.NewLimiter(10, 30)
	baseDir := identity.BaseDirectory{
		SkipHandleVerification: true,
		SkipDNSDomainSuffixes:  []string{".bsky.social"},
		TryAuthoritativeDNS:    true,
		PLCURL:                 cmd.String("plc-host"),
		DIDWebLimitFunc: func(_ context.Context, _ string) error {
			if !webDIDBudget.Allow() {
				return identity.ErrDIDWebRateLimited
			}
			return nil
		},
		HTTPClient: http.Client{
			Timeout:   time.Second * 5,
			Transport: ssrf.PublicOnlyTransport(),
		},
		PLCClient: &http.Client{
			Timeout: time.Second * 10,
		},
		Resolver: net.Resolver{
			Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
				d := net.Dialer{Timeout: time.Second * 3}
				return d.DialContext(ctx, network, address)
			},
		},
	}
	dir := identity.NewCacheDirectory(&baseDir, cmd.Int("ident-cache-size"), time.Hour*24, time.Minute*2, time.Minute*5)

	persistDir := cmd.String("persist-dir")
	if err := os.MkdirAll(persistDir, os.ModePerm); err != nil {
		return err
	}
	persitConfig := diskpersist.DefaultDiskPersistOptions()
	persitConfig.Retention = cmd.Duration("replay-window")
	persitConfig.InitialSeq = cmd.Int64("initial-seq-number")
	if persitConfig.InitialSeq <= 0 {
		// belt-and-suspenders: the disk persister also checks this internally
		return fmt.Errorf("negative or zero initial sequence config: %d", persitConfig.InitialSeq)
	}
	logger.Info("setting up disk persister", "dir", persistDir, "replayWindow", persitConfig.Retention, "initialSeq", persitConfig.InitialSeq)
	persister, err := diskpersist.NewDiskPersistence(persistDir, "", db, persitConfig)
	if err != nil {
		return fmt.Errorf("setting up disk persister: %w", err)
	}

	relayConfig := relay.DefaultRelayConfig()
	relayConfig.JetstreamControlURL = cmd.String("jetstream-control-url")
	relayConfig.JetstreamControlToken = cmd.String("jetstream-control-token")
	if (relayConfig.JetstreamControlURL == "") != (relayConfig.JetstreamControlToken == "") {
		return errors.New("JETSTREAM_CONTROL_URL and JETSTREAM_CONTROL_TOKEN must be configured together")
	}
	relayConfig.UserAgent = fmt.Sprintf("indigo-relay/%s (atproto-relay)", version.Version)
	relayConfig.ConcurrencyPerHost = cmd.Int("host-concurrency")
	relayConfig.DefaultRepoLimit = cmd.Int64("default-account-limit")
	relayConfig.HostPerDayLimit = cmd.Int64("new-hosts-per-day-limit")
	relayConfig.TrustedDomains = cmd.StringSlice("trusted-domains")
	relayConfig.LenientSyncValidation = cmd.Bool("lenient-sync-validation")
	relayConfig.RequireRateAdmission = true

	svcConfig := DefaultServiceConfig()
	svcConfig.AllowInsecureHosts = cmd.Bool("allow-insecure-hosts")
	svcConfig.DisableRequestCrawl = cmd.Bool("disable-request-crawl")
	svcConfig.SiblingRelayHosts = cmd.StringSlice("sibling-relays")
	if len(svcConfig.SiblingRelayHosts) > 0 {
		logger.Info("sibling relay hosts configured for admin state forwarding", "servers", svcConfig.SiblingRelayHosts)
	}
	if cmd.IsSet("admin-password") {
		svcConfig.AdminPasswords = cmd.StringSlice("admin-password")
	} else {
		var rblob [10]byte
		_, _ = rand.Read(rblob[:])
		randPassword := base64.URLEncoding.EncodeToString(rblob[:])
		svcConfig.AdminPasswords = []string{randPassword}
		logger.Info("generated random admin password", "username", "admin", "password", randPassword)
	}

	evtman := eventmgr.NewEventManager(persister)

	logger.Info("constructing relay service")
	r, err := relay.NewRelay(db, evtman, dir, relayConfig)
	if err != nil {
		return err
	}
	// hypercerts: D04 selects one active Relay process rather than a distributed
	// limiter. Hold a renewable database lease before any source socket starts.
	const rateAdmissionTTL = 30 * time.Second
	rateAdmissionHolder := fmt.Sprintf("relay-%d-%d", os.Getpid(), time.Now().UnixNano())
	if err := r.AcquireRateAdmission(ctx, rateAdmissionHolder, rateAdmissionTTL); err != nil {
		return fmt.Errorf("acquiring single-process rate admission: %w", err)
	}
	defer func() {
		if err := r.ReleaseRateAdmission(context.Background(), rateAdmissionHolder); err != nil {
			logger.Warn("releasing rate admission", "err", err)
		}
	}()
	svc, err := NewService(r, svcConfig)
	if err != nil {
		return err
	}
	persister.SetUidSource(r)

	alertMonitor, err := configureAccountLimitAlertMonitor(cmd, logger, r, func(ctx context.Context, state AccountLimitAlertSentState) {
		go svc.ForwardSiblingAccountLimitAlertSent(ctx, state)
	})
	if err != nil {
		return err
	}
	alertCtx, cancelAlerts := context.WithCancel(ctx)
	alertDone := make(chan struct{})
	if alertMonitor != nil {
		logger.Info("starting PDS account-limit alert monitor", "threshold", cmd.Float64("account-limit-alert-threshold"), "interval", cmd.Duration("account-limit-alert-interval"), "repeatInterval", cmd.Duration("account-limit-alert-repeat-interval"), "slackChannel", cmd.String("slack-alert-channel"))
		go func() {
			defer close(alertDone)
			alertMonitor.Run(alertCtx)
		}()
	} else {
		close(alertDone)
	}
	var stopAlertsOnce sync.Once
	stopAlerts := func() {
		stopAlertsOnce.Do(func() {
			cancelAlerts()
			select {
			case <-alertDone:
			case <-time.After(5 * time.Second):
				logger.Warn("timed out waiting for account-limit alert monitor to stop")
			}
		})
	}
	defer stopAlerts()

	admissionCtx, cancelAdmission := context.WithCancel(ctx)
	defer cancelAdmission()
	admissionErr := make(chan error, 1)
	// hypercerts: one forced-exit timer for every failure, never stopped, so it
	// also covers hung startup work and the deferred cleanup.
	var forceExitOnce sync.Once
	forceExitAfterTimeout := func(cause error) {
		forceExitOnce.Do(func() {
			// A forced exit skips the release, so stop extending the lease or
			// the replacement process cannot acquire it.
			cancelAdmission()
			time.AfterFunc(failureExitTimeout, func() {
				logger.Error("relay did not stop after a failure; forcing exit so the supervisor can restart it", "timeout", failureExitTimeout, "err", cause)
				os.Exit(1)
			})
		})
	}
	// Armed here and not after awaitRelayStop, which hung startup never reaches.
	admissionLost := func(err error) {
		forceExitAfterTimeout(err)
		select {
		case admissionErr <- err:
		default: // a loss is already reported
		}
	}
	renewAdmission := func(ctx context.Context) error {
		return r.RenewRateAdmission(ctx, rateAdmissionHolder, rateAdmissionTTL)
	}
	go monitorRateAdmission(admissionCtx, renewAdmission, rateAdmissionTTL, admissionLost, logger)

	// start metrics endpoint
	go func() {
		if err := svc.StartMetrics(cmd.String("metrics-listen")); err != nil {
			logger.Error("failed to start metrics endpoint", "err", err)
			os.Exit(1)
		}
	}()

	// start observability/tracing (OTEL and jaeger)
	if err := setupOTEL(cmd); err != nil {
		return err
	}
	if cmd.Bool("enable-db-tracing") {
		if err := db.Use(tracing.NewPlugin()); err != nil {
			return err
		}
	}

	// restart any existing subscriptions as worker goroutines
	if err := r.ResubscribeAllHosts(ctx); err != nil {
		return err
	}

	handoffCtx, cancelHandoffs := context.WithCancel(ctx)
	defer cancelHandoffs()
	handoffDone := make(chan struct{})
	go func() { defer close(handoffDone); r.RunSourceHandoffWorker(handoffCtx) }()
	defer func() { cancelHandoffs(); <-handoffDone }()

	// hypercerts: Management uses a separate private listener, never the Basic-auth UI.
	stopControl, err := svc.startControl(ctx, os.Getenv("RELAY_CONTROL_ADDR"), os.Getenv("RELAY_CONTROL_TOKEN_FILE"))
	if err != nil {
		return err
	}
	defer stopControl()

	svcErr := make(chan error, 1)
	go func() {
		err := svc.StartAPI(cmd.String("bind"))
		svcErr <- err
	}()

	logger.Info("startup complete")
	stopErr := awaitRelayStop(signals, svcErr, admissionErr, logger)
	if stopErr != nil {
		forceExitAfterTimeout(stopErr)
	} else {
		// An operator stop owns the exit status: a loss during this cleanup must
		// not force a failure exit. Renewal continues so the lease stays held.
		forceExitOnce.Do(func() {})
	}

	logger.Info("shutting down")
	stopAlerts()
	logShutdownErrors(svc.Shutdown(), logger)
	logger.Info("shutdown complete")

	return stopErr
}
