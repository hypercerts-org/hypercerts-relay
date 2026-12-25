package jetstreamd

import (
	"errors"
	"net/http"

	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/internal/obs"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/identity"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/jcalabro/gt"
	"golang.org/x/time/rate"
)

// verifierBuildConfig is the runtime wiring for the shared Sync 1.1 verifier.
// With a repair coordinator present the verifier runs PolicyError and books
// eligible chain/inversion failures into durable repair needs; without one it
// keeps atmos's PolicyResync behaviour unchanged.
type verifierBuildConfig struct {
	opts            Options
	directory       *identity.Directory
	stateStore      atmossync.StateStore
	relayClient     *xrpc.Client
	repair          *repair.Coordinator
	verifierMetrics *obs.VerifierMetrics
	verifyFailures  *verifyFailureLog
}

func newSyncInterceptClient(base *xrpc.Client, coord *repair.Coordinator) *xrpc.Client {
	baseHTTP := base.HTTPClient.ValOr(nil)
	httpClient := &http.Client{}
	if baseHTTP != nil {
		httpClient.CheckRedirect = baseHTTP.CheckRedirect
		httpClient.Jar = baseHTTP.Jar
		httpClient.Timeout = baseHTTP.Timeout
		httpClient.Transport = repair.NewSyncInterceptTransport(baseHTTP.Transport, coord)
	} else {
		httpClient.Transport = repair.NewSyncInterceptTransport(nil, coord)
	}
	syncXRPC := &xrpc.Client{
		Host:       base.Host,
		HTTPClient: gt.Some(httpClient),
		Retry:      gt.Some(xrpc.RetryPolicy{MaxAttempts: gt.Some(1)}),
	}
	if base.UserAgent.HasVal() {
		syncXRPC.UserAgent = base.UserAgent
	}
	return syncXRPC
}

func buildVerifierSyncClient(cfg verifierBuildConfig) (*atmossync.Client, atmossync.VerifierPolicy, rate.Limit) {
	syncClient := atmossync.NewClient(atmossync.Options{Client: cfg.relayClient})
	policy := atmossync.PolicyResync
	resyncLimit := rate.Limit(rate.Every(cfg.opts.effectiveResyncInterval()))
	if cfg.opts.UnlimitedResyncs {
		resyncLimit = rate.Inf
	}
	if cfg.repair != nil {
		// hypercerts: #sync and chain failures are booked durably and fetched
		// later by our repair workers, so atmos must not enter its async
		// resync queue. Its per-DID budget would also refuse a #sync before
		// our intercepting transport could book it; the repair scheduler owns
		// ResyncInterval in this mode.
		policy = atmossync.PolicyError
		resyncLimit = rate.Inf
		syncClient = atmossync.NewClient(atmossync.Options{
			Client: newSyncInterceptClient(cfg.relayClient, cfg.repair),
		})
	}
	return syncClient, policy, resyncLimit
}

func newVerifierFailureHook(cfg verifierBuildConfig) func(atmos.DID, error) {
	return func(did atmos.DID, vErr error) {
		class := obs.Classify(vErr)
		cfg.verifierMetrics.IncFailure(class)
		if cfg.verifyFailures != nil {
			cfg.verifyFailures.observe(string(did), class, vErr)
		}
		if cfg.repair == nil {
			return
		}
		if needDID, reason, requiredRev, ok := repair.VerificationFailureNeed(vErr); ok {
			// The hook cannot return an error; a failed booking latches in
			// the coordinator and stops ingestion without advancing the
			// cursor (see NeedStore.BookingFailed).
			_ = cfg.repair.RequireRepair(needDID, reason, requiredRev)
		}
	}
}

func newRuntimeVerifier(cfg verifierBuildConfig) (*atmossync.Verifier, error) {
	if cfg.directory == nil {
		return nil, errors.New("jetstreamd: verifier requires identity directory")
	}
	if cfg.stateStore == nil {
		return nil, errors.New("jetstreamd: verifier requires state store")
	}
	if cfg.relayClient == nil {
		return nil, errors.New("jetstreamd: verifier requires relay xrpc client")
	}

	syncClient, policy, resyncLimit := buildVerifierSyncClient(cfg)
	verifierOpts := atmossync.VerifierOptions{
		Directory:  cfg.directory,
		StateStore: cfg.stateStore,
		SyncClient: gt.Some(syncClient),
		Policy:     gt.Some(policy),
		// hypercerts: One full-repo resync per DID per ResyncInterval
		// (upstream 3f562de + 3b2e5b2, TECH-1011). With a coordinator the
		// verifier limit is Inf and the repair scheduler enforces it.
		ResyncLimit:           gt.Some(resyncLimit),
		ResyncBurst:           gt.Some(1),
		OnVerificationFailure: gt.Some(newVerifierFailureHook(cfg)),
	}
	if cfg.repair != nil {
		// hypercerts: Coordinator mode uses one unused atmos async worker,
		// its own 2m repair fetch timeout, and a small resync event buffer.
		// Selection-off keeps atmos's legacy defaults (32 workers, 5m timeout,
		// 2048-event buffer) regardless of --resync-workers/--resync-timeout
		// (TECH-1171).
		verifierOpts.AsyncResyncWorkers = gt.Some(1)
		verifierOpts.ResyncTimeout = gt.Some(cfg.opts.effectiveResyncTimeout())
		verifierOpts.ResyncEventBuffer = gt.Some(max(1*4, 1+1))
	}
	verifier, err := atmossync.NewVerifier(verifierOpts)
	if err != nil {
		return nil, err
	}
	return verifier, nil
}
