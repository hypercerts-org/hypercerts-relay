package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/backfill"
	"github.com/bluesky-social/jetstream/internal/ingest/live"
	"github.com/bluesky-social/jetstream/internal/obs"
	"golang.org/x/sync/errgroup"
)

// runSteadyState opens a live.Consumer pointed at <DataDir>/segments
// and runs it until ctx is cancelled. Returns ctx.Err() on a clean
// shutdown; the underlying error otherwise.
//
// live.Consumer constructs and owns its own *ingest.Writer pointed
// at the same SegmentsDir. We deliberately do NOT open a second
// writer here: two writers sharing one active segment would race on
// the file offset, hand out duplicate seq numbers, and clobber each
// other's "seq/next" on close.
//
// The consumer's internal ingest.Open runs ScanMaxSeq against the
// active segment in <DataDir>/segments and reconciles the in-memory
// nextSeq against pebble's "seq/next", so steady-state continues
// exactly where the backfill writer left off.
//
// Pebble keys "seq/next" and "relay/cursor" are the steady-state
// defaults; the upstream firehose resumes from the bootstrap-time
// consumer's last persisted cursor and at-least-once delivery
// covers the at-most-one-block overlap.
func (o *Orchestrator) runSteadyState(ctx context.Context) error {
	return obs.Span(ctx, func(ctx context.Context) error {
		// Set the phase gauge before any I/O. On the resume-from-
		// PhaseSteadyState path Run dispatches here directly without
		// going through writeSteadyStatePhase, so this is the only place
		// the gauge gets set on that path.
		o.cfg.Metrics.setPhase(PhaseGaugeSteadyState)

		segmentsDir := filepath.Join(o.cfg.DataDir, "segments")
		if err := o.rebuildLiveTombstones(ctx); err != nil {
			return err
		}

		// With compaction disabled nothing ever evicts the live set, so
		// feeding it would leak memory without bound; leave it detached.
		tombstones := o.cfg.Tombstones
		tombstoneCap := o.cfg.CompactionTombstoneCap
		if o.cfg.CompactionInterval == 0 {
			tombstones = nil
			tombstoneCap = 0
		}

		// hypercerts: wire the durable repair coordinator into steady live ingest (TECH-1171).
		var repairCoordinator live.RepairCoordinator
		if o.cfg.Repair != nil {
			repairCoordinator = o.cfg.Repair
		}
		c, err := live.Open(live.Config{
			// hypercerts: Bootstrap and restart share the same persisted collection policy.
			CollectionPolicy:     o.cfg.CollectionPolicy,
			Repair:               repairCoordinator, // hypercerts: TECH-1171
			SnapshotSelector:     o.cfg.SnapshotSelector,
			SnapshotRewriteGuard: o,
			PolicyGate:           o.currentPolicyGate(),
			Attribution:          o.cfg.Attribution,
			AttributionDomain:    o.cfg.AttributionDomain,
			AttributionStreamID:  o.cfg.AttributionStreamID,
			InitializePolicyGate: o.steadyPolicyInitializer(),
			DataDir:              o.cfg.DataDir,
			SegmentsDir:          segmentsDir,
			FS:                   o.cfg.FS,
			Store:                o.cfg.Store,
			SeqKey:               live.SteadySeqKey,
			CursorKey:            live.CursorKey,
			RelayURL:             o.cfg.RelayURL,
			// Bare cfg.Logger; live.Open sets its own component.
			Logger:                o.cfg.Logger,
			Metrics:               o.cfg.LiveMetrics,
			DroppedEvents:         o.cfg.DroppedEvents,
			DropMetrics:           o.cfg.DropMetrics,
			WriterMetrics:         o.cfg.IngestMetrics,
			Verifier:              o.cfg.Verifier,
			SyncStateStore:        o.cfg.SyncStateStore,
			Tombstones:            tombstones,
			TombstoneCap:          tombstoneCap,
			CompactionTrigger:     o.compactionTrigger,
			SegmentMetrics:        o.cfg.SegmentMetrics,
			ReadLogRetentionBytes: o.cfg.ReadLogRetentionBytes,
			OnEvent:               o.cfg.OnEvent,
			OnUpstreamEventSeen:   o.cfg.LiveMetrics.NoteLastSeenUpstreamEvent,
			OnAfterSeal:           o.cfg.IngestOnAfterSeal,
			OnUpstreamLoss:        o.cfg.OnUpstreamLoss,
			OnResyncThrottled:     o.cfg.OnResyncThrottled, // hypercerts: TECH-1011
			TimestampStamper:      o.cfg.TimestampStamper,
			ReconnectBackoff:      o.cfg.LiveReconnectBackoff,
			Dial:                  o.cfg.LiveDial,
			VerifyParallelism:     o.cfg.LiveVerifyParallelism,
			UpstreamReadRate:      o.cfg.LiveUpstreamReadRate,
			UpstreamReadBurst:     o.cfg.LiveUpstreamReadBurst,

			SegmentIOFaultInjector: o.cfg.SegmentIOFaultInjector,
		})
		if err != nil {
			if o.cfg.OnManagedLiveError != nil && o.cfg.Attribution != nil {
				o.cfg.OnManagedLiveError(err)
			}
			return fmt.Errorf("orchestrator: open steady-state live consumer: %w", err)
		}
		// hypercerts: repair staging must share the steady-state policy gate (TECH-1171).
		if o.cfg.Repair != nil {
			o.cfg.Repair.SetPolicyGate(c.PolicyGate())
		}
		defer func() {
			if cerr := c.Close(); cerr != nil {
				o.logger.ErrorContext(ctx, "close steady-state live consumer", "err", cerr)
			}
			o.steadyWriter.Store(nil)
		}()

		o.steadyWriter.Store(c.Writer())
		if o.cfg.OnSteadyStateWriter != nil {
			o.cfg.OnSteadyStateWriter(c.Writer())
		}

		o.logger.InfoContext(ctx, "steady-state consumer running")

		return o.runSteadyWorkers(ctx, c)
	})
}

func (o *Orchestrator) steadyPolicyInitializer() func(*ingest.Writer) (*policygate.Gate, error) {
	initializePolicyGate := o.cfg.InitializePolicyGate
	if initializePolicyGate != nil {
		initializePolicyGate = func(writer *ingest.Writer) (*policygate.Gate, error) {
			gate, err := o.cfg.InitializePolicyGate(writer)
			if err != nil {
				return nil, err
			}
			if gate != nil {
				o.policyGate.Store(gate)
			}
			return gate, nil
		}
	}
	return initializePolicyGate
}

func (o *Orchestrator) runSteadyWorkers(ctx context.Context, c *live.Consumer) error {
	g, gctx := errgroup.WithContext(ctx)

	// Run the main loop
	g.Go(func() error { return c.Run(gctx) })

	// Run the compactor loop
	g.Go(func() error {
		err := o.runSteadyCompactor(gctx, c.Writer())
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	})

	if o.cfg.FailedRepoRetryInterval > 0 {
		g.Go(func() error {
			err := backfill.RunFailedRepoRetry(gctx, backfill.RetryConfig{
				Store:         o.cfg.Store,
				Writer:        c.Writer(),
				HTTPClient:    o.cfg.HTTPClient,
				RelayURL:      o.cfg.RelayURL,
				Logger:        o.cfg.Logger,
				Metrics:       o.cfg.BackfillMetrics,
				DropMetrics:   o.cfg.DropMetrics,
				Repair:        o.cfg.Repair, // hypercerts: TECH-1171
				NewHostClient: o.cfg.BackfillNewHostClient,
				// hypercerts: Unserved-record confirmation client and chain-advance store (TECH-1011).
				NewHostXRPCClient: o.cfg.BackfillNewHostXRPCClient,
				SyncStateStore:    o.cfg.SyncStateStore,
				// hypercerts: Steady retry shares the runtime live-verifier directory.
				Directory:           o.cfg.Directory,
				Attribution:         o.cfg.Attribution,
				AttributionStreamID: o.cfg.AttributionStreamID,
				PolicyGate:          c.PolicyGate(),
				Interval:            o.cfg.FailedRepoRetryInterval,
				Workers:             o.cfg.FailedRepoRetryWorkers,
				HostWorkers:         o.cfg.FailedRepoRetryHostWorkers,
				MaxDelay:            o.cfg.FailedRepoRetryMaxDelay,
			})
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		})

	}

	return g.Wait()
}
