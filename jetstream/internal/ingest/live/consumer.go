// package live: consumer.go owns Consumer, the firehose-to-
// segments pump. Open builds the underlying *ingest.Writer with
// the live-cursor advance hook wired in. Run subscribes to the
// upstream firehose and pushes events through ConvertEvent into
// the writer. Close flushes and tears everything down.
package live

import (
	"context"
	"errors"
	"fmt"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/mst"
	"iter"
	"log/slog"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/internal/obs"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/streaming"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/jcalabro/gt"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Consumer drives the upstream firehose into a directory of
// segment files. Goroutine-safe to construct; Run is a
// single-producer loop.
type Consumer struct {
	cfg Config

	// logger is cfg.Logger pre-attributed with
	// component=livestream/consumer for the consumer's own log
	// lines. cfg.Logger itself is left bare so child constructors
	// (ingest.Open) can set their own `component` without slog
	// stacking duplicate keys.
	logger *slog.Logger
	writer *ingest.Writer

	// lastUpstream is the highest upstream seq witnessed by
	// processBatch. Under atmos's default Parallelism>1 the seqs in
	// a single batch are in completion order, not seq order, so we
	// take a max here. This is the value persisted to relay/cursor
	// when no streaming.Client is attached yet (test paths that
	// drive processBatch directly, or the very first Close before
	// the client has yielded any events).
	//
	// In Run, we install `client` below and prefer client.Cursor()
	// over lastUpstream, because atmos's watermark is the only
	// safe-to-persist value: it stays behind any seq still being
	// verified in another worker. Persisting lastUpstream from
	// inside Run would risk skipping a still-in-flight smaller seq
	// across a crash, dropping it from the archive permanently.
	lastUpstream atomic.Int64

	// processedUpstream is the highest upstream seq whose source event was
	// fully processed under selection. The persisted cursor never exceeds it.
	processedUpstream atomic.Int64

	// client is set once at the top of Run after NewClient succeeds, and
	// consulted by the durable-batch cursor sampler to read the
	// watermark-correct cursor. nil before Run starts, after a Run failure
	// that never reached client construction, and in tests that exercise
	// processBatch in isolation.
	client atomic.Pointer[streaming.Client]

	// hypercerts: lastStreamErr is the most recent stream-level error yielded by the
	// upstream iterator. Owned by the Run goroutine; reported when the
	// iterator ends while the consumer is still meant to run.
	lastStreamErr error

	closeMu sync.Mutex
	closed  bool
	// customReconcileSnapshot distinguishes an injected reconciler hook
	// (tests/embedding) from the writer's built-in two-phase path.
	customReconcileSnapshot bool
}

// Open initializes the consumer's writer and validates config.
// Does not subscribe to the firehose; that happens in Run.
func Open(cfg Config) (*Consumer, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	cfg.applyDefaults()
	// hypercerts: steady repair satisfies the booking dependency automatically (TECH-1171).
	if cfg.RepairBooking == nil && cfg.Repair != nil {
		cfg.RepairBooking = cfg.Repair
	}

	c := &Consumer{
		cfg:    cfg,
		logger: cfg.Logger.With(slog.String("component", "livestream/consumer")),
	}
	customReconcile := cfg.ReconcileSnapshot != nil

	if cfg.Attribution != nil && cfg.PolicyGate == nil && cfg.InitializePolicyGate == nil {
		return nil, fmt.Errorf("livestream: attribution requires policy gate")
	}

	// Tombstone observation runs as the writer's OnAppend hook —
	// under the writer mutex, after seq assignment, before the block
	// can flush or the segment seal — NOT after Append returns. The
	// steady-state compactor discovers sealed segments by directory
	// scan from its own goroutine; observing post-Append would open a
	// window where a freshly sealed header's MaxSeq covers a
	// tombstone the set does not yet contain, and the pass would
	// durably advance the watermark past it, evicting it unapplied.
	//
	// The #identity and #account applied-seq ratchets record here for
	// the same before-any-flush reason: Append can synchronously flush
	// a full block, and that flush commits the cursor + StageFlush
	// durable batch. Recording post-Append would open a crash window
	// where the row and cursor batch are durable but the ratchet is not
	// — a restart redelivery would then re-archive the row as a
	// permanent duplicate, the exact bug the guards exist to prevent.
	onAppend := liveAppendObserver(cfg)

	w, err := ingest.Open(ingest.Config{
		// hypercerts: The writer also gates sync replacements and retry materializations.
		CollectionPolicy:      cfg.CollectionPolicy,
		ReconcileSnapshot:     cfg.ReconcileSnapshot,
		SnapshotSelector:      cfg.SnapshotSelector,
		SnapshotRewriteGuard:  cfg.SnapshotRewriteGuard,
		Attribution:           cfg.Attribution,
		AttributionDomain:     cfg.AttributionDomain,
		SegmentsDir:           cfg.SegmentsDir,
		FS:                    cfg.FS,
		DataDir:               cfg.DataDir,
		Store:                 cfg.Store,
		SeqKey:                cfg.SeqKey,
		MaxSegmentBytes:       cfg.MaxSegmentBytes,
		MaxEventsPerBlock:     cfg.MaxEventsPerBlock,
		ReadLogRetentionBytes: cfg.ReadLogRetentionBytes,
		OnAppend:              onAppend,

		// Bare cfg.Logger; ingest.Open sets its own
		// component=ingest/writer attribute.
		Logger: cfg.Logger,

		// WriterMetrics is nil for bootstrap live_segments and shared
		// with the canonical ingest metrics in steady-state.
		Metrics:                  cfg.WriterMetrics,
		DurableBatchPrepareValue: c.cursorValueForDurableBatch,
		OnDurableBatch:           c.onDurableBatch,
		OnAfterSeal:              cfg.OnAfterSeal,
		SegmentMetrics:           cfg.SegmentMetrics,
		TimestampStamper:         cfg.TimestampStamper,
		SegmentIOFaultInjector:   cfg.SegmentIOFaultInjector,
	})
	if err != nil {
		return nil, fmt.Errorf("livestream: open writer: %w", err)
	}
	c.writer = w
	c.customReconcileSnapshot = customReconcile
	if c.cfg.ReconcileSnapshot == nil {
		c.cfg.ReconcileSnapshot = w.ReconcileSnapshot
	}
	if cfg.InitializePolicyGate != nil {
		gate, err := cfg.InitializePolicyGate(w)
		if err != nil {
			_ = w.Close()
			return nil, fmt.Errorf("livestream: initialize policy gate: %w", err)
		}
		if gate == nil {
			_ = w.Close()
			return nil, fmt.Errorf("livestream: initialize policy gate: nil gate")
		}
		c.cfg.PolicyGate = gate
	}

	return c, nil
}

// Close flushes any pending block, persists the cursor, and closes
// the underlying writer. Idempotent.
func (c *Consumer) Close() error {
	c.closeMu.Lock()
	defer c.closeMu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	if c.writer == nil {
		return nil
	}
	// Flush the active segment and persist the next-seq counter plus the
	// prepare-time cursor/sync-state metadata in one synced durable batch.
	if err := c.writer.Close(); err != nil {
		return fmt.Errorf("livestream: close: %w", err)
	}
	return nil
}

// promoteSyncState marks the verifier chain/hosting state staged for
// one upstream event as durable-eligible, after every row of that
// event's group has been appended to the writer. Until promotion, the
// state stays pending in memory and is never flushed to pebble — so a
// crash mid-group leaves durable chain state at the previous rev, the
// event is redelivered (or the next commit chain-breaks and triggers a
// fresh resync), and a durable KindSync tombstone can never sit above
// a partially-archived replacement set (compaction spec §2.2).
func (c *Consumer) promoteSyncState(segEvts []segment.Event) {
	if c.cfg.SyncStateStore == nil || len(segEvts) == 0 {
		return
	}
	did := atmos.DID(segEvts[0].DID)
	var maxRev string
	for i := range segEvts {
		if segEvts[i].Rev > maxRev {
			maxRev = segEvts[i].Rev
		}
		if segEvts[i].Kind == segment.KindAccount {
			c.cfg.SyncStateStore.PromoteHosting(atmos.DID(segEvts[i].DID), segEvts[i].UpstreamRelayCursor)
		}
		// The #identity applied-seq ratchet (#234) is NOT recorded here:
		// it records in the writer's OnAppend hook (Open), before any
		// full-block flush can commit the cursor batch without it.
	}
	if maxRev != "" {
		c.cfg.SyncStateStore.PromoteChain(did, maxRev)
	}
}

// dropStaleOrderedAsyncResync guards against atmos's async-resync
// delivery race: the synthetic resync event travels on a separate
// channel from the ordered result stream, so a post-resync #commit for
// the same DID can be yielded — and archived — BEFORE the resync's
// KindSync row. Archiving the KindSync row then would give the DID
// tombstone a seq ABOVE the newer commit's rows and compaction would
// permanently erase them. When the persisted/staged chain rev is
// already past the resync's rev, the resync is stale-ordered (or
// pipelined verification has simply run ahead — indistinguishable);
// drop the whole event. Cost of a false positive is bounded staleness
// (this resync's tombstone coverage waits for the next divergence);
// cost of archiving a stale-ordered one is permanent data destruction.
// The root fix is ordered delivery in atmos (compaction spec §12).
func (c *Consumer) dropStaleOrderedAsyncResync(ctx context.Context, evt streaming.Event, segEvts []segment.Event) (bool, error) {
	if evt.Resync != streaming.ResyncAsync || c.cfg.SyncStateStore == nil {
		return false, nil
	}
	if len(segEvts) == 0 || segEvts[0].Kind != segment.KindSync {
		return false, nil
	}
	state, err := c.cfg.SyncStateStore.LoadChain(ctx, atmos.DID(segEvts[0].DID))
	if err != nil {
		return false, fmt.Errorf("livestream: async resync ordering guard: %w", err)
	}
	if state == nil || state.Rev <= segEvts[0].Rev {
		return false, nil
	}
	c.cfg.Metrics.incStaleResyncsDropped()
	c.logger.WarnContext(ctx, "dropped stale-ordered async resync",
		"did", segEvts[0].DID,
		"resync_rev", segEvts[0].Rev,
		"chain_rev", state.Rev,
	)
	return true, nil
}

// dropReplayedAccountEvent guards against relay seq replays of #account
// events. atmos's verifier replay-drops duplicate #commit/#sync deliveries
// (rev-replay protection), but OnAccountEvent's seq guard only suppresses
// verifier STATE updates — the event still flows to the consumer. Without
// this check a relay regression (e.g. restored from backup) re-archives the
// #account row at a fresh jetstream seq, and a replayed account-delete
// landing ABOVE a later reactivate+recreate makes every fold (oracle
// reconstruct, tombstone set, compaction) erase live records permanently.
// The primary comparison uses Jetstream's append-owned applied account seq
// ratchet, recorded in the writer's OnAppend hook. Applied hosting state is
// only a backward-compatible fallback: pending hosting state cannot be used
// because a later pipelined event can stage it before its own rows land, and
// consulting it would drop a legitimate intermediate event.
func (c *Consumer) dropReplayedAccountEvent(ctx context.Context, segEvts []segment.Event) (bool, error) {
	if c.cfg.SyncStateStore == nil || len(segEvts) != 1 || segEvts[0].Kind != segment.KindAccount {
		return false, nil
	}
	did := atmos.DID(segEvts[0].DID)
	appliedSeq, err := c.cfg.SyncStateStore.LoadAppliedAccountSeq(ctx, did)
	if err != nil {
		return false, fmt.Errorf("livestream: account replay guard: %w", err)
	}
	state, err := c.cfg.SyncStateStore.LoadAppliedHosting(ctx, did)
	if err != nil {
		return false, fmt.Errorf("livestream: account replay guard: %w", err)
	}
	if state != nil && state.Seq > appliedSeq {
		appliedSeq = state.Seq
	}
	if appliedSeq == 0 || segEvts[0].UpstreamRelayCursor > appliedSeq {
		return false, nil
	}
	c.cfg.Metrics.incReplayedAccountEventsDropped()
	c.logger.WarnContext(ctx, "dropped replayed account event",
		"did", segEvts[0].DID,
		"seq", segEvts[0].UpstreamRelayCursor,
		"applied_seq", appliedSeq,
	)
	return true, nil
}

// dropReplayedIdentityEvent is the #identity analogue of the #account
// guard above (#234). #identity events have no replay protection at any
// other layer: atmos does not process them (no rev, no verifier state,
// no OnAccountEvent path), so a relay seq replay after a reconnect
// re-archives the row at a fresh jetstream seq — a permanent duplicate
// in the immutable archive. Identity rows never fold, so unlike #231
// this is bloat rather than erasure, but it breaks the zero-bloat
// exact-multiset contract all the same. The applied seq is jetstream's
// own ratchet, recorded in the writer's OnAppend hook (before any
// full-block flush can commit the cursor batch) and flushed with the
// cursor batch (after the segment fsync).
//
// The check is a MAX ratchet (seq <= applied drops), the same
// semantics as the #231 account guard: an exact-seq membership set
// would be unbounded state. The deliberate tradeoff: if an identity
// seq was lost in a tolerated relay gap and a later one archived, a
// subsequent relay regression that re-serves the gapped seq gets
// dropped here even though it never archived — we prefer that over
// the alternative (an equality-only check), which would re-archive a
// duplicate for every below-ratchet replay of a row we DID archive.
// Gapped events are already counted/logged at gap time.
//
// A ratchet of 0 means no identity row has ever been applied for the
// DID; real relay seqs start at 1 so 0 is never a valid applied value.
func (c *Consumer) dropReplayedIdentityEvent(ctx context.Context, segEvts []segment.Event) (bool, error) {
	if c.cfg.SyncStateStore == nil || len(segEvts) != 1 || segEvts[0].Kind != segment.KindIdentity {
		return false, nil
	}
	applied, err := c.cfg.SyncStateStore.LoadAppliedIdentitySeq(ctx, atmos.DID(segEvts[0].DID))
	if err != nil {
		return false, fmt.Errorf("livestream: identity replay guard: %w", err)
	}
	if applied == 0 || segEvts[0].UpstreamRelayCursor > applied {
		return false, nil
	}
	c.cfg.Metrics.incReplayedIdentityEventsDropped()
	c.logger.WarnContext(ctx, "dropped replayed identity event",
		"did", segEvts[0].DID,
		"seq", segEvts[0].UpstreamRelayCursor,
		"applied_seq", applied,
	)
	return true, nil
}

// cursorValue returns the safe-to-persist upstream cursor: atmos's
// watermark when a streaming.Client is attached, falling back to
// lastUpstream otherwise (tests + early shutdown before any events
// flow). The watermark is always <= the highest seq we've buffered,
// so persisting it can never skip a still-in-flight smaller seq.
func (c *Consumer) cursorValue() int64 {
	// hypercerts: Sample first, then apply the latch. The hook/transport sets the latch
	// before it returns while the failed event is still in flight, so any
	// sample that could include that event's seq must observe the latch. The
	// reverse order leaves a TOCTOU: the latch can set between check and
	// sample, allowing a cursor past the failed event to be persisted.
	return c.cursorValueWithSampler(c.sampleCursorValue)
}

// hypercerts: cursorValueWithSampler runs sample FIRST and checks the repair booking latch
// AFTER, so tests can interleave a latch set between the two deterministically.
func (c *Consumer) cursorValueWithSampler(sample func() int64) int64 {
	cur := sample()
	if c.repairBookingFailure() != nil {
		return 0
	}
	return cur
}

// hypercerts: sampleCursorValue reads the current safe cursor without consulting the
// repair booking latch.
func (c *Consumer) sampleCursorValue() int64 {
	// hypercerts: Selection-enabled consumption and repair booking persist only
	// the boundary of fully processed source events, so an upstream warning or
	// gap can never be checkpointed past on a later restart.
	if c.upstreamLossEnabled() || c.cfg.Repair != nil {
		cur := c.processedUpstream.Load()
		// processedUpstream is the highest completed seq, and events for
		// different DIDs complete out of order. Never checkpoint past the
		// verifier's watermark, which trails every seq still in flight. The
		// watermark can lag completed work on an idle stream; the cost is a
		// bounded replay of already-archived events after a restart.
		if cl := c.client.Load(); cl != nil {
			cur = min(cur, cl.Cursor())
		}
		return cur
	}
	if cl := c.client.Load(); cl != nil {
		return cl.Cursor()
	}
	return c.lastUpstream.Load()
}

func (c *Consumer) cursorValueForDurableBatch() any {
	return c.cursorValue()
}

// LastUpstreamSeq returns the highest upstream seq whose ops have
// all been buffered into the active segment. This is the in-memory
// value, NOT the persisted relay/cursor — the persisted cursor
// lags by at most one in-flight block.
//
// Used only by tests to assert how far the consumer has progressed.
func (c *Consumer) LastUpstreamSeq() int64 {
	return c.lastUpstream.Load()
}

// onDurableBatch stages the block-specific relay cursor and verifier sync
// state into the writer's seq/next durable batch. cur is sampled before the
// block is detached/flushed, so async commits cannot persist a cursor that
// covers events in a later, not-yet-durable prepared block.
func (c *Consumer) onDurableBatch(ctx context.Context, b *pebble.Batch, _ uint64, _ bool, prepareValue any) (func(), func(error), error) {
	cur, ok := prepareValue.(int64)
	if !ok {
		return nil, nil, fmt.Errorf("livestream: durable batch cursor sample has type %T", prepareValue)
	}
	// hypercerts: a failed repair booking is fatal and must freeze the cursor (TECH-1171).
	if c.repairBookingFailure() != nil {
		// A failed repair booking is fatal: never persist a cursor sample from
		// this or any later batch. Prepared-async samples taken before the
		// latch were captured while the failed event was still in flight, so
		// they are already below it; forcing 0 here also prevents a later
		// commit from advancing the cursor.
		cur = 0
	}
	if cur < 0 {
		return nil, nil, fmt.Errorf("livestream: refuse to save negative cursor %d to %s", cur, c.cfg.CursorKey)
	}
	if cur == 0 {
		// Block flushed before any upstream event was fully
		// processed (only possible during very early startup if
		// the writer has pre-existing state). No cursor to save,
		// but promoted syncstate — including the #identity ratchet
		// recorded by OnAppend for rows in the block just fsynced —
		// can already exist. Persist it on its own so a crash here
		// can't leave a durable identity row unguarded (#234).
		if c.cfg.SyncStateStore != nil {
			if err := c.cfg.SyncStateStore.StageFlush(b); err != nil {
				return nil, nil, err
			}
			// hypercerts: abort staged capture on commit failure so
			// AdvanceReconciledChain does not wedge (TECH-1011).
			return func() { c.cfg.SyncStateStore.CommitStaged() }, func(commitErr error) {
				if commitErr != nil {
					c.cfg.SyncStateStore.AbortStaged()
				}
			}, nil
		}
		return nil, nil, nil
	}
	if err := b.Set([]byte(c.cfg.CursorKey), store.EncodeVersionedUint64LE(cursorV1, uint64(cur)), nil); err != nil {
		return nil, nil, fmt.Errorf("livestream: stage %s: %w", c.cfg.CursorKey, err)
	}
	if c.cfg.SyncStateStore != nil {
		if err := c.cfg.SyncStateStore.StageFlush(b); err != nil {
			return nil, nil, err
		}
	}
	return func() {
			if c.cfg.SyncStateStore != nil {
				c.cfg.SyncStateStore.CommitStaged()
			}
			c.cfg.Metrics.setUpstreamCursor(cur)
		}, func(commitErr error) {
			// hypercerts: abort staged capture on commit failure (TECH-1011).
			if commitErr != nil && c.cfg.SyncStateStore != nil {
				c.cfg.SyncStateStore.AbortStaged()
			}
		}, nil
}

func (c *Consumer) saveCursorAndSyncState(cur int64) error {
	if cur < 0 {
		return fmt.Errorf("livestream: refuse to save negative cursor %d to %s", cur, c.cfg.CursorKey)
	}
	b := c.cfg.Store.NewBatch()
	defer func() { _ = b.Close() }()
	afterCommit, afterDone, err := c.onDurableBatch(context.Background(), b, 0, true, cur)
	if err != nil {
		return err
	}
	if err := c.cfg.Store.Commit(b, store.SyncWrites); err != nil {
		// hypercerts: release staged syncstate capture on commit failure (TECH-1011).
		if afterDone != nil {
			afterDone(err)
		}
		return fmt.Errorf("livestream: save %s: %w", c.cfg.CursorKey, err)
	}
	if afterCommit != nil {
		afterCommit()
	}
	return nil
}

// Run subscribes to the upstream relay's subscribeRepos firehose
// and pumps events into the underlying writer. Returns nil on
// clean context cancellation; returns the underlying error on a
// fatal write or pebble failure (so the errgroup can tear the
// process down).
//
// Reconnects with exponential backoff are handled internally by
// atmos's streaming.Client; Run does not see transient network
// errors or transient HTTP rejections as terminal. If the upstream
// iterator ends while ctx is still live, Run returns an error wrapping
// ErrUpstreamStreamEnded rather than stopping silently.
func (c *Consumer) Run(ctx context.Context) error {
	c.closeMu.Lock()
	closed := c.closed
	c.closeMu.Unlock()
	if closed {
		return ErrClosed
	}

	wsURL, err := deriveSubscribeReposURL(c.cfg.RelayURL)
	if err != nil {
		return fmt.Errorf("livestream: %w", err)
	}

	startCursor, err := LoadUpstreamCursor(c.cfg.Store, c.cfg.CursorKey)
	if err != nil {
		return fmt.Errorf("livestream: load start cursor: %w", err)
	}
	// hypercerts: A previously recorded upstream loss is evidence to report, not
	// a startup barrier. Ingestion resumes and skips past the discontinuity.
	if loss, lossErr := ReadUpstreamLoss(c.cfg.Store); lossErr != nil {
		c.logger.WarnContext(ctx, "upstream loss marker unreadable", "err", lossErr)
	} else if loss != nil {
		c.logger.ErrorContext(ctx, "resuming past earlier upstream continuity loss",
			"reason", loss.Reason,
			"cursor_key", loss.CursorKey,
			"safe_cursor", loss.SafeCursor,
			"expected", loss.Expected,
			"got", loss.Got,
		)
	}
	// hypercerts: repair booking requires tracking completed upstream events (TECH-1171).
	if c.upstreamLossEnabled() || c.cfg.Repair != nil {
		c.processedUpstream.Store(startCursor)
	}

	c.logger.InfoContext(ctx, "subscribing",
		"url", wsURL,
		"start_cursor", startCursor,
	)

	opts := streaming.Options{
		URL:       wsURL,
		Cursor:    gt.Some(startCursor),
		BatchSize: gt.Some(1),
		// Verifier is supplied by the caller via livestream.Config; the
		// streaming layer would otherwise auto-attach an in-memory verifier
		// that doesn't survive restart. cmd/jetstream constructs ours with
		// a pebble-backed StateStore + identity cache.
		Verifier: gt.Some(c.cfg.Verifier),
		OnReconnect: gt.Some(func(attempt int, delay time.Duration) {
			c.cfg.Metrics.incReconnects()
			c.logger.WarnContext(ctx, "reconnecting",
				"attempt", attempt,
				"delay", delay,
			)
		}),
	}
	if c.cfg.ReconnectBackoff != nil {
		opts.Backoff = gt.Some(*c.cfg.ReconnectBackoff)
	}
	// hypercerts: Retry transient relay rejections, log connections, pace
	// reads and size the per-DID verify queue (TECH-883).
	opts.Parallelism = gt.Some(c.cfg.VerifyParallelism)
	opts.Dial = gt.Some(upstreamDial(
		c.cfg.Dial,
		c.logger,
		c.cfg.Metrics,
		newUpstreamReadLimiter(c.cfg.UpstreamReadRate, c.cfg.UpstreamReadBurst),
	))

	client, err := streaming.NewClient(opts)
	if err != nil {
		return fmt.Errorf("livestream: new client: %w", err)
	}
	c.client.Store(client)
	// hypercerts: An excluded-only stream still checkpoints metadata, ordered
	// behind every pending selected write. Persistence failure stops ingestion.
	if c.cfg.CollectionPolicy != nil {
		var cancel context.CancelCauseFunc
		ctx, cancel = context.WithCancelCause(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if err := c.writer.DrainDurability(ctx); err != nil {
						cancel(fmt.Errorf("selection progress checkpoint: %w", err))
						return
					}
				}
			}
		}()
		defer func() { cancel(nil); <-done }()
	}
	defer func() {
		// On a clean ctx-cancel shutdown atmos's Events iterator has
		// already torn the socket down (consumeLoop calls conn.CloseNow
		// when its read loop exits), so this client.Close races that and
		// finds the connection already closed, returning a wrapped
		// net.ErrClosed. That's the expected steady-state shutdown path,
		// not a fault — suppress it. We still call Close because on the
		// error-return path (a fatal write/pebble failure surfaced from
		// processBatch) the iterator has NOT cancelled, so Close is what
		// releases the live socket; any non-already-closed error there is
		// genuine and worth a warning.
		cerr := client.Close()
		if cerr != nil && !errors.Is(cerr, net.ErrClosed) {
			c.logger.WarnContext(ctx, "client close", "err", cerr)
		}
	}()

	err = c.consumeEvents(ctx, client.Events(ctx))
	if err == nil && ctx.Err() == nil {
		// hypercerts: atmos ends the iterator only on a non-retryable dial
		// error. Returning nil here would leave the process up with no live
		// ingestion; fail so the orchestrator tears the process down and the
		// supervisor restarts it from the persisted cursor (TECH-883).
		if c.lastStreamErr == nil {
			return ErrUpstreamStreamEnded
		}
		return fmt.Errorf("%w: last stream error: %w", ErrUpstreamStreamEnded, c.lastStreamErr)
	}
	return err
}

// consumeEvents drains one upstream event sequence. It is separate from Run so
// tests can drive the exact same loop with a deterministic event source.
func (c *Consumer) consumeEvents(ctx context.Context, events iter.Seq2[[]streaming.Event, error]) error {
	for batch, err := range events {
		if err != nil {
			// Stream-level errors flow through here; atmos has
			// already flushed the partial batch as nil + err.
			// hypercerts: Selected ingestion skips a known upstream
			// continuity loss rather than halting, so operators recover
			// without a crash loop. The loss stays explicitly logged and
			// recorded; it is never silently absorbed.
			// hypercerts: Kept to report why the iterator ended (TECH-883).
			c.lastStreamErr = err
			c.recordUpstreamLoss(ctx, err)
			// hypercerts: book repair needs from stream errors and stop on a failed booking (TECH-1171).
			if fatalErr := c.handleRepairStreamError(err); fatalErr != nil {
				return fatalErr
			}
			if c.cfg.RepairBooking != nil && repair.IsBookedFailure(err) {
				// Booked verification/#sync failures were already counted and
				// summarised by the verifier hook; do not also count or log
				// one decode-error line per event.
				continue
			}
			// Classify, log, and continue — the next iteration
			// will either reconnect or yield the next batch.
			c.noteStreamError(ctx, err)
			continue
		}

		if perr := c.processBatch(ctx, batch); perr != nil {
			return perr
		}
		// hypercerts: stop immediately once a repair booking has failed (TECH-1171).
		if failed := c.repairBookingFailure(); failed != nil {
			return failed
		}
	}
	return context.Cause(ctx)
}

// hypercerts: repairBookingFailure reports the fatal repair-booking latch, if set.
func (c *Consumer) repairBookingFailure() error {
	if c.cfg.RepairBooking == nil {
		return nil
	}
	return c.cfg.RepairBooking.BookingFailed()
}

// hypercerts: handleRepairStreamError books the buildOpsFromCommit InversionError
// exception (which returns without firing atmos's OnVerificationFailure hook)
// and stops fatally on any failed booking. Other hook-reported failures are
// already booked and idempotently re-checked here.
func (c *Consumer) handleRepairStreamError(err error) error {
	booking := c.cfg.RepairBooking
	if booking == nil {
		return nil
	}
	if failed := booking.BookingFailed(); failed != nil {
		return failed
	}
	if did, reason, requiredRev, ok := repair.VerificationFailureNeed(err); ok {
		if bookErr := booking.RequireRepair(did, reason, requiredRev); bookErr != nil {
			return bookErr
		}
	}
	return booking.BookingFailed()
}

// noteStreamError records one stream-level (nil, err) yield from the
// atmos iterator. The classes carry different operator remediations, so
// each lands on its own counter:
//
//   - GapError: the relay skipped seqs — upstream data loss, nothing we
//     can do locally.
//   - UnknownFrameError: a well-formed frame this build can't represent —
//     a relay speaking a newer protocol; the fix is upgrading jetstream.
//   - StreamError: an op=-1 server error frame (e.g. FutureCursor,
//     ConsumerTooSlow), normally followed by a server-side close and an
//     atmos reconnect. A persistent FutureCursor loop means our cursor is
//     ahead of the relay (cursor corruption or a relay restored from an
//     older backup) and never self-resolves — the labeled counter is the
//     operator's signal to intervene.
//   - DropError: atmos's parallel verifier shed an event because one DID
//     overflowed its per-DID verify queue. PERMANENT local archival loss —
//     the event was received but never stored, and the watermark advances
//     past it — so it must not be miscounted as a decode error (#266's
//     side finding). The count folds in coalesced drops so the metric is
//     exact loss accounting.
//   - anything else: a garbage frame we chose to skip (decode error).
func (c *Consumer) noteStreamError(ctx context.Context, err error) {
	// hypercerts: booked failures are counted by the verifier hook, not as decode errors (TECH-1171).
	if c.cfg.RepairBooking != nil && repair.IsBookedFailure(err) {
		return
	}
	if gap, ok := errors.AsType[*streaming.GapError](err); ok {
		c.cfg.Metrics.noteSequenceGap(gap.Got - gap.Expected)
		c.logger.WarnContext(ctx, "upstream sequence gap",
			"expected", gap.Expected,
			"got", gap.Got,
			"missed", gap.Got-gap.Expected,
		)
		return
	}
	if uf, ok := errors.AsType[*streaming.UnknownFrameError](err); ok {
		c.cfg.Metrics.incUnknownEvents()
		c.logger.WarnContext(ctx, "unknown frame from relay",
			"t", uf.T,
			"op", uf.Op,
			"seq", uf.Seq,
		)
		return
	}
	if se, ok := errors.AsType[*streaming.StreamError](err); ok {
		c.cfg.Metrics.incStreamErrorFrames(se.Code)
		c.logger.WarnContext(ctx, "error frame from relay",
			"code", se.Code,
			"message", se.Message,
		)
		return
	}
	if de, ok := errors.AsType[*streaming.DropError](err); ok {
		dropped := de.AdditionalDropsSuppressed + 1
		c.cfg.Metrics.noteVerifyQueueDrops(dropped)
		// hypercerts: report the shed DID so a durable recovery job can be booked;
		// without it the loss is unrecoverable.
		if c.cfg.DroppedEvents != nil {
			c.cfg.DroppedEvents(de.DID, dropped)
		}
		c.logger.WarnContext(ctx, "verify queue overflow dropped event",
			"did", de.DID,
			"seq", de.Seq,
			"queue_len", de.QueueLen,
			"additional_drops_suppressed", de.AdditionalDropsSuppressed,
		)
		return
	}
	if _, throttled := errors.AsType[*atmossync.ResyncRateLimitedError](err); throttled {
		// hypercerts: streaming.Client also reads verifier.AsyncErrors(), so a
		// throttled resync may surface here instead of the runtime drain (TECH-1011).
		if c.cfg.OnResyncThrottled != nil {
			c.cfg.OnResyncThrottled()
		}
		return
	}
	c.cfg.Metrics.incDecodeErrors()
	c.logger.WarnContext(ctx, "stream error", "err", err)
}

// processBatch writes one batch of decoded events into the writer.
func (c *Consumer) processBatch(ctx context.Context, batch []streaming.Event) error {
	return obs.Span(ctx, func(ctx context.Context) error {
		witnessed := c.cfg.now()
		witnessedAt := witnessed.UnixMicro()

		for _, evt := range batch {
			c.cfg.Metrics.incEventsReceived()
			if c.upstreamLossEnabled() && evt.Info != nil && evt.Info.Name == "OutdatedCursor" {
				c.recordUpstreamLoss(ctx, nil)
			}

			segEvts, err := ConvertEvent(evt, witnessedAt)
			dme, isDropped := errors.AsType[*DroppedOpsError](err)
			ive, isInvalid := errors.AsType[*InvalidEventError](err)
			switch {
			case errors.Is(err, ErrUnknownEventKind):
				// Forward-compat hole: atmos decoded the frame but
				// yielded an event with no envelope we can archive.
				// (Wire-level unknown frame types never get this far —
				// atmos surfaces those as *UnknownFrameError on the
				// error slot, handled in noteStreamError; both paths
				// land on the same unknown_events_total counter.)
				// Count and log; the cursor we persist to relay/cursor
				// comes from atmos's watermark, which advances past
				// unknown kinds either way. A later build that learns
				// this kind will re-fetch from cursor and any events
				// at-or-after the last persisted watermark — under
				// Parallelism>1 the watermark trails the highest
				// yielded seq, so most near-real-time unknowns are
				// still recoverable on restart, but events that fall
				// behind the watermark before a restart are
				// unreachable. Acceptable trade for cross-DID
				// throughput; revisit if the unknown-event rate ever
				// becomes non-trivial.
				c.cfg.Metrics.incUnknownEvents()
				c.logger.WarnContext(ctx, "unknown event kind",
					"seq", evt.Seq,
				)
				continue
			case isInvalid:
				// Whole-event validation drop (e.g. non-TID rev): the
				// event is recognized but spec-invalid, so no later
				// build can archive it — count it and advance the
				// cursor past it. No log line: hostile upstream input
				// must not be able to drive our log volume; the
				// labeled counter is the operator signal.
				c.cfg.DropMetrics.IncDropped(ingest.DropSourceLive, ive.Reason)
				span := trace.SpanFromContext(ctx)
				if span.IsRecording() {
					span.AddEvent("dropped_invalid_event", trace.WithAttributes(
						attribute.String("reason", string(ive.Reason)),
						attribute.String("did", ive.DID),
						attribute.Int64("seq", evt.Seq),
					))
				}
				// hypercerts: a dropped invalid event is resolved; it must not
				// hold the completed-event frontier back.
				c.completeUpstreamEvent(evt.Seq)
				continue
			case isDropped:
				// Per-op drops: missing record blocks (partial-CAR
				// commit from a non-canonical PDS) or spec-invalid op
				// paths. Bump the labeled counters and fall through to
				// archive the surviving ops (segEvts is non-nil and
				// contains the well-formed events). A misbehaving
				// upstream must NOT take the firehose down — a single
				// partial-CAR commit took down a multi-hour bootstrap
				// backfill before this arm was added.
				missingBlocks := 0
				for reason, n := range dme.CountByReason() {
					c.cfg.DropMetrics.AddDropped(ingest.DropSourceLive, reason, n)
					if reason == ingest.DropReasonMissingBlock {
						missingBlocks = n
					}
				}
				// One log line per affected event — for missing-block
				// drops only — keeps volume bounded under a misbehaving
				// PDS spamming the firehose; per-op detail is on
				// dme.Dropped for a future flag that wants it.
				// Validation drops are counter-only by contract.
				if missingBlocks > 0 {
					c.logger.WarnContext(ctx, "dropped ops with missing record blocks",
						"seq", evt.Seq,
						"count", missingBlocks,
						"did", dme.Dropped[0].DID,
					)
				}
			case err != nil:
				c.cfg.Metrics.incDecodeErrors()
				// Bad shape from upstream is invalid external input,
				// not local corruption. Count, log, and advance past
				// this recognized-but-malformed event so one bad repo
				// cannot wedge the firehose consumer forever. Internal
				// append/flush/pebble failures still return below.
				c.logger.WarnContext(ctx, "malformed upstream event",
					"seq", evt.Seq,
					"err", err,
				)
				c.noteUpstreamSeq(evt.Seq)
				continue
			}

			if stale, err := c.dropStaleOrderedAsyncResync(ctx, evt, segEvts); err != nil {
				return err
			} else if stale {
				continue
			}

			if c.cfg.OnUpstreamEventSeen != nil && evt.Resync == streaming.ResyncNone && len(segEvts) > 0 {
				c.cfg.OnUpstreamEventSeen(witnessed)
			}

			if replayed, err := c.dropReplayedAccountEvent(ctx, segEvts); err != nil {
				return err
			} else if replayed {
				c.noteUpstreamSeq(evt.Seq)
				continue
			}

			if replayed, err := c.dropReplayedIdentityEvent(ctx, segEvts); err != nil {
				return err
			} else if replayed {
				c.noteUpstreamSeq(evt.Seq)
				continue
			}

			// hypercerts: gated events are captured in the durable repair inbox
			// instead of the main archive (TECH-1171).
			if c.cfg.Repair != nil && evt.Sync == nil {
				if did := evtDID(evt); did != "" && c.cfg.Repair.IsGated(did) {
					handled, err := c.captureGatedEvent(ctx, evt, segEvts, witnessedAt)
					if err != nil {
						return err
					}
					if handled {
						c.completeUpstreamEvent(evt.Seq)
						continue
					}
				}
			}

			// hypercerts: A full sync must preserve newer per-collection snapshots.
			if len(segEvts) > 0 && segEvts[0].Kind == segment.KindSync {
				// hypercerts: bind and validate the whole replacement set before
				// any policy or column-width filter, and before either reconciler
				// or the unmanaged append fallback can publish a row.
				if err := c.preflightSync(ctx, evt, segEvts); err != nil {
					reason, rejected := syncInputRejection(err)
					if !rejected {
						return err
					}
					c.dropRejectedSync(evt.Seq, segEvts, reason)
					continue
				}
				segEvts = c.dropUnarchivableSyncRows(ctx, evt.Seq, segEvts)
				handled := false
				var reconcileErr error
				if c.cfg.Attribution != nil {
					if c.cfg.PolicyGate == nil || c.cfg.CollectionPolicy == nil {
						return fmt.Errorf("livestream: managed admission gate unavailable: %w", attribution.ErrInvalid)
					}
					if !c.customReconcileSnapshot {
						handled = true
						reconcileErr = c.reconcileManagedSync(ctx, segEvts)
					} else {
						reconcileErr = c.cfg.PolicyGate.Admit(ctx, func(policy selection.Policy) error {
							admittedCtx := policygate.WithAdmission(ctx, policy)
							if c.cfg.ReconcileSnapshot == nil {
								return fmt.Errorf("livestream: managed snapshot reconciler unavailable: %w", attribution.ErrInvalid)
							}
							fullPolicy, err := c.cfg.Attribution.LookupPolicy(policy.Revision)
							if err != nil {
								return fmt.Errorf("livestream: lookup policy history: %w", err)
							}
							metadata := ingest.AttributionMetadata{
								StreamID: c.cfg.AttributionStreamID, Policy: fullPolicy,
								Provenance: attribution.ProvenanceReconciliation,
							}
							// hypercerts: prepare the scoped marker before any replacement row
							// is published. A #sync envelope the marker codec or the segment
							// payload column cannot represent must be rejected here, while the
							// archive is unchanged, and dropped at the event boundary.
							scope := tombstone.SyncScope{Collections: policy.Collections, Paths: []string{}}
							for _, row := range segEvts[1:] {
								if row.Kind.IsMaterialization() && slices.Contains(policy.Collections, row.Collection) {
									scope.Paths = append(scope.Paths, row.Collection+"/"+row.Rkey)
								}
							}
							scopedPayload, err := tombstone.EncodeScopedSync(segEvts[0].Payload, scope)
							if err != nil {
								return err
							}
							scopedMarker := segEvts[0]
							scopedMarker.Payload = scopedPayload
							if err := validateSyncMarker(scopedMarker); err != nil {
								return err
							}
							handled, reconcileErr = c.writer.ReconcileSyncWithMetadata(admittedCtx, segEvts[0].DID, segEvts[0].Rev, segEvts[1:], policy.Collections, metadata)
							if reconcileErr != nil {
								return reconcileErr
							}
							segEvts[0].Payload = scopedPayload
							return c.writer.AppendAttributed(admittedCtx, &segEvts[0], ingest.AttributionMetadata{
								StreamID: c.cfg.AttributionStreamID, Policy: fullPolicy,
								Provenance: attribution.ProvenanceLive,
							})
						})
					}
				} else {
					handled, reconcileErr = c.writer.ReconcileSync(ctx, segEvts[0].DID, segEvts[0].Rev, segEvts[1:])
				}
				if reason, rejected := syncInputRejection(reconcileErr); rejected {
					// Only upstream input the archive cannot represent is
					// classified here; every rejection is raised before a
					// row is published. Storage, archive and attribution
					// failures stay fatal below.
					c.dropRejectedSync(evt.Seq, segEvts, reason)
					continue
				}
				if errors.Is(reconcileErr, ingest.ErrAccountUnavailable) {
					c.promoteSyncState(segEvts)
					c.completeUpstreamEvent(evt.Seq)
					continue
				}
				if reconcileErr != nil {
					return reconcileErr
				}
				if c.cfg.Attribution != nil {
					// The sync marker was appended under the same policy admission
					// as reconciliation, including successful empty/no-op results.
					c.syncReconciled(segEvts)
					c.promoteSyncState(segEvts)
					c.completeUpstreamEvent(evt.Seq)
					continue
				}
				if handled {
					c.syncReconciled(segEvts)
					c.promoteSyncState(segEvts)
					c.completeUpstreamEvent(evt.Seq)
					continue
				}
			}

			for i := range segEvts {
				if err := segment.ValidateEvent(segEvts[i]); err != nil {
					if errors.Is(err, segment.ErrFieldTooLong) {
						// Spec-valid but unrepresentable (e.g. a legal
						// 256–512 byte rkey exceeds our 255-byte
						// column): distinct reason so operators can
						// tell "garbage" from "we chose not to
						// represent". The log stays — these are rare
						// and each one is a deliberate archival gap.
						c.cfg.DropMetrics.IncDropped(ingest.DropSourceLive, ingest.DropReasonFieldTooLong)
						c.logger.WarnContext(ctx, "dropped unarchivable upstream event",
							"seq", evt.Seq,
							"kind", segEvts[i].Kind,
							"did_len", len(segEvts[i].DID),
							"collection_len", len(segEvts[i].Collection),
							"rkey_len", len(segEvts[i].Rkey),
							"rev_len", len(segEvts[i].Rev),
							"payload_len", len(segEvts[i].Payload),
							"err", err,
						)
						continue
					}
					return fmt.Errorf("livestream: invalid segment event: %w", err)
				}
				// Append runs the tombstone Observe hook internally
				// (ingest.Config.OnAppend) before any flush/seal.
				appendEvent := func(policy selection.Policy) error {
					if c.cfg.Attribution == nil {
						return c.writer.Append(ctx, &segEvts[i])
					}
					if policy.Revision == 0 {
						return fmt.Errorf("livestream: missing policy history: %w", attribution.ErrInvalid)
					}
					if !policyAllows(policy.Collections, &segEvts[i]) {
						segEvts[i].Seq = 0
						return nil
					}
					fullPolicy, err := c.cfg.Attribution.LookupPolicy(policy.Revision)
					if err != nil {
						return fmt.Errorf("livestream: lookup policy history: %w", err)
					}
					return c.writer.AppendAttributed(ctx, &segEvts[i], ingest.AttributionMetadata{
						StreamID:   c.cfg.AttributionStreamID,
						Policy:     fullPolicy,
						Provenance: attribution.ProvenanceLive,
					})
				}
				var appendErr error
				if c.cfg.Attribution != nil {
					if c.cfg.PolicyGate == nil || c.cfg.CollectionPolicy == nil {
						return fmt.Errorf("livestream: managed admission gate unavailable: %w", attribution.ErrInvalid)
					}
					appendErr = c.cfg.PolicyGate.Admit(ctx, appendEvent)
				} else {
					appendErr = appendEvent(selection.Policy{})
				}
				if appendErr != nil {
					return fmt.Errorf("livestream: append: %w", appendErr)
				}
				c.maybeTriggerCompaction()

				// Forward to downstream subscribers AFTER durable append.
				// hypercerts: Seq=0 means the policy filtered this row before storage.
				if c.cfg.OnEvent != nil && segEvts[i].Seq != 0 {
					c.cfg.OnEvent(&segEvts[i])
				}
			}

			c.syncReconciled(segEvts)
			c.promoteSyncState(segEvts)

			// Track the highest seq we've witnessed. Under
			// Parallelism>1 the seqs in this batch are in
			// completion order, so we max rather than store
			// blindly. lastUpstream is informational; the
			// cursor we persist comes from cursorValue() which
			// prefers atmos's watermark.
			c.completeUpstreamEvent(evt.Seq)
		}

		return nil
	})
}

// errSyncUnbound marks an empty replacement set whose fetched revision cannot
// be shown to be the #sync's own revision.
var errSyncUnbound = errors.New("livestream: empty sync replacement is not bound to the sync revision")

// errSyncMarkerUnarchivable marks a #sync marker wider than a segment column.
var errSyncMarkerUnarchivable = errors.New("livestream: sync marker cannot be archived")

// syncInputRejection classifies the errors that mean "this upstream #sync
// cannot be represented", as opposed to a local archive, storage or
// attribution failure. Rejected events are dropped whole.
func syncInputRejection(err error) (ingest.DropReason, bool) {
	switch {
	case err == nil:
		return "", false
	case errors.Is(err, ingest.ErrSyncRecordMismatch), errors.Is(err, errSyncUnbound):
		return ingest.DropReasonInvalidRev, true
	case errors.Is(err, tombstone.ErrScopedSyncEncode), errors.Is(err, errSyncMarkerUnarchivable):
		return ingest.DropReasonFieldTooLong, true
	}
	return "", false
}

func validateSyncMarker(marker segment.Event) error {
	err := segment.ValidateEvent(marker)
	if errors.Is(err, segment.ErrFieldTooLong) {
		return fmt.Errorf("%w: %w", errSyncMarkerUnarchivable, err)
	}
	if err != nil {
		return fmt.Errorf("livestream: invalid sync marker: %w", err)
	}
	return nil
}

// preflightSync establishes, before anything is filtered or published, that
// the replacement set belongs to this #sync: every row carries the marker's
// DID and revision and no key repeats. An empty set carries no revision of its
// own, so for a verifier-fetched #sync it is bound through the verifier's
// chain state, which records the revision of the repository that was actually
// fetched. An empty set that cannot be bound is rejected rather than
// reconciled as "the repository has no records".
//
// The chain state is per DID, not per event, so the check does not rely on
// which event produced it. It is a statement about content: the verifier
// holds a signed commit for this DID at exactly the #sync's revision whose
// data root is the empty tree, so the repository at that revision has no
// records. A later same-DID event that moved the state elsewhere makes a
// valid empty set fail the check, which is the safe direction (drop and
// recover).
func (c *Consumer) preflightSync(ctx context.Context, evt streaming.Event, segEvts []segment.Event) error {
	marker := segEvts[0]
	if err := ingest.ValidateSyncReplacementRows(marker.DID, marker.Rev, segEvts[1:]); err != nil {
		return err
	}
	if err := validateSyncMarker(marker); err != nil {
		return err
	}
	// ResyncAsync envelopes are synthesized from the fetched commit, so their
	// revision is the fetched revision by construction. ResyncNone is not
	// produced while a verifier is attached, which Config requires.
	if evt.Resync != streaming.ResyncSyncEvent {
		return nil
	}
	for i := range segEvts[1:] {
		if segEvts[1+i].Kind.IsMaterialization() {
			return nil
		}
	}
	state, err := c.cfg.Verifier.StateStore().LoadChain(ctx, atmos.DID(marker.DID))
	if err != nil {
		return fmt.Errorf("livestream: bind empty sync replacement: %w", err)
	}
	emptyRoot, err := emptyRepoRoot()
	if err != nil {
		return fmt.Errorf("livestream: bind empty sync replacement: %w", err)
	}
	if state == nil || state.Rev != marker.Rev || !state.Data.Equal(emptyRoot) {
		return errSyncUnbound
	}
	return nil
}

// emptyRepoRoot is the data root of a repository with no records.
var emptyRepoRoot = sync.OnceValues(func() (cbor.CID, error) {
	store := mst.NewMemBlockStore()
	return mst.NewTree(store).WriteBlocks(store)
})

// dropRejectedSync drops one unrepresentable #sync whole. Nothing was
// published for it, but the verifier has already staged chain state for the
// repository it fetched, and neither that state nor anything verified on top
// of it may become durable ahead of the archive. Promotion of chain state for
// the DID is therefore blocked until a later sync for it is reconciled. Where
// the DID has earlier chain state, the verifier falls back to it and the
// DID's next commit repairs through the ordinary resync path; see
// BlockChainPromotion for the case where it has none. The DID is also handed to
// the recovery sink when one is configured; that sink is asynchronous and
// bounded, so it is best effort. The upstream event itself is complete:
// redelivering it would be rejected again. Counter only: upstream input must
// not drive log volume.
func (c *Consumer) dropRejectedSync(seq int64, segEvts []segment.Event, reason ingest.DropReason) {
	did := segEvts[0].DID
	c.cfg.DropMetrics.IncDropped(ingest.DropSourceLive, reason)
	if c.cfg.SyncStateStore != nil {
		c.cfg.SyncStateStore.BlockChainPromotion(atmos.DID(did))
	}
	if c.cfg.DroppedEvents != nil {
		c.cfg.DroppedEvents(did, 1)
	}
	c.completeUpstreamEvent(seq)
}

// syncReconciled lifts the promotion block left by an earlier dropped #sync
// once a sync for the same DID has been reconciled into the archive.
func (c *Consumer) syncReconciled(segEvts []segment.Event) {
	if c.cfg.SyncStateStore == nil || len(segEvts) == 0 || segEvts[0].Kind != segment.KindSync {
		return
	}
	c.cfg.SyncStateStore.UnblockChainPromotion(atmos.DID(segEvts[0].DID))
}

// completeUpstreamEvent records that one upstream event was fully resolved,
// advancing the frontier the persisted cursor is taken from.
func (c *Consumer) completeUpstreamEvent(seq int64) {
	c.noteUpstreamSeq(seq)
	// hypercerts: repair booking requires completed upstream events (TECH-1171).
	if !c.upstreamLossEnabled() && c.cfg.Repair == nil {
		return
	}
	for {
		prev := c.processedUpstream.Load()
		if seq <= prev || c.processedUpstream.CompareAndSwap(prev, seq) {
			return
		}
	}
}

// dropUnarchivableSyncRows removes the #sync replacement rows (segEvts[1:])
// that exceed a segment column width, e.g. a spec-valid 256-512 byte rkey,
// counting them under field_too_long as the append loop does for other
// events. Reconciliation would otherwise reject the whole #sync as a fatal
// error, and a dropped row must not be listed among the scoped marker's
// present paths. Such a key can never have been archived, so dropping it
// leaves no stale row behind. One log line per event bounds the volume a
// hostile repo can drive.
func (c *Consumer) dropUnarchivableSyncRows(ctx context.Context, seq int64, segEvts []segment.Event) []segment.Event {
	kept := slices.DeleteFunc(segEvts[1:], func(row segment.Event) bool {
		return errors.Is(segment.ValidateEvent(row), segment.ErrFieldTooLong)
	})
	if dropped := len(segEvts) - 1 - len(kept); dropped > 0 {
		c.cfg.DropMetrics.AddDropped(ingest.DropSourceLive, ingest.DropReasonFieldTooLong, dropped)
		c.logger.WarnContext(ctx, "dropped unarchivable upstream sync replacement rows",
			"seq", seq,
			"count", dropped,
		)
	}
	return segEvts[:1+len(kept)]
}

func (c *Consumer) reconcileManagedSync(ctx context.Context, segEvts []segment.Event) error {
	gate := c.cfg.PolicyGate
	if gate == nil {
		return fmt.Errorf("livestream: managed admission gate unavailable: %w", attribution.ErrInvalid)
	}
	marker := segEvts[0]
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		lease, err := gate.Lease(ctx)
		if err != nil {
			return err
		}
		policy := lease.Policy()
		if policy.Revision == 0 {
			return fmt.Errorf("livestream: missing policy history: %w", attribution.ErrInvalid)
		}
		fullPolicy, err := c.cfg.Attribution.LookupPolicy(policy.Revision)
		if err != nil {
			return fmt.Errorf("livestream: lookup policy history: %w", err)
		}
		metadata := ingest.AttributionMetadata{
			StreamID: c.cfg.AttributionStreamID, Policy: fullPolicy,
			Provenance: attribution.ProvenanceReconciliation,
		}
		// hypercerts: prepare the scoped marker before any replacement row is
		// published. A #sync envelope the marker codec or the segment payload
		// column cannot represent is rejected while the archive is unchanged.
		scope := tombstone.SyncScope{Collections: policy.Collections, Paths: []string{}}
		for _, row := range segEvts[1:] {
			if row.Kind.IsMaterialization() && slices.Contains(policy.Collections, row.Collection) {
				scope.Paths = append(scope.Paths, row.Collection+"/"+row.Rkey)
			}
		}
		scopedPayload, err := tombstone.EncodeScopedSync(marker.Payload, scope)
		if err != nil {
			return err
		}
		scopedMarker := marker
		scopedMarker.Payload = scopedPayload
		if err := validateSyncMarker(scopedMarker); err != nil {
			return err
		}
		snapshot, err := ingest.SyncSnapshot(marker.DID, marker.Rev, segEvts[1:], policy.Collections, &metadata)
		if err != nil {
			return err
		}
		plan, err := c.writer.PrepareSnapshot(ctx, snapshot)
		if err != nil {
			if errors.Is(err, ingest.ErrSnapshotStale) {
				continue
			}
			return err
		}
		markerToAppend := marker
		err = c.writer.CommitSnapshot(ctx, plan, ingest.SnapshotCommitOptions{
			Gate: gate, Lease: lease,
			After: func(commitCtx context.Context, _ selection.Policy) error {
				markerToAppend.Payload = scopedPayload
				if err := c.writer.AppendAttributed(commitCtx, &markerToAppend, ingest.AttributionMetadata{
					StreamID: c.cfg.AttributionStreamID, Policy: fullPolicy,
					Provenance: attribution.ProvenanceLive,
				}); err != nil {
					return err
				}
				segEvts[0] = markerToAppend
				return nil
			},
		})
		if errors.Is(err, policygate.ErrPolicyChanged) || errors.Is(err, ingest.ErrSnapshotStale) {
			continue
		}
		return err
	}
}

func (c *Consumer) maybeTriggerCompaction() {
	if c.cfg.TombstoneCap <= 0 || c.cfg.CompactionTrigger == nil || c.cfg.Tombstones == nil {
		return
	}
	if c.cfg.Tombstones.Len() < c.cfg.TombstoneCap {
		return
	}
	select {
	case c.cfg.CompactionTrigger <- struct{}{}:
	default:
		if c.cfg.OnCompactionTriggerCoalesced != nil {
			c.cfg.OnCompactionTriggerCoalesced()
		}
	}
}

// upstreamLossEnabled reports whether this consumer writes the selected
// archive. Both bootstrap-live and steady-state consumption carry a
// collection policy; an embedded consumer without one keeps the upstream
// best-effort stream behavior.
func (c *Consumer) upstreamLossEnabled() bool {
	return c.cfg.CollectionPolicy != nil
}

// recordUpstreamLoss logs and durably records a known upstream continuity loss
// for selection-enabled consumption, then lets ingestion continue past it. A
// nil err means an OutdatedCursor info notice. Non-continuity errors are
// ignored so noteStreamError keeps its existing classification.
// hypercerts: Skipping is deliberate; the gap is surfaced in logs and in the
// durable marker rather than halting the process.
func (c *Consumer) recordUpstreamLoss(ctx context.Context, err error) {
	if !c.upstreamLossEnabled() {
		return
	}
	loss := UpstreamLoss{Version: 1, CursorKey: c.cfg.CursorKey, SafeCursor: c.processedUpstream.Load()}
	switch {
	case err == nil:
		loss.Reason = "outdated_cursor"
	case isGapError(err):
		gap := new(streaming.GapError)
		_ = errors.As(err, &gap)
		loss.Reason = "sequence_gap"
		loss.Expected = gap.Expected
		loss.Got = gap.Got
	default:
		return
	}
	c.logger.ErrorContext(ctx, "skipping upstream continuity loss",
		"reason", loss.Reason,
		"cursor_key", loss.CursorKey,
		"safe_cursor", loss.SafeCursor,
		"expected", loss.Expected,
		"got", loss.Got,
	)
	if c.cfg.OnUpstreamLoss != nil {
		c.cfg.OnUpstreamLoss(loss)
	}
	if recordErr := RecordUpstreamLossOnce(c.cfg.Store, loss); recordErr != nil {
		// A record failure must not stop ingestion, but it must be visible.
		c.logger.ErrorContext(ctx, "record upstream continuity loss", "err", recordErr)
	}
}

func isGapError(err error) bool {
	return errors.As(err, new(*streaming.GapError))
}

func (c *Consumer) noteUpstreamSeq(seq int64) {
	if seq <= 0 {
		return
	}
	for {
		prev := c.lastUpstream.Load()
		if seq <= prev || c.lastUpstream.CompareAndSwap(prev, seq) {
			return
		}
	}
}

// Writer returns the live consumer's ingest writer. May be nil before
// Open completes; after Open returns successfully, this is stable
// until Close. Used by callers (cmd/jetstream) that need a writer
// reference for cursor-replay handler wiring.
func (c *Consumer) Writer() *ingest.Writer {
	return c.writer
}

// PolicyGate returns the gate initialized with this consumer's writer.
func (c *Consumer) PolicyGate() *policygate.Gate { return c.cfg.PolicyGate }

func liveAppendObserver(cfg Config) func(*segment.Event) error {
	if cfg.Tombstones == nil && cfg.SyncStateStore == nil {
		return nil
	}
	ts := cfg.Tombstones
	ss := cfg.SyncStateStore
	return func(ev *segment.Event) error {
		if ts != nil {
			if err := ts.Observe(ev); err != nil {
				return err
			}
		}
		if ss != nil {
			switch ev.Kind {
			case segment.KindAccount:
				ss.RecordAccountSeq(atmos.DID(ev.DID), ev.UpstreamRelayCursor)
			case segment.KindIdentity:
				ss.RecordIdentitySeq(atmos.DID(ev.DID), ev.UpstreamRelayCursor)
			}
		}
		return nil
	}
}
