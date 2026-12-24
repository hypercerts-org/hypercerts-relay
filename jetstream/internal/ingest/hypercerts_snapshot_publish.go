package ingest

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"runtime"
	"slices"

	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble"
)

// ErrFinalizedBatchTooLarge reports an inbox drain record whose selected rows
// cannot fit into one durable segment block, so rows plus its finalize step
// would not be atomic. Callers split records at enqueue time or mark the
// repair incomplete rather than publishing a partially applied record.
var ErrFinalizedBatchTooLarge = errors.New("ingest: finalized batch exceeds one segment block")

// SnapshotTrailingRow is an additional attributed row published after the
// snapshot replacement rows in the final durable batch (for example the scoped
// KindSync marker). It carries its own provenance metadata.
type SnapshotTrailingRow struct {
	Event    segment.Event
	Metadata AttributionMetadata
}

// SnapshotPublishOptions controls chunked snapshot publication.
type SnapshotPublishOptions struct {
	Gate  *policygate.Gate
	Lease policygate.Lease
	// ChunkRows bounds replacement rows written per writer-lock acquisition.
	// Zero selects 128.
	ChunkRows int
	// Yield runs between chunks after writer locks are released.
	Yield func(context.Context) error

	// Trailing rows are appended after every replacement row and are staged in
	// the same final durable batch as the snapshot boundary and finalize hook.
	Trailing []SnapshotTrailingRow

	// FinalizeBatch stages additional metadata into the final synced durable
	// batch (for example a chain-state advance or inbox/job metadata update).
	FinalizeBatch func(*pebble.Batch) error
	// OnFinalize reports whether the final durable batch committed. It runs
	// exactly once, including when publication aborts before writing.
	OnFinalize func(committed bool)
	// OnChunk runs after each chunk's rows are durable, with the total number
	// of replacement rows committed so far.
	OnChunk func(committedRows int) error
	// OnNoop runs when the prepared cut already has a newer sync revision and
	// publication writes nothing (no trailing rows, boundary, or FinalizeBatch).
	OnNoop func()
}

type publishItem struct {
	event    segment.Event
	metadata *AttributionMetadata
}

type publishAccepted struct {
	acceptedCandidate
	metadata *AttributionMetadata
}

func (w *Writer) preparePublishCandidates(ctx context.Context, items []publishItem) ([]publishAccepted, error) {
	var accepted []publishAccepted
	for i := range items {
		item := &items[i]
		if err := segment.ValidateEvent(item.event); err != nil {
			return nil, err
		}
		if item.metadata != nil {
			if err := w.validateAppendMetadata(item.metadata); err != nil {
				return nil, err
			}
		} else if w.cfg.Attribution != nil {
			return nil, fmt.Errorf("ingest: attributed writer requires batch metadata")
		}
		candidate, ok, err := w.batchCandidate(ctx, &item.event, w.nextSeq+uint64(len(accepted)), item.metadata)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		accepted = append(accepted, publishAccepted{
			acceptedCandidate: acceptedCandidate{event: candidate, originalIndex: i},
			metadata:          item.metadata,
		})
	}
	if w.cfg.Attribution == nil || len(accepted) == 0 {
		return accepted, nil
	}
	// Group by metadata pointer and prepare attribution once per group.
	groups := map[*AttributionMetadata][]int{}
	var order []*AttributionMetadata
	for i := range accepted {
		meta := accepted[i].metadata
		if meta == nil {
			return nil, fmt.Errorf("ingest: attributed writer requires batch metadata")
		}
		if _, ok := groups[meta]; !ok {
			order = append(order, meta)
		}
		groups[meta] = append(groups[meta], i)
	}
	for _, meta := range order {
		indices := groups[meta]
		if meta.Source != nil {
			for _, idx := range indices {
				prepared, err := w.cfg.Attribution.PrepareSegment(accepted[idx].event, meta.StreamID, meta.Policy, meta.Provenance, meta.Boundary, meta.Source)
				if err != nil {
					return nil, errors.Join(w.wrapSegmentPersistenceError("preparing batch attribution", fmt.Errorf("ingest: prepare attribution: %w", err)), w.discardPublishAttributions(accepted))
				}
				accepted[idx].prepared = prepared
			}
			continue
		}
		events := make([]segment.Event, len(indices))
		for j, idx := range indices {
			events[j] = accepted[idx].event
		}
		prepared, err := w.cfg.Attribution.PrepareSegments(events, meta.StreamID, meta.Policy, meta.Provenance, meta.Boundary)
		if err != nil {
			return nil, errors.Join(w.wrapSegmentPersistenceError("preparing batch attribution", fmt.Errorf("ingest: prepare attribution: %w", err)), w.discardPublishAttributions(accepted))
		}
		for j, idx := range indices {
			accepted[idx].prepared = prepared[j]
		}
	}
	return accepted, nil
}

func (w *Writer) discardPublishAttributions(accepted []publishAccepted) error {
	if w.cfg.Attribution == nil {
		return nil
	}
	var err error
	for i := range accepted {
		if accepted[i].metadata == nil {
			continue
		}
		if len(accepted[i].prepared.Fingerprint) == 0 && accepted[i].prepared.Event.Seq == 0 {
			continue
		}
		err = errors.Join(err, w.cfg.Attribution.DiscardPrepared(accepted[i].prepared))
	}
	return err
}

func (w *Writer) withPublishLocks(fn func() error) error {
	w.drainMu.Lock()
	defer w.drainMu.Unlock()
	if w.async != nil {
		w.asyncJobs.Wait()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return fn()
}

// PublishSnapshot publishes a prepared snapshot in bounded chunks while
// preserving 1170's atomic final boundary. Replacement rows are appended and
// flushed per chunk with writer locks released between chunks. Policy is
// validated for every chunk under the short admission token; a revision change
// returns ErrPolicyChanged before the next chunk writes. Final rows, trailing
// rows, snapshot boundary, and FinalizeBatch share one durable batch.
func (w *Writer) PublishSnapshot(ctx context.Context, plan *SnapshotPlan, opts SnapshotPublishOptions) error {
	if plan == nil || plan.writer != w {
		return fmt.Errorf("ingest: invalid snapshot plan")
	}
	defer plan.Close()
	committedFinal := false
	if opts.OnFinalize != nil {
		defer func() { opts.OnFinalize(committedFinal) }()
	}
	if opts.ChunkRows <= 0 {
		opts.ChunkRows = 128
	}
	run := func() error {
		var (
			rows          []segment.Event
			metadata      *AttributionMetadata
			boundaryKey   []byte
			boundaryBytes []byte
			noop          bool
			resolved      bool
		)
		resolve := func() error {
			if resolved {
				return nil
			}
			return w.withPublishLocks(func() error {
				if w.closed {
					return ErrClosed
				}
				if guard := w.cfg.SnapshotRewriteGuard; guard != nil && guard.RewriteEpoch() != plan.epoch {
					return ErrSnapshotStale
				}
				var delta []snapshotWatchRow
				if plan.watchID != 0 {
					if watch := w.removeSnapshotWatchLocked(plan.watchID); watch != nil {
						delta = watch.rows
					}
					plan.watchID = 0
				}
				state := plan.base.clone()
				if len(delta) > 1 {
					sortSnapshotRows(delta)
				}
				for i := range delta {
					if err := state.observe(plan.snapshot, delta[i].event); err != nil {
						return err
					}
				}
				if state.accountUnavailable {
					return ErrAccountUnavailable
				}
				if plan.noop || state.syncRev > plan.snapshot.Rev {
					noop = true
					resolved = true
					return nil
				}
				var err error
				rows, err = state.planReplacement(plan.snapshot)
				if err != nil {
					return err
				}
				metadata, err = w.prepareSnapshotMetadata(plan.snapshot)
				if err != nil {
					return err
				}
				boundaryKey, boundaryBytes, err = w.snapshotBoundaryBytes(plan.snapshot)
				if err != nil {
					return err
				}
				resolved = true
				return nil
			})
		}

		// Resolve from the captured archive cut without writing.
		if err := w.withGateToken(ctx, opts, func(selection.Policy) error { return resolve() }); err != nil {
			return err
		}
		if noop {
			if opts.OnNoop != nil {
				opts.OnNoop()
			}
			return nil
		}

		finalizeExtra := func(b *pebble.Batch) error {
			if boundaryKey != nil {
				if err := b.Set(boundaryKey, boundaryBytes, nil); err != nil {
					return fmt.Errorf("ingest: stage snapshot boundary: %w", err)
				}
			}
			if opts.FinalizeBatch != nil {
				return opts.FinalizeBatch(b)
			}
			return nil
		}

		committedRows := 0
		writeChunk := func(items []publishItem, final bool, nextCommitted int) error {
			err := w.withGateToken(ctx, opts, func(selection.Policy) error {
				return runGuardedCommit(ctx, func() error {
					return w.withPublishLocks(func() error {
						if w.closed {
							return ErrClosed
						}
						if guard := w.cfg.SnapshotRewriteGuard; guard != nil && guard.RewriteEpoch() != plan.epoch {
							return ErrSnapshotStale
						}
						if len(items) == 0 {
							if !final {
								return nil
							}
							previous := w.durableBatchExtra
							w.durableBatchExtra = finalizeExtra
							err := w.flushAndRotateLocked(ctx)
							w.durableBatchExtra = previous
							if err != nil {
								return err
							}
							committedFinal = true
							return nil
						}
						accepted, err := w.preparePublishCandidates(ctx, items)
						if err != nil {
							return err
						}
						finalFlushed := false
						for i := range accepted {
							acc := &accepted[i]
							full, appendErr := w.active.Append(acc.event)
							if appendErr != nil {
								appendErr = w.wrapSegmentPersistenceError("appending batch event", fmt.Errorf("ingest: append: %w", appendErr))
								return errors.Join(appendErr, w.discardPublishAttributions(accepted[i:]))
							}
							if publishErr := w.publishBatchCandidate(&acc.acceptedCandidate, &items[acc.originalIndex].event, acc.metadata); publishErr != nil {
								return errors.Join(publishErr, w.discardPublishAttributions(accepted[i+1:]))
							}
							if full {
								if final && i == len(accepted)-1 {
									previous := w.durableBatchExtra
									w.durableBatchExtra = finalizeExtra
									err := w.flushAndRotateLocked(ctx)
									w.durableBatchExtra = previous
									if err != nil {
										return err
									}
									finalFlushed = true
								} else if err := w.flushAndRotateLocked(ctx); err != nil {
									return err
								}
							}
						}
						if final {
							if !finalFlushed {
								previous := w.durableBatchExtra
								w.durableBatchExtra = finalizeExtra
								err := w.flushAndRotateLocked(ctx)
								w.durableBatchExtra = previous
								if err != nil {
									return err
								}
							}
							committedFinal = true
						} else if len(accepted) > 0 {
							if err := w.flushAndRotateLocked(ctx); err != nil {
								return err
							}
						}
						return nil
					})
				})
			})
			if err != nil {
				return err
			}
			if opts.OnChunk != nil && !final {
				if cbErr := opts.OnChunk(nextCommitted); cbErr != nil {
					return cbErr
				}
			}
			return nil
		}

		trailingItems := make([]publishItem, 0, len(opts.Trailing))
		for i := range opts.Trailing {
			meta := opts.Trailing[i].Metadata
			var metaPtr *AttributionMetadata
			if meta.StreamID != "" || meta.Policy.Revision != 0 {
				metaPtr = &meta
			}
			trailingItems = append(trailingItems, publishItem{event: opts.Trailing[i].Event, metadata: metaPtr})
		}

		if len(rows) == 0 {
			if err := writeChunk(trailingItems, true, committedRows); err != nil {
				return err
			}
		} else {
			for start := 0; start < len(rows); {
				end := min(start+opts.ChunkRows, len(rows))
				finalRows := end == len(rows)
				items := make([]publishItem, 0, end-start+len(trailingItems))
				for i := start; i < end; i++ {
					row := rows[i]
					items = append(items, publishItem{event: row, metadata: metadata})
				}
				if finalRows {
					items = append(items, trailingItems...)
				}
				committedRows = end
				if err := writeChunk(items, finalRows, committedRows); err != nil {
					return err
				}
				start = end
				if !finalRows && opts.Yield != nil {
					if err := opts.Yield(ctx); err != nil {
						return err
					}
				} else if !finalRows {
					runtime.Gosched()
				}
			}
		}
		if opts.OnChunk != nil && len(rows) > 0 {
			if err := opts.OnChunk(committedRows); err != nil {
				return err
			}
		}
		return nil
	}
	if guard := w.cfg.SnapshotRewriteGuard; guard != nil {
		return guard.WithSnapshotCommitLock(func() error {
			if guard.RewriteEpoch() != plan.epoch {
				return ErrSnapshotStale
			}
			return run()
		})
	}
	return run()
}

func sortSnapshotRows(rows []snapshotWatchRow) {
	// Keep the dependency small and deterministic: insertion sort is enough
	// for the small per-DID watch windows expected at commit.
	for i := 1; i < len(rows); i++ {
		for j := i; j > 0 && rows[j].event.Seq < rows[j-1].event.Seq; j-- {
			rows[j], rows[j-1] = rows[j-1], rows[j]
		}
	}
}

func (w *Writer) withGateToken(ctx context.Context, opts SnapshotPublishOptions, fn func(selection.Policy) error) error {
	if opts.Gate != nil {
		return opts.Gate.Commit(ctx, opts.Lease, fn)
	}
	return fn(selection.Policy{})
}

// MaxEventsPerBlock returns the writer's configured event capacity per segment
// block. Repair inbox records must fit within one block to keep rows plus
// finalize metadata atomic.
func (w *Writer) MaxEventsPerBlock() int {
	return w.cfg.MaxEventsPerBlock
}

type archiveEventSig struct {
	kind       segment.Kind
	collection string
	rkey       string
	rev        string
	payload    [32]byte
}

func eventArchiveSig(row segment.Event) archiveEventSig {
	return archiveEventSig{
		kind: row.Kind, collection: row.Collection, rkey: row.Rkey,
		rev: row.Rev, payload: sha256.Sum256(row.Payload),
	}
}

// ArchiveContainsEvents reports whether every target event is already present
// in the archive cut (with distinct archive sequence numbers per duplicate
// target). Repair inbox drain uses this after a crash to avoid duplicating
// rows whose segment block fsynced before the Pebble inbox deletion committed.
func (w *Writer) ArchiveContainsEvents(ctx context.Context, did string, targets []segment.Event) (bool, error) {
	if len(targets) == 0 {
		return true, nil
	}
	want := make(map[archiveEventSig]int, len(targets))
	for i := range targets {
		want[eventArchiveSig(targets[i])]++
	}
	found := make(map[archiveEventSig]map[uint64]struct{}, len(targets))
	observe := func(rows []segment.Event) error {
		for i := range rows {
			row := rows[i]
			if row.DID != did {
				continue
			}
			sig := eventArchiveSig(row)
			if want[sig] == 0 {
				continue
			}
			set := found[sig]
			if set == nil {
				set = map[uint64]struct{}{}
				found[sig] = set
			}
			seq := row.Seq
			if seq == 0 {
				// Defensive unique key for a malformed row without seq.
				seq = ^uint64(0) - uint64(len(set))
			}
			set[seq] = struct{}{}
		}
		return nil
	}
	var epoch uint64
	guard := w.cfg.SnapshotRewriteGuard
	if guard != nil {
		epoch = guard.RewriteEpoch()
	}
	cut, watchID, err := w.captureSnapshotCut(Snapshot{DID: did})
	if err != nil {
		return false, err
	}
	if watchID != 0 {
		defer w.releaseSnapshotWatch(watchID)
	}
	if guard != nil && guard.RewriteEpoch() != epoch {
		return false, ErrSnapshotStale
	}
	scanErr := w.scanSnapshotArchiveCut(ctx, Snapshot{DID: did}, cut, observe)
	if guard != nil && guard.RewriteEpoch() != epoch {
		return false, ErrSnapshotStale
	}
	if scanErr != nil {
		return false, scanErr
	}
	for _, entry := range cut.pending {
		if entry == nil {
			continue
		}
		if err := observe([]segment.Event{*entry.Event()}); err != nil {
			return false, err
		}
	}
	for sig, need := range want {
		if len(found[sig]) < need {
			return false, nil
		}
	}
	return true, nil
}

// ArchiveLatestRecordRevs scans one archive cut and returns the newest
// archived commit row per collection/rkey for did within collections. Repair
// inbox apply uses it to detect rows superseded by newer state archived while
// the repair keys were ignored (for example during a rollback window).
func (w *Writer) ArchiveLatestRecordRevs(ctx context.Context, did string, collections []string) (map[string]segment.Event, error) {
	latest := map[string]segment.Event{}
	if did == "" || len(collections) == 0 {
		return latest, nil
	}
	observe := func(rows []segment.Event) error {
		for i := range rows {
			row := rows[i]
			if row.DID != did || !row.Kind.IsCommit() || !slices.Contains(collections, row.Collection) {
				continue
			}
			key := row.Collection + "/" + row.Rkey
			old, ok := latest[key]
			if !ok || row.Rev > old.Rev || (row.Rev == old.Rev && row.Seq > old.Seq) {
				row.Payload = nil
				latest[key] = row
			}
		}
		return nil
	}
	var epoch uint64
	guard := w.cfg.SnapshotRewriteGuard
	if guard != nil {
		epoch = guard.RewriteEpoch()
	}
	cut, watchID, err := w.captureSnapshotCut(Snapshot{DID: did, Collections: collections})
	if err != nil {
		return nil, err
	}
	if watchID != 0 {
		defer w.releaseSnapshotWatch(watchID)
	}
	if guard != nil && guard.RewriteEpoch() != epoch {
		return nil, ErrSnapshotStale
	}
	scanErr := w.scanSnapshotArchiveCut(ctx, Snapshot{DID: did, Collections: collections}, cut, observe)
	if guard != nil && guard.RewriteEpoch() != epoch {
		return nil, ErrSnapshotStale
	}
	if scanErr != nil {
		return nil, scanErr
	}
	for _, entry := range cut.pending {
		if entry == nil {
			continue
		}
		if err := observe([]segment.Event{*entry.Event()}); err != nil {
			return nil, err
		}
	}
	return latest, nil
}

// AppendBatchFinalized appends events with metadata and executes finalize in
// the same synced durable Pebble batch. Empty events commit a metadata-only
// batch. The caller is responsible for policy gating; this is used by the
// repair inbox drain so applying rows, advancing chain state, and deleting the
// inbox record are atomic across crashes.
func (w *Writer) AppendBatchFinalized(ctx context.Context, events []segment.Event, metadata *AttributionMetadata, finalize func(*pebble.Batch) error, onFinalize func(bool)) error {
	if len(events) > w.cfg.MaxEventsPerBlock {
		return fmt.Errorf("%w: %d events exceeds block capacity %d", ErrFinalizedBatchTooLarge, len(events), w.cfg.MaxEventsPerBlock)
	}
	committed := false
	defer func() {
		if onFinalize != nil {
			onFinalize(committed)
		}
	}()
	w.drainMu.Lock()
	defer w.drainMu.Unlock()
	if w.async != nil {
		w.asyncJobs.Wait()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if w.active.Pending()+len(events) > w.cfg.MaxEventsPerBlock && w.active.Pending() > 0 {
		if err := w.flushAndRotateLocked(ctx); err != nil {
			return err
		}
	}
	extra := func(b *pebble.Batch) error {
		if finalize == nil {
			return nil
		}
		return finalize(b)
	}
	if len(events) == 0 {
		previous := w.durableBatchExtra
		w.durableBatchExtra = extra
		err := w.flushAndRotateLocked(ctx)
		w.durableBatchExtra = previous
		if err != nil {
			return err
		}
		committed = true
		return nil
	}
	items := make([]publishItem, len(events))
	for i := range events {
		meta := metadata
		items[i] = publishItem{event: events[i], metadata: meta}
	}
	accepted, err := w.preparePublishCandidates(ctx, items)
	if err != nil {
		return err
	}
	finalFlushed := false
	for i := range accepted {
		acc := &accepted[i]
		full, appendErr := w.active.Append(acc.event)
		if appendErr != nil {
			appendErr = w.wrapSegmentPersistenceError("appending batch event", fmt.Errorf("ingest: append: %w", appendErr))
			return errors.Join(appendErr, w.discardPublishAttributions(accepted[i:]))
		}
		if publishErr := w.publishBatchCandidate(&acc.acceptedCandidate, &items[acc.originalIndex].event, acc.metadata); publishErr != nil {
			return errors.Join(publishErr, w.discardPublishAttributions(accepted[i+1:]))
		}
		if full {
			if i == len(accepted)-1 {
				previous := w.durableBatchExtra
				w.durableBatchExtra = extra
				err := w.flushAndRotateLocked(ctx)
				w.durableBatchExtra = previous
				if err != nil {
					return err
				}
				finalFlushed = true
			} else {
				if err := w.flushAndRotateLocked(ctx); err != nil {
					return err
				}
			}
		}
	}
	if !finalFlushed {
		previous := w.durableBatchExtra
		w.durableBatchExtra = extra
		err := w.flushAndRotateLocked(ctx)
		w.durableBatchExtra = previous
		if err != nil {
			return err
		}
	}
	committed = true
	return nil
}
