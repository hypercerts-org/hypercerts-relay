package ingest

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble"
)

// ErrSnapshotStale reports that the archive cut a snapshot plan was prepared
// from was invalidated by an in-place segment rewrite. Callers discard the plan
// and prepare again from a fresh cut.
var ErrSnapshotStale = errors.New("ingest: snapshot archive cut stale")

type snapshotCommitGuardKey struct{}

// CommitGuard wraps the durable part of CommitSnapshot: the row writes and
// After. It must either reject without calling commit, or call commit once and
// keep whatever it validated unchangeable until commit returns.
type CommitGuard func(ctx context.Context, commit func() error) error

// WithCommitGuard attaches a guard that CommitSnapshot runs under the policy
// admission token. The jobs manager uses it so a job cannot be canceled between
// validation and the durable write. Guards nest if several are attached; the
// first attached is outermost.
func WithCommitGuard(ctx context.Context, guard CommitGuard) context.Context {
	if guard == nil {
		return ctx
	}
	outer, _ := ctx.Value(snapshotCommitGuardKey{}).(CommitGuard)
	if outer == nil {
		return context.WithValue(ctx, snapshotCommitGuardKey{}, guard)
	}
	return context.WithValue(ctx, snapshotCommitGuardKey{}, CommitGuard(func(ctx context.Context, commit func() error) error {
		return outer(ctx, func() error { return guard(ctx, commit) })
	}))
}

func runGuardedCommit(ctx context.Context, commit func() error) error {
	guard, _ := ctx.Value(snapshotCommitGuardKey{}).(CommitGuard)
	if guard == nil {
		return commit()
	}
	return guard(ctx, commit)
}

// HasCustomReconcileSnapshot reports whether the writer was configured with an
// injected snapshot reconciler (tests and embedding tools) instead of its
// built-in two-phase reconciliation.
func (w *Writer) HasCustomReconcileSnapshot() bool {
	return w != nil && w.cfg.ReconcileSnapshot != nil
}

// SnapshotCommitOptions binds a prepared snapshot commit to its optional policy
// lease and optional short post-commit action. When Gate is set, Commit validates
// Lease's revision under the exclusive admission token before writing anything,
// and After runs under that same token after the boundary is durable. After is
// used by live #sync reconciliation to append its scoped marker with the exact
// admitted policy revision and scope.
type SnapshotCommitOptions struct {
	Gate  *policygate.Gate
	Lease policygate.Lease
	After func(context.Context, selection.Policy) error
}

// SnapshotPlan is an off-lock prepared snapshot reconciliation. It holds no
// writer, policy, or rewrite locks and performs no writes until CommitSnapshot.
type SnapshotPlan struct {
	mu       sync.Mutex
	writer   *Writer
	snapshot Snapshot
	base     *snapshotArchiveState
	watchID  uint64
	epoch    uint64
	noop     bool
	closed   bool
}

// Close releases the plan's writer watch without writing anything. Idempotent
// and safe after CommitSnapshot.
func (p *SnapshotPlan) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	if p.writer != nil && p.watchID != 0 {
		p.writer.releaseSnapshotWatch(p.watchID)
		p.watchID = 0
	}
	return nil
}

// HasSyncMarker reports whether the prepared archive cut already contains a
// scoped KindSync marker at rev (for example one written by a failed final
// repair batch whose segment bytes preceded the Pebble commit).
func (p *SnapshotPlan) HasSyncMarker(rev string) bool {
	if p == nil || p.base == nil || rev == "" {
		return false
	}
	return p.base.syncMarkers[rev]
}

type snapshotWatchRow struct{ event segment.Event }

type snapshotWatch struct {
	id     uint64
	did    string
	cutSeq uint64
	rows   []snapshotWatchRow
}

func cloneWatchEvent(ev segment.Event) segment.Event {
	out := ev
	out.DID = strings.Clone(ev.DID)
	out.Collection = strings.Clone(ev.Collection)
	out.Rkey = strings.Clone(ev.Rkey)
	out.Rev = strings.Clone(ev.Rev)
	if ev.Kind == segment.KindAccount || ev.Kind == segment.KindSync {
		out.Payload = append([]byte(nil), ev.Payload...)
	} else {
		out.Payload = nil
	}
	return out
}

// registerSnapshotWatchLocked starts recording every row accepted for did from
// cutSeq onward until the plan commits or closes. Caller holds w.mu.
func (w *Writer) registerSnapshotWatchLocked(did string, cutSeq uint64) uint64 {
	w.nextSnapshotWatcherID++
	id := w.nextSnapshotWatcherID
	if w.snapshotWatchers == nil {
		w.snapshotWatchers = map[uint64]*snapshotWatch{}
	}
	if w.snapshotWatchersByDID == nil {
		w.snapshotWatchersByDID = map[string][]*snapshotWatch{}
	}
	watch := &snapshotWatch{id: id, did: did, cutSeq: cutSeq}
	w.snapshotWatchers[id] = watch
	w.snapshotWatchersByDID[did] = append(w.snapshotWatchersByDID[did], watch)
	return id
}

func (w *Writer) removeSnapshotWatchLocked(id uint64) *snapshotWatch {
	if id == 0 || w.snapshotWatchers == nil {
		return nil
	}
	watch, ok := w.snapshotWatchers[id]
	if !ok {
		return nil
	}
	delete(w.snapshotWatchers, id)
	watches := w.snapshotWatchersByDID[watch.did]
	kept := watches[:0]
	for _, candidate := range watches {
		if candidate.id != id {
			kept = append(kept, candidate)
		}
	}
	if len(kept) == 0 {
		delete(w.snapshotWatchersByDID, watch.did)
	} else {
		w.snapshotWatchersByDID[watch.did] = kept
	}
	return watch
}

func (w *Writer) releaseSnapshotWatch(id uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.removeSnapshotWatchLocked(id)
}

// recordSnapshotWatchLocked records an accepted row for any active snapshot
// prepare watching its DID. Caller holds w.mu after Seq assignment.
func (w *Writer) recordSnapshotWatchLocked(ev *segment.Event) {
	if ev == nil || len(w.snapshotWatchersByDID) == 0 {
		return
	}
	watches := w.snapshotWatchersByDID[ev.DID]
	if len(watches) == 0 {
		return
	}
	for _, watch := range watches {
		if ev.Seq < watch.cutSeq {
			continue
		}
		watch.rows = append(watch.rows, snapshotWatchRow{event: cloneWatchEvent(*ev)})
	}
}

type snapshotCut struct {
	cutSeq        uint64
	durableSeq    uint64
	activeIdx     uint64
	activePath    string
	activeRange   ActiveFlushedRange
	activeRangeOK bool
	pending       []*ReadLogEntry
	epoch         uint64
}

func cloneSnapshot(snapshot Snapshot) Snapshot {
	out := snapshot
	out.Collections = slices.Clone(snapshot.Collections)
	out.Records = append([]segment.Event(nil), snapshot.Records...)
	out.PresentPaths = slices.Clone(snapshot.PresentPaths)
	if snapshot.AppendMetadata != nil {
		metadata := *snapshot.AppendMetadata
		metadata.Policy.Collections = slices.Clone(metadata.Policy.Collections)
		if metadata.Boundary.Seq != nil {
			seq := *metadata.Boundary.Seq
			metadata.Boundary.Seq = &seq
		}
		if metadata.Boundary.SnapshotID != nil {
			id := *metadata.Boundary.SnapshotID
			metadata.Boundary.SnapshotID = &id
		}
		out.AppendMetadata = &metadata
	}
	return out
}

func (s *snapshotArchiveState) clone() *snapshotArchiveState {
	out := &snapshotArchiveState{
		latest:             make(map[string]segment.Event, len(s.latest)),
		syncRev:            s.syncRev,
		syncMarkers:        map[string]bool{},
		accountSeq:         s.accountSeq,
		accountUnavailable: s.accountUnavailable,
	}
	for rev := range s.syncMarkers {
		out.syncMarkers[rev] = true
	}
	for key, row := range s.latest {
		out.latest[key] = row
	}
	return out
}

func (w *Writer) captureSnapshotCut(snapshot Snapshot) (snapshotCut, uint64, error) {
	var epoch uint64
	if guard := w.cfg.SnapshotRewriteGuard; guard != nil {
		epoch = guard.RewriteEpoch()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return snapshotCut{}, 0, ErrClosed
	}
	cut := snapshotCut{
		cutSeq:     w.nextSeq,
		durableSeq: w.durableNextSeq,
		activeIdx:  w.activeIdx,
		epoch:      epoch,
	}
	cut.activePath = filepath.Join(w.cfg.SegmentsDir, SegmentFilename(cut.activeIdx))
	if w.active != nil {
		if start, end, ok := w.active.FlushedRangeFromSeq(1); ok {
			cut.activeRange = ActiveFlushedRange{Index: cut.activeIdx, StartOffset: start, EndOffset: end}
			cut.activeRangeOK = true
		}
	}
	cut.pending = w.readLog.readLogEntriesInRange(cut.durableSeq, cut.cutSeq)
	watchID := w.registerSnapshotWatchLocked(snapshot.DID, cut.cutSeq)
	return cut, watchID, nil
}

// PrepareSnapshot scans the archive from one coherent cut and plans replacement
// rows and deletes without holding writer locks, the policy gate token, or the
// rewrite lock across archive IO. Concurrent appends after the cut are tracked
// by a per-DID watch and merged at commit, so newer live rows still win.
func (w *Writer) PrepareSnapshot(ctx context.Context, snapshot Snapshot) (*SnapshotPlan, error) {
	snapshot = cloneSnapshot(snapshot)
	cut, watchID, err := w.captureSnapshotCut(snapshot)
	if err != nil {
		return nil, err
	}
	release := func() {
		if watchID != 0 {
			w.releaseSnapshotWatch(watchID)
		}
	}
	state := &snapshotArchiveState{latest: map[string]segment.Event{}, syncMarkers: map[string]bool{}}
	if err := w.scanPreparedSnapshot(ctx, snapshot, cut, state); err != nil {
		release()
		return nil, err
	}
	if err := observePendingSnapshotRows(ctx, snapshot, cut, state); err != nil {
		release()
		return nil, err
	}
	if state.accountUnavailable {
		release()
		return nil, ErrAccountUnavailable
	}
	if state.syncRev > snapshot.Rev {
		release()
		return &SnapshotPlan{writer: w, snapshot: snapshot, base: state, epoch: cut.epoch, noop: true}, nil
	}
	if w.cfg.Attribution != nil && snapshot.AppendMetadata == nil {
		release()
		return nil, fmt.Errorf("ingest: managed snapshot requires append metadata: %w", attribution.ErrInvalid)
	}
	if snapshot.AppendMetadata != nil && w.cfg.Attribution == nil {
		release()
		return nil, fmt.Errorf("ingest: snapshot append metadata requires attribution manager: %w", attribution.ErrInvalid)
	}
	if _, err := state.planReplacement(snapshot); err != nil {
		release()
		return nil, err
	}
	return &SnapshotPlan{
		writer:   w,
		snapshot: snapshot,
		base:     state,
		watchID:  watchID,
		epoch:    cut.epoch,
	}, nil
}

func (w *Writer) scanPreparedSnapshot(ctx context.Context, snapshot Snapshot, cut snapshotCut, state *snapshotArchiveState) error {
	filtered := func(events []segment.Event) error {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("snapshot archive scan: %w", err)
		}
		for i := range events {
			row := events[i]
			if row.Seq >= cut.cutSeq {
				continue
			}
			if err := state.observe(snapshot, row); err != nil {
				return err
			}
		}
		return nil
	}
	return w.scanSnapshotArchiveCut(ctx, snapshot, cut, filtered)
}

func observePendingSnapshotRows(ctx context.Context, snapshot Snapshot, cut snapshotCut, state *snapshotArchiveState) error {
	for _, entry := range cut.pending {
		if entry == nil {
			continue
		}
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("snapshot archive scan: %w", err)
		}
		row := *entry.Event()
		if row.Seq >= cut.cutSeq {
			continue
		}
		if err := state.observe(snapshot, row); err != nil {
			return err
		}
	}
	return nil
}

func skipSnapshotSegmentPath(path string, activeIdx uint64) bool {
	idx, ok := ParseSegmentIndex(filepath.Base(path))
	if !ok {
		return false
	}
	// Files at or above the cut's active index either are the captured active
	// generation (read by exact byte range) or were created after the cut and
	// hold only rows the watch tracks.
	return idx >= activeIdx
}

func (w *Writer) scanSnapshotArchiveCut(ctx context.Context, snapshot Snapshot, cut snapshotCut, visit func([]segment.Event) error) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("snapshot archive scan: %w", err)
	}
	did := snapshot.DID
	selector := w.cfg.SnapshotSelector
	fallback := func() error {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("snapshot archive scan: %w", err)
		}
		files, err := SegmentFilesFS(w.cfg.FS, w.cfg.SegmentsDir)
		if err != nil {
			return err
		}
		for _, file := range files {
			if err := ctx.Err(); err != nil {
				return fmt.Errorf("snapshot archive scan: %w", err)
			}
			if skipSnapshotSegmentPath(file.Path, cut.activeIdx) {
				continue
			}
			if err := w.walkSnapshotSegment(file.Path, did, visit); err != nil {
				return fmt.Errorf("snapshot archive scan: %w", err)
			}
		}
		return w.walkCapturedActiveRange(ctx, cut, visit)
	}
	if selector == nil {
		return fallback()
	}
	// Query active/unresident paths before sealed selections: a sealed segment
	// that becomes resident between the calls is then both selected and listed
	// (idempotent coverage), never missed.
	activePaths, activeErr := selector.ActiveSegmentPaths(ctx)
	var selections []SnapshotBlockSelection
	var selectionErr error
	if activeErr == nil {
		selections, selectionErr = selector.SelectBlocksForDID(ctx, did)
	}
	if activeErr != nil || selectionErr != nil {
		// Context cancellation never falls back.
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("snapshot archive scan: %w", err)
		}
		return fallback()
	}
	for _, selection := range selections {
		if len(selection.Blocks) == 0 || skipSnapshotSegmentPath(selection.Path, cut.activeIdx) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("snapshot archive scan: %w", err)
		}
		if err := w.walkSnapshotSelectedBlocks(selection.Path, selection.Blocks, visit); err != nil {
			return fmt.Errorf("snapshot archive scan: %w", err)
		}
	}
	for _, path := range activePaths {
		if skipSnapshotSegmentPath(path, cut.activeIdx) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("snapshot archive scan: %w", err)
		}
		if err := w.walkSnapshotSegment(path, did, visit); err != nil {
			return fmt.Errorf("snapshot archive scan: %w", err)
		}
	}
	return w.walkCapturedActiveRange(ctx, cut, visit)
}

func (w *Writer) walkCapturedActiveRange(ctx context.Context, cut snapshotCut, visit func([]segment.Event) error) error {
	if !cut.activeRangeOK {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("snapshot archive scan: %w", err)
	}
	err := segment.WalkActiveRangeFS(w.cfg.FS, cut.activePath, cut.activeRange.StartOffset, cut.activeRange.EndOffset, visit)
	if err == nil {
		return nil
	}
	if !errors.Is(err, segment.ErrSegmentSealed) {
		if errors.Is(err, fs.ErrNotExist) && w.cfg.SnapshotRewriteGuard != nil {
			return fmt.Errorf("%w: %v", ErrSnapshotStale, err)
		}
		return fmt.Errorf("snapshot archive scan: %w", err)
	}
	// The captured active generation rotated/sealed during prepare. Read the
	// sealed file off-lock and decode blocks that may hold rows below cutSeq;
	// rows appended after the cut are filtered by the caller's visitor.
	r, openErr := segment.Open(segment.ReaderConfig{Path: cut.activePath, FS: w.cfg.FS, SkipChecksum: true})
	if openErr != nil {
		if errors.Is(openErr, fs.ErrNotExist) && w.cfg.SnapshotRewriteGuard != nil {
			return fmt.Errorf("%w: %v", ErrSnapshotStale, openErr)
		}
		return fmt.Errorf("snapshot archive scan: %w", openErr)
	}
	defer func() { _ = r.Close() }()
	for i, block := range r.Blocks() {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("snapshot archive scan: %w", err)
		}
		if block.MinSeq >= cut.cutSeq {
			continue
		}
		rows, decodeErr := r.DecodeBlock(i)
		if decodeErr != nil {
			return fmt.Errorf("snapshot archive scan: %w", decodeErr)
		}
		if err := visit(rows); err != nil {
			return err
		}
	}
	return nil
}

// CommitSnapshot installs a prepared plan with a bounded durable commit.
// Lock order is SnapshotRewriteGuard.WithSnapshotCommitLock (rewrite lock),
// then opts.Gate.Commit (policy admission token), then writer drainMu/mu.
// The commit waits for an in-place rewrite before taking the policy token, so
// policy adoption never waits for compaction; callers' Adopt callbacks must not
// acquire writer or rewrite locks. A rewrite-epoch change or policy-revision
// change aborts before writing and returns a retryable ErrSnapshotStale or
// ErrPolicyChanged.
func (w *Writer) CommitSnapshot(ctx context.Context, plan *SnapshotPlan, opts SnapshotCommitOptions) error {
	if plan == nil || plan.writer != w {
		return fmt.Errorf("ingest: invalid snapshot plan")
	}
	defer plan.Close()
	if guard := w.cfg.SnapshotRewriteGuard; guard != nil {
		return guard.WithSnapshotCommitLock(func() error {
			if guard.RewriteEpoch() != plan.epoch {
				return ErrSnapshotStale
			}
			return w.commitPreparedSnapshot(ctx, plan, opts)
		})
	}
	return w.commitPreparedSnapshot(ctx, plan, opts)
}

func (w *Writer) commitPreparedSnapshot(ctx context.Context, plan *SnapshotPlan, opts SnapshotCommitOptions) error {
	commit := func(current selection.Policy) error {
		return runGuardedCommit(ctx, func() error {
			if !plan.noop {
				if err := w.commitSnapshotLocked(ctx, plan); err != nil {
					return err
				}
			}
			if opts.After != nil {
				return opts.After(ctx, current)
			}
			return nil
		})
	}
	if opts.Gate != nil {
		return opts.Gate.Commit(ctx, opts.Lease, commit)
	}
	return commit(selection.Policy{})
}

func (w *Writer) commitSnapshotLocked(ctx context.Context, plan *SnapshotPlan) error {
	if guard := w.cfg.SnapshotRewriteGuard; guard != nil && guard.RewriteEpoch() != plan.epoch {
		return ErrSnapshotStale
	}
	w.drainMu.Lock()
	defer w.drainMu.Unlock()
	if w.async != nil {
		// Drain in-flight prepared blocks before appending a synchronous commit.
		w.asyncJobs.Wait()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	state := plan.base.clone()
	if err := w.applySnapshotWatchDeltaLocked(plan, state); err != nil {
		return err
	}
	if state.accountUnavailable {
		return ErrAccountUnavailable
	}
	if state.syncRev > plan.snapshot.Rev {
		return nil
	}
	rows, err := state.planReplacement(plan.snapshot)
	if err != nil {
		return err
	}
	metadata, err := w.prepareSnapshotMetadata(plan.snapshot)
	if err != nil {
		return err
	}
	boundaryKey, boundaryBytes, err := w.snapshotBoundaryBytes(plan.snapshot)
	if err != nil {
		return err
	}
	extra := func(b *pebble.Batch) error {
		return b.Set(boundaryKey, boundaryBytes, nil)
	}
	var candidates []acceptedCandidate
	if len(rows) > 0 {
		candidates, err = w.prepareBatchCandidates(ctx, rows, metadata)
		if err != nil {
			return err
		}
	}
	return w.appendSnapshotCandidatesLocked(ctx, rows, candidates, metadata, extra)
}

func (w *Writer) applySnapshotWatchDeltaLocked(plan *SnapshotPlan, state *snapshotArchiveState) error {
	var delta []snapshotWatchRow
	if plan.watchID != 0 {
		if watch := w.removeSnapshotWatchLocked(plan.watchID); watch != nil {
			delta = watch.rows
		}
	}
	if len(delta) > 1 {
		sort.SliceStable(delta, func(i, j int) bool { return delta[i].event.Seq < delta[j].event.Seq })
	}
	for i := range delta {
		if err := state.observe(plan.snapshot, delta[i].event); err != nil {
			return err
		}
	}
	return nil
}

func (w *Writer) appendSnapshotCandidatesLocked(ctx context.Context, rows []segment.Event, candidates []acceptedCandidate, metadata *AttributionMetadata, extra func(*pebble.Batch) error) error {
	finalFlushed := false
	for i := range candidates {
		full, appendErr := w.appendSnapshotCandidateLocked(rows, candidates, i, metadata)
		if appendErr != nil {
			return appendErr
		}
		if !full {
			continue
		}
		if i == len(candidates)-1 {
			if err := w.flushAndRotateWithExtraLocked(ctx, extra); err != nil {
				return err
			}
			finalFlushed = true
			continue
		}
		if err := w.flushAndRotateLocked(ctx); err != nil {
			return err
		}
	}
	if finalFlushed {
		return nil
	}
	return w.flushAndRotateWithExtraLocked(ctx, extra)
}

func (w *Writer) appendSnapshotCandidateLocked(rows []segment.Event, candidates []acceptedCandidate, i int, metadata *AttributionMetadata) (bool, error) {
	accepted := &candidates[i]
	full, appendErr := w.active.Append(accepted.event)
	if appendErr != nil {
		appendErr = w.wrapSegmentPersistenceError("appending batch event", fmt.Errorf("ingest: append: %w", appendErr))
		return false, errors.Join(appendErr, w.discardCandidateAttributions(candidates[i:], metadata))
	}
	if publishErr := w.publishBatchCandidate(accepted, &rows[accepted.originalIndex], metadata); publishErr != nil {
		return false, errors.Join(publishErr, w.discardCandidateAttributions(candidates[i+1:], metadata))
	}
	return full, nil
}

// flushAndRotateWithExtraLocked stages extra durable metadata into the same
// synced Pebble batch as the final segment block commit. Caller holds w.mu.
func (w *Writer) flushAndRotateWithExtraLocked(ctx context.Context, extra func(*pebble.Batch) error) error {
	previous := w.durableBatchExtra
	w.durableBatchExtra = extra
	defer func() { w.durableBatchExtra = previous }()
	return w.flushAndRotateLocked(ctx)
}
