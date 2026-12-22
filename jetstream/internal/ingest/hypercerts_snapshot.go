package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos/api/comatproto"
)

// Snapshot is a verified full-PDS repository projected to the job's collections.
// It never emits a DID-wide tombstone: missing paths become scoped deletes.
type Snapshot struct {
	DID          string
	Rev          string
	Collections  []string
	Records      []segment.Event
	PresentPaths []string
	// AppendMetadata attributes generated replacement and delete rows when set.
	AppendMetadata *AttributionMetadata
}

// SnapshotBlockSelection identifies, for one sealed segment, the blocks that
// may hold a snapshot DID according to a SnapshotArchiveSelector. Path locates
// the segment file.
type SnapshotBlockSelection struct {
	Path   string
	Blocks []int
}

// SnapshotArchiveSelector prunes snapshot reconciliation using resident sealed
// blooms instead of opening every segment file. SelectBlocksForDID must uphold
// the one-sided contract of segment.SelectBlocksForDID: never omit a segment or
// block that may contain the DID; false positives only cost an extra decode.
// ActiveSegmentPaths returns on-disk segments not yet resident in the sealed
// view (the active segment and any just-sealed file); reconciliation scans those
// directly.
type SnapshotArchiveSelector interface {
	SelectBlocksForDID(ctx context.Context, did string) ([]SnapshotBlockSelection, error)
	ActiveSegmentPaths(ctx context.Context) ([]string, error)
}

// ErrSnapshotSelectorUnavailable reports that a configured selector cannot
// provide a complete view yet, for example while the manifest warms up.
// Snapshot reconciliation treats it as a signal to use the direct full scan
// instead of waiting for readiness.
var ErrSnapshotSelectorUnavailable = errors.New("ingest: snapshot selector unavailable")

type snapshotBoundary struct {
	Revisions map[string]string `json:"revisions"`
}

func snapshotKey(did string) []byte { return []byte("hypercerts/snapshot/" + did) }

func (w *Writer) snapshotKey(did string) []byte {
	if w.cfg.SeqKey == seqNextKey {
		return snapshotKey(did)
	}
	return []byte("hypercerts/snapshot-domain/" + w.cfg.SeqKey + "/" + did)
}

// snapshotSupersedes keeps delayed live/retry input below a durable snapshot
// from overwriting newer materialized state. Verification still processes it.
func (w *Writer) snapshotSupersedes(ev *segment.Event, metadata *AttributionMetadata) (bool, error) {
	if w.cfg.CollectionPolicy == nil || ev.Rev == "" {
		return false, nil
	}
	b, closer, err := w.cfg.Store.Get(w.snapshotKey(ev.DID))
	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer closer.Close()
	var boundary snapshotBoundary
	if err := json.Unmarshal(b, &boundary); err != nil {
		return false, err
	}
	if ev.Kind.IsCommit() {
		return ev.Rev <= boundary.Revisions[ev.Collection], nil
	}
	if ev.Kind == segment.KindSync {
		scope, err := tombstone.DecodeScopedSync(ev)
		if err != nil {
			return false, err
		}
		if scope != nil {
			return false, nil
		}
		// A live marker is appended only after scoped reconciliation succeeds.
		// Keep that observed lifecycle event, while synthetic/unattributed or
		// non-live sync rows still fail closed after a snapshot boundary.
		if metadata != nil && metadata.Provenance == attribution.ProvenanceLive && metadata.Source == nil {
			return false, nil
		}
		return false, errors.New("whole-repo sync requires scoped reconciliation after a snapshot")
	}
	return false, nil
}

// ReconcileSnapshot serializes reconciliation with live appends. The caller
// also holds the orchestrator rewrite lock so the archive scan is stable.
// Completion follows archive fsync and a durable per-DID snapshot boundary.
func (w *Writer) ReconcileSnapshot(ctx context.Context, snapshot Snapshot) error {
	w.drainMu.Lock()
	defer w.drainMu.Unlock()
	if w.async != nil {
		if err := w.drainAsync(ctx); err != nil {
			return err
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if err := w.flushAndRotateLocked(ctx); err != nil {
		return err
	}
	state, err := w.scanSnapshotArchive(ctx, snapshot)
	if err != nil {
		return err
	}
	if state.accountUnavailable {
		return ErrAccountUnavailable
	}
	if state.syncRev > snapshot.Rev {
		return nil
	} // A newer whole-repo replacement already won.
	if w.cfg.Attribution != nil && snapshot.AppendMetadata == nil {
		return fmt.Errorf("ingest: managed snapshot requires append metadata: %w", attribution.ErrInvalid)
	}
	if snapshot.AppendMetadata != nil && w.cfg.Attribution == nil {
		return fmt.Errorf("ingest: snapshot append metadata requires attribution manager: %w", attribution.ErrInvalid)
	}
	rows, err := state.planReplacement(snapshot)
	if err != nil {
		return err
	}
	metadata, err := w.prepareSnapshotMetadata(snapshot)
	if err != nil {
		return err
	}
	return w.publishSnapshotLocked(ctx, snapshot, rows, metadata)
}

// snapshotArchiveState retains only metadata needed to reconcile one DID.
type snapshotArchiveState struct {
	latest             map[string]segment.Event
	syncRev            string
	accountSeq         uint64
	accountUnavailable bool
}

func (s *snapshotArchiveState) observe(snapshot Snapshot, row segment.Event) error {
	if row.DID != snapshot.DID {
		return nil
	}
	if row.Kind == segment.KindAccount && row.Seq > s.accountSeq {
		var account comatproto.SyncSubscribeRepos_Account
		if err := account.UnmarshalCBOR(row.Payload); err != nil {
			return err
		}
		s.accountSeq = row.Seq
		s.accountUnavailable = !account.Active
	}
	if row.Kind == segment.KindSync && row.Rev > s.syncRev {
		scope, err := tombstone.DecodeScopedSync(&row)
		if err != nil {
			return err
		}
		if scope == nil {
			s.syncRev = row.Rev
		}
	}
	if row.Kind.IsCommit() && slices.Contains(snapshot.Collections, row.Collection) {
		s.observeRecord(row)
	}
	return nil
}

func (s *snapshotArchiveState) observeRecord(row segment.Event) {
	key := row.Collection + "/" + row.Rkey
	old, ok := s.latest[key]
	if !ok || row.Rev > old.Rev || row.Rev == old.Rev && row.Seq > old.Seq {
		row.Payload = nil
		s.latest[key] = row
	}
}

// Caller holds writer/rewrite locks throughout this scan and the later write.
func (w *Writer) scanSnapshotArchive(ctx context.Context, snapshot Snapshot) (*snapshotArchiveState, error) {
	state := &snapshotArchiveState{latest: map[string]segment.Event{}}
	visit := func(rows []segment.Event) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		for _, row := range rows {
			if err := state.observe(snapshot, row); err != nil {
				return err
			}
		}
		return nil
	}
	if err := w.scanSnapshotArchiveWithSelector(ctx, snapshot.DID, visit); err != nil {
		return nil, err
	}
	return state, nil
}

// scanSnapshotArchiveWithSelector walks only segments the selector attributes to
// the DID, falling back to the full directory scan when the selector has no
// usable view or is not ready. Context cancellation never falls back.
func (w *Writer) scanSnapshotArchiveWithSelector(ctx context.Context, did string, visit func([]segment.Event) error) error {
	selector := w.cfg.SnapshotSelector
	if selector == nil {
		return w.walkAllSnapshotSegments(ctx, did, visit)
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("snapshot archive scan: %w", err)
	}
	// Query active/unresident paths before sealed selections: a segment that
	// seals between the two calls is then both walked directly and selected from
	// the manifest, never missed. Double coverage is idempotent.
	activePaths, activeErr := selector.ActiveSegmentPaths(ctx)
	var selections []SnapshotBlockSelection
	var selectionErr error
	if activeErr == nil {
		selections, selectionErr = selector.SelectBlocksForDID(ctx, did)
	}
	if activeErr != nil || selectionErr != nil {
		return w.scanSnapshotArchiveFallback(ctx, did, visit)
	}
	return w.walkSelectedSnapshotArchive(ctx, did, selections, activePaths, visit)
}

// scanSnapshotArchiveFallback runs the full directory scan when the selector
// cannot provide a complete view, but never masks context cancellation.
func (w *Writer) scanSnapshotArchiveFallback(ctx context.Context, did string, visit func([]segment.Event) error) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("snapshot archive scan: %w", err)
	}
	return w.walkAllSnapshotSegments(ctx, did, visit)
}

func (w *Writer) walkSelectedSnapshotArchive(ctx context.Context, did string, selections []SnapshotBlockSelection, activePaths []string, visit func([]segment.Event) error) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("snapshot archive scan: %w", err)
	}
	for _, selection := range selections {
		if len(selection.Blocks) == 0 {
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
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("snapshot archive scan: %w", err)
		}
		if err := w.walkSnapshotSegment(path, did, visit); err != nil {
			return fmt.Errorf("snapshot archive scan: %w", err)
		}
	}
	return nil
}

func (w *Writer) walkAllSnapshotSegments(ctx context.Context, did string, visit func([]segment.Event) error) error {
	files, err := SegmentFilesFS(w.cfg.FS, w.cfg.SegmentsDir)
	if err != nil {
		return err
	}
	for _, file := range files {
		// Checked here as well as in visit: a segment whose blooms miss the DID
		// never calls visit, so cancellation would otherwise open every file.
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("snapshot archive scan: %w", err)
		}
		if err := w.walkSnapshotSegment(file.Path, did, visit); err != nil {
			return fmt.Errorf("snapshot archive scan: %w", err)
		}
	}
	return nil
}

// walkSnapshotSelectedBlocks visits only the blocks a SnapshotArchiveSelector
// chose for one sealed segment. A selector/open race that leaves the file
// active falls back to an active scan; an out-of-range block index means the
// selection metadata no longer matches the file, so the whole segment is
// decoded rather than skipping rows the reconcile may need.
func (w *Writer) walkSnapshotSelectedBlocks(path string, blocks []int, visit func([]segment.Event) error) (err error) {
	r, err := segment.Open(segment.ReaderConfig{Path: path, FS: w.cfg.FS, SkipChecksum: true})
	if errors.Is(err, segment.ErrActiveSegment) {
		return segment.WalkActiveFS(w.cfg.FS, path, visit)
	}
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := r.Close(); err == nil {
			err = closeErr
		}
	}()
	blockCount := len(r.Blocks())
	fallbackAll := false
	for _, i := range blocks {
		if i < 0 || i >= blockCount {
			fallbackAll = true
			break
		}
	}
	decode := func(i int) error {
		rows, decodeErr := r.DecodeBlock(i)
		if decodeErr != nil {
			return decodeErr
		}
		return visit(rows)
	}
	if fallbackAll {
		for i := range blockCount {
			if err := decode(i); err != nil {
				return err
			}
		}
		return nil
	}
	for _, i := range blocks {
		if err := decode(i); err != nil {
			return err
		}
	}
	return nil
}

// walkSnapshotSegment visits only the blocks of a sealed segment whose DID
// blooms may contain did. observe ignores every other DID, and blooms have no
// false negatives, so a skipped block cannot hold a row the reconcile needs;
// a false positive only costs one extra decode. BlocksContainingDID returns
// every block when the blooms cannot be loaded, so it never prunes blindly.
// A repository with no archived rows decodes no sealed blocks beyond false
// positives. Active segments have no blooms yet and are still walked in full.
// The footer checksum is skipped, as on the other hot read paths: hashing every
// sealed footer on each reconcile would cost more than the bloom check itself.
func (w *Writer) walkSnapshotSegment(path, did string, visit func([]segment.Event) error) (err error) {
	r, err := segment.Open(segment.ReaderConfig{Path: path, FS: w.cfg.FS, SkipChecksum: true})
	if errors.Is(err, segment.ErrActiveSegment) {
		return segment.WalkActiveFS(w.cfg.FS, path, visit)
	}
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := r.Close(); err == nil {
			err = closeErr
		}
	}()
	blocks, err := r.BlocksContainingDID(did)
	if err != nil {
		return err
	}
	for _, i := range blocks {
		rows, err := r.DecodeBlock(i)
		if err != nil {
			return err
		}
		if err := visit(rows); err != nil {
			return err
		}
	}
	return nil
}

func (s *snapshotArchiveState) planReplacement(snapshot Snapshot) ([]segment.Event, error) {
	keys := map[string]bool{}
	for _, path := range snapshot.PresentPaths {
		keys[path] = true
	}
	var rows []segment.Event
	for _, row := range snapshot.Records {
		if row.DID != snapshot.DID || row.Rev != snapshot.Rev || !slices.Contains(snapshot.Collections, row.Collection) || !row.Kind.IsMaterialization() {
			return nil, errors.New("snapshot record outside verified scope")
		}
		key := row.Collection + "/" + row.Rkey
		if keys[key] {
			// hypercerts: the same key in two snapshot rows cannot be reconciled
			// under one rev. Map it to ErrSyncRecordMismatch so the live consumer
			// drops the upstream event instead of ending Run; other
			// callers surface it like any reconciliation error.
			return nil, fmt.Errorf("%w: duplicate snapshot record %s", ErrSyncRecordMismatch, key)
		}
		keys[key] = true
		if old, ok := s.latest[key]; ok && old.Rev >= row.Rev {
			continue
		}
		row.Kind = segment.KindUpdate // Scoped replacement invalidates older versions of this key.
		rows = append(rows, row)
	}
	rows = append(rows, s.missingRecordDeletes(snapshot, keys)...)
	slices.SortFunc(rows, func(a, b segment.Event) int {
		if order := strings.Compare(a.Collection, b.Collection); order != 0 {
			return order
		}
		return strings.Compare(a.Rkey, b.Rkey)
	})
	for _, row := range rows {
		if err := segment.ValidateEvent(row); err != nil {
			return nil, err
		}
	}
	return rows, nil
}

func (s *snapshotArchiveState) missingRecordDeletes(snapshot Snapshot, keys map[string]bool) []segment.Event {
	var rows []segment.Event
	for key, old := range s.latest {
		if keys[key] || old.Kind == segment.KindDelete || old.Rev >= snapshot.Rev || old.Rev < s.syncRev {
			continue
		}
		rows = append(rows, segment.Event{Kind: segment.KindDelete, DID: snapshot.DID, Rev: snapshot.Rev, Collection: old.Collection, Rkey: old.Rkey, WitnessedAt: time.Now().UnixMicro()})
	}
	return rows
}

// Called only after the replacement rows have crossed the archive durability boundary.
func (w *Writer) persistSnapshotBoundary(snapshot Snapshot) error {
	previous := snapshotBoundary{Revisions: map[string]string{}}
	if b, closer, err := w.cfg.Store.Get(w.snapshotKey(snapshot.DID)); err == nil {
		err = json.Unmarshal(b, &previous)
		closer.Close()
		if err != nil {
			return err
		}
	} else if !errors.Is(err, store.ErrNotFound) {
		return err
	}
	if previous.Revisions == nil {
		previous.Revisions = map[string]string{}
	}
	for _, collection := range snapshot.Collections {
		if snapshot.Rev > previous.Revisions[collection] {
			previous.Revisions[collection] = snapshot.Rev
		}
	}
	boundary, err := json.Marshal(previous)
	if err != nil {
		return err
	}
	return w.cfg.Store.Set(w.snapshotKey(snapshot.DID), boundary, store.SyncWrites)
}

// ErrAccountUnavailable prevents snapshots from resurrecting a concurrently
// deleted or deactivated account. A subsequent active account event permits retry.
var ErrAccountUnavailable = errors.New("snapshot account unavailable")

// NeedsScopedSync reports whether this DID has collection-specific snapshot
// boundaries. Whole-repo tombstones are unsafe after that first reconciliation.
func (w *Writer) NeedsScopedSync(did string) (bool, error) {
	if w.cfg.CollectionPolicy == nil {
		return false, nil
	}
	// Managed steady-state syncs always serialize with first-snapshot publication.
	if w.cfg.ReconcileSnapshot != nil {
		return true, nil
	}
	_, closer, err := w.cfg.Store.Get(w.snapshotKey(did))
	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	closer.Close()
	return true, nil
}

// ReconcileSync projects a verified complete replacement to scoped record
// operations once direct-PDS snapshots have established mixed revision boundaries.
func (w *Writer) ReconcileSync(ctx context.Context, did, rev string, rows []segment.Event) (bool, error) {
	needed, err := w.NeedsScopedSync(did)
	if err != nil || !needed {
		return false, err
	}
	if w.cfg.CollectionPolicy == nil {
		return false, errors.New("scoped sync requires collection policy")
	}
	return w.ReconcileSyncWithCollections(ctx, did, rev, rows, w.cfg.CollectionPolicy.Current().Collections)
}

// ReconcileSyncWithCollections reconciles using the policy captured by the caller's admission.
func (w *Writer) ReconcileSyncWithCollections(ctx context.Context, did, rev string, rows []segment.Event, collections []string) (bool, error) {
	return w.ReconcileSyncWithCollectionsIfNeeded(ctx, did, rev, rows, collections, true)
}

// ReconcileSyncWithCollectionsIfNeeded applies a caller-captured policy while
// reusing the decision made within the caller's admission lease.
func (w *Writer) ReconcileSyncWithCollectionsIfNeeded(ctx context.Context, did, rev string, rows []segment.Event, collections []string, needed bool) (bool, error) {
	if !needed {
		return false, nil
	}
	return true, w.reconcileSync(ctx, did, rev, rows, collections)
}

// ErrSyncRecordMismatch rejects a sync whose replacement records do not all
// carry the sync's own DID and rev (an upstream #sync can name one rev while
// the repo the verifier fetched for it is at another). Such a set cannot be
// reconciled under the sync's rev; nothing has been written when it is
// returned, and the live consumer drops the upstream event.
var ErrSyncRecordMismatch = errors.New("ingest: sync replacement record does not match sync DID and rev")

// ValidateSyncReplacementRows checks the invariants every reconciler relies on
// across ALL rows of a #sync replacement set — including rows a policy or
// column-width filter would drop. A set fetched at a DID or revision other
// than the #sync's own, or repeating a record key, cannot be reconciled or
// appended under the #sync: callers at the live-event boundary drop the whole
// event. Without the all-rows check, a fetched snapshot whose
// selected rows were all filtered out would reconcile an empty projection at
// the #sync's revision and generate deletes for records that still exist.
func ValidateSyncReplacementRows(did, rev string, rows []segment.Event) error {
	keys := make(map[string]struct{}, len(rows))
	for _, row := range rows {
		if !row.Kind.IsMaterialization() {
			continue
		}
		if row.DID != did || row.Rev != rev {
			return fmt.Errorf("%w: replacement row %s/%s carries rev %s", ErrSyncRecordMismatch, row.Collection, row.Rkey, row.Rev)
		}
		key := row.Collection + "/" + row.Rkey
		if _, ok := keys[key]; ok {
			return fmt.Errorf("%w: replacement set repeats %s", ErrSyncRecordMismatch, key)
		}
		keys[key] = struct{}{}
	}
	return nil
}

// ReconcileSyncWithMetadata always reconciles a managed projection using the
// policy and provenance captured by the caller's admission.
func (w *Writer) ReconcileSyncWithMetadata(ctx context.Context, did, rev string, rows []segment.Event, collections []string, metadata AttributionMetadata) (bool, error) {
	snapshot := Snapshot{DID: did, Rev: rev, Collections: slices.Clone(collections), AppendMetadata: &metadata}
	for _, row := range rows {
		if !row.Kind.IsMaterialization() {
			continue
		}
		// hypercerts: check every row's DID/rev, not only selected collections,
		// so filtered rows cannot hide a fetched-at-another-revision set.
		if row.DID != did || row.Rev != rev {
			return true, ErrSyncRecordMismatch
		}
		if slices.Contains(snapshot.Collections, row.Collection) {
			snapshot.Records = append(snapshot.Records, row)
		}
	}
	reconcile := w.cfg.ReconcileSnapshot
	if reconcile == nil {
		reconcile = w.ReconcileSnapshot
	}
	return true, reconcile(ctx, snapshot)
}

func (w *Writer) reconcileSync(ctx context.Context, did, rev string, rows []segment.Event, collections []string) error {
	snapshot := Snapshot{DID: did, Rev: rev, Collections: slices.Clone(collections)}
	for _, row := range rows {
		if !row.Kind.IsMaterialization() {
			continue
		}
		// hypercerts: check every row's DID/rev, not only selected collections,
		// so filtered rows cannot hide a fetched-at-another-revision set.
		if row.DID != did || row.Rev != rev {
			return ErrSyncRecordMismatch
		}
		if slices.Contains(snapshot.Collections, row.Collection) {
			snapshot.Records = append(snapshot.Records, row)
		}
	}
	reconcile := w.cfg.ReconcileSnapshot
	if reconcile == nil {
		reconcile = w.ReconcileSnapshot
	}
	// hypercerts: ErrAccountUnavailable is returned, not swallowed, so a
	// caller can tell that nothing was published.
	return reconcile(ctx, snapshot)
}

func (w *Writer) prepareSnapshotMetadata(snapshot Snapshot) (*AttributionMetadata, error) {
	var metadata *AttributionMetadata
	if snapshot.AppendMetadata != nil {
		metadataCopy := *snapshot.AppendMetadata
		metadata = &metadataCopy
		if metadata.Provenance == attribution.ProvenanceSnapshot || metadata.Provenance == attribution.ProvenanceReconciliation {
			if metadata.Boundary.Seq == nil {
				seq := w.nextSeq
				metadata.Boundary.Seq = &seq
			}
			if metadata.Boundary.SnapshotID == nil {
				id := snapshot.DID + "/" + snapshot.Rev
				metadata.Boundary.SnapshotID = &id
			}
		}
		policyRevision := metadata.Policy.Revision
		if err := attribution.Validate(attribution.Event{StreamID: metadata.StreamID, Seq: 1, PolicyRev: &policyRevision, Provenance: metadata.Provenance, Boundary: metadata.Boundary, Payload: json.RawMessage(`{"snapshot":true}`)}); err != nil {
			return nil, fmt.Errorf("ingest: invalid snapshot attribution: %w", err)
		}
	}
	return metadata, nil
}

func (w *Writer) publishSnapshotLocked(ctx context.Context, snapshot Snapshot, rows []segment.Event, metadata *AttributionMetadata) error {
	if err := w.flushAndRotateLocked(ctx); err != nil {
		return err
	}
	if metadata != nil {
		if err := w.appendBatchAttributedLocked(ctx, rows, metadata); err != nil {
			return err
		}
	} else if err := w.appendBatchLocked(ctx, rows); err != nil {
		return err
	}
	if len(rows) > 0 {
		if err := w.flushAndRotateLocked(ctx); err != nil {
			return err
		}
	}
	return w.persistSnapshotBoundary(snapshot)
}
