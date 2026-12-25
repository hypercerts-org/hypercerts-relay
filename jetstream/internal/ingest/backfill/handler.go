// handler.go provides SegmentHandler, the atmos
// backfill.Handler that walks each downloaded repo's MST and emits
// one segment.KindCreate event per record into the shared
// ingest.Writer.

package backfill

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/internal/obs"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	atmosbackfill "github.com/jcalabro/atmos/backfill"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/repo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// SegmentHandler walks each downloaded repo's MST and emits its records into
// the shared writer. atmos guarantees no two HandleRepo calls overlap for the
// same DID; ingest.Writer is safe across DIDs.
type SegmentHandler struct {
	writer        *ingest.Writer
	logger        *slog.Logger
	now           func() time.Time
	metrics       *Metrics
	dropMetrics   *ingest.DropMetrics
	onWriterError func(error)
	completions   *completionBatcher
	policyGate    *policygate.Gate
	attribution   *attribution.Manager
	streamID      string
	// hypercerts: optional durable per-DID repair pipeline (TECH-1171).
	repair *repair.Coordinator
}

const segmentHandlerAppendBatchSize = 1024

var ErrManagedPolicyConfig = errors.New("backfill: managed policy configuration requires policy gate and stream ID")

var _ atmosbackfill.Handler = (*SegmentHandler)(nil)

func NewSegmentHandler(writer *ingest.Writer, logger *slog.Logger, m *Metrics) *SegmentHandler {
	if writer == nil {
		panic("backfill: NewSegmentHandler: writer is required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &SegmentHandler{writer: writer, logger: logger.With(slog.String("component", "backfill/handler")), now: time.Now, metrics: m}
}

func (h *SegmentHandler) SetDropMetrics(m *ingest.DropMetrics) { h.dropMetrics = m }

func (h *SegmentHandler) SetCompletionBatcher(b *completionBatcher) { h.completions = b }

// hypercerts: SetRepair wires the durable bounded repair coordinator (TECH-1171).
func (h *SegmentHandler) SetRepair(r *repair.Coordinator) { h.repair = r }

// HandleRepo snapshots managed policy once, then keeps its admission lease for
// the complete projection and every attributed append batch.
func (h *SegmentHandler) HandleRepo(ctx context.Context, did atmos.DID, r *repo.Repo, commit *repo.Commit) error {
	if h.attribution == nil {
		return h.handleRepo(ctx, repoProjection{did: did, repository: r, commit: commit, kind: segment.KindCreate}, false)
	}
	if h.policyGate == nil || h.streamID == "" {
		return ErrManagedPolicyConfig
	}
	return h.policyGate.Admit(ctx, func(policy selection.Policy) error {
		if policy.Revision == 0 {
			return errors.New("backfill: managed policy history unavailable")
		}
		fullPolicy, err := h.attribution.LookupPolicy(policy.Revision)
		if err != nil {
			return fmt.Errorf("backfill: lookup policy history: %w", err)
		}
		boundary := h.writer.NextSeq()
		id := string(did) + "/" + commit.Rev
		metadata := &ingest.AttributionMetadata{StreamID: h.streamID, Policy: fullPolicy, Provenance: attribution.ProvenanceSnapshot, Boundary: attribution.Boundary{Seq: &boundary, SnapshotID: &id}}
		return h.handleRepo(ctx, repoProjection{did: did, repository: r, commit: commit, kind: segment.KindCreate, metadata: metadata}, false)
	})
}

// HandleRepoResync emits a whole-repo replacement stream for a previously
// failed repo retry. Managed resync remains under policy admission and uses
// the captured metadata for every durable append.
//
// hypercerts: the unserved parameter (TECH-1011) holds MST paths
// (collection/rkey) the serving PDS confirmed absent; the replacement omits
// them, so reconciliation deletes any stale archived row.
func (h *SegmentHandler) HandleRepoResync(ctx context.Context, did atmos.DID, r *repo.Repo, commit *repo.Commit, unserved map[string]struct{}) error {
	// hypercerts: route managed resyncs through durable repair when configured (TECH-1171).
	if h.repair != nil {
		return h.handleCoordinatorResync(ctx, did, r, commit, unserved)
	}
	if h.attribution != nil {
		return h.handleManagedResync(ctx, did, r, commit, unserved)
	}
	if !h.policyGate.HasPolicy() {
		return h.handleRepoResyncCore(ctx, repoProjection{did: did, repository: r, commit: commit, kind: segment.KindCreateResync, unserved: unserved}, nil, false)
	}
	if h.writer.HasCustomReconcileSnapshot() {
		return h.policyGate.Admit(ctx, func(policy selection.Policy) error {
			return h.handleRepoResyncAdmitted(policygate.WithAdmission(ctx, policy), did, r, commit, unserved)
		})
	}
	for {
		lease, err := h.policyGate.Lease(ctx)
		if err != nil {
			return err
		}
		policy := lease.Policy()
		collections := selectedCollections(policy.Collections)
		selectedRows, err := h.collectSelectedRows(ctx, did, r, commit, collections, segment.KindCreateResync, unserved)
		if err != nil {
			return err
		}
		snapshot, err := ingest.SyncSnapshot(string(did), commit.Rev, selectedRows, collections, nil)
		if err != nil {
			return err
		}
		plan, err := h.writer.PrepareSnapshot(ctx, snapshot)
		if err != nil {
			if errors.Is(err, ingest.ErrAccountUnavailable) {
				return nil
			}
			if errors.Is(err, ingest.ErrSnapshotStale) {
				continue
			}
			return err
		}
		err = h.writer.CommitSnapshot(ctx, plan, ingest.SnapshotCommitOptions{Gate: h.policyGate, Lease: lease})
		if errors.Is(err, policygate.ErrPolicyChanged) || errors.Is(err, ingest.ErrSnapshotStale) {
			continue
		}
		if errors.Is(err, ingest.ErrAccountUnavailable) {
			return nil
		}
		return err
	}
}

// hypercerts: note-driven repair path for failed-repo retries (TECH-1171).
func (h *SegmentHandler) handleCoordinatorResync(ctx context.Context, did atmos.DID, r *repo.Repo, commit *repo.Commit, unserved map[string]struct{}) error {
	host, pds := repair.Target(ctx)
	chainCID := ""
	if commit != nil && commit.Data.Defined() {
		chainCID = commit.Data.String()
	}
	req := repair.ResyncRequest{
		DID: string(did), Rev: commit.Rev,
		Source: "failed_repo_retry", Reason: "repository_retry", Host: host, PDS: pds,
		ChainDataCID: chainCID,
		Iterate: func(collections []string, emit func(segment.Event) error) error {
			rows, err := h.collectSelectedRows(ctx, did, r, commit, collections, segment.KindCreateResync, unserved)
			if err != nil {
				return err
			}
			for i := range rows {
				if err := emit(rows[i]); err != nil {
					return err
				}
			}
			return nil
		},
	}
	return h.repair.RunRepair(ctx, req)
}

func (h *SegmentHandler) handleManagedResync(ctx context.Context, did atmos.DID, r *repo.Repo, commit *repo.Commit, unserved map[string]struct{}) error {
	if h.policyGate == nil || h.streamID == "" {
		return ErrManagedPolicyConfig
	}
	if h.writer.HasCustomReconcileSnapshot() {
		return h.policyGate.Admit(ctx, func(policy selection.Policy) error {
			if policy.Revision == 0 {
				return errors.New("backfill: managed policy history unavailable")
			}
			fullPolicy, err := h.attribution.LookupPolicy(policy.Revision)
			if err != nil {
				return fmt.Errorf("backfill: lookup policy history: %w", err)
			}
			boundary := h.writer.NextSeq()
			id := string(did) + "/" + commit.Rev
			metadata := ingest.AttributionMetadata{StreamID: h.streamID, Policy: fullPolicy, Provenance: attribution.ProvenanceReconciliation, Boundary: attribution.Boundary{Seq: &boundary, SnapshotID: &id}}
			return h.handleRepoResyncAdmitted(policygate.WithAdmission(ctx, policy), did, r, commit, unserved, metadata)
		})
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		lease, err := h.policyGate.Lease(ctx)
		if err != nil {
			return err
		}
		policy := lease.Policy()
		if policy.Revision == 0 {
			return errors.New("backfill: managed policy history unavailable")
		}
		fullPolicy, err := h.attribution.LookupPolicy(policy.Revision)
		if err != nil {
			return fmt.Errorf("backfill: lookup policy history: %w", err)
		}
		collections := selectedCollections(policy.Collections)
		selectedRows, err := h.collectSelectedRows(ctx, did, r, commit, collections, segment.KindCreateResync, unserved)
		if err != nil {
			return err
		}
		id := string(did) + "/" + commit.Rev
		metadata := ingest.AttributionMetadata{StreamID: h.streamID, Policy: fullPolicy, Provenance: attribution.ProvenanceReconciliation, Boundary: attribution.Boundary{SnapshotID: &id}}
		snapshot, err := ingest.SyncSnapshot(string(did), commit.Rev, selectedRows, collections, &metadata)
		if err != nil {
			return err
		}
		plan, err := h.writer.PrepareSnapshot(ctx, snapshot)
		if err != nil {
			if errors.Is(err, ingest.ErrSnapshotStale) {
				continue
			}
			return err
		}
		err = h.writer.CommitSnapshot(ctx, plan, ingest.SnapshotCommitOptions{Gate: h.policyGate, Lease: lease})
		if errors.Is(err, policygate.ErrPolicyChanged) || errors.Is(err, ingest.ErrSnapshotStale) {
			continue
		}
		return err
	}
}

func (h *SegmentHandler) handleRepoResyncAdmitted(ctx context.Context, did atmos.DID, r *repo.Repo, commit *repo.Commit, unserved map[string]struct{}, metadata ...ingest.AttributionMetadata) error {
	policy, ok := policygate.Admission(ctx)
	if !ok {
		return errors.New("backfill: scoped retry missing policy admission")
	}
	if h.attribution != nil && len(metadata) == 0 {
		return ErrManagedPolicyConfig
	}
	if len(metadata) > 0 {
		collections := selectedCollections(policy.Collections)
		selectedRows, err := h.collectSelectedRows(ctx, did, r, commit, collections, segment.KindCreateResync, unserved)
		if err != nil {
			return err
		}
		_, err = h.writer.ReconcileSyncWithMetadata(ctx, string(did), commit.Rev, selectedRows, collections, metadata[0])
		return err
	}
	return h.handleRepoResyncCore(ctx, repoProjection{did: did, repository: r, commit: commit, kind: segment.KindCreateResync, unserved: unserved}, policy.Collections, true)
}

func (h *SegmentHandler) collectSelectedRows(ctx context.Context, did atmos.DID, r *repo.Repo, commit *repo.Commit, collections []string, kind segment.Kind, unserved map[string]struct{}) ([]segment.Event, error) {
	var rows []segment.Event
	err := r.Tree.Walk(func(key string, cid cbor.CID) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		// hypercerts: omit PDS-confirmed unserved records (TECH-1011).
		if _, dropped := unserved[key]; dropped {
			return nil
		}
		collection, rkey, reason := splitRecordPath(key)
		if reason != "" || collections != nil && !containsCollection(collections, collection) {
			return nil
		}
		payload, err := r.Store.GetBlock(cid)
		if err != nil {
			return err
		}
		event := segment.Event{DID: string(did), Rev: commit.Rev, Kind: kind, Collection: collection, Rkey: rkey, Payload: payload, WitnessedAt: h.now().UnixMicro()}
		if err := segment.ValidateEvent(event); err != nil {
			if errors.Is(err, segment.ErrFieldTooLong) && len(rkey) > 255 {
				h.dropMetrics.IncDropped(ingest.DropSourceBackfill, ingest.DropReasonFieldTooLong)
				return nil
			}
			return err
		}
		rows = append(rows, event)
		return nil
	})
	return rows, err
}

// hypercerts: an admitted empty policy selects nothing, but collectSelectedRows
// reads a nil filter as "every collection" and would validate records that the
// snapshot then drops.
func selectedCollections(admitted []string) []string {
	if admitted == nil {
		return []string{}
	}
	return admitted
}

func containsCollection(collections []string, collection string) bool {
	for _, candidate := range collections {
		if candidate == collection {
			return true
		}
	}
	return false
}

func (h *SegmentHandler) handleRepoResyncCore(ctx context.Context, projection repoProjection, admittedCollections []string, managed bool) error {
	needed := managed
	var err error
	if !managed {
		needed, err = h.writer.NeedsScopedSync(string(projection.did))
	}
	if err != nil {
		return err
	}
	if needed {
		collections := admittedCollections
		if managed {
			collections = selectedCollections(collections)
		}
		rows, err := h.collectSelectedRows(ctx, projection.did, projection.repository, projection.commit, collections, segment.KindCreateResync, projection.unserved)
		if err != nil {
			return err
		}
		if managed && projection.metadata != nil {
			_, err = h.writer.ReconcileSyncWithMetadata(ctx, string(projection.did), projection.commit.Rev, rows, collections, *projection.metadata)
		} else if managed {
			_, err = h.writer.ReconcileSyncWithCollections(ctx, string(projection.did), projection.commit.Rev, rows, collections)
		} else {
			_, err = h.writer.ReconcileSync(ctx, string(projection.did), projection.commit.Rev, rows)
		}
		// hypercerts: a stale sync cannot revive an inactive account; without
		// attribution metadata that is not a failure.
		if (!managed || projection.metadata == nil) && errors.Is(err, ingest.ErrAccountUnavailable) {
			err = nil
		}
		if err != nil {
			h.abortOnWriterError(err)
		}
		return err
	}
	return h.handleRepo(ctx, projection, true)
}

func (h *SegmentHandler) handleRepo(ctx context.Context, projection repoProjection, prependSync bool) error {
	return obs.Span(ctx, func(ctx context.Context) (retErr error) {
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("did", string(projection.did)))
		start := time.Now()
		defer func() { h.metrics.observeHandleRepo(start, retErr) }()
		return h.projectRepo(ctx, projection, prependSync)
	})
}

func (h *SegmentHandler) validRecordPath(ctx context.Context, did atmos.DID, key string) (collection, rkey string, ok bool) {
	collection, rkey, reason := splitRecordPath(key)
	if reason == "" {
		return collection, rkey, true
	}
	h.dropMetrics.IncDropped(ingest.DropSourceBackfill, reason)
	span := trace.SpanFromContext(ctx)
	if span.IsRecording() {
		span.AddEvent("dropped_invalid_record", attributeReasonDID(reason, did))
	}
	return "", "", false
}

func splitRecordPath(key string) (collection, rkey string, reason ingest.DropReason) {
	collection, rkey, found := strings.Cut(key, "/")
	if !found {
		return "", "", ingest.DropReasonInvalidCollection
	}
	if _, err := atmos.ParseNSID(collection); err != nil {
		return collection, rkey, ingest.DropReasonInvalidCollection
	}
	if _, err := atmos.ParseRecordKey(rkey); err != nil {
		return collection, rkey, ingest.DropReasonInvalidRkey
	}
	return collection, rkey, ""
}

func attributeReasonDID(reason ingest.DropReason, did atmos.DID) trace.SpanStartEventOption {
	return trace.WithAttributes(attribute.String("reason", string(reason)), attribute.String("did", string(did)))
}

func (h *SegmentHandler) validateRepoMaterializations(ctx context.Context, projection repoProjection) error {
	return projection.repository.Tree.Walk(func(key string, cid cbor.CID) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		// hypercerts: omit PDS-confirmed unserved records (TECH-1011).
		if _, dropped := projection.unserved[key]; dropped {
			return nil
		}
		collection, rkey, reason := splitRecordPath(key)
		if reason != "" {
			return nil
		}
		payload, err := projection.repository.Store.GetBlock(cid)
		if err != nil {
			return fmt.Errorf("backfill: did=%s get block %s/%s: %w", projection.did, collection, rkey, err)
		}
		ev := segment.Event{WitnessedAt: projection.witnessedAt, Kind: projection.kind, DID: string(projection.did), Collection: collection, Rkey: rkey, Rev: projection.commit.Rev, Payload: payload}
		if err := segment.ValidateEvent(ev); err != nil && !errors.Is(err, segment.ErrFieldTooLong) {
			return fmt.Errorf("backfill: did=%s invalid segment event %s/%s: %w", projection.did, collection, rkey, err)
		}
		return nil
	})
}

func syncTombstoneEvent(did atmos.DID, commit *repo.Commit, witnessedAt int64, now time.Time) (segment.Event, error) {
	payload, err := (&comatproto.SyncSubscribeRepos_Sync{DID: string(did), Rev: commit.Rev, Time: now.Format(time.RFC3339Nano)}).MarshalCBOR()
	if err != nil {
		return segment.Event{}, fmt.Errorf("backfill: did=%s marshal synthetic sync: %w", did, err)
	}
	ev := segment.Event{WitnessedAt: witnessedAt, Kind: segment.KindSync, DID: string(did), Rev: commit.Rev, Payload: payload}
	if err := segment.ValidateEvent(ev); err != nil {
		return segment.Event{}, fmt.Errorf("backfill: did=%s invalid synthetic sync: %w", did, err)
	}
	return ev, nil
}

func (h *SegmentHandler) abortOnWriterError(err error) {
	if h.onWriterError != nil {
		h.onWriterError(err)
	}
}

type repoProjection struct {
	did         atmos.DID
	repository  *repo.Repo
	commit      *repo.Commit
	kind        segment.Kind
	witnessedAt int64
	metadata    *ingest.AttributionMetadata
	// hypercerts: unserved holds MST paths the serving PDS confirmed absent
	// (TECH-1011); the projection omits them.
	unserved map[string]struct{}
}

func (h *SegmentHandler) repoMaterialization(ctx context.Context, projection repoProjection, key string, cid cbor.CID) (*segment.Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// hypercerts: omit PDS-confirmed unserved records (TECH-1011).
	if _, dropped := projection.unserved[key]; dropped {
		return nil, nil
	}
	collection, rkey, ok := h.validRecordPath(ctx, projection.did, key)
	if !ok || projection.metadata != nil && !containsCollection(projection.metadata.Policy.Collections, collection) {
		return nil, nil
	}
	payload, err := projection.repository.Store.GetBlock(cid)
	if err != nil {
		return nil, fmt.Errorf("backfill: did=%s get block %s/%s: %w", projection.did, collection, rkey, err)
	}
	ev := segment.Event{WitnessedAt: projection.witnessedAt, Kind: projection.kind, DID: string(projection.did), Collection: collection, Rkey: rkey, Rev: projection.commit.Rev, Payload: payload}
	if err := segment.ValidateEvent(ev); err != nil {
		if errors.Is(err, segment.ErrFieldTooLong) {
			h.dropMetrics.IncDropped(ingest.DropSourceBackfill, ingest.DropReasonFieldTooLong)
			h.logger.WarnContext(ctx, "dropped unarchivable upstream record", "did", string(projection.did), "did_len", len(string(projection.did)), "collection_len", len(collection), "rkey_len", len(rkey), "rev_len", len(projection.commit.Rev), "payload_len", len(payload), "err", err)
			return nil, nil
		}
		return nil, fmt.Errorf("backfill: did=%s invalid segment event %s/%s: %w", projection.did, collection, rkey, err)
	}
	return &ev, nil
}

func (h *SegmentHandler) appendRepoBatch(ctx context.Context, did atmos.DID, batch []segment.Event, metadata *ingest.AttributionMetadata) (uint64, bool, error) {
	if len(batch) == 0 {
		return 0, false, nil
	}
	var err error
	if metadata != nil {
		err = h.writer.AppendBatchAttributed(ctx, batch, *metadata)
	} else {
		err = h.writer.AppendBatch(ctx, batch)
	}
	if err != nil {
		err = fmt.Errorf("backfill: did=%s append batch: %w", did, err)
		h.abortOnWriterError(err)
		return 0, false, err
	}
	var lastSeq uint64
	var appended bool
	for _, ev := range batch {
		if ev.Seq > 0 {
			lastSeq, appended = ev.Seq, true
		}
	}
	return lastSeq, appended, nil
}

func (h *SegmentHandler) walkRepoBatches(ctx context.Context, projection repoProjection, batch *[]segment.Event, flushBatch func() error) error {
	return projection.repository.Tree.Walk(func(key string, cid cbor.CID) error {
		ev, err := h.repoMaterialization(ctx, projection, key, cid)
		if err != nil || ev == nil {
			return err
		}
		*batch = append(*batch, *ev)
		if len(*batch) >= segmentHandlerAppendBatchSize {
			return flushBatch()
		}
		return nil
	})
}

func (h *SegmentHandler) repoSyncPrefix(ctx context.Context, projection repoProjection, now time.Time) (segment.Event, error) {
	ev, err := syncTombstoneEvent(projection.did, projection.commit, projection.witnessedAt, now)
	if err != nil {
		return segment.Event{}, err
	}
	if err := h.validateRepoMaterializations(ctx, projection); err != nil {
		return segment.Event{}, err
	}
	return ev, nil
}

func (h *SegmentHandler) projectRepo(ctx context.Context, projection repoProjection, prependSync bool) error {
	if _, err := atmos.ParseTID(projection.commit.Rev); err != nil {
		h.dropMetrics.IncDropped(ingest.DropSourceBackfill, ingest.DropReasonInvalidRev)
		return fmt.Errorf("backfill: did=%s: commit rev is not a valid TID: %w", projection.did, err)
	}
	now := h.now().UTC()
	projection.witnessedAt = now.UnixMicro()
	appended := false
	lastSeq := uint64(0)
	batch := make([]segment.Event, 0, segmentHandlerAppendBatchSize)
	if prependSync {
		prefix, err := h.repoSyncPrefix(ctx, projection, now)
		if err != nil {
			return err
		}
		batch = append(batch, prefix)
	}
	flushBatch := func() error {
		seq, wrote, err := h.appendRepoBatch(ctx, projection.did, batch, projection.metadata)
		if err != nil {
			return err
		}
		if wrote {
			lastSeq, appended = seq, true
		}
		batch = batch[:0]
		return nil
	}
	if err := h.walkRepoBatches(ctx, projection, &batch, flushBatch); err != nil {
		return err
	}
	if err := flushBatch(); err != nil {
		return err
	}
	if h.completions != nil {
		h.completions.RecordWatermark(projection.did, lastSeq, appended)
	}
	return nil
}
