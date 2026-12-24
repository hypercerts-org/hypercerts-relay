package orchestrator

import (
	"context"
	"errors"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/ingest"
)

// ReconcileSnapshot runs the two-phase snapshot reconciler without holding the
// rewrite lock or policy admission token across the archive scan. The writer's
// SnapshotRewriteGuard coordinates the short commit with compaction/import.
func (o *Orchestrator) ReconcileSnapshot(ctx context.Context, snapshot ingest.Snapshot) error {
	if o.cfg.Repair != nil && snapshot.DID != "" {
		gen, err := o.cfg.Repair.BeginExternalGate(ctx, snapshot.DID, snapshot.Rev, "pds_job")
		if err != nil {
			return err
		}
		reconcileErr := o.reconcileSnapshotCore(ctx, snapshot)
		finishErr := o.cfg.Repair.FinishExternalGate(ctx, snapshot.DID, gen, reconcileErr == nil)
		if reconcileErr != nil {
			if finishErr != nil {
				o.logger.WarnContext(ctx, "finish failed external repair gate", "did", snapshot.DID, "err", finishErr)
			}
			return reconcileErr
		}
		return finishErr
	}
	return o.reconcileSnapshotCore(ctx, snapshot)
}

func (o *Orchestrator) reconcileSnapshotCore(ctx context.Context, snapshot ingest.Snapshot) error {
	writer := o.steadyWriter.Load()
	if writer == nil {
		return errors.New("backfill requires steady state")
	}
	if o.cfg.Attribution == nil {
		return writer.ReconcileSnapshot(ctx, snapshot)
	}
	gate := o.currentPolicyGate()
	if gate == nil {
		return errors.New("managed snapshot policy gate unavailable")
	}
	for {
		lease, err := gate.Lease(ctx)
		if err != nil {
			return err
		}
		policy := lease.Policy()
		if policy.Revision == 0 {
			return errors.New("managed snapshot policy history unavailable")
		}
		fullPolicy, err := o.cfg.Attribution.LookupPolicy(policy.Revision)
		if err != nil {
			return err
		}
		candidate := snapshot
		candidate.AppendMetadata = &ingest.AttributionMetadata{
			StreamID:   o.cfg.AttributionStreamID,
			Policy:     fullPolicy,
			Provenance: attribution.ProvenanceReconciliation,
		}
		plan, err := writer.PrepareSnapshot(ctx, candidate)
		if err != nil {
			if errors.Is(err, ingest.ErrSnapshotStale) {
				continue
			}
			return err
		}
		err = writer.CommitSnapshot(ctx, plan, ingest.SnapshotCommitOptions{Gate: gate, Lease: lease})
		if errors.Is(err, policygate.ErrPolicyChanged) || errors.Is(err, ingest.ErrSnapshotStale) {
			continue
		}
		return err
	}
}
