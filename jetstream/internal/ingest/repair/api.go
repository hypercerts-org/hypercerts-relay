package repair

import (
	"context"
	"errors"
	"fmt"

	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
)

type targetKey struct{}

type repairTarget struct{ host, pds string }

// WithTarget attaches the serving host/PDS concurrency attribution for a
// failed-repo retry job. The retry runner already enforces its own per-host
// limit; the coordinator uses this key for its host worker bound.
func WithTarget(ctx context.Context, host, pds string) context.Context {
	return context.WithValue(ctx, targetKey{}, repairTarget{host: host, pds: pds})
}

// Target returns the host/PDS attribution attached by WithTarget.
func Target(ctx context.Context) (host, pds string) {
	t, _ := ctx.Value(targetKey{}).(repairTarget)
	return t.host, t.pds
}

// RunRepair stages one external full-repo repair (failed-repo retry) through
// the durable repair coordinator, acquiring the same per-DID gate as live
// ingestion, and waits for publication and inbox drain to finish.
func (c *Coordinator) RunRepair(ctx context.Context, req ResyncRequest) error {
	if err := c.waitForInactiveGate(ctx, req.DID); err != nil {
		return err
	}
	handled, err := c.InterceptResync(ctx, req)
	if err != nil {
		return err
	}
	if !handled {
		return errors.New("repair: resync was not handled")
	}
	gen, err := c.repairJobGeneration(req.DID)
	if err != nil {
		return err
	}
	return c.waitForRepairCompletion(ctx, req.DID, gen)
}

func (c *Coordinator) waitForInactiveGate(ctx context.Context, did string) error {
	for {
		c.mu.Lock()
		job := c.jobs[did]
		if job == nil || !job.Phase.active() {
			c.mu.Unlock()
			return nil
		}
		ch := c.watchLocked(did)
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func (c *Coordinator) repairJobGeneration(did string) (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	job := c.jobs[did]
	if job == nil {
		return 0, errors.New("repair: durable job missing after staging")
	}
	return job.Generation, nil
}

func (c *Coordinator) waitForRepairCompletion(ctx context.Context, did string, gen uint64) error {
	for {
		c.mu.Lock()
		job := c.jobs[did]
		if job == nil || job.Generation != gen {
			c.mu.Unlock()
			return errors.New("repair: durable job disappeared while waiting")
		}
		if job.Phase.terminal() {
			phase, code, msg := job.Phase, job.FailureCode, job.FailureMessage
			c.mu.Unlock()
			return repairTerminalResult(did, phase, code, msg)
		}
		ch := c.watchLocked(did)
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func repairTerminalResult(did string, phase Phase, code, msg string) error {
	if phase == PhaseComplete {
		return nil
	}
	if code == "chain_blocked" {
		return fmt.Errorf("%w: repair job %s ended %s (%s): %s", syncstate.ErrChainPromotionBlocked, did, phase, code, msg)
	}
	return fmt.Errorf("repair: job %s ended %s (%s): %s", did, phase, code, msg)
}

// BeginExternalGate acquires the durable per-DID gate for an existing
// synchronous reconciliation path (direct-PDS job). It waits for any prior
// gate on the DID, then journals a durable external job so gated live events
// are captured in the inbox until FinishExternalGate drains them.
func (c *Coordinator) BeginExternalGate(ctx context.Context, did, rev, source string) (uint64, error) {
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		gen, existing, err := c.acquireNewGate(ctx, did)
		if err != nil {
			return 0, err
		}
		if existing {
			// Another active gate owns this DID; recheck and register the
			// watcher under the same critical section so completion cannot be
			// missed.
			c.mu.Lock()
			job := c.jobs[did]
			if job != nil && job.Phase.active() {
				ch := c.watchLocked(did)
				c.mu.Unlock()
				select {
				case <-ctx.Done():
					return 0, ctx.Err()
				case <-ch:
				}
				continue
			}
			c.mu.Unlock()
			continue
		}
		lease, policy, err := c.lease(ctx)
		if err != nil {
			c.releaseNewGate(did, gen)
			return 0, err
		}
		if policy.Revision == 0 {
			c.releaseNewGate(did, gen)
			return 0, errors.New("repair: collection policy revision is zero")
		}
		now := c.now()
		job := &Job{
			Version: jobSchemaVer, DID: did, Generation: gen, Phase: PhaseExternal,
			Source: source, Reason: "external_reconcile", External: true,
			PolicyRevision: policy.Revision, Collections: cloneStrings(policy.Collections),
			SnapshotRev: rev, CreatedAt: now, UpdatedAt: now,
		}
		err = c.withPolicyCommit(ctx, lease, policy, func(selection.Policy) error {
			c.mu.Lock()
			defer c.mu.Unlock()
			if c.pendingGates[did] != gen {
				return errors.New("repair: pending gate reservation lost")
			}
			if err := c.putJobLocked(job); err != nil {
				return err
			}
			c.releasePendingGateLocked(did, gen)
			c.broadcastLocked(did)
			return nil
		})
		if errors.Is(err, policygate.ErrPolicyChanged) {
			c.releaseNewGate(did, gen)
			continue
		}
		if err != nil {
			c.releaseNewGate(did, gen)
			return 0, err
		}
		return gen, nil
	}
}

func cloneStrings(in []string) []string {
	out := make([]string, len(in))
	copy(out, in)
	return out
}

// FinishExternalGate drains any gated inbox events and releases the gate.
// success records whether the synchronous reconciliation committed; a failed
// or interrupted external job drains inbox events but ends incomplete rather
// than claiming completion.
func (c *Coordinator) FinishExternalGate(ctx context.Context, did string, gen uint64, success bool) error {
	c.mu.Lock()
	job := c.jobs[did]
	if job == nil || job.Generation != gen {
		c.mu.Unlock()
		return nil
	}
	if c.claimed[did] {
		ch := c.watchLocked(did)
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
		return c.FinishExternalGate(ctx, did, gen, success)
	}
	c.claimed[did] = true
	// Installed before the first persist so no error path leaves the claim set.
	// Deferred calls run after the explicit c.mu.Unlock below.
	defer c.unclaim(did)
	job.Phase = PhaseDraining
	if !success {
		job.FailureCode = "external_failed"
		job.FailureMessage = "external reconciliation did not commit"
	}
	job.UpdatedAt = c.now()
	cp := *job
	cp.Collections = cloneStrings(job.Collections)
	if err := c.putJobLocked(job); err != nil {
		c.mu.Unlock()
		return err
	}
	c.broadcastLocked(did)
	c.mu.Unlock()
	return c.drainAndFinish(ctx, &cp)
}
