// Package policygate serializes selected-stream admission with policy adoption.
package policygate

import (
	"context"
	"errors"

	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
)

var ErrDomainRequired = errors.New("policy gate domain is required")

// ErrPolicyChanged reports that a policy revision captured by a lease was
// superseded before the lease commit. Callers discard prepared work and
// rebuild it under the new revision; no rows may be published from the lease.
var ErrPolicyChanged = errors.New("policygate: policy revision changed")

// Drainer exposes the durable stream boundary needed before adopting a policy.
type Drainer interface {
	DrainDurability(context.Context) error
	NextSeq() uint64
}

type Gate struct {
	token   chan struct{}
	policy  *selection.Manager
	drainer Drainer
	domain  string
}

// New binds a policy manager and durability source to one non-empty domain.
func New(policyManager *selection.Manager, drainer Drainer, domain string) *Gate {
	return &Gate{token: make(chan struct{}, 1), policy: policyManager, drainer: drainer, domain: domain}
}

// HasPolicy reports whether admission can capture a collection policy.
func (g *Gate) HasPolicy() bool { return g != nil && g.policy != nil }

type admissionKey struct{}

// WithAdmission attaches the already-admitted policy to a callback context.
func WithAdmission(ctx context.Context, policy selection.Policy) context.Context {
	return context.WithValue(ctx, admissionKey{}, policy)
}

// Admission returns a policy lease previously attached by an Admit callback.
func Admission(ctx context.Context) (selection.Policy, bool) {
	policy, ok := ctx.Value(admissionKey{}).(selection.Policy)
	return policy, ok
}

// Admit serializes admission with adoption. The callback must not call Adopt or
// Admit on this gate; callbacks execute while the gate is exclusively held.
func (g *Gate) Admit(ctx context.Context, callback func(selection.Policy) error) error {
	if err := g.lock(ctx); err != nil {
		return err
	}
	defer g.unlock()
	if callback == nil {
		return nil
	}
	if g.policy == nil {
		return errors.New("policy gate requires collection policy")
	}
	return callback(g.policy.Current())
}

// Adopt drains durability and then invokes callback with the captured boundary
// while holding the gate's exclusive admission token. The callback must not
// call Adopt or Admit on this gate, and it must never acquire writer or segment
// rewrite locks: snapshot commits take the rewrite guard before this admission
// token (rewrite -> policy token -> writer locks), so an Adopt callback taking a
// writer/rewrite lock inverts that order and can ABBA-deadlock with a commit
// waiting for compaction/import. Adopt callbacks are expected to update durable
// metadata only.
func (g *Gate) Adopt(ctx context.Context, domain string, callback func(*uint64) error) error {
	if err := g.lock(ctx); err != nil {
		return err
	}
	defer g.unlock()
	if domain == "" || domain != g.domain {
		return ErrDomainRequired
	}
	if err := g.drainer.DrainDurability(ctx); err != nil {
		return err
	}
	var boundary *uint64
	if next := g.drainer.NextSeq(); next > 1 {
		value := next - 1
		boundary = &value
	}
	if callback != nil {
		return callback(boundary)
	}
	return nil
}

// Lease captures one policy revision for short commit-time validation. Long
// preparation runs outside the admission token between Lease and Commit; a
// policy adoption that lands in that window makes Commit return
// ErrPolicyChanged without running the commit callback.
type Lease struct {
	gate   *Gate
	policy selection.Policy
}

// Policy returns a copy of the revision captured by the lease.
func (l Lease) Policy() selection.Policy {
	p := l.policy
	p.Collections = append([]string(nil), p.Collections...)
	return p
}

// Lease briefly acquires the admission boundary, captures the current policy,
// and releases it without blocking policy adoption for the caller's prepare work.
func (g *Gate) Lease(ctx context.Context) (Lease, error) {
	if g == nil || g.policy == nil {
		return Lease{}, errors.New("policy gate requires collection policy")
	}
	var captured selection.Policy
	err := g.Admit(ctx, func(current selection.Policy) error {
		captured = current
		return nil
	})
	if err != nil {
		return Lease{}, err
	}
	return Lease{gate: g, policy: captured}, nil
}

// Commit validates that lease's revision is still current and runs callback
// under the exclusive admission token so policy adoption serializes only at
// this short durable boundary. If the revision changed, callback does not run.
func (g *Gate) Commit(ctx context.Context, lease Lease, callback func(selection.Policy) error) error {
	if g == nil || g.policy == nil {
		return errors.New("policy gate requires collection policy")
	}
	if lease.gate != g || lease.policy.Revision == 0 {
		return errors.New("policygate: invalid lease")
	}
	return g.Admit(ctx, func(current selection.Policy) error {
		if current.Revision != lease.policy.Revision {
			return ErrPolicyChanged
		}
		if callback == nil {
			return nil
		}
		return callback(current)
	})
}

func (g *Gate) lock(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case g.token <- struct{}{}:
	}
	if err := ctx.Err(); err != nil {
		g.unlock()
		return err
	}
	return nil
}

func (g *Gate) unlock() { <-g.token }
