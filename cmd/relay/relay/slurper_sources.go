package relay

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// hypercerts: Bound source stop/drain waits so lifecycle operations cannot block
// forever on a stuck subscription worker. The bound exceeds the 10s final cursor
// flush in subscribeWithRedialer so a healthy subscription can finish draining.
// Exported so the private control server can keep its WriteTimeout above it.
const DefaultSourceDrainTimeout = 30 * time.Second

// hypercerts: ErrSourceDrainTimeout reports that a canceled subscription was still
// stopping when the bounded wait expired. Callers may retry after it drains.
var ErrSourceDrainTimeout = errors.New("timed out waiting for source subscription to drain")

func (sub *Subscription) setState(state string) {
	sub.lk.Lock()
	sub.state = state
	sub.lk.Unlock()
}

// hypercerts: markStopping records that the subscription has decided to exit, before its final cursor flush.
func (sub *Subscription) markStopping() {
	sub.stopping.Store(true)
}

// hypercerts: isStopping treats both canceled and naturally exiting subscriptions as draining.
func (sub *Subscription) isStopping() bool {
	return sub.stopping.Load() || sub.ctx.Err() != nil
}

func (s *Slurper) cursorPersistGate() chan struct{} {
	s.persistGateOnce.Do(func() {
		s.persistGate = make(chan struct{}, 1)
	})
	return s.persistGate
}

func (s *Slurper) effectiveSourceDrainTimeout() time.Duration {
	if s.sourceDrainTimeout > 0 {
		return s.sourceDrainTimeout
	}
	return DefaultSourceDrainTimeout
}

func (s *Slurper) sourceDrainTimeoutError(hostname string, timeout time.Duration) error {
	return fmt.Errorf("%w: %s after %s; retry once the subscription has drained", ErrSourceDrainTimeout, hostname, timeout)
}

// hypercerts: waitForCursorPersistence waits for an in-flight cursor batch snapshot to finish.
func (s *Slurper) waitForCursorPersistence(ctx context.Context) error {
	gate := s.cursorPersistGate()
	select {
	case gate <- struct{}{}:
		<-gate
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Slurper) SourceState(hostname string) string {
	s.subsLk.Lock()
	sub := s.subs[hostname]
	s.subsLk.Unlock()
	if sub == nil {
		return "configured"
	}
	sub.lk.RLock()
	defer sub.lk.RUnlock()
	return sub.state
}

func (s *Slurper) StopSource(ctx context.Context, hostname string) error {
	s.subsLk.Lock()
	sub := s.subs[hostname]
	if sub != nil {
		sub.markStopping()
		sub.cancel()
	}
	s.subsLk.Unlock()
	if sub == nil {
		return nil
	}
	return s.waitForSubscription(ctx, sub)
}

// hypercerts: Wait for a stopping subscription and in-flight cursor batches before committing source enable or unblock.
// WaitForStoppingSubscription waits up to the drain bound for a stopping
// subscription to finish, and drains any cursor batch snapshot that could still
// carry its cursor. It preserves a healthy active subscription. On timeout it
// returns ErrSourceDrainTimeout and callers must retry.
func (s *Slurper) WaitForStoppingSubscription(ctx context.Context, hostname string) error {
	s.subsLk.Lock()
	sub := s.subs[hostname]
	stopping := sub != nil && sub.isStopping()
	if stopping {
		sub.cancel()
	}
	s.subsLk.Unlock()
	if sub != nil && !stopping {
		return nil
	}
	if stopping {
		return s.waitForSubscription(ctx, sub)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	timeout := s.effectiveSourceDrainTimeout()
	waitCtx, cancel := context.WithDeadline(ctx, time.Now().Add(timeout))
	defer cancel()
	if err := s.waitForCursorPersistence(waitCtx); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return s.sourceDrainTimeoutError(hostname, timeout)
	}
	return nil
}

// hypercerts: waitForSubscription bounds cancellation waits so a stuck event worker
// cannot block source lifecycle operations indefinitely; on timeout the
// subscription stays registered so callers can retry after it drains.
func (s *Slurper) waitForSubscription(ctx context.Context, sub *Subscription) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	timeout := s.effectiveSourceDrainTimeout()
	waitCtx, cancel := context.WithDeadline(ctx, time.Now().Add(timeout))
	defer cancel()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-sub.done:
	case <-waitCtx.Done():
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return s.sourceDrainTimeoutError(sub.Hostname, timeout)
	}
	if err := s.waitForCursorPersistence(waitCtx); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return s.sourceDrainTimeoutError(sub.Hostname, timeout)
	}
	return sub.finishErr
}

// CancelSources closes active source contexts without waiting for their
// schedulers. Lease fencing calls this from a scheduler path, where waiting for
// source completion would deadlock the connection that must be canceled.
func (s *Slurper) CancelSources() {
	s.subsLk.Lock()
	defer s.subsLk.Unlock()
	for _, sub := range s.subs {
		sub.cancel()
	}
}
