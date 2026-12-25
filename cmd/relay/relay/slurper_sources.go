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
const defaultSourceDrainTimeout = 30 * time.Second

// ErrSourceDrainTimeout reports that a canceled subscription was still stopping
// when the bounded wait expired. Callers may retry after it drains.
var ErrSourceDrainTimeout = errors.New("timed out waiting for source subscription to drain")

func (sub *Subscription) setState(state string) {
	sub.lk.Lock()
	sub.state = state
	sub.lk.Unlock()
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
		sub.cancel()
	}
	s.subsLk.Unlock()
	if sub == nil {
		return nil
	}
	return s.waitForSubscription(ctx, sub)
}

// hypercerts: Wait for a canceled subscription to finish before committing source enable or unblock.
// WaitForStoppingSubscription waits up to the drain bound for a canceled
// subscription to finish. It does nothing for an absent or active subscription.
// On timeout it returns ErrSourceDrainTimeout and leaves the stopping
// subscription registered; callers must retry after it has drained.
func (s *Slurper) WaitForStoppingSubscription(ctx context.Context, hostname string) error {
	s.subsLk.Lock()
	sub := s.subs[hostname]
	stopping := sub != nil && sub.ctx.Err() != nil
	s.subsLk.Unlock()
	if !stopping {
		return nil
	}
	return s.waitForSubscription(ctx, sub)
}

func (s *Slurper) waitForSubscription(ctx context.Context, sub *Subscription) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	timeout := s.sourceDrainTimeout
	if timeout <= 0 {
		timeout = defaultSourceDrainTimeout
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-sub.done:
		return sub.finishErr
	case <-timer.C:
		return fmt.Errorf("%w: %s after %s; retry once the subscription has drained", ErrSourceDrainTimeout, sub.Hostname, timeout)
	}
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
