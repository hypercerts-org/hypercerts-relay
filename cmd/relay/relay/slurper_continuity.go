package relay

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/bluesky-social/indigo/cmd/relay/stream"
)

type continuityConnectionStateKey struct{}

type continuityConnectionState struct {
	episodeID atomic.Uint64
}

type continuityEventEpisodeKey struct{}

// withContinuityConnectionState binds resumed-sequence reporting to the
// connection which observed the OutdatedCursor notice.
func withContinuityConnectionState(ctx context.Context) context.Context {
	return context.WithValue(ctx, continuityConnectionStateKey{}, &continuityConnectionState{})
}

func setContinuityEpisodeInContext(ctx context.Context, episodeID uint64) {
	if state, ok := ctx.Value(continuityConnectionStateKey{}).(*continuityConnectionState); ok && state != nil {
		state.episodeID.Store(episodeID)
	}
}

// bindContinuityEpisodeAtAdmission captures the connection's current episode
// when a frame is admitted to the scheduler, so a delayed callback cannot read
// a later episode activated on the same connection.
func bindContinuityEpisodeAtAdmission(ctx context.Context, episodes *sync.Map, evt *stream.XRPCStreamEvent) {
	if episodes == nil || evt == nil {
		return
	}
	episodes.Store(evt, continuityEpisodeFromContext(ctx))
}

func withAdmittedContinuityEpisode(ctx context.Context, episodes *sync.Map, evt *stream.XRPCStreamEvent) context.Context {
	if episodes == nil || evt == nil {
		return ctx
	}
	value, ok := episodes.LoadAndDelete(evt)
	if !ok {
		return ctx
	}
	episodeID, ok := value.(uint64)
	if !ok {
		return ctx
	}
	return context.WithValue(ctx, continuityEventEpisodeKey{}, episodeID)
}

func continuityEpisodeFromContext(ctx context.Context) uint64 {
	if value := ctx.Value(continuityEventEpisodeKey{}); value != nil {
		if episodeID, ok := value.(uint64); ok {
			return episodeID
		}
	}
	state, ok := ctx.Value(continuityConnectionStateKey{}).(*continuityConnectionState)
	if !ok || state == nil {
		return 0
	}
	return state.episodeID.Load()
}

// hypercerts: Serialize an upstream #info callback before later frames on the
// same connection are admitted. Continuity-loss evidence must be durable before
// a resumed event can be processed or its cursor persisted.
type infoBarrier struct {
	lk   sync.Mutex
	wait chan struct{}
}

// start waits for any earlier #info callback and then holds later frames until
// this one ends. Consecutive #info frames therefore cannot replace an active
// wait channel and release a following event early.
func (b *infoBarrier) start(ctx context.Context) error {
	if err := b.waitFor(ctx); err != nil {
		return err
	}
	b.lk.Lock()
	b.wait = make(chan struct{})
	b.lk.Unlock()
	return nil
}

func (b *infoBarrier) waitFor(ctx context.Context) error {
	b.lk.Lock()
	wait := b.wait
	b.lk.Unlock()
	if wait == nil {
		return nil
	}
	select {
	case <-wait:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *infoBarrier) end() {
	b.lk.Lock()
	if b.wait != nil {
		close(b.wait)
		b.wait = nil
	}
	b.lk.Unlock()
}
