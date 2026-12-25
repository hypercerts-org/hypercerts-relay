package relay

import (
	"context"
	"sync"

	"github.com/bluesky-social/indigo/cmd/relay/stream"
	"github.com/bluesky-social/indigo/cmd/relay/stream/schedulers/parallel"
)

type rateScheduler struct {
	*parallel.Scheduler
	wait func(context.Context, string) error
	host string
	// hypercerts: records the lowest sequence handed to the scheduler, before
	// dispatch; an event taken from the feeder whose callback never runs must
	// still bound the no-progress handler-failure replay cursor (including panics).
	noteSeq func(int64)
	// hypercerts: hold later frames behind an upstream #info callback until its
	// continuity-loss evidence is durable.
	infoBarrier *infoBarrier
	// hypercerts: remember the continuity episode active when each frame is admitted.
	continuityEpisodes *sync.Map
}

func (s rateScheduler) AddWork(ctx context.Context, repo string, ev *stream.XRPCStreamEvent) error {
	if s.noteSeq != nil {
		s.noteSeq(ev.Sequence())
	}
	// hypercerts: Hold later frames behind an in-flight #info continuity-loss
	// callback and bind each frame to the episode active at admission.
	if s.infoBarrier != nil {
		if ev.RepoInfo != nil {
			if err := s.infoBarrier.start(ctx); err != nil {
				return err
			}
		} else if err := s.infoBarrier.waitFor(ctx); err != nil {
			return err
		}
	}
	bindContinuityEpisodeAtAdmission(ctx, s.continuityEpisodes, ev)
	if s.wait != nil {
		if err := s.wait(ctx, s.host); err != nil {
			return err
		}
	}
	return s.Scheduler.AddWork(ctx, repo, ev)
}
