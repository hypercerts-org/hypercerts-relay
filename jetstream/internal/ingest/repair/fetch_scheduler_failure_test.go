package repair

import (
	"context"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/segment"
	"github.com/stretchr/testify/require"
)

func TestFetchSchedulerPreservesHardDelaySetDuringFetch(t *testing.T) {
	t.Parallel()

	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) { c.MaxStageBytes = 64 }})
	const did, rev = "did:plc:schedoversize", "3mmoojp7vgo2g"
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", rev))

	fetched := make(chan struct{})
	fetcher := NoteFetchFunc(func(ctx context.Context, need Need, token uint64) (FetchOutcome, error) {
		_, err := e.coord.InterceptRepairNeed(ctx, ResyncRequest{
			DID: did, Rev: rev, NoteToken: token,
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				return emit(segment.Event{
					Kind: segment.KindCreateResync, DID: did, Rev: rev,
					Collection: "app.bsky.feed.post", Rkey: "huge", Payload: make([]byte, 256),
				})
			},
		})
		close(fetched)
		return FetchOutcome{}, err
	})
	startFetchScheduler(t, FetchSchedulerConfig{
		Needs: e.coord.Needs(), Fetcher: fetcher, Workers: 1, UnlimitedResyncs: true,
		Skip: e.coord.FetchSkipped, GateChanges: e.coord.FetchGateChanges(),
	})
	select {
	case <-fetched:
	case <-time.After(5 * time.Second):
		t.Fatal("fetch did not run")
	}

	// Give the scheduler time to process the fetch result. The inline
	// stage_oversize failure booked a 6h delay; a success reset must not
	// clobber it.
	time.Sleep(100 * time.Millisecond)
	note, ok := e.coord.Need(did)
	require.True(t, ok)
	require.Equal(t, "stage_oversize", note.LastError)
	remaining := time.Until(note.NextAttemptAt)
	require.Greater(t, remaining, 5*time.Hour, "hard delay must survive the scheduler success path")
	require.LessOrEqual(t, remaining, FetchHardDelay)
}

func TestFetchSchedulerSecondOversizeAttemptKeepsHardDelay(t *testing.T) {
	t.Parallel()
	clock := newMutableTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
		c.MaxStageBytes = 64
		c.Now = clock.Now
		c.Workers = 1
	}})
	const did, rev = "did:plc:schedoversizetwice", "3mmoojp7vgo2g"
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", rev))
	fetched := make(chan struct{}, 4)
	fetcher := NoteFetchFunc(func(ctx context.Context, need Need, token uint64) (FetchOutcome, error) {
		_, err := e.coord.InterceptRepairNeed(ctx, ResyncRequest{
			DID: did, Rev: rev, NoteToken: token,
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				return emit(segment.Event{
					Kind: segment.KindCreateResync, DID: did, Rev: rev,
					Collection: "app.bsky.feed.post", Rkey: "huge", Payload: make([]byte, 256),
				})
			},
		})
		fetched <- struct{}{}
		return FetchOutcome{}, err
	})
	startFetchScheduler(t, FetchSchedulerConfig{
		Needs: e.coord.Needs(), Fetcher: fetcher, Workers: 1, Now: clock.Now,
		ResyncInterval: 10 * time.Minute, Skip: e.coord.FetchSkipped, GateChanges: e.coord.FetchGateChanges(),
	})
	waitHardDelay := func(attempt int, at time.Time) {
		require.Eventually(t, func() bool {
			need, ok := e.coord.Need(did)
			return ok && need.LastError == "stage_oversize" &&
				need.NextAttemptAt.Equal(at.Add(FetchHardDelay))
		}, 3*time.Second, 2*time.Millisecond, "attempt %d must keep the 6h hard delay", attempt)
	}
	select {
	case <-fetched:
	case <-time.After(3 * time.Second):
		t.Fatal("first oversize fetch did not run")
	}
	waitHardDelay(1, clock.Now())
	first, _ := e.coord.Need(did)
	clock.Set(first.NextAttemptAt.Add(time.Second))
	schedWakeForTest(t, e.coord.Needs(), nil)
	select {
	case <-fetched:
	case <-time.After(3 * time.Second):
		t.Fatal("second oversize fetch did not run")
	}
	waitHardDelay(2, clock.Now())
}
