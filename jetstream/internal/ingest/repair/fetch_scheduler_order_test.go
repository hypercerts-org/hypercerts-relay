package repair

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestFetchSchedulerNewNoteBeatsOldRetryingNotes(t *testing.T) {
	t.Parallel()
	clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
		c.Now = clock.now
	}})
	needs := e.coord.Needs()
	oldDIDs := make([]string, 5)
	for i := range oldDIDs {
		did := fmt.Sprintf("did:plc:oldretry%d", i)
		oldDIDs[i] = did
		require.NoError(t, needs.RequireRepair(did, "chain_break", "3mmoojp7vgo2g"))
		clock.advance(time.Second)
	}
	due := clock.now()
	for _, did := range oldDIDs {
		_, ok, err := needs.updateFetchSchedule(did, func(n *Need) bool {
			n.NextAttemptAt = due
			n.LastError = "transient"
			n.Attempts = 1
			return true
		})
		require.NoError(t, err)
		require.True(t, ok)
	}

	started := make(chan string, 16)
	release := make(chan struct{})
	startFetchScheduler(t, FetchSchedulerConfig{
		Needs: needs, Workers: 4, Now: clock.now, UnlimitedResyncs: true,
		Jitter: func() float64 { return 0 },
		Fetcher: NoteFetchFunc(func(_ context.Context, need Need, _ uint64) (FetchOutcome, error) {
			started <- need.DID
			<-release
			return FetchOutcome{Code: "transient"}, errors.New("transient")
		}),
	})
	initial := map[string]bool{}
	for range 4 {
		select {
		case did := <-started:
			initial[did] = true
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for initial old retries")
		}
	}
	require.Len(t, initial, 4, "four old retrying notes should occupy all workers")

	const freshDID = "did:plc:freshbreak"
	require.NoError(t, needs.RequireRepair(freshDID, "chain_break", "3mmoojp7vgo2h"))

	release <- struct{}{}
	select {
	case did := <-started:
		require.Equal(t, freshDID, did, "fresh never-tried note must be fetched before remaining old retries")
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for next fetch after freeing one worker")
	}
	// Drain remaining blocked workers so cleanup can stop the scheduler.
	close(release)
}
