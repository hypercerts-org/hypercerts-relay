package repair

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestResyncIntervalSurvivesNoteClearAndRecreate(t *testing.T) {
	t.Parallel()
	clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
	needs, _ := openFetchTestNeeds(t, clock)
	const did = "did:plc:intervalclear"
	const rev1, rev2 = "3mmoojp7vgo2g", "3mmoojp7vgo2h"
	require.NoError(t, needs.RequireRepair(did, "chain_break", rev1))
	calls := make(chan string, 4)
	startFetchScheduler(t, FetchSchedulerConfig{
		Needs: needs, Workers: 1, Now: clock.now, ResyncInterval: time.Hour,
		Fetcher: NoteFetchFunc(func(_ context.Context, need Need, token uint64) (FetchOutcome, error) {
			calls <- need.RequiredRev
			_, _ = needs.clearNeedForJob(did, need.RequiredRev, token)
			return FetchOutcome{Fetched: &FetchedRepo{}}, nil
		}),
	})
	start := clock.now()
	select {
	case rev := <-calls:
		require.Equal(t, rev1, rev)
	case <-time.After(3 * time.Second):
		t.Fatal("first fetch did not run")
	}
	require.Eventually(t, func() bool {
		_, ok := needs.Get(did)
		return !ok
	}, 3*time.Second, time.Millisecond)

	clock.advance(30 * time.Minute)
	require.NoError(t, needs.RequireRepair(did, "chain_break", rev2))
	require.Eventually(t, func() bool {
		need, ok := needs.Get(did)
		return ok && need.NextAttemptAt.Equal(start.Add(time.Hour))
	}, 3*time.Second, time.Millisecond, "new note must wait for the durable resync interval")
	select {
	case rev := <-calls:
		t.Fatalf("new break fetched inside resync interval: %s", rev)
	case <-time.After(100 * time.Millisecond):
	}

	clock.advance(30*time.Minute + time.Second)
	schedWakeForTest(t, needs, clock)
	select {
	case rev := <-calls:
		require.Equal(t, rev2, rev)
	case <-time.After(3 * time.Second):
		t.Fatal("new break was not fetched after the resync interval")
	}
}

func TestResyncIntervalSurvivesRestart(t *testing.T) {
	t.Parallel()
	clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
	needs, st := openFetchTestNeeds(t, clock)
	const did = "did:plc:intervalrestart"
	const rev1, rev2 = "3mmoojp7vgo2g", "3mmoojp7vgo2h"
	require.NoError(t, needs.RequireRepair(did, "chain_break", rev1))
	calls := make(chan string, 4)
	startFetchScheduler(t, FetchSchedulerConfig{
		Needs: needs, Workers: 1, Now: clock.now, ResyncInterval: time.Hour,
		Fetcher: NoteFetchFunc(func(_ context.Context, need Need, token uint64) (FetchOutcome, error) {
			calls <- need.RequiredRev
			_, _ = needs.clearNeedForJob(did, need.RequiredRev, token)
			return FetchOutcome{Fetched: &FetchedRepo{}}, nil
		}),
	})
	start := clock.now()
	select {
	case <-calls:
	case <-time.After(3 * time.Second):
		t.Fatal("first fetch did not run")
	}
	require.Eventually(t, func() bool {
		_, ok := needs.Get(did)
		return !ok
	}, 3*time.Second, time.Millisecond)

	reopened, err := OpenNeedStore(st, clock.now)
	require.NoError(t, err)
	last, ok := reopened.LastFetchAttempt(did)
	require.True(t, ok, "last fetch attempt must be durable")
	require.Equal(t, start, last)

	clock.advance(30 * time.Minute)
	require.NoError(t, reopened.RequireRepair(did, "chain_break", rev2))
	calls2 := make(chan string, 4)
	startFetchScheduler(t, FetchSchedulerConfig{
		Needs: reopened, Workers: 1, Now: clock.now, ResyncInterval: time.Hour,
		Fetcher: NoteFetchFunc(func(_ context.Context, need Need, _ uint64) (FetchOutcome, error) {
			calls2 <- need.RequiredRev
			return FetchOutcome{Fetched: &FetchedRepo{}}, nil
		}),
	})
	require.Eventually(t, func() bool {
		need, ok := reopened.Get(did)
		return ok && need.NextAttemptAt.Equal(start.Add(time.Hour))
	}, 3*time.Second, time.Millisecond)
	select {
	case rev := <-calls2:
		t.Fatalf("restart fetched inside resync interval: %s", rev)
	case <-time.After(100 * time.Millisecond):
	}
	clock.advance(30*time.Minute + time.Second)
	schedWakeForTest(t, reopened, clock)
	select {
	case rev := <-calls2:
		require.Equal(t, rev2, rev)
	case <-time.After(3 * time.Second):
		t.Fatal("restart did not fetch after resync interval")
	}
}

func TestResyncIntervalIgnoredWithUnlimitedResyncs(t *testing.T) {
	t.Parallel()
	clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
	needs, _ := openFetchTestNeeds(t, clock)
	const did = "did:plc:intervalunlimited"
	const rev1, rev2 = "3mmoojp7vgo2g", "3mmoojp7vgo2h"
	require.NoError(t, needs.RequireRepair(did, "chain_break", rev1))
	calls := make(chan string, 4)
	startFetchScheduler(t, FetchSchedulerConfig{
		Needs: needs, Workers: 1, Now: clock.now, ResyncInterval: time.Hour, UnlimitedResyncs: true,
		Fetcher: NoteFetchFunc(func(_ context.Context, need Need, token uint64) (FetchOutcome, error) {
			calls <- need.RequiredRev
			_, _ = needs.clearNeedForJob(did, need.RequiredRev, token)
			return FetchOutcome{Fetched: &FetchedRepo{}}, nil
		}),
	})
	select {
	case <-calls:
	case <-time.After(3 * time.Second):
		t.Fatal("first fetch did not run")
	}
	require.Eventually(t, func() bool {
		_, ok := needs.Get(did)
		return !ok
	}, 3*time.Second, time.Millisecond)
	require.NoError(t, needs.RequireRepair(did, "chain_break", rev2))
	select {
	case rev := <-calls:
		require.Equal(t, rev2, rev)
	case <-time.After(3 * time.Second):
		t.Fatal("UnlimitedResyncs must ignore the resync interval")
	}
	_, recorded := needs.LastFetchAttempt(did)
	require.False(t, recorded, "unlimited mode does not need durable last-attempt records")
}

func TestFetchAttemptRecordsPruneAfterInterval(t *testing.T) {
	t.Parallel()
	clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
	needs, st := openFetchTestNeeds(t, clock)
	const did = "did:plc:intervalprune"
	start := clock.now()
	require.NoError(t, needs.RecordFetchAttempt(did, start))
	reopened, err := OpenNeedStore(st, clock.now)
	require.NoError(t, err)
	last, ok := reopened.LastFetchAttempt(did)
	require.True(t, ok)
	require.Equal(t, start, last)

	require.NoError(t, reopened.PruneFetchAttempts(start))
	// Only records older than the threshold are pruned.
	_, ok = reopened.LastFetchAttempt(did)
	require.True(t, ok)
	require.NoError(t, reopened.PruneFetchAttempts(start.Add(time.Nanosecond)))
	_, ok = reopened.LastFetchAttempt(did)
	require.False(t, ok)
	after, err := OpenNeedStore(st, clock.now)
	require.NoError(t, err)
	_, ok = after.LastFetchAttempt(did)
	require.False(t, ok, "pruned attempt must not reload")
}
