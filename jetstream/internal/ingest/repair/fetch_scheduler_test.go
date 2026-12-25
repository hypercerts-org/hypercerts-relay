package repair

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/stretchr/testify/require"
)

type fetchTestClock struct{ ns atomic.Int64 }

func newFetchTestClock(t time.Time) *fetchTestClock {
	c := &fetchTestClock{}
	c.ns.Store(t.UnixNano())
	return c
}

func (c *fetchTestClock) now() time.Time { return time.Unix(0, c.ns.Load()) }
func (c *fetchTestClock) advance(d time.Duration) {
	c.ns.Add(int64(d))
}

func openFetchTestNeeds(t *testing.T, clock *fetchTestClock) (*NeedStore, *store.Store) {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "meta"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	needs, err := OpenNeedStore(st, clock.now)
	require.NoError(t, err)
	return needs, st
}

func startFetchScheduler(t *testing.T, cfg FetchSchedulerConfig) (*FetchScheduler, context.CancelFunc, <-chan error) {
	t.Helper()
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	sched, err := NewFetchScheduler(cfg)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sched.Run(ctx) }()
	fetchSchedulerWakeMu.Lock()
	fetchSchedulers[cfg.Needs] = sched.Wake
	fetchSchedulerWakeMu.Unlock()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("fetch scheduler did not stop")
		}
		fetchSchedulerWakeMu.Lock()
		delete(fetchSchedulers, cfg.Needs)
		fetchSchedulerWakeMu.Unlock()
	})
	return sched, cancel, done
}

type fetchCall struct {
	did   string
	token uint64
	rev   string
}

func TestFetchSchedulerDueOrderSkipsGatedOldestFirst(t *testing.T) {
	t.Parallel()

	clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
	needs, _ := openFetchTestNeeds(t, clock)
	const didA, didB, didC = "did:plc:fetchorderA", "did:plc:fetchorderB", "did:plc:fetchorderC"
	require.NoError(t, needs.RequireRepair(didA, "chain_break", "3mmoojp7vgo2g"))
	clock.advance(time.Second)
	require.NoError(t, needs.RequireRepair(didB, "chain_break", "3mmoojp7vgo2g"))
	clock.advance(time.Second)
	require.NoError(t, needs.RequireRepair(didC, "chain_break", "3mmoojp7vgo2g"))

	var gatedB atomic.Bool
	gatedB.Store(true)
	gateChanges := make(chan struct{}, 1)
	calls := make(chan fetchCall, 16)
	_, _, _ = startFetchScheduler(t, FetchSchedulerConfig{
		Needs: needs, Workers: 1, Now: clock.now,
		Jitter:      func() float64 { return 0 },
		GateChanges: gateChanges,
		Skip:        func(did string) bool { return did == didB && gatedB.Load() },
		Fetcher: NoteFetchFunc(func(_ context.Context, need Need, token uint64) (FetchOutcome, error) {
			calls <- fetchCall{did: need.DID, token: token, rev: need.RequiredRev}
			return FetchOutcome{Code: "test_err", FixedDelay: time.Hour}, errors.New("fail")
		}),
	})

	recv := func() string {
		select {
		case call := <-calls:
			return call.did
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for fetch")
			return ""
		}
	}
	require.Equal(t, didA, recv(), "oldest due note is fetched first")
	require.Equal(t, didC, recv(), "gated DID is skipped and the next-oldest due note is fetched")
	select {
	case call := <-calls:
		t.Fatalf("unexpected fetch for %s while didB is gated / others are backing off", call.did)
	case <-time.After(100 * time.Millisecond):
	}

	gatedB.Store(false)
	gateChanges <- struct{}{}
	select {
	case call := <-calls:
		require.Equal(t, didB, call.did)
	case <-time.After(3 * time.Second):
		t.Fatal("deferred gated DID was not fetched after gate release")
	}
}

func TestFetchSchedulerBackoffResyncIntervalAndHardDelay(t *testing.T) {
	t.Parallel()

	t.Run("exponential backoff including cap", func(t *testing.T) {
		t.Parallel()
		clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
		needs, _ := openFetchTestNeeds(t, clock)
		const did = "did:plc:fetchbackoff"
		require.NoError(t, needs.RequireRepair(did, "chain_break", "3mmoojp7vgo2g"))
		calls := make(chan struct{}, 32)
		_, _, _ = startFetchScheduler(t, FetchSchedulerConfig{
			Needs: needs, Workers: 1, Now: clock.now, UnlimitedResyncs: true,
			Jitter: func() float64 { return 0 },
			Fetcher: NoteFetchFunc(func(context.Context, Need, uint64) (FetchOutcome, error) {
				calls <- struct{}{}
				return FetchOutcome{Code: "transient"}, errors.New("fail")
			}),
		})
		waitCall := func() {
			select {
			case <-calls:
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for fetch call")
			}
		}
		waitAttempt := func(attempts int, wantDelay time.Duration, code string) {
			require.Eventually(t, func() bool {
				need, ok := needs.Get(did)
				return ok && need.Attempts == attempts && need.LastError == code
			}, 3*time.Second, 2*time.Millisecond)
			need, _ := needs.Get(did)
			require.Equal(t, wantDelay, need.NextAttemptAt.Sub(clock.now()))
		}

		for attempts := 1; attempts <= 9; attempts++ {
			waitCall()
			delay := FetchBackoffBase
			for i := 1; i < attempts && delay < FetchBackoffMax; i++ {
				delay *= 2
			}
			if delay > FetchBackoffMax {
				delay = FetchBackoffMax
			}
			waitAttempt(attempts, delay, "transient")
			clock.advance(delay)
			// Advance the fake clock and poke the scheduler to recompute due time.
			// (A real clock would wake on the earliest nextAttemptAt timer.)
			schedWakeForTest(t, needs, clock)
		}
	})

	t.Run("resync interval floors retry delay", func(t *testing.T) {
		t.Parallel()
		clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
		needs, _ := openFetchTestNeeds(t, clock)
		const did = "did:plc:fetchinterval"
		require.NoError(t, needs.RequireRepair(did, "chain_break", "3mmoojp7vgo2g"))
		called := make(chan struct{}, 1)
		_, _, _ = startFetchScheduler(t, FetchSchedulerConfig{
			Needs: needs, Workers: 1, Now: clock.now,
			ResyncInterval: 10 * time.Minute, Jitter: func() float64 { return 0 },
			Fetcher: NoteFetchFunc(func(context.Context, Need, uint64) (FetchOutcome, error) {
				called <- struct{}{}
				return FetchOutcome{Code: "transient"}, errors.New("fail")
			}),
		})
		select {
		case <-called:
		case <-time.After(3 * time.Second):
			t.Fatal("never-fetched note was not fetched immediately")
		}
		require.Eventually(t, func() bool {
			need, ok := needs.Get(did)
			return ok && need.Attempts == 1
		}, 3*time.Second, 2*time.Millisecond)
		need, _ := needs.Get(did)
		require.Equal(t, 10*time.Minute, need.NextAttemptAt.Sub(clock.now()),
			"ResyncInterval floors the 30s backoff")
	})

	t.Run("hard delay for unavailable repos", func(t *testing.T) {
		t.Parallel()
		clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
		needs, _ := openFetchTestNeeds(t, clock)
		const did = "did:plc:fetchhard"
		require.NoError(t, needs.RequireRepair(did, "chain_break", "3mmoojp7vgo2g"))
		called := make(chan struct{}, 1)
		_, _, _ = startFetchScheduler(t, FetchSchedulerConfig{
			Needs: needs, Workers: 1, Now: clock.now, Jitter: func() float64 { return 0 },
			Fetcher: NoteFetchFunc(func(context.Context, Need, uint64) (FetchOutcome, error) {
				called <- struct{}{}
				return FetchOutcome{Code: "repo_deactivated", FixedDelay: FetchHardDelay}, errors.New("deactivated")
			}),
		})
		select {
		case <-called:
		case <-time.After(3 * time.Second):
			t.Fatal("never-fetched note was not fetched immediately")
		}
		require.Eventually(t, func() bool {
			need, ok := needs.Get(did)
			return ok && need.Attempts == 1 && need.LastError == "repo_deactivated"
		}, 3*time.Second, 2*time.Millisecond)
		need, _ := needs.Get(did)
		require.Equal(t, 6*time.Hour, need.NextAttemptAt.Sub(clock.now()))
	})
}

// schedWakeForTest finds the running scheduler associated with needs and calls
// Wake after a fake-clock jump. Tests keep one scheduler per needs store.
var fetchSchedulerWakeMu sync.Mutex
var fetchSchedulers = map[*NeedStore]func(){}

func schedWakeForTest(t *testing.T, needs *NeedStore, _ *fetchTestClock) {
	t.Helper()
	fetchSchedulerWakeMu.Lock()
	wake := fetchSchedulers[needs]
	fetchSchedulerWakeMu.Unlock()
	require.NotNil(t, wake, "no scheduler registered for needs")
	wake()
}

func TestFetchSchedulerAttemptUpdatePreservesConcurrentBooking(t *testing.T) {
	t.Parallel()

	clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
	needs, st := openFetchTestNeeds(t, clock)
	const did = "did:plc:fetchconcurrent"
	const rev1, rev2 = "3mmoojp7vgo2g", "3mmoojp7vgo2h"
	require.NoError(t, needs.RequireRepair(did, "chain_break", rev1))
	before, _ := needs.Get(did)

	started := make(chan struct{})
	release := make(chan struct{})
	calls := atomic.Int64{}
	_, _, _ = startFetchScheduler(t, FetchSchedulerConfig{
		Needs: needs, Workers: 1, Now: clock.now, UnlimitedResyncs: true,
		Jitter: func() float64 { return 0 },
		Fetcher: NoteFetchFunc(func(context.Context, Need, uint64) (FetchOutcome, error) {
			calls.Add(1)
			close(started)
			<-release
			return FetchOutcome{Code: "boom"}, errors.New("fail")
		}),
	})
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("fetch did not start")
	}

	// A new booking arrives while the fetch is in flight: token bumps and rev
	// advances. The scheduler must not lose it while recording the failure.
	require.NoError(t, needs.RequireRepair(did, "inversion_failure", rev2))
	during, _ := needs.Get(did)
	require.Greater(t, during.Token, before.Token)
	require.Equal(t, rev2, during.RequiredRev)
	close(release)

	require.Eventually(t, func() bool {
		need, ok := needs.Get(did)
		return ok && need.Attempts == 1 && need.LastError == "boom"
	}, 3*time.Second, 2*time.Millisecond)
	after, ok := needs.Get(did)
	require.True(t, ok)
	require.Equal(t, during.Token, after.Token, "attempt update must not change the token")
	require.Equal(t, rev2, after.RequiredRev, "attempt update must preserve the newer booking rev")
	require.Equal(t, "inversion_failure", after.Reason)
	require.Equal(t, before.CreatedAt, after.CreatedAt)
	require.Equal(t, FetchBackoffBase, after.NextAttemptAt.Sub(clock.now()))
	require.EqualValues(t, 1, calls.Load(), "in-flight DID must not be fetched twice")

	// The durable record contains the preserved booking plus the attempt
	// fields.
	fresh, err := OpenNeedStore(st, clock.now)
	require.NoError(t, err)
	persisted, ok := fresh.Get(did)
	require.True(t, ok)
	require.Equal(t, after.Token, persisted.Token)
	require.Equal(t, rev2, persisted.RequiredRev)
	require.Equal(t, 1, persisted.Attempts)
	require.Equal(t, "boom", persisted.LastError)
}

func TestFetchSchedulerWakesOnNewBookingAndEarliestRetry(t *testing.T) {
	t.Parallel()

	clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
	needs, _ := openFetchTestNeeds(t, clock)
	calls := make(chan time.Time, 8)
	_, _, _ = startFetchScheduler(t, FetchSchedulerConfig{
		Needs: needs, Workers: 1, Now: time.Now, UnlimitedResyncs: true,
		Jitter: func() float64 { return 0 },
		Fetcher: NoteFetchFunc(func(context.Context, Need, uint64) (FetchOutcome, error) {
			calls <- time.Now()
			return FetchOutcome{Code: "transient", FixedDelay: 60 * time.Millisecond}, errors.New("fail")
		}),
	})
	select {
	case <-calls:
		t.Fatal("scheduler fetched before any note was booked")
	case <-time.After(50 * time.Millisecond):
	}

	const did = "did:plc:fetchwake"
	bookedAt := time.Now()
	require.NoError(t, needs.RequireRepair(did, "chain_break", "3mmoojp7vgo2g"))
	select {
	case <-calls:
	case <-time.After(2 * time.Second):
		t.Fatal("booking did not wake the scheduler")
	}
	select {
	case <-calls:
		// Second attempt must wait for the earliest nextAttemptAt timer (~60ms).
	case <-time.After(2 * time.Second):
		t.Fatal("earliest nextAttemptAt timer did not wake the scheduler")
	}
	require.GreaterOrEqual(t, time.Since(bookedAt), 40*time.Millisecond)
}

func TestFetchSchedulerPoolRunsFetchesInParallel(t *testing.T) {
	t.Parallel()

	clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
	needs, _ := openFetchTestNeeds(t, clock)
	for _, did := range []string{"did:plc:fetchpool1", "did:plc:fetchpool2", "did:plc:fetchpool3"} {
		require.NoError(t, needs.RequireRepair(did, "chain_break", "3mmoojp7vgo2g"))
		clock.advance(time.Second)
	}
	started := make(chan string, 4)
	release := make(chan struct{})
	var active atomic.Int64
	_, _, _ = startFetchScheduler(t, FetchSchedulerConfig{
		Needs: needs, Workers: 2, Now: clock.now, UnlimitedResyncs: true,
		Jitter: func() float64 { return 0 },
		Fetcher: NoteFetchFunc(func(_ context.Context, need Need, _ uint64) (FetchOutcome, error) {
			if active.Add(1) > 2 {
				t.Errorf("more than Workers fetches ran in parallel")
			}
			started <- need.DID
			<-release
			active.Add(-1)
			return FetchOutcome{Code: "test_err", FixedDelay: time.Hour}, errors.New("fail")
		}),
	})
	seen := map[string]bool{}
	for len(seen) < 2 {
		select {
		case did := <-started:
			seen[did] = true
		case <-time.After(3 * time.Second):
			t.Fatal("two fetches did not start in parallel")
		}
	}
	select {
	case did := <-started:
		t.Fatalf("third fetch %s started while both workers were blocked", did)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	select {
	case did := <-started:
		seen[did] = true
	case <-time.After(3 * time.Second):
		t.Fatal("third fetch did not start after a worker freed")
	}
	require.Len(t, seen, 3)
}

func TestFetchSchedulerSkipsActiveJobAndPendingGate(t *testing.T) {
	t.Parallel()

	e := newReviewEnv(t, reviewEnvOpts{})
	const activeDID = "did:plc:fetchactivejob"
	const pendingDID = "did:plc:fetchpendinggate"
	const otherDID = "did:plc:fetchother"
	stageTestResync(t, e.coord, activeDID, "3mmoojp7vgo2g", 1, 1)
	e.coord.mu.Lock()
	e.coord.pendingGates[pendingDID] = 1
	e.coord.mu.Unlock()
	require.NoError(t, e.coord.RequireRepair(activeDID, "chain_break", "3mmoojp7vgo2g"))
	require.NoError(t, e.coord.RequireRepair(pendingDID, "chain_break", "3mmoojp7vgo2g"))
	require.NoError(t, e.coord.RequireRepair(otherDID, "chain_break", "3mmoojp7vgo2g"))
	require.True(t, e.coord.FetchSkipped(activeDID))
	require.True(t, e.coord.FetchSkipped(pendingDID))
	require.False(t, e.coord.FetchSkipped(otherDID))

	calls := make(chan string, 8)
	var skips atomic.Int64
	skip := func(did string) bool {
		if e.coord.FetchSkipped(did) {
			skips.Add(1)
			return true
		}
		return false
	}
	_, _, _ = startFetchScheduler(t, FetchSchedulerConfig{
		Needs: e.coord.needs, Workers: 1, Now: e.coord.now, UnlimitedResyncs: true,
		Jitter: func() float64 { return 0 }, Skip: skip,
		Fetcher: NoteFetchFunc(func(_ context.Context, need Need, _ uint64) (FetchOutcome, error) {
			calls <- need.DID
			return FetchOutcome{Code: "test_err", FixedDelay: time.Hour}, errors.New("fail")
		}),
	})
	select {
	case did := <-calls:
		require.Equal(t, otherDID, did)
	case <-time.After(3 * time.Second):
		t.Fatal("ungated note was not fetched")
	}
	select {
	case did := <-calls:
		t.Fatalf("skipped/gated DID %s was fetched", did)
	case <-time.After(100 * time.Millisecond):
	}
	require.LessOrEqual(t, skips.Load(), int64(2), "gated notes must not busy-loop skip checks")

	// Releasing the pending gate and notifying allows that note to be fetched;
	// the active-job DID remains skipped.
	e.coord.mu.Lock()
	delete(e.coord.pendingGates, pendingDID)
	e.coord.mu.Unlock()
	require.NoError(t, e.coord.RequireSyncRepair(pendingDID, "sync_event"))
	select {
	case did := <-calls:
		require.Equal(t, pendingDID, did)
	case <-time.After(3 * time.Second):
		t.Fatal("pending-gate DID was not fetched after gate release")
	}
}

func TestFetchSchedulerTokenChangeDuringFetchSchedulesResyncInterval(t *testing.T) {
	t.Parallel()

	clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
	needs, _ := openFetchTestNeeds(t, clock)
	const did = "did:plc:fetchsuccessinterval"
	const rev = "3mmoojp7vgo2g"
	require.NoError(t, needs.RequireRepair(did, "chain_break", rev))
	first, _ := needs.Get(did)
	calls := make(chan struct{}, 4)
	started := make(chan struct{})
	release := make(chan struct{})
	var blockOnce sync.Once
	fetcher := NoteFetchFunc(func(context.Context, Need, uint64) (FetchOutcome, error) {
		calls <- struct{}{}
		blockOnce.Do(func() {
			close(started)
			<-release
		})
		return FetchOutcome{Fetched: &FetchedRepo{}}, nil
	})
	sched, _, _ := startFetchScheduler(t, FetchSchedulerConfig{
		Needs: needs, Workers: 1, Now: clock.now, ResyncInterval: 10 * time.Minute,
		Jitter:  func() float64 { return 0 },
		Fetcher: fetcher,
	})
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("fetch did not start")
	}
	require.NoError(t, needs.RequireSyncRepair(did, "sync_event", ""))
	bumped, _ := needs.Get(did)
	require.Greater(t, bumped.Token, first.Token)
	close(release)

	require.Eventually(t, func() bool {
		need, ok := needs.Get(did)
		return ok && need.Token == bumped.Token &&
			need.NextAttemptAt.Equal(clock.now().Add(10*time.Minute)) &&
			need.RequiredRev == rev
	}, 3*time.Second, 2*time.Millisecond,
		"success must keep the bumped booking and schedule the note after ResyncInterval")

	clock.advance(10 * time.Minute)
	sched.Wake()
	select {
	case <-calls:
	case <-time.After(3 * time.Second):
		t.Fatal("note was not due again after ResyncInterval")
	}
}

func TestFetchSchedulerDeletedNotePrunesCompletedAndRecreatedFetches(t *testing.T) {
	t.Parallel()

	clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
	needs, _ := openFetchTestNeeds(t, clock)
	const did = "did:plc:fetchdeletednote"
	const rev = "3mmoojp7vgo2g"
	require.NoError(t, needs.RequireRepair(did, "chain_break", rev))
	first, _ := needs.Get(did)
	calls := make(chan struct{}, 4)
	_, _, _ = startFetchScheduler(t, FetchSchedulerConfig{
		Needs: needs, Workers: 1, Now: clock.now, UnlimitedResyncs: true,
		Jitter: func() float64 { return 0 },
		Fetcher: NoteFetchFunc(func(context.Context, Need, uint64) (FetchOutcome, error) {
			calls <- struct{}{}
			return FetchOutcome{Fetched: &FetchedRepo{}}, nil
		}),
	})
	select {
	case <-calls:
	case <-time.After(3 * time.Second):
		t.Fatal("initial fetch did not run")
	}
	// With UnlimitedResyncs a success would be immediately due again unless the
	// completed-generation guard is active.
	select {
	case <-calls:
		t.Fatal("completed note was immediately refetched")
	case <-time.After(50 * time.Millisecond):
	}
	cleared, err := needs.clearNeedForJob(did, rev, first.Token)
	require.NoError(t, err)
	require.True(t, cleared)
	require.NoError(t, needs.RequireRepair(did, "chain_break", rev))
	recreated, _ := needs.Get(did)
	require.Greater(t, recreated.gen, first.gen, "recreated note gets a new generation")
	select {
	case <-calls:
	case <-time.After(3 * time.Second):
		t.Fatal("recreated note after deletion was not fetched")
	}
}

func TestFetchSchedulerCoordinatorGateChangeWakesNoteAfterJobEnds(t *testing.T) {
	t.Parallel()

	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:fetchgatejobend"
	const rev = "3mmoojp7vgo2g"
	stageTestResync(t, e.coord, did, rev, 1, 111)
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", rev))
	calls := make(chan string, 4)
	_, _, _ = startFetchScheduler(t, FetchSchedulerConfig{
		Needs: e.coord.needs, Workers: 1, Now: e.coord.now, UnlimitedResyncs: true,
		Jitter:      func() float64 { return 0 },
		Skip:        e.coord.FetchSkipped,
		GateChanges: e.coord.FetchGateChanges(),
		Fetcher: NoteFetchFunc(func(_ context.Context, need Need, _ uint64) (FetchOutcome, error) {
			calls <- need.DID
			return FetchOutcome{Code: "test_err", FixedDelay: time.Hour}, errors.New("fail")
		}),
	})
	select {
	case got := <-calls:
		t.Fatalf("gated note fetched before job ended: %s", got)
	case <-time.After(100 * time.Millisecond):
	}
	e.startWorker(t)
	waitPhase(t, e.coord, did, PhaseComplete)
	select {
	case got := <-calls:
		require.Equal(t, did, got)
	case <-time.After(3 * time.Second):
		t.Fatal("gate-change notification after job end did not wake deferred note")
	}
}

func TestFetchSchedulerDeletedNoteDuringFetchIsNotResurrected(t *testing.T) {
	t.Parallel()

	clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
	needs, _ := openFetchTestNeeds(t, clock)
	const did = "did:plc:fetchdeletedinflight"
	const rev = "3mmoojp7vgo2g"
	require.NoError(t, needs.RequireRepair(did, "chain_break", rev))
	note, _ := needs.Get(did)
	started := make(chan struct{})
	release := make(chan struct{})
	calls := make(chan struct{}, 4)
	_, _, done := startFetchScheduler(t, FetchSchedulerConfig{
		Needs: needs, Workers: 1, Now: clock.now, UnlimitedResyncs: true,
		Jitter: func() float64 { return 0 },
		Fetcher: NoteFetchFunc(func(context.Context, Need, uint64) (FetchOutcome, error) {
			calls <- struct{}{}
			close(started)
			<-release
			return FetchOutcome{Fetched: &FetchedRepo{}}, nil
		}),
	})
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("fetch did not start")
	}
	<-calls
	cleared, err := needs.clearNeedForJob(did, rev, note.Token)
	require.NoError(t, err)
	require.True(t, cleared)
	close(release)
	select {
	case <-calls:
		t.Fatal("deleted note was refetched")
	case <-time.After(100 * time.Millisecond):
	}
	_, ok := needs.Get(did)
	require.False(t, ok, "in-flight success must not resurrect a deleted note")
	select {
	case err := <-done:
		t.Fatalf("scheduler failed on deleted-note completion: %v", err)
	default:
	}
}
