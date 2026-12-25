package repair

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/segment"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestAbandonedNoteStaysGoneAfterRestart(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) { c.MaxStageBytes = 64 }})
	const did, rev = "did:plc:abandonmarker", "3mmoojp7vgo2g"
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", rev))
	note, ok := e.coord.Need(did)
	require.True(t, ok)
	handled, err := e.coord.InterceptRepairNeed(t.Context(), ResyncRequest{
		DID: did, Rev: rev, NoteToken: note.Token,
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{
				Kind: segment.KindCreateResync, DID: did, Rev: rev,
				Collection: "app.bsky.feed.post", Rkey: "huge", Payload: make([]byte, 256),
			})
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
	e.coord.mu.Lock()
	job := e.coord.jobs[did]
	require.Equal(t, PhaseIncomplete, job.Phase)
	require.Equal(t, "stage_oversize", job.FailureCode)
	e.coord.mu.Unlock()

	abandoned, err := e.coord.Needs().AbandonNeed(did, "test")
	require.NoError(t, err)
	require.True(t, abandoned)
	require.Zero(t, e.coord.Needs().Count())
	e.coord.mu.Lock()
	require.True(t, e.coord.jobs[did].AbandonedNote, "abandon must persist a marker on the DID's job")
	e.coord.mu.Unlock()

	reopened := reopenRepairCoordinator(t, e, func(c *Config) { c.MaxStageBytes = 64 })
	require.Zero(t, reopened.Needs().Count(), "recovery must not rebook an abandoned note")
	_, ok = reopened.Need(did)
	require.False(t, ok)
	reopened.mu.Lock()
	require.True(t, reopened.jobs[did].AbandonedNote)
	reopened.mu.Unlock()
}

func TestRequireRepairResetsHardFailuresForNewObligation(t *testing.T) {
	t.Parallel()
	clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
	needs, _ := openFetchTestNeeds(t, clock)
	const did = "did:plc:obligationreset"
	require.NoError(t, needs.RequireRepair(did, "chain_break", "3mmoojp7vgo2g"))
	_, ok, err := needs.updateFetchSchedule(did, func(n *Need) bool {
		n.HardFailures = FetchHardFailureAbandonLimit - 1
		n.LastError = "repo_not_found"
		n.NextAttemptAt = clock.now()
		return true
	})
	require.NoError(t, err)
	require.True(t, ok)
	before, _ := needs.Get(did)
	require.Equal(t, FetchHardFailureAbandonLimit-1, before.HardFailures)

	require.NoError(t, needs.RequireRepair(did, "chain_break", "3mmoojp7vgo2h"))
	after, ok := needs.Get(did)
	require.True(t, ok)
	require.Equal(t, "3mmoojp7vgo2h", after.RequiredRev)
	require.NotEqual(t, before.Token, after.Token)
	require.Zero(t, after.HardFailures, "a new obligation must reset the old abandon streak")
}

func TestAbandonKeepsBookingMadeDuringFetch(t *testing.T) {
	t.Parallel()
	clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
	reg := prometheus.NewRegistry()
	metrics := NewMetrics(reg)
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
		c.Now = clock.now
		c.Metrics = metrics
	}})
	const did = "did:plc:abandonrace"
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", "3mmoojp7vgo2g"))
	_, ok, err := e.coord.Needs().updateFetchSchedule(did, func(n *Need) bool {
		n.HardFailures = FetchHardFailureAbandonLimit - 1
		n.LastError = "repo_not_found"
		n.NextAttemptAt = clock.now()
		return true
	})
	require.NoError(t, err)
	require.True(t, ok)

	started := make(chan struct{})
	release := make(chan struct{})
	startFetchScheduler(t, FetchSchedulerConfig{
		Needs: e.coord.Needs(), Workers: 1, Now: clock.now, UnlimitedResyncs: true,
		Fetcher: NoteFetchFunc(func(context.Context, Need, uint64) (FetchOutcome, error) {
			close(started)
			<-release
			return FetchOutcome{Code: "repo_not_found", FixedDelay: FetchHardDelay}, errors.New("not found")
		}),
	})
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("fetch did not start")
	}
	require.NoError(t, e.coord.Needs().RequireSyncRepair(did, "sync_event", ""))
	booked, ok := e.coord.Needs().Get(did)
	require.True(t, ok)
	oldToken := booked.Token
	close(release)

	require.Eventually(t, func() bool {
		need, ok := e.coord.Needs().Get(did)
		return ok && need.LastError == "repo_not_found" && need.HardFailures == 0 &&
			need.NextAttemptAt.Equal(clock.now().Add(FetchHardDelay))
	}, 3*time.Second, 2*time.Millisecond)
	kept, ok := e.coord.Needs().Get(did)
	require.True(t, ok, "the newer booking must not be deleted by the old fetch's abandon branch")
	require.Equal(t, oldToken, kept.Token)
	require.Zero(t, testutil.CollectAndCount(metrics.Abandoned))
}
