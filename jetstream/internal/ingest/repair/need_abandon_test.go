package repair

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/gt"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestGatedDeletedAccountAbandonsNoteAndCounts(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	metrics := NewMetrics(reg)
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) { c.Metrics = metrics }})
	const did, rev = "did:plc:deletedaccount", "3mmoojp7vgo2g"
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", rev))
	_, err := e.coord.BeginExternalGate(t.Context(), did, "3mmoojp7vgo2a", "pds_job")
	require.NoError(t, err)
	account := &comatproto.SyncSubscribeRepos_Account{
		DID: did, Active: false, Status: gt.Some("deleted"), Time: "2026-05-21T00:00:00Z",
	}
	payload, err := account.MarshalCBOR()
	require.NoError(t, err)
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 100, Kind: "account",
		Rows: []segment.Event{{Kind: segment.KindAccount, DID: did, UpstreamRelayCursor: 100, Payload: payload}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	_, ok := e.coord.Need(did)
	require.False(t, ok, "deleted account must drop the durable repair note")
	require.Equal(t, 1.0, testutil.ToFloat64(metrics.Abandoned.WithLabelValues("account_deleted")))
	require.True(t, e.coord.jobs[did].AccountDeleted)
}

func TestFetchHardFailuresAbandonNoteWithMetric(t *testing.T) {
	t.Parallel()
	clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
	reg := prometheus.NewRegistry()
	metrics := NewMetrics(reg)
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
		c.Now = clock.now
		c.Metrics = metrics
	}})
	const did = "did:plc:hardabandon"
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", "3mmoojp7vgo2g"))
	calls := make(chan struct{}, 16)
	startFetchScheduler(t, FetchSchedulerConfig{
		Needs: e.coord.Needs(), Workers: 1, Now: clock.now, UnlimitedResyncs: true,
		Jitter: func() float64 { return 0 },
		Fetcher: NoteFetchFunc(func(context.Context, Need, uint64) (FetchOutcome, error) {
			calls <- struct{}{}
			return FetchOutcome{Code: "repo_not_found", FixedDelay: FetchHardDelay}, errors.New("not found")
		}),
	})
	for attempt := 1; attempt <= FetchHardFailureAbandonLimit; attempt++ {
		select {
		case <-calls:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for hard-failure fetch %d", attempt)
		}
		if attempt < FetchHardFailureAbandonLimit {
			require.Eventually(t, func() bool {
				need, ok := e.coord.Need(did)
				return ok && need.HardFailures == attempt && need.LastError == "repo_not_found" &&
					need.NextAttemptAt.Equal(clock.now().Add(FetchHardDelay))
			}, 3*time.Second, 2*time.Millisecond)
			clock.advance(FetchHardDelay)
			schedWakeForTest(t, e.coord.Needs(), clock)
		}
	}
	require.Eventually(t, func() bool {
		_, ok := e.coord.Need(did)
		return !ok
	}, 3*time.Second, 2*time.Millisecond, "note must be abandoned after repeated hard failures")
	require.Equal(t, 1.0, testutil.ToFloat64(metrics.Abandoned.WithLabelValues("repo_not_found")))
}

func TestTemporaryHardDelayFailuresParkNoteWithoutAbandon(t *testing.T) {
	t.Parallel()
	for _, code := range []string{
		"repo_deactivated", "repo_suspended", "repo_takendown", "account_inactive", "signature",
	} {
		t.Run(code, func(t *testing.T) {
			t.Parallel()
			clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
			reg := prometheus.NewRegistry()
			metrics := NewMetrics(reg)
			e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
				c.Now = clock.now
				c.Metrics = metrics
			}})
			const did = "did:plc:temporarystate"
			require.NoError(t, e.coord.RequireRepair(did, "chain_break", "3mmoojp7vgo2g"))
			calls := make(chan struct{}, 16)
			startFetchScheduler(t, FetchSchedulerConfig{
				Needs: e.coord.Needs(), Workers: 1, Now: clock.now, UnlimitedResyncs: true,
				Jitter: func() float64 { return 0 },
				Fetcher: NoteFetchFunc(func(context.Context, Need, uint64) (FetchOutcome, error) {
					calls <- struct{}{}
					return FetchOutcome{Code: code, FixedDelay: FetchHardDelay}, errors.New("hard delay")
				}),
			})
			for attempt := 1; attempt <= FetchHardFailureAbandonLimit+1; attempt++ {
				select {
				case <-calls:
				case <-time.After(3 * time.Second):
					t.Fatalf("timed out waiting for attempt %d", attempt)
				}
				if attempt <= FetchHardFailureAbandonLimit {
					require.Eventually(t, func() bool {
						need, ok := e.coord.Need(did)
						return ok && need.LastError == code && need.HardFailures == 0 &&
							need.NextAttemptAt.Equal(clock.now().Add(FetchHardDelay))
					}, 3*time.Second, 2*time.Millisecond)
					clock.advance(FetchHardDelay)
					schedWakeForTest(t, e.coord.Needs(), clock)
				}
			}
			require.Eventually(t, func() bool {
				need, ok := e.coord.Need(did)
				return ok && need.LastError == code && need.HardFailures == 0 &&
					need.NextAttemptAt.Equal(clock.now().Add(FetchHardDelay))
			}, 3*time.Second, 2*time.Millisecond)
			need, ok := e.coord.Need(did)
			require.True(t, ok, "%s must keep the note parked on the 6h retry, not abandon it", code)
			require.Equal(t, code, need.LastError)
			require.Zero(t, need.HardFailures)
			require.Zero(t, testutil.CollectAndCount(metrics.Abandoned))
			e.coord.refreshMetricsPeriodic()
			require.Equal(t, 1.0, testutil.ToFloat64(metrics.ParkedNeeds.WithLabelValues(code)),
				"parked gauge must expose notes waiting on %s", code)
		})
	}
}

func TestTransientFetchFailuresNeverAbandonNote(t *testing.T) {
	t.Parallel()
	clock := newFetchTestClock(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC))
	reg := prometheus.NewRegistry()
	metrics := NewMetrics(reg)
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
		c.Now = clock.now
		c.Metrics = metrics
	}})
	const did = "did:plc:transientretry"
	require.NoError(t, e.coord.RequireRepair(did, "chain_break", "3mmoojp7vgo2g"))
	calls := make(chan struct{}, 16)
	startFetchScheduler(t, FetchSchedulerConfig{
		Needs: e.coord.Needs(), Workers: 1, Now: clock.now, UnlimitedResyncs: true,
		Jitter: func() float64 { return 0 },
		Fetcher: NoteFetchFunc(func(context.Context, Need, uint64) (FetchOutcome, error) {
			calls <- struct{}{}
			return FetchOutcome{Code: "resync_failed"}, errors.New("transient")
		}),
	})
	for attempt := 1; attempt <= FetchHardFailureAbandonLimit+2; attempt++ {
		select {
		case <-calls:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for transient fetch %d", attempt)
		}
		var next time.Time
		require.Eventually(t, func() bool {
			need, ok := e.coord.Need(did)
			if !ok || need.Attempts != attempt || need.LastError != "resync_failed" || need.HardFailures != 0 {
				return false
			}
			next = need.NextAttemptAt
			return !next.IsZero()
		}, 3*time.Second, 2*time.Millisecond)
		if attempt < FetchHardFailureAbandonLimit+2 {
			clock.advance(next.Add(time.Second).Sub(clock.now()))
			schedWakeForTest(t, e.coord.Needs(), clock)
		}
	}
	need, ok := e.coord.Need(did)
	require.True(t, ok, "transient failures must never abandon the note")
	require.Zero(t, need.HardFailures)
	require.Zero(t, testutil.CollectAndCount(metrics.Abandoned))
}
