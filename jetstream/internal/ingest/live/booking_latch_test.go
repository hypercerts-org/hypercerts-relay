package live

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/streaming"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestConsumer_BookingFailureLatchKeepsCursorBehind(t *testing.T) {
	t.Parallel()

	e := newLiveRepairEnv(t)
	require.NoError(t, e.c.saveCursorAndSyncState(5))
	// Simulate the cursor having sampled 5 (as if it had loaded the persisted
	// cursor / processed an earlier event) before the latch.
	e.c.processedUpstream.Store(5)
	preLatchSample := e.c.sampleCursorValue()
	require.Equal(t, int64(5), preLatchSample)
	preparedBeforeLatch := e.c.cursorValueForDurableBatch()
	require.Equal(t, int64(5), preparedBeforeLatch)

	// Interleave the latch set between the cursor sample and the guard, the
	// exact TOCTOU window: the sample can already be past the failed event in
	// real life, so the guard must run after sampling.
	interleaved := e.c.cursorValueWithSampler(func() int64 {
		sample := e.c.sampleCursorValue()
		require.Error(t, e.coord.RequireRepair("", "chain_break", "3mmoojp7vgo2g"))
		require.Error(t, e.coord.BookingFailed())
		return sample
	})
	require.Zero(t, interleaved, "a sample taken before the latch must be discarded once the latch is set")
	require.Zero(t, e.c.cursorValue(), "latched consumer must not report a cursor to persist")
	require.Equal(t, int64(0), e.c.cursorValueForDurableBatch())

	// saveCursorAndSyncState cannot persist a cursor while latched.
	require.NoError(t, e.c.saveCursorAndSyncState(99))
	cursor, err := LoadUpstreamCursor(e.c.cfg.Store, CursorKey)
	require.NoError(t, err)
	require.Equal(t, int64(5), cursor)

	// A durable batch flush (writer samples DurableBatchPrepareValue) cannot
	// advance the persisted cursor either.
	require.NoError(t, e.c.processBatch(t.Context(), []streaming.Event{{Seq: 10, Identity: &comatproto.SyncSubscribeRepos_Identity{DID: "did:plc:latchealthy", Seq: 10, Time: "2026-05-21T00:00:00Z"}}}))
	require.NoError(t, e.c.Writer().Flush(t.Context()))
	cursor, err = LoadUpstreamCursor(e.c.cfg.Store, CursorKey)
	require.NoError(t, err)
	require.Equal(t, int64(5), cursor)
	require.NoError(t, e.c.Writer().DrainDurability(t.Context()))
	// Close (terminal durable batch) must also leave the cursor behind.
	require.NoError(t, e.c.Close())
	cursor, err = LoadUpstreamCursor(e.c.cfg.Store, CursorKey)
	require.NoError(t, err)
	require.Equal(t, int64(5), cursor)
}

func TestConsumer_BookedStreamErrorsSkipDecodeMetricsAndBookBuildOpsFallback(t *testing.T) {
	t.Parallel()

	e := newLiveRepairEnv(t)
	metrics := NewMetrics(prometheus.NewRegistry())
	e.c.cfg.Metrics = metrics
	logs := &syncBuffer{}
	e.c.logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn}))

	const did = "did:plc:bookedfallback"
	const rev = "3mmoojp7vgo2g"
	// Simulate the buildOpsFromCommit InversionError exception: the verifier
	// returns this typed error without firing OnVerificationFailure. The
	// consumer books it idempotently, does not fatal, and does not count/log it
	// as a decode error.
	iter := staticEvents(&atmossync.InversionError{DID: atmos.DID(did), Rev: rev})
	require.NoError(t, e.c.consumeEvents(t.Context(), iter))
	need, ok := e.coord.Need(did)
	require.True(t, ok)
	require.Equal(t, "inversion_failure", need.Reason)
	require.Equal(t, rev, need.RequiredRev)
	require.NotZero(t, need.Token)

	// A repeat of the same buildOps error is idempotent (no token bump).
	require.NoError(t, e.c.consumeEvents(t.Context(), staticEvents(
		&atmossync.InversionError{DID: atmos.DID(did), Rev: rev},
	)))
	repeat, ok := e.coord.Need(did)
	require.True(t, ok)
	require.Equal(t, need.Token, repeat.Token)

	// Hook-booked chain break stream errors are not fatal and not decode
	// errors either; they are booked and counted by the verifier hook path.
	const chainDID = "did:plc:bookedchain"
	require.NoError(t, e.c.consumeEvents(t.Context(), staticEvents(
		&atmossync.ChainBreakError{DID: atmos.DID(chainDID), GotRev: "3mmoojp7vgo2h"},
	)))
	chainNeed, ok := e.coord.Need(chainDID)
	require.True(t, ok)
	require.Equal(t, "3mmoojp7vgo2h", chainNeed.RequiredRev)
	require.False(t, strings.Contains(logs.String(), "stream error"),
		"booked failures must not log a per-event stream error: %s", logs.String())
	require.Zero(t, testutil.ToFloat64(metrics.DecodeErrors))

	// Even a slow stream must not produce per-event log lines for booked
	// failures.
	for range 20 {
		require.NoError(t, e.c.consumeEvents(t.Context(), staticEvents(
			&atmossync.ChainBreakError{DID: atmos.DID(chainDID), GotRev: "3mmoojp7vgo2h"},
		)))
	}
	require.Zero(t, testutil.ToFloat64(metrics.DecodeErrors))
	require.False(t, strings.Contains(logs.String(), "stream error"))
}
