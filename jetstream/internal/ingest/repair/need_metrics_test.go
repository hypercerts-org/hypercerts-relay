package repair

import (
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestCoordinatorNeedGaugesCountOnBookingOldestOnRefresh(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "meta"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	reg := prometheus.NewRegistry()
	metrics := NewMetrics(reg)
	now := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	coord, err := Open(Config{
		Store: st, DataDir: dir, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Metrics: metrics, Now: func() time.Time { return now },
	})
	require.NoError(t, err)
	require.Equal(t, 0.0, testutil.ToFloat64(metrics.Needs))
	require.Equal(t, 0.0, testutil.ToFloat64(metrics.OldestNeedAge))

	require.NoError(t, coord.RequireRepair("did:plc:needgauge1", "chain_break", "3mmoojp7vgo2g"))
	require.Equal(t, 1.0, testutil.ToFloat64(metrics.Needs), "booking updates the count immediately")
	require.Equal(t, 0.0, testutil.ToFloat64(metrics.OldestNeedAge), "oldest age is computed by the periodic refresh")

	now = now.Add(2 * time.Minute)
	coord.refreshMetricsPeriodic()
	require.Equal(t, 120.0, testutil.ToFloat64(metrics.OldestNeedAge))

	require.NoError(t, coord.RequireRepair("did:plc:needgauge2", "chain_break", "3mmoojp7vgo2h"))
	require.Equal(t, 2.0, testutil.ToFloat64(metrics.Needs))
	require.Equal(t, 120.0, testutil.ToFloat64(metrics.OldestNeedAge), "booking does not rescan all notes")
}

func TestBroadcastWithManyNotesStaysFast(t *testing.T) {
	t.Parallel()
	e := newReviewEnv(t, reviewEnvOpts{})
	const noteCount = 100000
	e.coord.needs.mu.Lock()
	for i := len(e.coord.needs.needs); i < noteCount; i++ {
		did := fmt.Sprintf("did:plc:metric%024d", i)
		e.coord.needs.needs[did] = &Need{DID: did, CreatedAt: time.Now(), Token: 1}
	}
	e.coord.needs.mu.Unlock()

	const broadcasts = 200
	start := time.Now()
	for range broadcasts {
		e.coord.mu.Lock()
		e.coord.broadcastLocked("did:plc:metricbench")
		e.coord.mu.Unlock()
	}
	elapsed := time.Since(start)
	// With a full note scan per broadcast this took ~1.8s at 100k notes
	// (and ~46ms per broadcast at 500k); the O(1) path is far below this.
	require.Less(t, elapsed, 250*time.Millisecond,
		"broadcast with %d notes took %s; it must not scan all notes", noteCount, elapsed)
}
