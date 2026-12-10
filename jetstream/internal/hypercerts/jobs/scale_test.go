package jobs

import (
	"fmt"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/cockroachdb/pebble"
	"github.com/stretchr/testify/require"
)

func scaleDID(i int) string { return fmt.Sprintf("did:plc:%024x", i) }

// seedLargeJob leaves a pending job with that many listed and completed
// repositories and the store closed. It writes the manager's own key layout
// directly to keep a million-repository fixture fast.
func seedLargeJob(tb testing.TB, dir string, repositories int) string {
	tb.Helper()
	m, db := newManager(tb, dir)
	job, err := m.AddSource("https://pds.example")
	require.NoError(tb, err)
	batch := db.NewBatch()
	defer func() { require.NoError(tb, batch.Close()) }()
	for i := range repositories {
		did := scaleDID(i)
		require.NoError(tb, batch.Set(inventoryEntryKey(job.ID, did), []byte(journalRevision), nil))
		require.NoError(tb, batch.Set(completedEntryKey(job.ID, did), []byte(journalRevision), nil))
		if (i+1)%20_000 == 0 {
			require.NoError(tb, db.Commit(batch, pebble.NoSync))
			batch.Reset()
		}
	}
	m.mu.Lock()
	seeded := m.data.Jobs[job.ID]
	seeded.TotalRepos, seeded.EnumeratedRepos, seeded.TotalReposKnown = repositories, repositories, true
	seeded.inventoryPresent, seeded.inventoryRepos, seeded.CompletedRepos, seeded.coveredRepos = true, repositories, repositories, repositories
	seeded.Evidence = &AcquisitionEvidence{Scanned: repositories, NoMatch: repositories}
	err = m.commitProgress(batch, seeded)
	m.mu.Unlock()
	require.NoError(tb, err)
	require.NoError(tb, db.Close())
	return job.ID
}

func heapInUse() uint64 {
	runtime.GC()
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.HeapAlloc
}

// /status, the scheduler and diagnostics read counters, never repositories, so
// their cost does not depend on how many a job has completed.
func TestStatusAndSchedulerDoNotScaleWithCompletedRepositories(t *testing.T) {
	if testing.Short() {
		t.Skip("seeds a million repositories")
	}
	dir := t.TempDir()
	id := seedLargeJob(t, dir, millionRepositories)
	opened := time.Now()
	m, db := newManager(t, dir)
	defer requireClose(t, db)
	t.Logf("open with %d completed repositories: %s", millionRepositories, time.Since(opened))

	measure := func(name string, run func()) time.Duration {
		t.Helper()
		var samples []time.Duration
		for range 25 {
			start := time.Now()
			run()
			samples = append(samples, time.Since(start))
		}
		slices.Sort(samples)
		median, slowest := samples[len(samples)/2], samples[len(samples)-1]
		t.Logf("%s: median %s, slowest %s", name, median, slowest)
		return slowest
	}
	const budget = 50 * time.Millisecond
	require.Less(t, measure("StatusInputs", func() {
		_, _, _, jobs := m.StatusInputs()
		require.Len(t, jobs, 1)
		require.Equal(t, millionRepositories, jobs[0].CompletedRepos)
	}), budget)
	require.Less(t, measure("DiagnosticSnapshots", func() {
		snapshots, err := m.DiagnosticSnapshots([]string{id})
		require.NoError(t, err)
		require.Equal(t, millionRepositories, snapshots[0].CompletedRepos)
		require.Zero(t, *snapshots[0].Diagnostics.UnresolvedRepos)
	}), budget)
	require.Less(t, measure("ListForDiagnostics", func() { require.Len(t, m.ListForDiagnostics(), 1) }), budget)
	require.Less(t, measure("next work delay", func() {
		_, found, err := m.nextWorkDelay()
		require.NoError(t, err)
		require.True(t, found)
	}), budget)
	require.Less(t, measure("one repository's retry state", func() {
		retry, err := m.GetRepositoryRetry(id, scaleDID(millionRepositories/2))
		require.NoError(t, err)
		require.Equal(t, RepositoryRetryComplete, retry.State)
	}), budget)
}

// Manager memory is set by the number of jobs, not repositories: a store ten
// times larger adds no more heap. Pebble's caches are not manager state, so the
// baseline is the store opened without a manager.
func TestResidentStateDoesNotGrowWithRepositories(t *testing.T) {
	if testing.Short() {
		t.Skip("seeds a million repositories")
	}
	resident := func(repositories int) uint64 {
		dir := t.TempDir()
		id := seedLargeJob(t, dir, repositories)
		db, err := store.Open(dir, nil)
		require.NoError(t, err)
		defer requireClose(t, db)
		policy, err := selection.Open(db, []string{"app.bsky.feed.post"})
		require.NoError(t, err)
		before := heapInUse()
		m, err := Open(db, policy)
		require.NoError(t, err)
		_, _, _, jobs := m.StatusInputs()
		require.Len(t, jobs, 1)
		_, err = m.DiagnosticSnapshots([]string{id})
		require.NoError(t, err)
		_, _, err = m.nextWorkDelay()
		require.NoError(t, err)
		after := heapInUse()
		runtime.KeepAlive(m)
		return max(after, before) - before
	}
	small, large := resident(millionRepositories/10), resident(millionRepositories)
	t.Logf("heap added by the manager: %d bytes at %d repositories, %d bytes at %d", small, millionRepositories/10, large, millionRepositories)
	// Holding one million DIDs as strings alone would take over 60 MB.
	require.Less(t, large, small+2<<20, "ten times the repositories must not add memory")
}

// waitForCompactions lets the seeding's flushes and compactions settle so a
// benchmark measures its operation. Best effort: a store that stays busy is
// benchmarked as it is.
func waitForCompactions(tb testing.TB, db *store.Store) {
	tb.Helper()
	quiet := 0
	for deadline := time.Now().Add(30 * time.Second); quiet < 5 && time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		metrics := db.Metrics()
		if metrics.Flush.NumInProgress == 0 && metrics.Compact.NumInProgress == 0 {
			quiet++
		} else {
			quiet = 0
		}
	}
}

func BenchmarkStatusInputsWithMillionCompletedRepositories(b *testing.B) {
	dir := b.TempDir()
	seedLargeJob(b, dir, millionRepositories)
	m, db := newManager(b, dir)
	defer closeUntimed(b, db)
	waitForCompactions(b, db)
	b.ResetTimer()
	for range b.N {
		_, _, _, jobs := m.StatusInputs()
		if len(jobs) != 1 || jobs[0].CompletedRepos != millionRepositories {
			b.Fatal("unexpected status inputs")
		}
	}
}

// openRunningLargeJob opens a seeded job as a repository pass finds it: running.
func openRunningLargeJob(b *testing.B, existing int) (*Manager, *store.Store, string) {
	b.Helper()
	dir := b.TempDir()
	id := seedLargeJob(b, dir, existing)
	m, db := newManager(b, dir)
	waitForCompactions(b, db)
	m.mu.Lock()
	job := m.data.Jobs[id]
	job.State = Running
	m.data.Jobs[id] = job
	m.mu.Unlock()
	return m, db, id
}

// An inventory page costs the same whatever the inventory already holds.
func BenchmarkCheckpointInventoryPage(b *testing.B) {
	for _, existing := range []int{0, 100_000, millionRepositories} {
		b.Run(fmt.Sprintf("existing=%d", existing), func(b *testing.B) {
			m, db, id := openRunningLargeJob(b, existing)
			defer closeUntimed(b, db)
			b.ResetTimer()
			for i := range b.N {
				page := make(map[string]string, listReposPageSize)
				for j := range listReposPageSize {
					page[scaleDID(existing+i*listReposPageSize+j)] = journalRevision
				}
				if err := m.CheckpointInventory(id, fmt.Sprint(i), page, false); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// The timed region ends only once every completion is durable, so batching
// cannot look faster by leaving work queued. "checkpoint" excludes the attempts;
// "attempt_and_checkpoint" adds each attempt's synced write.
func BenchmarkRepositoryCheckpoint(b *testing.B) {
	for _, existing := range []int{0, millionRepositories} {
		b.Run(fmt.Sprintf("existing=%d/checkpoint", existing), func(b *testing.B) {
			benchmarkRepositoryCheckpoint(b, existing, false)
		})
		b.Run(fmt.Sprintf("existing=%d/attempt_and_checkpoint", existing), func(b *testing.B) {
			benchmarkRepositoryCheckpoint(b, existing, true)
		})
	}
}

func benchmarkRepositoryCheckpoint(b *testing.B, existing int, withAttempt bool) {
	m, db, id := openRunningLargeJob(b, existing)
	defer closeUntimed(b, db)
	page := make(map[string]string, b.N)
	for i := range b.N {
		page[scaleDID(existing+i)] = journalRevision
	}
	require.NoError(b, m.CheckpointInventory(id, "", page, true))
	if !withAttempt {
		for i := range b.N {
			mustBeginAttempt(b, m, id, scaleDID(existing+i))
		}
	}
	b.ResetTimer()
	for i := range b.N {
		did := scaleDID(existing + i)
		if withAttempt {
			mustBeginAttempt(b, m, id, did)
		}
		if err := m.CheckpointRepositoryAcquisition(id, did, journalRevision, journalRevision, "", 0); err != nil {
			b.Fatal(err)
		}
	}
	if err := m.flushCompletions(); err != nil {
		b.Fatal(err)
	}
}

func mustBeginAttempt(b *testing.B, m *Manager, jobID, did string) {
	b.Helper()
	if _, err := m.BeginRepositoryAttempt(jobID, did); err != nil {
		b.Fatal(err)
	}
}

// closeUntimed keeps store teardown out of the measured time.
func closeUntimed(b *testing.B, db *store.Store) {
	b.StopTimer()
	requireClose(b, db)
}
