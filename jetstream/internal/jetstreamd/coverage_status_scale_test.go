package jetstreamd

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/jobs"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/status"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/internal/web"
	"github.com/cockroachdb/pebble"
	"github.com/stretchr/testify/require"
)

// requireClose is for defer: it fails the test when a store does not close cleanly.
func requireClose(tb testing.TB, closer io.Closer) {
	tb.Helper()
	require.NoError(tb, closer.Close())
}

const seededRevision = "3l3qo2vutsw2b"

func openJobsManager(tb testing.TB, dir string) (*jobs.Manager, *selection.Manager, *store.Store) {
	tb.Helper()
	db, err := store.Open(dir, nil)
	require.NoError(tb, err)
	policy, err := selection.Open(db, []string{"app.certified.actor.profile"})
	require.NoError(tb, err)
	manager, err := jobs.Open(db, policy)
	require.NoError(tb, err)
	return manager, policy, db
}

// seedCompletedRepositories gives a job that many listed and completed
// repositories and the progress record that counts them. It writes the
// manager's own key layout directly, so a million-repository fixture builds in
// seconds. Reopen the store to restore them as a restart would.
func seedCompletedRepositories(tb testing.TB, db *store.Store, jobID string, repositories int) {
	tb.Helper()
	batch := db.NewBatch()
	defer func() { require.NoError(tb, batch.Close()) }()
	for i := range repositories {
		did := fmt.Sprintf("did:plc:%024x", i)
		require.NoError(tb, batch.Set([]byte("hypercerts/backfill-job-inventory/"+jobID+"/"+did), []byte(seededRevision), nil))
		require.NoError(tb, batch.Set([]byte("hypercerts/backfill-job-completed/"+jobID+"/"+did), []byte(seededRevision), nil))
		if (i+1)%20_000 == 0 {
			require.NoError(tb, db.Commit(batch, pebble.NoSync))
			batch.Reset()
		}
	}
	progress := fmt.Sprintf(`{"cursor":"","enumeratedRepos":%[1]d,"totalRepos":%[1]d,"totalReposKnown":true,`+
		`"acquisitionEvidence":{"scanned":%[1]d,"matching":0,"noMatch":%[1]d,"attributableRecords":0,"lastProgressAt":"2026-12-07T00:00:00Z"},`+
		`"completedRepos":%[1]d,"inventoryPresent":true,"inventoryRepos":%[1]d,"coveredRepos":%[1]d}`, repositories)
	require.NoError(tb, batch.Set([]byte("hypercerts/backfill-job-progress/"+jobID), []byte(progress), nil))
	require.NoError(tb, db.Commit(batch, store.SyncWrites))
}

// openManagerWithCompletedRepositories returns a manager over a store holding
// one pending source job that has listed and completed the given number of
// repositories.
func openManagerWithCompletedRepositories(tb testing.TB, repositories int) (*jobs.Manager, *store.Store) {
	tb.Helper()
	dir := tb.TempDir()
	manager, _, db := openJobsManager(tb, dir)
	job, err := manager.AddSource("https://pds.example")
	require.NoError(tb, err)
	seedCompletedRepositories(tb, db, job.ID, repositories)
	require.NoError(tb, db.Close())
	manager, _, db = openJobsManager(tb, dir)
	return manager, db
}

const (
	statusScaleSources         = 3
	statusScalePolicyRevisions = 3
)

// openManagerWithHistoryAtScale returns a manager over several sources, each
// with a job for every one of several policy revisions, plus a repository
// recovery job. The source jobs together complete at least
// completedRepositoriesAtScale repositories; perJob is how many each completes.
func openManagerWithHistoryAtScale(tb testing.TB) (manager *jobs.Manager, db *store.Store, perJob int) {
	tb.Helper()
	dir := tb.TempDir()
	manager, policy, db := openJobsManager(tb, dir)
	var sources []string
	for i := range statusScaleSources {
		source := fmt.Sprintf("https://pds%d.example", i)
		sources = append(sources, source)
		_, err := manager.AddSource(source)
		require.NoError(tb, err)
	}
	for _, collections := range [][]string{
		{"app.certified.actor.profile", "org.hypercerts.claim.activity"},
		{"app.certified.actor.profile", "org.hypercerts.claim.activity", "org.hypercerts.claim.evidence"},
	} {
		_, err := manager.SetPolicy(tb.Context(), policy.Current().Revision, collections)
		require.NoError(tb, err)
	}
	_, err := manager.RequestRepositoryRecovery(sources[0], []string{"did:plc:" + strings.Repeat("a", 24), "did:plc:" + strings.Repeat("b", 24)}, "")
	require.NoError(tb, err)

	perJob = (completedRepositoriesAtScale + statusScaleSources*statusScalePolicyRevisions - 1) / (statusScaleSources * statusScalePolicyRevisions)
	seeded := 0
	for _, job := range manager.List() {
		if job.Reason == jobs.ReasonRepositoryRecovery {
			continue
		}
		seedCompletedRepositories(tb, db, job.ID, perJob)
		seeded++
	}
	require.Equal(tb, statusScaleSources*statusScalePolicyRevisions, seeded)
	require.NoError(tb, db.Close())
	manager, _, db = openJobsManager(tb, dir)
	return manager, db, perJob
}

// GET /status must stay fast when job history holds a million completed
// repositories across sources, policy revisions and a recovery job. It was
// several seconds before job state was stored per repository.
func TestStatusPageIsFastWithMillionCompletedRepositoriesAcrossJobs(t *testing.T) {
	if testing.Short() {
		t.Skip("seeds a million repositories")
	}
	manager, db, perJob := openManagerWithHistoryAtScale(t)
	defer requireClose(t, db)
	completed, recoveryJobs := 0, 0
	for _, job := range manager.List() {
		completed += job.CompletedRepos
		if job.Reason == jobs.ReasonRepositoryRecovery {
			recoveryJobs++
		}
	}
	require.GreaterOrEqual(t, completed, completedRepositoriesAtScale)
	require.Equal(t, 1, recoveryJobs)

	collector, err := status.New(status.Options{Store: db, DataDir: t.TempDir(), CoverageReporter: coverageReporter{source: manager}})
	require.NoError(t, err)
	handler, err := web.New(web.Options{Snapshotter: collector})
	require.NoError(t, err)
	var samples []time.Duration
	for range 25 {
		recorder := httptest.NewRecorder()
		start := time.Now()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/status", nil))
		samples = append(samples, time.Since(start))
		require.Equal(t, http.StatusOK, recorder.Code)
		// The page shows the current policy's job of each source, not the history.
		require.Equal(t, statusScaleSources, strings.Count(recorder.Body.String(), fmt.Sprintf("<dt>Scanned</dt><dd>%d</dd>", perJob)))
		require.Equal(t, statusScaleSources, strings.Count(recorder.Body.String(), "<dt>Unresolved</dt><dd>0</dd>"))
	}
	slices.Sort(samples)
	t.Logf("GET /status with %d completed repositories in %d jobs: median %s, slowest %s", completed, len(manager.List()), samples[len(samples)/2], samples[len(samples)-1])
	require.Less(t, samples[len(samples)-1], 50*time.Millisecond)
}

func BenchmarkCoverageReporterWithMillionCompletedRepositories(b *testing.B) {
	manager, db := openManagerWithCompletedRepositories(b, completedRepositoriesAtScale)
	defer requireClose(b, db)
	reporter := coverageReporter{source: manager}
	b.ResetTimer()
	for range b.N {
		if _, ok := reporter.CurrentCoverage(); !ok {
			b.Fatal("coverage unavailable")
		}
	}
	b.StopTimer() // closing a million-repository store must not count towards ns/op
}
