package jobs

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/stretchr/testify/require"
)

const guardSource = "https://pds.example"

type commitGuardFixture struct {
	m      *Manager
	db     *store.Store
	writer *ingest.Writer
	gate   *policygate.Gate
	job    Job
}

// unbindGate models a manager without policy adoption, where only the job
// guard separates a policy change from an in-flight commit.
func (f *commitGuardFixture) unbindGate() {
	f.m.BindPolicyAdoption(nil, nil, "")
	f.gate = nil
}

func newCommitGuardFixture(t *testing.T) *commitGuardFixture {
	t.Helper()
	m, db := newManager(t, t.TempDir())
	t.Cleanup(func() { _ = db.Close() })
	history, err := attribution.Open(db, "stream", "job-commit-guard")
	require.NoError(t, err)
	require.NoError(t, history.EnsureInitialPolicyHistory(attribution.Policy{Revision: 1, Collections: []string{"app.bsky.feed.post"}}, nil))
	writer, err := ingest.Open(ingest.Config{
		SegmentsDir:       filepath.Join(t.TempDir(), "segments"),
		Store:             db,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		CollectionPolicy:  m.policy,
		Attribution:       history,
		AttributionDomain: "job-commit-guard",
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	gate := policygate.New(m.policy, writer, "job-commit-guard")
	m.BindPolicyAdoption(gate, history, "job-commit-guard")
	job, err := m.AddSourceWithRevision(guardSource, 1)
	require.NoError(t, err)
	prepareRunningJob(t, m, job)
	return &commitGuardFixture{m: m, db: db, writer: writer, gate: gate, job: job}
}

// reconcile commits one snapshot the way a job's repository worker does.
func (f *commitGuardFixture) reconcile(ctx context.Context) error {
	var opts ingest.SnapshotCommitOptions
	policy := f.m.policy.Current()
	if f.gate != nil {
		lease, err := f.gate.Lease(ctx)
		if err != nil {
			return err
		}
		opts, policy = ingest.SnapshotCommitOptions{Gate: f.gate, Lease: lease}, lease.Policy()
	}
	const did = "did:plc:commitguard"
	plan, err := f.writer.PrepareSnapshot(ctx, ingest.Snapshot{
		DID: did, Rev: "rev2", Collections: policy.Collections,
		Records: []segment.Event{{Kind: segment.KindCreateResync, DID: did, Rev: "rev2", Collection: "app.bsky.feed.post", Rkey: "present", Payload: []byte(`{"present":true}`)}},
		AppendMetadata: &ingest.AttributionMetadata{
			StreamID:   "stream",
			Policy:     attribution.Policy{Revision: policy.Revision, Collections: policy.Collections},
			Provenance: attribution.ProvenanceReconciliation,
		},
	})
	if err != nil {
		return err
	}
	return f.writer.CommitSnapshot(ctx, plan, opts)
}

func (f *commitGuardFixture) hasBoundary() bool {
	_, closer, err := f.db.Get([]byte("hypercerts/snapshot/did:plc:commitguard"))
	if err != nil {
		return false
	}
	_ = closer.Close()
	return true
}

var deactivations = map[string]func(*commitGuardFixture) error{
	"cancel": func(f *commitGuardFixture) error { return f.m.Cancel(f.job.ID) },
	"remove source": func(f *commitGuardFixture) error {
		return f.m.RemoveSourceWithRevision(guardSource, 2)
	},
	"add newer source revision": func(f *commitGuardFixture) error {
		_, err := f.m.AddSourceWithRevision(guardSource, 2)
		return err
	},
}

func TestJobDeactivationWaitsForInFlightCommit(t *testing.T) {
	for name, deactivate := range deactivations {
		t.Run(name, func(t *testing.T) {
			requireWaitsForCommit(t, newCommitGuardFixture(t), deactivate)
		})
	}
}

// requireWaitsForCommit pauses a job commit after validation and before its
// first write, then checks deactivate cannot return until the commit is done.
func requireWaitsForCommit(t *testing.T, f *commitGuardFixture, deactivate func(*commitGuardFixture) error) {
	t.Helper()
	before := f.writer.NextSeq()
	validated, release := make(chan struct{}), make(chan struct{})
	writeDone := make(chan error, 1)
	go func() {
		writeDone <- f.m.ApplyContext(t.Context(), f.job.ID, func(ctx context.Context) error {
			// Runs inside the job's guard, before any row is written.
			return f.reconcile(ingest.WithCommitGuard(ctx, func(_ context.Context, commit func() error) error {
				close(validated)
				<-release
				return commit()
			}))
		})
	}()
	select {
	case <-validated:
	case err := <-writeDone:
		t.Fatalf("commit did not reach the write: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("commit did not reach the write")
	}
	_ = f.m.List() // reads are not blocked by an in-flight commit

	deactivated := make(chan error, 1)
	go func() { deactivated <- deactivate(f) }()
	select {
	case err := <-deactivated:
		close(release)
		<-writeDone
		t.Fatalf("job was deactivated while its commit could still write: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	require.Equal(t, before, f.writer.NextSeq())
	close(release)
	require.NoError(t, <-deactivated)
	// The commit is fully durable by the time deactivation returns.
	require.Greater(t, f.writer.NextSeq(), before)
	require.True(t, f.hasBoundary())
	require.NoError(t, <-writeDone)
}

func TestUngatedPolicyUpdateWaitsForInFlightCommit(t *testing.T) {
	f := newCommitGuardFixture(t)
	f.unbindGate()
	f.m.SetPolicyAdvanceSender(func(context.Context, string, uint64, uint64) error { return nil })
	requireWaitsForCommit(t, f, func(f *commitGuardFixture) error {
		_, err := f.m.SetPolicy(t.Context(), 1, []string{"app.bsky.feed.like"})
		return err
	})
}

func TestJobCommitAfterDeactivationWritesNothing(t *testing.T) {
	for name, deactivate := range deactivations {
		t.Run(name, func(t *testing.T) {
			f := newCommitGuardFixture(t)
			before := f.writer.NextSeq()
			err := f.m.ApplyContext(t.Context(), f.job.ID, func(ctx context.Context) error {
				require.NoError(t, deactivate(f))
				return f.reconcile(ctx)
			})
			require.ErrorIs(t, err, ErrConflict)
			require.Equal(t, before, f.writer.NextSeq())
			require.False(t, f.hasBoundary())
		})
	}
}

func TestApplyHoldsDeactivationFence(t *testing.T) {
	f := newCommitGuardFixture(t)
	started, release := make(chan struct{}), make(chan struct{})
	applyDone := make(chan error, 1)
	go func() {
		applyDone <- f.m.Apply(f.job.ID, func() error {
			close(started)
			<-release
			return nil
		})
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("Apply callback did not start")
	}
	canceled := make(chan error, 1)
	go func() { canceled <- f.m.Cancel(f.job.ID) }()
	select {
	case err := <-canceled:
		close(release)
		<-applyDone
		t.Fatalf("cancel returned while Apply callback could still write: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	require.NoError(t, <-applyDone)
	select {
	case err := <-canceled:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("cancel did not complete after Apply returned")
	}
	require.ErrorIs(t, f.m.Apply(f.job.ID, func() error { return nil }), ErrConflict)
}

type signalingPolicyDrainer struct {
	*ingest.Writer
	entered chan struct{}
	once    sync.Once
}

func (d *signalingPolicyDrainer) DrainDurability(ctx context.Context) error {
	d.once.Do(func() { close(d.entered) })
	return d.Writer.DrainDurability(ctx)
}

func TestApplyHoldsPolicyAdmissionThroughWrite(t *testing.T) {
	m, db := newManager(t, t.TempDir())
	t.Cleanup(func() { _ = db.Close() })
	const domain = "job-apply-policy"
	history, err := attribution.Open(db, "stream", domain)
	require.NoError(t, err)
	require.NoError(t, history.EnsureInitialPolicyHistory(attribution.Policy{Revision: 1, Collections: []string{"app.bsky.feed.post"}}, nil))
	writer, err := ingest.Open(ingest.Config{
		SegmentsDir:       filepath.Join(t.TempDir(), "segments"),
		Store:             db,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		CollectionPolicy:  m.policy,
		Attribution:       history,
		AttributionDomain: domain,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	drainer := &signalingPolicyDrainer{Writer: writer, entered: make(chan struct{})}
	gate := policygate.New(m.policy, drainer, domain)
	m.BindPolicyAdoption(gate, history, domain)
	job, err := m.AddSourceWithRevision(guardSource, 1)
	require.NoError(t, err)
	prepareRunningJob(t, m, job)
	m.SetPolicyAdvanceSender(func(context.Context, string, uint64, uint64) error { return nil })

	started, release := make(chan struct{}), make(chan struct{})
	applyDone := make(chan error, 1)
	go func() {
		applyDone <- m.Apply(job.ID, func() error {
			close(started)
			<-release
			return nil
		})
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("Apply callback did not start")
	}
	adoptDone := make(chan error, 1)
	go func() {
		_, policyErr := m.SetPolicy(t.Context(), 1, []string{"app.bsky.feed.like"})
		adoptDone <- policyErr
	}()
	select {
	case <-drainer.entered:
		close(release)
		<-applyDone
		t.Fatal("policy adoption drained durability while Apply write was in flight")
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	require.NoError(t, <-applyDone)
	select {
	case err := <-adoptDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("policy adoption did not complete after Apply returned")
	}
	select {
	case <-drainer.entered:
	default:
		t.Fatal("policy adoption never drained durability")
	}
	require.Equal(t, uint64(2), m.policy.Current().Revision)
}
