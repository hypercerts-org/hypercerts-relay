package jobs

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/stretchr/testify/require"
)

func prepareRunningJob(t *testing.T, m *Manager, job Job) {
	t.Helper()
	m.mu.Lock()
	job.State = Running
	m.data.Jobs[job.ID] = job
	m.mu.Unlock()
}

func TestApplyContextDoesNotHoldManagerOrPolicyGateDuringSlowWrite(t *testing.T) {
	m, db := newManager(t, t.TempDir())
	t.Cleanup(func() { _ = db.Close() })
	history, err := attribution.Open(db, "crypto", "selected")
	require.NoError(t, err)
	gate := policygate.New(m.policy, &testPolicyDrainer{next: 1}, "selected")
	m.BindPolicyAdoption(gate, history, "selected")
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	prepareRunningJob(t, m, job)

	entered, release := make(chan struct{}), make(chan struct{})
	writeDone := make(chan error, 1)
	go func() {
		writeDone <- m.ApplyContext(t.Context(), job.ID, func(context.Context) error {
			close(entered)
			<-release
			return nil
		})
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("ApplyContext write did not start")
	}
	listDone := make(chan struct{})
	go func() {
		_ = m.List()
		close(listDone)
	}()
	select {
	case <-listDone:
	case <-time.After(time.Second):
		t.Fatal("Manager.mu remained held across slow ApplyContext write")
	}
	adoptDone := make(chan error, 1)
	go func() {
		_, err := m.SetPolicy(t.Context(), 1, []string{"app.bsky.feed.like"})
		adoptDone <- err
	}()
	select {
	case err := <-adoptDone:
		require.NoError(t, err, "policy adoption must complete while ApplyContext write is slow")
	case <-time.After(time.Second):
		t.Fatal("policy gate remained held across slow ApplyContext write")
	}
	close(release)
	require.NoError(t, <-writeDone)
}

func TestApplyContextCommitCheckRejectsCanceledJobAfterPolicyChange(t *testing.T) {
	m, db := newManager(t, t.TempDir())
	t.Cleanup(func() { _ = db.Close() })
	stream, domain := "stream", "job-commit-check"
	history, err := attribution.Open(db, stream, domain)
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
	gate := policygate.New(m.policy, writer, domain)
	m.BindPolicyAdoption(gate, history, domain)
	job, err := m.AddSource("https://pds.example")
	require.NoError(t, err)
	prepareRunningJob(t, m, job)

	entered, proceed := make(chan struct{}), make(chan struct{})
	writeDone := make(chan error, 1)
	go func() {
		writeDone <- m.ApplyContext(t.Context(), job.ID, func(admittedCtx context.Context) error {
			close(entered)
			<-proceed
			lease, err := gate.Lease(admittedCtx)
			if err != nil {
				return err
			}
			policy := lease.Policy()
			metadata := ingest.AttributionMetadata{
				StreamID:   stream,
				Policy:     attribution.Policy{Revision: policy.Revision, Collections: policy.Collections},
				Provenance: attribution.ProvenanceReconciliation,
			}
			snapshot := ingest.Snapshot{
				DID: "did:plc:jobcommitcheck", Rev: "rev2", Collections: []string{"app.bsky.feed.like"},
				Records:        []segment.Event{{Kind: segment.KindCreateResync, DID: "did:plc:jobcommitcheck", Rev: "rev2", Collection: "app.bsky.feed.like", Rkey: "present", Payload: []byte(`{"present":true}`)}},
				AppendMetadata: &metadata,
			}
			plan, err := writer.PrepareSnapshot(admittedCtx, snapshot)
			if err != nil {
				return err
			}
			return writer.CommitSnapshot(admittedCtx, plan, ingest.SnapshotCommitOptions{Gate: gate, Lease: lease})
		})
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("ApplyContext write did not start")
	}
	before := writer.NextSeq()
	_, err = m.SetPolicy(t.Context(), 1, []string{"app.bsky.feed.like"})
	require.NoError(t, err)
	close(proceed)
	require.ErrorIs(t, <-writeDone, ErrConflict)
	require.Equal(t, before, writer.NextSeq(), "canceled job must not append snapshot rows")
	_, closer, getErr := db.Get([]byte("hypercerts/snapshot/did:plc:jobcommitcheck"))
	require.Error(t, getErr)
	if closer != nil {
		_ = closer.Close()
	}
}
