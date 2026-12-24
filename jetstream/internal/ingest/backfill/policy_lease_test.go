package backfill

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/gt"
	"github.com/stretchr/testify/require"
)

type backfillBlockingSelector struct {
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *backfillBlockingSelector) SelectBlocksForDID(ctx context.Context, _ string) ([]ingest.SnapshotBlockSelection, error) {
	if s.calls.Add(1) == 1 {
		s.once.Do(func() { close(s.started) })
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return nil, ingest.ErrSnapshotSelectorUnavailable
}

func (s *backfillBlockingSelector) ActiveSegmentPaths(context.Context) ([]string, error) {
	return nil, nil
}

func TestUnmanagedPolicyGatedResyncSwallowsInactiveAccount(t *testing.T) {
	dir := t.TempDir()
	db, err := store.Open(filepath.Join(dir, "db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	policy, err := selection.Open(db, []string{"app.bsky.feed.post"})
	require.NoError(t, err)
	writer, err := ingest.Open(ingest.Config{
		SegmentsDir:       filepath.Join(dir, "segments"),
		Store:             db,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		CollectionPolicy:  policy,
		MaxEventsPerBlock: 4,
		MaxSegmentBytes:   1 << 30,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	did := atmos.DID("did:plc:inactiveunmanaged")
	payload, err := (&comatproto.SyncSubscribeRepos_Account{DID: string(did), Active: false, Status: gt.Some("deleted")}).MarshalCBOR()
	require.NoError(t, err)
	account := segment.Event{Kind: segment.KindAccount, DID: string(did), Payload: payload}
	require.NoError(t, writer.Append(t.Context(), &account))
	require.NoError(t, writer.DrainDurability(t.Context()))
	before := writer.NextSeq()
	handler := NewSegmentHandler(writer, nil, nil)
	handler.policyGate = policygate.New(policy, writer, "test")
	repository, commit := buildSingleRecordRepo(t, did, "app.bsky.feed.post", "present", map[string]any{"text": "present"})
	require.NoError(t, handler.HandleRepoResync(t.Context(), did, repository, commit, nil))
	require.Equal(t, before, writer.NextSeq(), "inactive account must block stale snapshot publication")
}

func TestManagedResyncPolicyAdoptionDuringPrepareRequeuesUnderNewRevision(t *testing.T) {
	dir := t.TempDir()
	db, err := store.Open(filepath.Join(dir, "db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	stream, domain := "selected-stream", "backfill-policy-lease"
	history, err := attribution.Open(db, stream, domain)
	require.NoError(t, err)
	policy, err := selection.Open(db, []string{"app.bsky.feed.post"})
	require.NoError(t, err)
	initial := attribution.Policy{Revision: 1, Collections: []string{"app.bsky.feed.post"}}
	require.NoError(t, history.EnsureInitialPolicyHistory(initial, nil))
	selector := &backfillBlockingSelector{started: make(chan struct{}), release: make(chan struct{})}
	writer, err := ingest.Open(ingest.Config{
		SegmentsDir:           filepath.Join(dir, "segments"),
		Store:                 db,
		Logger:                slog.New(slog.NewTextHandler(io.Discard, nil)),
		CollectionPolicy:      policy,
		Attribution:           history,
		AttributionDomain:     domain,
		SnapshotSelector:      selector,
		ReadLogRetentionBytes: 1 << 20,
		MaxEventsPerBlock:     2,
		MaxSegmentBytes:       1 << 30,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	gate := policygate.New(policy, writer, domain)
	handler := NewSegmentHandler(writer, nil, nil)
	handler.policyGate, handler.attribution, handler.streamID = gate, history, stream
	did := atmos.DID("did:plc:backfilllease")
	repository, commit := buildSingleRecordRepo(t, did, "app.bsky.feed.post", "present", map[string]any{"text": "present"})
	done := make(chan error, 1)
	go func() { done <- handler.HandleRepoResync(t.Context(), did, repository, commit, nil) }()
	select {
	case <-selector.started:
	case <-time.After(2 * time.Second):
		t.Fatal("managed resync did not reach snapshot prepare wait")
	}
	adoptDone := make(chan error, 1)
	go func() {
		adoptDone <- gate.Adopt(t.Context(), domain, func(boundary *uint64) error {
			return history.WithPolicyCommit(attribution.Policy{
				Revision: 2, Collections: []string{"app.bsky.feed.like", "app.bsky.feed.post"}, EffectiveAfterSeq: boundary,
			}, func(stage func(*pebble.Batch) error) error {
				_, updateErr := policy.Update(1, []string{"app.bsky.feed.like", "app.bsky.feed.post"}, func(_ selection.Policy, batch *pebble.Batch) error {
					return stage(batch)
				})
				return updateErr
			})
		})
	}()
	select {
	case err := <-adoptDone:
		require.NoError(t, err, "policy adoption must not wait for retry projection/prepare")
	case <-time.After(2 * time.Second):
		t.Fatal("policy adoption blocked behind managed resync prepare")
	}
	close(selector.release)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("managed resync did not finish after release")
	}
	require.GreaterOrEqual(t, selector.calls.Load(), int32(2), "old-policy plan must be discarded")
	require.NoError(t, writer.Flush(t.Context()))
	entries, _, ok, _ := writer.ReadLog().ReadFrom(1, 10)
	require.True(t, ok)
	require.Len(t, entries, 1)
	row := entries[0].Event()
	require.Equal(t, segment.KindUpdate, row.Kind)
	require.Equal(t, "present", row.Rkey)
	meta, err := history.Lookup(row.Seq)
	require.NoError(t, err)
	require.EqualValues(t, 2, *meta.PolicyRev)
}
