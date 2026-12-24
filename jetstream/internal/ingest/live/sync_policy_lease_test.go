package live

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
	"github.com/bluesky-social/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/streaming"
	"github.com/stretchr/testify/require"
)

type leaseBlockingSelector struct {
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *leaseBlockingSelector) SelectBlocksForDID(ctx context.Context, _ string) ([]ingest.SnapshotBlockSelection, error) {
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

func (s *leaseBlockingSelector) ActiveSegmentPaths(context.Context) ([]string, error) {
	return nil, nil
}

func TestManagedSyncPolicyAdoptionRequeuesPreparedSnapshot(t *testing.T) {
	st := newTestStore(t)
	stream := "selected-stream"
	domain := "live-policy-lease"
	history, err := attribution.Open(st, stream, domain)
	require.NoError(t, err)
	policy, err := selection.Open(st, []string{"app.bsky.feed.post"})
	require.NoError(t, err)
	initial := attribution.Policy{Revision: 1, Collections: []string{"app.bsky.feed.post"}}
	require.NoError(t, history.EnsureInitialPolicyHistory(initial, nil))
	selector := &leaseBlockingSelector{started: make(chan struct{}), release: make(chan struct{})}
	var consumer *Consumer
	consumer, err = Open(Config{
		SegmentsDir: filepath.Join(t.TempDir(), "segments"), Store: st, SeqKey: SteadySeqKey, CursorKey: CursorKey,
		RelayURL: "https://example.invalid", Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Verifier: newTestVerifier(t),
		Attribution: history, AttributionDomain: domain, AttributionStreamID: stream,
		CollectionPolicy: policy, SnapshotSelector: selector, ReadLogRetentionBytes: 1 << 20,
		InitializePolicyGate: func(w *ingest.Writer) (*policygate.Gate, error) {
			return policygate.New(policy, w, domain), nil
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, consumer.Close()) })
	const did = "did:plc:policylease"
	stale := segment.Event{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2e", Collection: "app.bsky.feed.post", Rkey: "stale", Payload: []byte(`{"stale":true}`)}
	require.NoError(t, consumer.writer.AppendAttributed(t.Context(), &stale, ingest.AttributionMetadata{
		StreamID: stream, Policy: initial, Provenance: attribution.ProvenanceLive,
	}))
	require.NoError(t, consumer.writer.Flush(t.Context()))

	done := make(chan error, 1)
	go func() {
		done <- consumer.processBatch(t.Context(), []streaming.Event{{Seq: 42, Sync: &comatproto.SyncSubscribeRepos_Sync{
			DID: did, Rev: "3mmoojp7vgo2g", Time: "2026-05-21T00:00:00Z",
		}}})
	}()
	select {
	case <-selector.started:
	case <-time.After(2 * time.Second):
		t.Fatal("managed sync prepare did not reach selector wait")
	}
	adoptDone := make(chan error, 1)
	go func() {
		adoptDone <- consumer.PolicyGate().Adopt(t.Context(), domain, func(boundary *uint64) error {
			return history.WithPolicyCommit(attribution.Policy{
				Revision: 2, Collections: []string{"app.bsky.feed.like"}, EffectiveAfterSeq: boundary,
			}, func(stage func(*pebble.Batch) error) error {
				_, updateErr := policy.Update(1, []string{"app.bsky.feed.like"}, func(_ selection.Policy, batch *pebble.Batch) error {
					return stage(batch)
				})
				return updateErr
			})
		})
	}()
	select {
	case err := <-adoptDone:
		require.NoError(t, err, "policy adoption must not wait for a slow snapshot prepare")
	case <-time.After(2 * time.Second):
		t.Fatal("policy adoption blocked behind snapshot prepare")
	}
	require.EqualValues(t, 2, policy.Current().Revision)
	close(selector.release)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("managed sync did not requeue and finish under the new policy")
	}
	require.Equal(t, int64(42), consumer.LastUpstreamSeq())
	require.NoError(t, consumer.writer.Flush(t.Context()))
	entries, _, ok, _ := consumer.writer.ReadLog().ReadFrom(1, 20)
	require.True(t, ok)
	markers := 0
	var marker segment.Event
	for _, entry := range entries {
		ev := entry.Event()
		if ev.DID == did && ev.Kind == segment.KindDelete && ev.Rkey == "stale" {
			t.Fatal("old-policy snapshot plan must not delete the stale post after requeue")
		}
		if ev.DID == did && ev.Kind == segment.KindSync {
			markers++
			marker = *ev
		}
	}
	require.Equal(t, 1, markers)
	require.EqualValues(t, 2, *mustMetadata(t, history, marker.Seq).PolicyRev)
	scope, err := tombstone.DecodeScopedSync(&marker)
	require.NoError(t, err)
	require.NotNil(t, scope)
	require.Equal(t, []string{"app.bsky.feed.like"}, scope.Collections)
}

func mustMetadata(t *testing.T, history *attribution.Manager, seq uint64) attribution.Event {
	t.Helper()
	metadata, err := history.Lookup(seq)
	require.NoError(t, err)
	return metadata
}
