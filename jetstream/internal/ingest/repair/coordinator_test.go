package repair

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/cbor"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

type testEnv struct {
	dir       string
	store     *store.Store
	policy    *selection.Manager
	history   *attribution.Manager
	writer    *ingest.Writer
	state     *syncstate.PebbleStateStore
	coord     *Coordinator
	runCancel context.CancelFunc
	runDone   chan error
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	return newTestEnvCustom(t, nil, true)
}

func newTestEnvCustom(t *testing.T, mutate func(*Config), run bool) *testEnv {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "meta"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	policy, err := selection.Open(st, []string{"app.bsky.feed.post"})
	require.NoError(t, err)
	history, err := attribution.Open(st, "stream", "repair-test")
	require.NoError(t, err)
	require.NoError(t, history.EnsureInitialPolicyHistory(attribution.Policy{Revision: 1, Collections: []string{"app.bsky.feed.post"}}, nil))
	state := syncstate.New(st)
	writer, err := ingest.Open(ingest.Config{
		CollectionPolicy:      policy,
		Attribution:           history,
		AttributionDomain:     "repair-test",
		SegmentsDir:           filepath.Join(dir, "segments"),
		DataDir:               dir,
		Store:                 st,
		Logger:                slog.New(slog.NewTextHandler(io.Discard, nil)),
		ReadLogRetentionBytes: 1 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	cfg := Config{
		Store: st, DataDir: dir, Policy: policy, Writer: func() *ingest.Writer { return writer },
		Attribution: history, StreamID: "stream", SyncStateStore: state,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		Workers: 1, ChunkRows: 2, MaxStageBytes: 1 << 20, MaxInboxBytes: 1 << 20,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	coord, err := Open(cfg)
	require.NoError(t, err)
	e := &testEnv{dir: dir, store: st, policy: policy, history: history, writer: writer, state: state, coord: coord}
	if run {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- coord.Run(ctx) }()
		e.runCancel, e.runDone = cancel, done
	}
	t.Cleanup(func() {
		if e.runCancel != nil {
			e.runCancel()
			select {
			case <-e.runDone:
			case <-time.After(5 * time.Second):
				t.Fatal("coordinator did not stop")
			}
		}
	})
	return e
}

func (e *testEnv) startWorker(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- e.coord.Run(ctx) }()
	e.runCancel, e.runDone = cancel, done
}

func waitPhase(t *testing.T, c *Coordinator, did string, phase Phase) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, st := range c.Status() {
			if st.DID == did && st.Phase == phase {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("job %s did not reach phase %s: %+v", did, phase, c.Status())
}

func TestCoordinatorStagesPublishesAndDeletesMissingSelectedRows(t *testing.T) {
	t.Parallel()
	e := newTestEnv(t)
	const did = "did:plc:repairbasic"
	// Seed an existing selected record that the replacement omits; the
	// publisher must compute the missing selected delete while ignoring
	// unselected collections.
	old := segment.Event{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2a", Collection: "app.bsky.feed.post", Rkey: "gone", Payload: []byte(`{"old":true}`)}
	initial, err := e.history.LookupPolicy(1)
	require.NoError(t, err)
	require.NoError(t, e.writer.AppendAttributed(t.Context(), &old, ingest.AttributionMetadata{
		StreamID: "stream", Policy: initial, Provenance: attribution.ProvenanceLive,
	}))
	require.NoError(t, e.writer.Flush(t.Context()))

	rows := []segment.Event{
		{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "fresh", Payload: []byte(`{"fresh":true}`)},
	}
	marker, err := syncMarkerPayloadForTest(did, "3mmoojp7vgo2g")
	require.NoError(t, err)
	handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
		DID: did, Rev: "3mmoojp7vgo2g", EnvelopePayload: marker,
		Source: "test", Reason: "async_resync", UnblockChain: true,
		Iterate: func(collections []string, emit func(segment.Event) error) error {
			for _, row := range rows {
				if err := emit(row); err != nil {
					return err
				}
			}
			return nil
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
	waitPhase(t, e.coord, did, PhaseComplete)
	require.NoError(t, e.writer.Flush(t.Context()))
	events, _, ok, _ := e.writer.ReadLog().ReadFrom(1, 50)
	require.True(t, ok)
	var sawFresh, sawDelete, sawMarker bool
	for _, entry := range events {
		ev := entry.Event()
		if ev.DID != did {
			continue
		}
		switch {
		case ev.Kind.IsMaterialization() && ev.Rkey == "fresh":
			sawFresh = true
		case ev.Kind == segment.KindDelete && ev.Rkey == "gone":
			sawDelete = true
		case ev.Kind == segment.KindSync:
			sawMarker = true
		}
	}
	require.True(t, sawFresh, "replacement row must be published")
	require.True(t, sawDelete, "missing selected row must be deleted")
	require.True(t, sawMarker, "scoped sync marker must be published once")
}

func syncMarkerPayloadForTest(did, rev string) ([]byte, error) {
	return (&comatproto.SyncSubscribeRepos_Sync{DID: did, Rev: rev, Time: "2026-05-21T00:00:00Z"}).MarshalCBOR()
}

var _ = os.ErrNotExist
var _ = atmos.DID("")

func TestCoordinatorOversizeStageEndsIncompleteWithoutWrites(t *testing.T) {
	t.Parallel()
	e := newTestEnvCustom(t, func(c *Config) { c.MaxStageBytes = 64 }, false)
	const did = "did:plc:repairoversize"
	marker, err := syncMarkerPayloadForTest(did, "3mmoojp7vgo2g")
	require.NoError(t, err)
	handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
		DID: did, Rev: "3mmoojp7vgo2g", EnvelopePayload: marker,
		Source: "test", Reason: "async_resync",
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "huge", Payload: make([]byte, 256)})
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
	status := e.coord.Status()
	require.Len(t, status, 1)
	require.Equal(t, PhaseIncomplete, status[0].Phase)
	require.Equal(t, "stage_oversize", status[0].FailureCode)
	require.False(t, e.coord.IsGated(did))
	require.EqualValues(t, 1, e.writer.NextSeq(), "oversize replacement must not publish anything")
	_, closer, getErr := e.store.Get([]byte("hypercerts/snapshot/" + did))
	require.Error(t, getErr)
	if closer != nil {
		_ = closer.Close()
	}
}

func TestCoordinatorPolicyChangeBeforePublishAbortsAndRequestsRecovery(t *testing.T) {
	t.Parallel()
	policyCalled := make(chan string, 1)
	e := newTestEnvCustom(t, func(c *Config) {
		c.OnPolicyChanged = func(_ context.Context, did string) error {
			policyCalled <- did
			return nil
		}
	}, false)
	const did = "did:plc:repairpolicy"
	marker, err := syncMarkerPayloadForTest(did, "3mmoojp7vgo2g")
	require.NoError(t, err)
	handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
		DID: did, Rev: "3mmoojp7vgo2g", EnvelopePayload: marker,
		Source: "test", Reason: "async_resync",
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "stale", Payload: []byte(`{"stale":true}`)})
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
	_, err = e.policy.Update(1, []string{"app.bsky.feed.like"}, func(selection.Policy, *pebble.Batch) error { return nil })
	require.NoError(t, err)
	e.startWorker(t)
	waitPhase(t, e.coord, did, PhaseIncomplete)
	status := e.coord.Status()
	require.Len(t, status, 1)
	require.Equal(t, "policy_changed", status[0].FailureCode)
	select {
	case got := <-policyCalled:
		require.Equal(t, did, got)
	case <-time.After(2 * time.Second):
		t.Fatal("OnPolicyChanged recovery callback was not called")
	}
	require.EqualValues(t, 1, e.writer.NextSeq(), "policy-changed staged repair must not publish rows")
	_, closer, getErr := e.store.Get([]byte("hypercerts/snapshot/" + did))
	require.Error(t, getErr)
	if closer != nil {
		_ = closer.Close()
	}
}

func TestCoordinatorRecoversStagedJobAndGateOnRestart(t *testing.T) {
	t.Parallel()
	e := newTestEnvCustom(t, nil, false)
	const did = "did:plc:repairrecover"
	marker, err := syncMarkerPayloadForTest(did, "3mmoojp7vgo2g")
	require.NoError(t, err)
	handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
		DID: did, Rev: "3mmoojp7vgo2g", EnvelopePayload: marker,
		Source: "test", Reason: "async_resync", UnblockChain: true,
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "recovered", Payload: []byte(`{"recovered":true}`)})
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
	// Reopen against the same durable store/data directory, as a restart would.
	reopened, err := Open(Config{
		Store: e.store, DataDir: e.dir, Policy: e.policy,
		Writer:      func() *ingest.Writer { return e.writer },
		Attribution: e.history, StreamID: "stream", SyncStateStore: e.state,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		Workers: 1, ChunkRows: 1, MaxStageBytes: 1 << 20, MaxInboxBytes: 1 << 20,
	})
	require.NoError(t, err)
	require.True(t, reopened.IsGated(did), "durable gate must be restored on restart")
	status := reopened.Status()
	require.Len(t, status, 1)
	require.Equal(t, PhaseStaged, status[0].Phase)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- reopened.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("reopened coordinator did not stop")
		}
	})
	waitPhase(t, reopened, did, PhaseComplete)
	require.NoError(t, e.writer.Flush(t.Context()))
	entries, _, ok, _ := e.writer.ReadLog().ReadFrom(1, 20)
	require.True(t, ok)
	found := false
	for _, entry := range entries {
		ev := entry.Event()
		if ev.DID == did && ev.Kind.IsMaterialization() && ev.Rkey == "recovered" {
			found = true
		}
	}
	require.True(t, found)
}

func TestCoordinatorInboxDrainSkipsStaleCommitAndAdvancesChainForNewer(t *testing.T) {
	t.Parallel()
	e := newTestEnvCustom(t, nil, false)
	const did = "did:plc:repairdrain"
	const snapRev = "3mmoojp7vgo2g"
	const liveRev = "3mmoojp7vgo2h"
	snapRoot := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("snapshot-root"))
	liveRoot := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("live-root"))
	marker, err := syncMarkerPayloadForTest(did, snapRev)
	require.NoError(t, err)
	handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
		DID: did, Rev: snapRev, EnvelopePayload: marker,
		Source: "test", Reason: "async_resync", ChainDataCID: snapRoot.String(), UnblockChain: true,
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: snapRev, Collection: "app.bsky.feed.post", Rkey: "snapshot", Payload: []byte(`{"snapshot":true}`)})
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 20, Kind: "commit", Rev: snapRev, DataCID: snapRoot.String(),
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: snapRev, Collection: "app.bsky.feed.post", Rkey: "stale-skip", Payload: []byte(`{"skip":true}`)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	outcome, err = e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 21, Kind: "commit", Rev: liveRev, DataCID: liveRoot.String(),
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: liveRev, Collection: "app.bsky.feed.post", Rkey: "newer", Payload: []byte(`{"newer":true}`)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	e.startWorker(t)
	waitPhase(t, e.coord, did, PhaseComplete)
	require.NoError(t, e.writer.Flush(t.Context()))
	entries, _, ok, _ := e.writer.ReadLog().ReadFrom(1, 50)
	require.True(t, ok)
	var sawSnapshot, sawNewer, sawStale bool
	for _, entry := range entries {
		ev := entry.Event()
		switch {
		case ev.DID != did:
		case ev.Kind.IsMaterialization() && ev.Rkey == "snapshot":
			sawSnapshot = true
		case ev.Kind.IsMaterialization() && ev.Rkey == "newer":
			sawNewer = true
		case ev.Kind.IsMaterialization() && ev.Rkey == "stale-skip":
			sawStale = true
		}
	}
	require.True(t, sawSnapshot)
	require.True(t, sawNewer)
	require.False(t, sawStale, "inbox commit at/below snapshot rev must be skipped")
	chain, err := syncstate.New(e.store).LoadChain(t.Context(), atmos.DID(did))
	require.NoError(t, err)
	require.NotNil(t, chain)
	require.Equal(t, liveRev, chain.Rev)
	require.True(t, chain.Data.Equal(liveRoot))
}

func TestCoordinatorExternalGateDrainsInboxAndReleases(t *testing.T) {
	t.Parallel()
	e := newTestEnvCustom(t, nil, false)
	const did = "did:plc:externalgate"
	gen, err := e.coord.BeginExternalGate(t.Context(), did, "3mmoojp7vgo2a", "pds_job")
	require.NoError(t, err)
	require.True(t, e.coord.IsGated(did))
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 30, Kind: "commit", Rev: "3mmoojp7vgo2g",
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "during-external", Payload: []byte(`{"during":true}`)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	require.NoError(t, e.coord.FinishExternalGate(t.Context(), did, gen, true))
	require.False(t, e.coord.IsGated(did))
	status := e.coord.Status()
	require.Len(t, status, 1)
	require.Equal(t, PhaseComplete, status[0].Phase)
	require.NoError(t, e.writer.Flush(t.Context()))
	entries, _, ok, _ := e.writer.ReadLog().ReadFrom(1, 20)
	require.True(t, ok)
	found := false
	for _, entry := range entries {
		ev := entry.Event()
		if ev.DID == did && ev.Kind.IsMaterialization() && ev.Rkey == "during-external" {
			found = true
		}
	}
	require.True(t, found, "gated inbox event must drain when the external gate finishes")
}

func TestCoordinatorExternalGateFailureMarksIncompleteAfterDrain(t *testing.T) {
	t.Parallel()
	e := newTestEnvCustom(t, nil, false)
	const did = "did:plc:externalfail"
	gen, err := e.coord.BeginExternalGate(t.Context(), did, "3mmoojp7vgo2a", "pds_job")
	require.NoError(t, err)
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 31, Kind: "account",
		Rows: []segment.Event{{Kind: segment.KindAccount, DID: did, Collection: "", Rkey: "", Rev: "", UpstreamRelayCursor: 31, Payload: accountPayloadForTest(t, did, true)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	require.NoError(t, e.coord.FinishExternalGate(t.Context(), did, gen, false))
	require.False(t, e.coord.IsGated(did))
	status := e.coord.Status()
	require.Len(t, status, 1)
	require.Equal(t, PhaseIncomplete, status[0].Phase)
	require.Equal(t, "external_failed", status[0].FailureCode)
}

func accountPayloadForTest(t *testing.T, did string, active bool) []byte {
	t.Helper()
	account := &comatproto.SyncSubscribeRepos_Account{DID: did, Active: active, Time: "2026-05-21T00:00:00Z"}
	b, err := account.MarshalCBOR()
	require.NoError(t, err)
	return b
}

func TestCoordinatorRunRepairStagesAndWaitsForCompletion(t *testing.T) {
	t.Parallel()
	e := newTestEnv(t)
	const did = "did:plc:runrepair"
	marker, err := syncMarkerPayloadForTest(did, "3mmoojp7vgo2g")
	require.NoError(t, err)
	err = e.coord.RunRepair(t.Context(), ResyncRequest{
		DID: did, Rev: "3mmoojp7vgo2g", EnvelopePayload: marker,
		Source: "failed_repo_retry", Reason: "repository_retry", UnblockChain: true,
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "retried", Payload: []byte(`{"retried":true}`)})
		},
	})
	require.NoError(t, err)
	require.False(t, e.coord.IsGated(did))
	status := e.coord.Status()
	require.Len(t, status, 1)
	require.Equal(t, PhaseComplete, status[0].Phase)
}

func TestCoordinatorActiveJobBudgetBackpressuresThenProgresses(t *testing.T) {
	t.Parallel()
	metrics := NewMetrics(prometheus.NewRegistry())
	e := newTestEnvCustom(t, func(c *Config) {
		c.MaxActiveJobs = 1
		c.Workers = 1
		c.Metrics = metrics
	}, false)
	stage := func(did string) (bool, error) {
		marker, err := syncMarkerPayloadForTest(did, "3mmoojp7vgo2g")
		if err != nil {
			return false, err
		}
		return e.coord.InterceptResync(t.Context(), ResyncRequest{
			DID: did, Rev: "3mmoojp7vgo2g", EnvelopePayload: marker,
			Source: "test", Reason: "async_resync",
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "r", Payload: []byte(`{"r":true}`)})
			},
		})
	}
	handled, err := stage("did:plc:budgetfirst")
	require.NoError(t, err)
	require.True(t, handled)

	secondDone := make(chan error, 1)
	go func() {
		ok, err := stage("did:plc:budgetsecond")
		if err == nil && !ok {
			err = errors.New("second resync was not handled")
		}
		secondDone <- err
	}()
	require.Eventually(t, func() bool { return testutil.ToFloat64(metrics.BackpressureEvents) >= 1 }, 2*time.Second, 10*time.Millisecond,
		"second active repair must backpressure on MaxActiveJobs")
	// Unrelated live archive writes continue while the repair queue is full.
	initial, err := e.history.LookupPolicy(1)
	require.NoError(t, err)
	live := segment.Event{Kind: segment.KindCreate, DID: "did:plc:budgetlive", Rev: "3mmoojp7vgo2a", Collection: "app.bsky.feed.post", Rkey: "live", Payload: []byte(`{"live":true}`)}
	require.NoError(t, e.writer.AppendAttributed(t.Context(), &live, ingest.AttributionMetadata{StreamID: "stream", Policy: initial, Provenance: attribution.ProvenanceLive}))
	require.NotZero(t, live.Seq)

	e.startWorker(t)
	require.NoError(t, <-secondDone)
	for _, did := range []string{"did:plc:budgetfirst", "did:plc:budgetsecond"} {
		waitPhase(t, e.coord, did, PhaseComplete)
	}
	require.Equal(t, float64(0), testutil.ToFloat64(metrics.QueueDepth))
	require.Equal(t, float64(0), testutil.ToFloat64(metrics.ActiveGates))
}
