package repair

import (
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos"
	"github.com/stretchr/testify/require"
)

func enqueueInboxAccountIdentity(t *testing.T, e *testEnv, did, kind string, seq int64) (*Job, *InboxRecord) {
	t.Helper()
	gen, err := e.coord.BeginExternalGate(t.Context(), did, "3mmoojp7vgo2a", "pds_job")
	require.NoError(t, err)
	row := segment.Event{Kind: segment.KindIdentity, DID: did, UpstreamRelayCursor: seq, Payload: []byte{0xa0}, WitnessedAt: 1}
	if kind == "account" {
		row = segment.Event{Kind: segment.KindAccount, DID: did, UpstreamRelayCursor: seq, Payload: accountPayloadForTest(t, did, false), WitnessedAt: 1}
	}
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: seq, Kind: kind, Rows: []segment.Event{row}, WitnessedAt: 1,
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	job := e.coord.currentJob(did, gen)
	require.NotNil(t, job)
	rec, err := e.coord.nextInboxRecord(did)
	require.NoError(t, err)
	require.NotNil(t, rec)
	return job, rec
}

func countDIDRows(t *testing.T, rows []segment.Event, did string, kind segment.Kind) int {
	t.Helper()
	n := 0
	for i := range rows {
		if rows[i].DID == did && rows[i].Kind == kind {
			n++
		}
	}
	return n
}

func TestInboxAccountIdentityFailedAppendRetriesWithoutDrop(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"account", "identity"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			fault := &armedFault{prefix: []byte(inboxKeyPrefix), op: store.WriteOpBatchCommit}
			e := newReviewEnv(t, reviewEnvOpts{storeOpts: []store.Option{store.WithFaultInjector(fault)}})
			did := "did:plc:h2retry" + kind
			const seq = int64(100)
			job, rec := enqueueInboxAccountIdentity(t, e, did, kind, seq)

			fault.Arm(errors.New("injected inbox batch failure"))
			err := e.coord.applyInboxRecord(t.Context(), job, rec, false)
			require.Error(t, err)
			require.True(t, fault.fired.Load(), "fault must fire on the durable batch commit")

			// Failed append must leave no durable applied state ahead of the
			// archive and must keep the inbox record for retry.
			accountSeq, err := e.state.LoadDurableAccountSeq(t.Context(), atmos.DID(did))
			require.NoError(t, err)
			identitySeq, err := e.state.LoadDurableIdentitySeq(t.Context(), atmos.DID(did))
			require.NoError(t, err)
			hosting, err := e.state.LoadDurableHosting(t.Context(), atmos.DID(did))
			require.NoError(t, err)
			require.Zero(t, accountSeq)
			require.Zero(t, identitySeq)
			require.Nil(t, hosting)
			retry, err := e.coord.nextInboxRecord(did)
			require.NoError(t, err)
			require.NotNil(t, retry, "failed append must not delete the inbox record")

			err = e.coord.applyInboxRecord(t.Context(), job, retry, false)
			require.NoError(t, err)

			accountSeq, err = e.state.LoadDurableAccountSeq(t.Context(), atmos.DID(did))
			require.NoError(t, err)
			identitySeq, err = e.state.LoadDurableIdentitySeq(t.Context(), atmos.DID(did))
			require.NoError(t, err)
			hosting, err = e.state.LoadDurableHosting(t.Context(), atmos.DID(did))
			require.NoError(t, err)
			if kind == "account" {
				require.Equal(t, seq, accountSeq, "retry must reach the durable account ratchet")
				require.NotNil(t, hosting)
				require.Equal(t, seq, hosting.Seq)
				require.False(t, hosting.Active)
			} else {
				require.Equal(t, seq, identitySeq, "retry must reach the durable identity ratchet")
			}
			gone, err := e.coord.nextInboxRecord(did)
			require.NoError(t, err)
			require.Nil(t, gone, "successful retry must remove the inbox record")
			rows := readTestRows(t, e)
			wantKind := segment.KindAccount
			if kind == "identity" {
				wantKind = segment.KindIdentity
			}
			require.Equal(t, 1, countDIDRows(t, rows, did, wantKind), "retry must archive the row exactly once")
		})
	}
}

func TestInboxAccountIdentityFailedAppendSurvivesRestart(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"account", "identity"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			e := newReviewEnv(t, reviewEnvOpts{})
			did := "did:plc:h2restart" + kind
			const seq = int64(101)
			_, rec := enqueueInboxAccountIdentity(t, e, did, kind, seq)

			// Simulate an append failure by closing the writer, then crash and
			// reopen the writer and coordinator on the same durable store.
			require.NoError(t, e.writer.Close())
			err := e.coord.applyInboxRecord(t.Context(), e.coord.jobs[did], rec, false)
			require.Error(t, err)

			accountSeq, err := e.state.LoadDurableAccountSeq(t.Context(), atmos.DID(did))
			require.NoError(t, err)
			identitySeq, err := e.state.LoadDurableIdentitySeq(t.Context(), atmos.DID(did))
			require.NoError(t, err)
			require.Zero(t, accountSeq)
			require.Zero(t, identitySeq)

			writer, err := ingest.Open(ingest.Config{
				CollectionPolicy: e.policy, Attribution: e.history, AttributionDomain: "repair-test",
				SegmentsDir: filepath.Join(e.dir, "segments"), DataDir: e.dir, Store: e.store,
				Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), ReadLogRetentionBytes: 1 << 20,
			})
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close() })
			gate := policygate.New(e.policy, writer, "repair-test")
			reopened, err := Open(Config{
				Store: e.store, DataDir: e.dir, Policy: e.policy,
				PolicyGate:  func() *policygate.Gate { return gate },
				Writer:      func() *ingest.Writer { return writer },
				Attribution: e.history, StreamID: "stream", SyncStateStore: e.state,
				Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
				Workers: 1, ChunkRows: 2, MaxStageBytes: 1 << 20, MaxInboxRows: 64, MaxInboxBytes: 1 << 20,
			})
			require.NoError(t, err)

			rec, err = reopened.nextInboxRecord(did)
			require.NoError(t, err)
			require.NotNil(t, rec, "restart must retain the unapplied inbox record")
			job := reopened.jobs[did]
			require.NotNil(t, job)
			require.NoError(t, reopened.applyInboxRecord(t.Context(), job, rec, false))

			accountSeq, err = e.state.LoadDurableAccountSeq(t.Context(), atmos.DID(did))
			require.NoError(t, err)
			identitySeq, err = e.state.LoadDurableIdentitySeq(t.Context(), atmos.DID(did))
			require.NoError(t, err)
			hosting, err := e.state.LoadDurableHosting(t.Context(), atmos.DID(did))
			require.NoError(t, err)
			if kind == "account" {
				require.Equal(t, seq, accountSeq)
				require.NotNil(t, hosting)
				require.Equal(t, seq, hosting.Seq)
				require.False(t, hosting.Active)
			} else {
				require.Equal(t, seq, identitySeq)
			}
			require.NoError(t, writer.Flush(t.Context()))
			entries, _, ok, _ := writer.ReadLog().ReadFrom(1, 200)
			require.True(t, ok)
			rows := make([]segment.Event, 0, len(entries))
			for _, entry := range entries {
				rows = append(rows, *entry.Event())
			}
			wantKind := segment.KindAccount
			if kind == "identity" {
				wantKind = segment.KindIdentity
			}
			require.Equal(t, 1, countDIDRows(t, rows, did, wantKind), "restart retry must archive the row exactly once")
		})
	}
}
