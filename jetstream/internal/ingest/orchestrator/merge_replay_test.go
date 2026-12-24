package orchestrator

import (
	"io"
	"log/slog"
	"testing"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/stretchr/testify/require"
)

// A crash after the destination flush but before the source cursor commit
// replays the source segment. A scoped sync followed by account deletion must
// then be skipped, not abort the merge on every restart.
func TestMergeReplaySkipsScopedSyncForInactiveAccount(t *testing.T) {
	for _, gated := range []bool{false, true} {
		t.Run(map[bool]string{false: "no collection policy", true: "collection policy"}[gated], func(t *testing.T) {
			fixture := newScopedSyncMergeFixture(t)
			const did = "did:plc:scope"
			policy := attribution.Policy{Revision: 1, Collections: []string{"org.example.record"}}
			live := ingest.AttributionMetadata{StreamID: "stream", Policy: policy, Provenance: attribution.ProvenanceLive}
			payload, err := (&comatproto.SyncSubscribeRepos_Sync{DID: did, Rev: "rev2", Blocks: []byte{}}).MarshalCBOR()
			require.NoError(t, err)
			payload, err = tombstone.EncodeScopedSync(payload, tombstone.SyncScope{Collections: policy.Collections, Paths: []string{}})
			require.NoError(t, err)
			require.NoError(t, fixture.sourceWriter.AppendAttributed(t.Context(), &segment.Event{Kind: segment.KindSync, DID: did, Rev: "rev2", Payload: payload}, live))
			account, err := (&comatproto.SyncSubscribeRepos_Account{DID: did, Active: false}).MarshalCBOR()
			require.NoError(t, err)
			require.NoError(t, fixture.sourceWriter.AppendAttributed(t.Context(), &segment.Event{Kind: segment.KindAccount, DID: did, Payload: account}, live))
			require.NoError(t, fixture.sourceWriter.SealActiveAndClose())

			runner := newMergeRunner(fixture.destinationWriter, fixture.merge.store, fixture.sourceDir, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), nil, nil)
			runner.sourceAttribution, runner.sourceDomain, runner.sourceAttributionStreamID = fixture.sourceAttribution, "bootstrap-scoped", "stream"
			runner.destinationAttribution, runner.destinationStreamID = fixture.destinationAttribution, "stream"
			if gated {
				runner.collectionPolicy, runner.policyGate = fixture.selectionManager, policygate.New(fixture.selectionManager, fixture.destinationWriter, "destination-scoped")
			}
			files, err := ingest.SegmentFiles(fixture.sourceDir)
			require.NoError(t, err)
			require.Len(t, files, 1)

			// First pass appends the scoped delete, the marker and the account row.
			before := fixture.destinationWriter.NextSeq()
			_, err = runner.processSourceSegment(t.Context(), files[0])
			require.NoError(t, err)
			replayStart := fixture.destinationWriter.NextSeq()
			require.Equal(t, before+3, replayStart)

			// Replay appends only the account row: no marker, no deletes.
			_, err = runner.processSourceSegment(t.Context(), files[0])
			require.NoError(t, err)
			require.Equal(t, replayStart+1, fixture.destinationWriter.NextSeq())
		})
	}
}
