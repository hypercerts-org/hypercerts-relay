package live

import (
	"bytes"
	"testing"

	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/api/lextypes"
	"github.com/jcalabro/atmos/crypto"
	"github.com/jcalabro/atmos/mst"
	atmosrepo "github.com/jcalabro/atmos/repo"
	"github.com/jcalabro/atmos/streaming"
	"github.com/jcalabro/gt"
	"github.com/stretchr/testify/require"
)

func buildCommitTB(tb testing.TB, did, rev string, recs ...struct{ Coll, Rkey string }) streaming.Event {
	tb.Helper()
	key, err := crypto.GenerateP256()
	require.NoError(tb, err)
	didTyped, err := atmos.ParseDID(did)
	require.NoError(tb, err)
	mstore := mst.NewMemBlockStore()
	r := &atmosrepo.Repo{DID: didTyped, Clock: atmos.NewTIDClock(0), Store: mstore, Tree: mst.NewTree(mstore)}
	ops := make([]comatproto.SyncSubscribeRepos_RepoOp, 0, len(recs))
	for i, rc := range recs {
		padLen := 64
		if rc.Coll != "app.bsky.feed.post" {
			padLen = 4096
		}
		require.NoError(tb, r.Create(rc.Coll, rc.Rkey, map[string]any{"v": i, "pad": string(bytes.Repeat([]byte{'x'}, padLen))}))
		cid, _, err := r.Get(rc.Coll, rc.Rkey)
		require.NoError(tb, err)
		ops = append(ops, comatproto.SyncSubscribeRepos_RepoOp{
			Action: "create",
			Path:   rc.Coll + "/" + rc.Rkey,
			CID:    gt.Some(lextypes.LexCIDLink{Link: cid.String()}),
		})
	}
	var carBuf bytes.Buffer
	require.NoError(tb, r.ExportCAR(&carBuf, key))
	return streaming.Event{
		Resync: streaming.ResyncAsync,
		Sync:   &comatproto.SyncSubscribeRepos_Sync{DID: did, Rev: rev, Time: "2026-05-21T00:00:00Z"},
		Commit: &comatproto.SyncSubscribeRepos_Commit{Repo: did, Rev: rev, Ops: ops, Blocks: carBuf.Bytes()},
	}
}

// BenchmarkResyncProjection measures only selected-row projection vs legacy
// all-op conversion for one synthetic event. It excludes stage fsync/chunk
// publication/inbox drain and atmos's per-worker full-repo materialization.
func BenchmarkResyncProjection(b *testing.B) {
	recs := make([]struct{ Coll, Rkey string }, 0, 400)
	for i := 0; i < 200; i++ {
		suffix := string(rune('a'+i%26)) + string(rune('0'+i/26))
		recs = append(recs, struct{ Coll, Rkey string }{"app.bsky.feed.post", "sel" + suffix})
		recs = append(recs, struct{ Coll, Rkey string }{"app.bsky.feed.like", "unsel" + suffix})
	}
	evt := buildCommitTB(b, "did:plc:benchresync", "3mmoojp7vgo2g", recs...)
	marker, err := (&comatproto.SyncSubscribeRepos_Sync{DID: evt.Sync.DID, Rev: evt.Sync.Rev, Time: evt.Sync.Time}).MarshalCBOR()
	require.NoError(b, err)
	collections := []string{"app.bsky.feed.post"}
	b.Run("legacy-convert-all-ops", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			rows, err := ConvertEvent(evt, testWitnessedAt)
			if err != nil {
				b.Fatal(err)
			}
			if len(rows) != 400 {
				b.Fatalf("got %d rows", len(rows))
			}
		}
	})
	b.Run("repair-selected-only", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			count := 0
			ops := func(yield func(repair.ResyncOp, error) bool) {
				for op, opErr := range evt.Operations() {
					if opErr != nil {
						if !yield(repair.ResyncOp{}, opErr) {
							return
						}
						continue
					}
					if !yield(repair.ResyncOp{
						Action: op.Action, Collection: op.Collection, RKey: op.RKey,
						Repo: op.Repo, Rev: op.Rev, CID: op.CID, BlockData: op.BlockData(),
					}, nil) {
						return
					}
				}
			}
			_, err := repair.ProjectResyncRows(ops, repair.ResyncProjectionConfig{
				DID: evt.Sync.DID, Rev: evt.Sync.Rev, Seq: evt.Seq,
				WitnessedAt: testWitnessedAt, Collections: collections, MarkerPayload: marker,
			}, func(segment.Event) error {
				count++
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
			if count != 200 {
				b.Fatalf("got %d selected rows", count)
			}
		}
	})
}
