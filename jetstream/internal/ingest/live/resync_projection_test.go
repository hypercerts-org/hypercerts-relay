package live

import (
	"bytes"
	"strings"
	"testing"

	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/car"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/streaming"
	"github.com/stretchr/testify/require"
)

func parityResyncEvent(t *testing.T, did, rev string, recs ...struct{ Coll, Rkey string }) streaming.Event {
	t.Helper()
	ev, _ := buildCommit(t, did, rev, recs...)
	ev.Resync = streaming.ResyncAsync
	ev.Sync = &comatproto.SyncSubscribeRepos_Sync{DID: did, Rev: rev, Time: "2026-05-21T00:00:00Z"}
	return ev
}

func removeRecordBlock(t *testing.T, ev *streaming.Event) {
	t.Helper()
	require.NotEmpty(t, ev.Commit.Ops)
	require.True(t, ev.Commit.Ops[0].CID.HasVal())
	recordCID, err := cbor.ParseCIDString(ev.Commit.Ops[0].CID.Val().Link)
	require.NoError(t, err)
	header, blocks, err := car.ReadAll(bytes.NewReader(ev.Commit.Blocks))
	require.NoError(t, err)
	kept := make([]car.Block, 0, len(blocks))
	for _, b := range blocks {
		if !b.CID.Equal(recordCID) {
			kept = append(kept, b)
		}
	}
	var buf bytes.Buffer
	require.NoError(t, car.WriteAll(&buf, header.Roots, kept))
	ev.Commit.Blocks = buf.Bytes()
}

type resyncProjectionCase struct {
	name       string
	build      func(t *testing.T) streaming.Event
	wantRows   int
	wantErrIs  error
	wantAnyErr bool
	wantReason ingest.DropReason
	wantDrops  int
	wantMiss   int
	wantLong   int
}

func resyncProjectionOps(evt streaming.Event) func(yield func(repair.ResyncOp, error) bool) {
	return func(yield func(repair.ResyncOp, error) bool) {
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
}

func runResyncProjectionSharedCase(t *testing.T, tc resyncProjectionCase) {
	t.Helper()
	t.Parallel()
	ev := tc.build(t)
	clean := &comatproto.SyncSubscribeRepos_Sync{DID: ev.Sync.DID, Rev: ev.Sync.Rev, Time: ev.Sync.Time}
	marker, err := clean.MarshalCBOR()
	require.NoError(t, err)

	var rows []segment.Event
	stats, projErr := repair.ProjectResyncRows(resyncProjectionOps(ev), repair.ResyncProjectionConfig{
		DID: ev.Sync.DID, Rev: ev.Sync.Rev, Seq: ev.Seq,
		WitnessedAt: testWitnessedAt, Collections: []string{"app.bsky.feed.post"}, MarkerPayload: marker,
	}, func(row segment.Event) error {
		rows = append(rows, row)
		return nil
	})
	if tc.wantAnyErr {
		require.Error(t, projErr)
	} else if tc.wantErrIs != nil {
		require.ErrorIs(t, projErr, tc.wantErrIs)
	} else {
		require.NoError(t, projErr)
	}
	require.Len(t, rows, tc.wantRows)
	require.Equal(t, tc.wantMiss, stats.MissingBlocks)
	require.Equal(t, tc.wantLong, stats.FieldTooLong)
	if tc.wantReason != "" {
		require.Equal(t, tc.wantDrops, stats.Dropped[tc.wantReason])
	}
}

func TestResyncProjectionSharedRules(t *testing.T) {
	t.Parallel()

	const did = "did:plc:projectionparity"
	const rev = "3mmoojp7vgo2g"
	const otherDID = "did:plc:projectionother"
	const otherRev = "3mmoojp7vgo2h"

	cases := []resyncProjectionCase{
		{
			name: "selected and unselected accepted",
			build: func(t *testing.T) streaming.Event {
				return parityResyncEvent(t, did, rev,
					struct{ Coll, Rkey string }{"app.bsky.feed.post", "selected"},
					struct{ Coll, Rkey string }{"app.bsky.feed.like", "unselected"},
				)
			},
			wantRows: 1,
		},
		{
			name: "unselected only dropped without persistence",
			build: func(t *testing.T) streaming.Event {
				return parityResyncEvent(t, did, rev, struct{ Coll, Rkey string }{"app.bsky.feed.like", "unselected"})
			},
		},
		{
			name: "missing record block dropped and counted",
			build: func(t *testing.T) streaming.Event {
				ev := parityResyncEvent(t, did, rev, struct{ Coll, Rkey string }{"app.bsky.feed.post", "missing"})
				removeRecordBlock(t, &ev)
				return ev
			},
			wantMiss: 1,
		},
		{
			name: "field too long dropped",
			build: func(t *testing.T) streaming.Event {
				ev := parityResyncEvent(t, did, rev, struct{ Coll, Rkey string }{"app.bsky.feed.post", "ok"})
				ev.Commit.Ops[0].Path = "app.bsky.feed.post/" + strings.Repeat("x", 300)
				return ev
			},
			wantLong: 1,
		},
		{
			name: "invalid collection dropped",
			build: func(t *testing.T) streaming.Event {
				ev := parityResyncEvent(t, did, rev, struct{ Coll, Rkey string }{"app.bsky.feed.post", "ok"})
				ev.Commit.Ops[0].Path = "bad collection/x"
				return ev
			},
			wantReason: ingest.DropReasonInvalidCollection,
			wantDrops:  1,
		},
		{
			name: "invalid rkey dropped",
			build: func(t *testing.T) streaming.Event {
				ev := parityResyncEvent(t, did, rev, struct{ Coll, Rkey string }{"app.bsky.feed.post", "ok"})
				ev.Commit.Ops[0].Path = "app.bsky.feed.post/bad rkey"
				return ev
			},
			wantReason: ingest.DropReasonInvalidRkey,
			wantDrops:  1,
		},
		{
			name: "invalid rev dropped",
			build: func(t *testing.T) streaming.Event {
				ev := parityResyncEvent(t, did, "bad", struct{ Coll, Rkey string }{"app.bsky.feed.post", "ok"})
				ev.Commit.Rev = "bad"
				return ev
			},
			wantReason: ingest.DropReasonInvalidRev,
			wantDrops:  1,
		},
		{
			name: "duplicate path rejected",
			build: func(t *testing.T) streaming.Event {
				ev := parityResyncEvent(t, did, rev, struct{ Coll, Rkey string }{"app.bsky.feed.post", "dup"})
				ev.Commit.Ops = append(ev.Commit.Ops, ev.Commit.Ops[0])
				return ev
			},
			wantRows:  1,
			wantErrIs: ingest.ErrSyncRecordMismatch,
		},
		{
			name: "did mismatch rejected",
			build: func(t *testing.T) streaming.Event {
				ev := parityResyncEvent(t, otherDID, rev, struct{ Coll, Rkey string }{"app.bsky.feed.post", "x"})
				ev.Sync.DID = did
				return ev
			},
			wantErrIs: ingest.ErrSyncRecordMismatch,
		},
		{
			name: "rev mismatch rejected",
			build: func(t *testing.T) streaming.Event {
				ev := parityResyncEvent(t, did, otherRev, struct{ Coll, Rkey string }{"app.bsky.feed.post", "x"})
				ev.Sync.Rev = rev
				return ev
			},
			wantErrIs: ingest.ErrSyncRecordMismatch,
		},
		{
			name: "unknown action rejected",
			build: func(t *testing.T) streaming.Event {
				ev := parityResyncEvent(t, did, rev, struct{ Coll, Rkey string }{"app.bsky.feed.post", "x"})
				ev.Commit.Ops[0].Action = "bogus"
				return ev
			},
			wantAnyErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runResyncProjectionSharedCase(t, tc)
		})
	}
}
