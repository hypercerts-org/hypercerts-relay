package repair

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"
)

type inboxOpenCountingFS struct {
	vfs.FS
	mu    sync.Mutex
	opens int
}

func (f *inboxOpenCountingFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	if strings.Contains(name, "/repair/inbox/") {
		f.mu.Lock()
		f.opens++
		f.mu.Unlock()
	}
	return f.FS.Open(name, opts...)
}

func (f *inboxOpenCountingFS) reset() {
	f.mu.Lock()
	f.opens = 0
	f.mu.Unlock()
}

func (f *inboxOpenCountingFS) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.opens
}

func TestBatchedDrainChecksEligibilityBeforeReadingBlobs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		setup func(*testing.T, *testEnv, string)
	}{
		{
			name: "job failure code",
			setup: func(_ *testing.T, e *testEnv, did string) {
				e.coord.mu.Lock()
				e.coord.jobs[did].FailureCode = "publish_failed"
				e.coord.mu.Unlock()
			},
		},
		{
			name: "job skipped rev",
			setup: func(_ *testing.T, e *testEnv, did string) {
				e.coord.mu.Lock()
				e.coord.jobs[did].SkippedRev = "3mmoojp7vgo9z"
				e.coord.mu.Unlock()
			},
		},
		{
			name: "note floor",
			setup: func(t *testing.T, e *testEnv, did string) {
				require.NoError(t, e.coord.Needs().RequireRepair(did, "chain_break", "3mmoojp7vgo9z"))
			},
		},
		{
			name: "archive newer",
			setup: func(t *testing.T, e *testEnv, did string) {
				appendLiveTestRow(t, e, &segment.Event{
					Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo9z",
					Collection: "app.bsky.feed.post", Rkey: "newer", Payload: []byte(`{}`),
				})
				require.NoError(t, e.writer.Flush(t.Context()))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fs := &inboxOpenCountingFS{FS: vfs.Default}
			e := newReviewEnv(t, reviewEnvOpts{fs: fs})
			const did = "did:plc:batcheligibility"
			_, err := e.coord.BeginExternalGate(t.Context(), did, "3mmoojp7vgo2a", "pds_job")
			require.NoError(t, err)
			for i := 0; i < 2; i++ {
				rev := fmt.Sprintf("3mmoojp7vgo3%d", i+1)
				outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
					DID: did, Seq: int64(100 + i), Kind: "commit", Rev: rev,
					Rows: []segment.Event{{
						Kind: segment.KindCreate, DID: did, Rev: rev,
						Collection: "app.bsky.feed.post", Rkey: fmt.Sprintf("r%d", i), Payload: []byte(`{}`),
					}},
				})
				require.NoError(t, err)
				require.Equal(t, InboxEnqueued, outcome)
			}
			e.coord.mu.Lock()
			e.coord.jobs[did].Phase = PhaseDraining
			cp := *e.coord.jobs[did]
			e.coord.mu.Unlock()
			tc.setup(t, e, did)
			recs, err := e.coord.peekInboxRecords(did, maxDrainCommitBatchRecords)
			require.NoError(t, err)
			require.Len(t, recs, 2)
			fs.reset()

			handled, err := e.coord.tryApplyInboxCommitBatch(t.Context(), &cp, recs, true)
			require.NoError(t, err)
			require.False(t, handled)
			require.Zero(t, fs.count(), "ineligible batch must not open/read inbox blobs")
		})
	}
}
