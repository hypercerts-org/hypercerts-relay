package backfill

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/car"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/crypto"
	"github.com/jcalabro/atmos/mst"
	atmosrepo "github.com/jcalabro/atmos/repo"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/jcalabro/gt"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// buildMultiRecordFixture constructs one repo per rkey with a fresh key and
// returns its complete CAR.
func buildMultiRecordFixture(t *testing.T, did atmos.DID, rkeys ...string) repoFixture {
	t.Helper()

	key, err := crypto.GenerateP256()
	require.NoError(t, err)

	mstore := mst.NewMemBlockStore()
	r := &atmosrepo.Repo{
		DID:   did,
		Clock: atmos.NewTIDClock(0),
		Store: mstore,
		Tree:  mst.NewTree(mstore),
	}
	for i, rkey := range rkeys {
		require.NoError(t, r.Create("app.bsky.feed.post", rkey, map[string]any{"text": fmt.Sprintf("hi %d", i)}))
	}

	var buf bytes.Buffer
	require.NoError(t, r.ExportCAR(&buf, key))
	return repoFixture{did: did, car: buf.Bytes()}
}

// buildBrokenFixture re-emits a complete fixture's CAR omitting the record
// block for collection/rkey, the shape a PDS whose repository lost a record
// block serves. The returned repo/commit pair comes from the complete CAR so
// tests know the real rev.
func buildBrokenFixture(t *testing.T, complete repoFixture, collection, rkey string) repoFixture {
	t.Helper()

	rp, _, err := atmosrepo.LoadFromCAR(bytes.NewReader(complete.car))
	require.NoError(t, err)
	var drop cbor.CID
	require.NoError(t, rp.Tree.Walk(func(key string, val cbor.CID) error {
		if key == collection+"/"+rkey {
			drop = val
		}
		return nil
	}))
	require.True(t, drop.Defined(), "fixture does not contain %s/%s", collection, rkey)

	cr, err := car.NewReader(bytes.NewReader(complete.car))
	require.NoError(t, err)
	roots := cr.Header().Roots
	require.NotEmpty(t, roots)

	var out bytes.Buffer
	w, err := car.NewWriter(&out, roots)
	require.NoError(t, err)
	for {
		block, err := cr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		if block.CID.String() == drop.String() {
			continue
		}
		require.NoError(t, w.WriteBlock(block.CID, block.Data))
	}
	return repoFixture{did: complete.did, car: out.Bytes()}
}

func TestMissingRecordPaths(t *testing.T) {
	t.Parallel()

	did := atmos.DID("did:plc:unservedscanaaaaaaaaaaa")
	complete := buildMultiRecordFixture(t, did, "rec0", "rec1")
	rp, _, err := atmosrepo.LoadFromCAR(bytes.NewReader(complete.car))
	require.NoError(t, err)

	missing, err := missingRecordPaths(rp)
	require.NoError(t, err)
	require.Empty(t, missing)

	broken := buildBrokenFixture(t, complete, "app.bsky.feed.post", "rec1")
	rp, _, err = atmosrepo.LoadFromCAR(bytes.NewReader(broken.car))
	require.NoError(t, err)
	missing, err = missingRecordPaths(rp)
	require.NoError(t, err)
	require.Equal(t, []string{"app.bsky.feed.post/rec1"}, missing)
}

func TestResolveUnserved_ConfirmedAbsent(t *testing.T) {
	t.Parallel()

	r := &retryRunner{cfg: RetryConfig{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}}

	missing := []string{"app.bsky.feed.post/rec1", "app.bsky.feed.post/rec2"}
	unserved, err := r.resolveUnserved(context.Background(), "did:plc:unservedconfaaaaaaaaaa", missing,
		func(_ context.Context, _ atmos.DID, _, rkey string) (bool, error) { return false, nil })
	require.NoError(t, err)
	require.Len(t, unserved, 2)
	require.Contains(t, unserved, "app.bsky.feed.post/rec1")
	require.Contains(t, unserved, "app.bsky.feed.post/rec2")
}

// A record the PDS still serves must not be dropped: the CAR's omission is
// an upstream fault the repair refuses to paper over.
func TestResolveUnserved_RecordServed(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	dropMetrics := ingest.NewDropMetrics(reg)
	r := &retryRunner{cfg: RetryConfig{Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), DropMetrics: dropMetrics}}

	_, err := r.resolveUnserved(context.Background(), "did:plc:unservedsrvaaaaaaaaaa", []string{"app.bsky.feed.post/rec1"},
		func(_ context.Context, _ atmos.DID, _, _ string) (bool, error) { return true, nil })
	require.Error(t, err)
	require.Contains(t, err.Error(), "serves record")
	require.Equal(t, 0.0, testutil.ToFloat64(dropMetrics.Counter(ingest.DropSourceBackfill, ingest.DropReasonRecordUnserved)))
}

func TestResolveUnserved_CheckerError(t *testing.T) {
	t.Parallel()

	r := &retryRunner{cfg: RetryConfig{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}}
	_, err := r.resolveUnserved(context.Background(), "did:plc:unservederraAAAAAAAAA", []string{"app.bsky.feed.post/rec1"},
		func(_ context.Context, _ atmos.DID, _, _ string) (bool, error) {
			return false, errors.New("transport down")
		})
	require.Error(t, err)
	require.Contains(t, err.Error(), "confirm missing record")
}

// Beyond the confirmation bound the repair refuses and confirms nothing.
func TestResolveUnserved_TooManyMissing(t *testing.T) {
	t.Parallel()

	r := &retryRunner{cfg: RetryConfig{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}}
	missing := make([]string, maxUnservedRecordConfirmations+1)
	for i := range missing {
		missing[i] = fmt.Sprintf("app.bsky.feed.post/rec%03d", i)
	}
	var checks int
	_, err := r.resolveUnserved(context.Background(), "did:plc:unservedtoomaaaaaaaaa", missing,
		func(context.Context, atmos.DID, string, string) (bool, error) { checks++; return false, nil })
	require.Error(t, err)
	require.Contains(t, err.Error(), "repair limit")
	require.Zero(t, checks, "no confirmations are issued past the bound")
}

// A retry of a repo whose PDS serves a CAR missing a record block the PDS's
// own record API confirms absent: the repair drops the unserved record, the
// replacement completes, and the DID's chain state advances to the fetched
// commit — one getRepo download, not a loop.
func TestRetryRunner_UnservedRecordRepairCompletes(t *testing.T) {
	t.Parallel()
	st, w, segmentsDir := newRetryTestWriter(t)
	bs := NewStore(st, nil)
	stateStore := syncstate.New(st)
	ctx := context.Background()
	did := atmos.DID("did:plc:unservedrepairaaaaaaa")
	complete := buildMultiRecordFixture(t, did, "rec0", "rec1")
	broken := buildBrokenFixture(t, complete, "app.bsky.feed.post", "rec1")

	srv := newStubServer(t, map[atmos.DID]repoFixture{did: {did: did, car: broken.car}})
	srv.recordNotFound = map[string]bool{
		string(did) + "/app.bsky.feed.post/rec1": true,
	}
	host := mustURLHost(t, srv.srv.URL)
	now := time.Date(2026, 6, 23, 12, 0, 0, 0, time.UTC)

	require.NoError(t, bs.OnDiscover(ctx, atmossync.ListReposEntry{DID: did, Active: true}))
	require.NoError(t, bs.OnFail(ctx, did, host, errors.New("xrpc: HTTP 503: bootstrap unavailable"), 1))
	require.NoError(t, bs.RecordRetryFailure(ctx, did, host, errors.New("xrpc 503 unavailable"), now.Add(-time.Hour)))

	reg := prometheus.NewRegistry()
	dropMetrics := ingest.NewDropMetrics(reg)
	r, err := newRetryRunner(RetryConfig{
		Store:          st,
		Writer:         w,
		HTTPClient:     srv.srv.Client(),
		RelayURL:       srv.srv.URL,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		DropMetrics:    dropMetrics,
		SyncStateStore: stateStore,
		Interval:       time.Hour,
		Workers:        1,
		HostWorkers:    1,
		MaxDelay:       24 * time.Hour,
		now:            func() time.Time { return now },
	})
	require.NoError(t, err)
	require.NoError(t, r.runPass(ctx))

	require.Equal(t, int64(1), srv.getRepoHit.Load(), "the repaired replacement completes on the first pass")
	require.Equal(t, int64(1), srv.getRecordHit.Load())
	require.Equal(t, 1.0, testutil.ToFloat64(dropMetrics.Counter(ingest.DropSourceBackfill, ingest.DropReasonRecordUnserved)))

	events := collectActiveEvents(t, filepath.Join(segmentsDir, ingest.SegmentFilename(0)))
	require.Len(t, events, 2, "sync marker plus the one served record")
	require.Equal(t, segment.KindSync, events[0].Kind)
	require.Equal(t, segment.KindCreateResync, events[1].Kind)
	require.Equal(t, "app.bsky.feed.post", events[1].Collection)
	require.Equal(t, "rec0", events[1].Rkey)

	rs, err := bs.readRepoStatus(did)
	require.NoError(t, err)
	require.Equal(t, StatusComplete, rs.Backfill.Status)

	// The repair advanced the DID's chain state to the fetched commit.
	_, commit, err := atmosrepo.LoadFromCAR(bytes.NewReader(complete.car))
	require.NoError(t, err)
	got, err := stateStore.LoadChain(ctx, did)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, commit.Rev, got.Rev)
}

// When the PDS still serves the record whose block the CAR omits, the repair
// refuses and the candidate keeps the ordinary retryable failure.
func TestRetryRunner_UnservedRecordServedRefusesRepair(t *testing.T) {
	t.Parallel()
	st, w, _ := newRetryTestWriter(t)
	bs := NewStore(st, nil)
	ctx := context.Background()
	did := atmos.DID("did:plc:unservedrefuseaaaaaaa")
	complete := buildMultiRecordFixture(t, did, "rec0", "rec1")
	broken := buildBrokenFixture(t, complete, "app.bsky.feed.post", "rec1")

	srv := newStubServer(t, map[atmos.DID]repoFixture{did: {did: did, car: broken.car}})
	// recordNotFound stays empty: getRecord answers the record exists.
	host := mustURLHost(t, srv.srv.URL)
	now := time.Date(2026, 6, 23, 12, 0, 0, 0, time.UTC)

	require.NoError(t, bs.OnDiscover(ctx, atmossync.ListReposEntry{DID: did, Active: true}))
	require.NoError(t, bs.OnFail(ctx, did, host, errors.New("xrpc: HTTP 503: bootstrap unavailable"), 1))
	require.NoError(t, bs.RecordRetryFailure(ctx, did, host, errors.New("xrpc 503 unavailable"), now.Add(-time.Hour)))

	r, err := newRetryRunner(RetryConfig{
		Store:       st,
		Writer:      w,
		HTTPClient:  srv.srv.Client(),
		RelayURL:    srv.srv.URL,
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		Interval:    time.Hour,
		Workers:     1,
		HostWorkers: 1,
		MaxDelay:    24 * time.Hour,
		now:         func() time.Time { return now },
	})
	require.NoError(t, err)
	require.NoError(t, r.runPass(ctx))

	rs, err := bs.readRepoStatus(did)
	require.NoError(t, err)
	require.NotEqual(t, StatusComplete, rs.Backfill.Status)
	require.Contains(t, rs.Backfill.LastError, "omits its block")
}

// Without a reachable record API the confirmation fails and the candidate
// stays retryable — the pre-repair behavior, unchanged.
func TestRetryRunner_UnservedRecordUnreachableChecker(t *testing.T) {
	t.Parallel()
	st, w, _ := newRetryTestWriter(t)
	bs := NewStore(st, nil)
	ctx := context.Background()
	did := atmos.DID("did:plc:unserveddownraaaaaaaa")
	complete := buildMultiRecordFixture(t, did, "rec0", "rec1")
	broken := buildBrokenFixture(t, complete, "app.bsky.feed.post", "rec1")

	srv := newStubServer(t, map[atmos.DID]repoFixture{did: {did: did, car: broken.car}})
	srv.recordNotFound = map[string]bool{}
	host := mustURLHost(t, srv.srv.URL)
	now := time.Date(2026, 6, 23, 12, 0, 0, 0, time.UTC)

	require.NoError(t, bs.OnDiscover(ctx, atmossync.ListReposEntry{DID: did, Active: true}))
	require.NoError(t, bs.OnFail(ctx, did, host, errors.New("xrpc: HTTP 503: bootstrap unavailable"), 1))
	require.NoError(t, bs.RecordRetryFailure(ctx, did, host, errors.New("xrpc 503 unavailable"), now.Add(-time.Hour)))

	r, err := newRetryRunner(RetryConfig{
		Store:             st,
		Writer:            w,
		HTTPClient:        srv.srv.Client(),
		RelayURL:          srv.srv.URL,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		Interval:          time.Hour,
		Workers:           1,
		HostWorkers:       1,
		MaxDelay:          24 * time.Hour,
		NewHostXRPCClient: func(string) (*xrpc.Client, error) { return nil, errors.New("record API unreachable") },
		now:               func() time.Time { return now },
	})
	require.NoError(t, err)
	require.NoError(t, r.runPass(ctx))

	rs, err := bs.readRepoStatus(did)
	require.NoError(t, err)
	require.NotEqual(t, StatusComplete, rs.Backfill.Status)
	require.Contains(t, rs.Backfill.LastError, "record API unreachable")
}

func TestPDSRecordExists_NonTerminalRepoErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		status    int
		errName   string
		rateLimit bool
	}{
		{name: "RepoNotFound", status: http.StatusBadRequest, errName: "RepoNotFound"},
		{name: "RepoDeactivated", status: http.StatusBadRequest, errName: "RepoDeactivated"},
		{name: "RepoSuspended", status: http.StatusBadRequest, errName: "RepoSuspended"},
		{name: "RepoTakendown", status: http.StatusBadRequest, errName: "RepoTakendown"},
		{name: "RateLimited", status: http.StatusTooManyRequests, errName: "RateLimitExceeded", rateLimit: true},
		{name: "RateLimitedRepoNotFound", status: http.StatusTooManyRequests, errName: "RepoNotFound", rateLimit: true},
		{name: "RateLimitedRepoSuspended", status: http.StatusTooManyRequests, errName: "RepoSuspended", rateLimit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprintf(w, `{"error":%q,"message":"confirmation error"}`, tc.errName)
			}))
			defer srv.Close()

			xc := &xrpc.Client{Host: srv.URL, HTTPClient: gtClient(srv.Client())}
			_, err := pdsRecordExists(xc)(t.Context(), "did:plc:unservedtestaaaaaaaaa", "app.bsky.feed.post", "rec1")
			require.Error(t, err)
			require.False(t, isRepoNotFoundError(err), "getRecord error must not be classified as terminal RepoNotFound")
			require.False(t, isRepoUnavailableError(err), "getRecord error must not be classified as terminal RepoUnavailable")
			require.Equal(t, tc.rateLimit, xrpc.IsRateLimited(err))
		})
	}
}

func gtClient(c *http.Client) gt.Option[*http.Client] {
	return gt.Some(c)
}

func TestGuardedDialContext_BlocksPrivateAndLoopback(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		ip      string
		blocked bool
	}{
		{ip: "127.0.0.1", blocked: true},
		{ip: "::1", blocked: true},
		{ip: "10.0.0.1", blocked: true},
		{ip: "169.254.169.254", blocked: true},
		{ip: "100.64.0.1", blocked: true},
		{ip: "198.18.0.1", blocked: true},
		{ip: "0.0.0.0", blocked: true},
		{ip: "255.255.255.255", blocked: true},
		{ip: "93.184.216.34", blocked: false},
	} {
		parsed := net.ParseIP(tc.ip)
		require.NotNil(t, parsed)
		require.Equal(t, tc.blocked, blockedDialIP(parsed), tc.ip)
	}
	require.True(t, blockedDialIP(nil))

	_, err := guardedDialContext(t.Context(), "tcp", "127.0.0.1:443")
	require.ErrorContains(t, err, "blocked address")
}

func TestRetryRunner_UnservedRecordDeferredWhenPromotionBlocked(t *testing.T) {
	t.Parallel()
	st, w, segmentsDir := newRetryTestWriter(t)
	bs := NewStore(st, nil)
	syncState := syncstate.New(st)
	ctx := context.Background()
	did := atmos.DID("did:plc:unservedblockedaaaaaa")
	complete := buildMultiRecordFixture(t, did, "rec0", "rec1")
	broken := buildBrokenFixture(t, complete, "app.bsky.feed.post", "rec1")

	srv := newStubServer(t, map[atmos.DID]repoFixture{did: {did: did, car: broken.car}})
	srv.recordNotFound = map[string]bool{
		string(did) + "/app.bsky.feed.post/rec1": true,
	}
	host := mustURLHost(t, srv.srv.URL)
	now := time.Date(2026, 6, 23, 12, 0, 0, 0, time.UTC)

	require.NoError(t, bs.OnDiscover(ctx, atmossync.ListReposEntry{DID: did, Active: true}))
	require.NoError(t, bs.OnFail(ctx, did, host, errors.New("xrpc: HTTP 503: bootstrap unavailable"), 1))
	require.NoError(t, bs.RecordRetryFailure(ctx, did, host, errors.New("xrpc 503 unavailable"), now.Add(-time.Hour)))
	syncState.BlockChainPromotion(did)

	reg := prometheus.NewRegistry()
	dropMetrics := ingest.NewDropMetrics(reg)
	r, err := newRetryRunner(RetryConfig{
		Store:          st,
		Writer:         w,
		HTTPClient:     srv.srv.Client(),
		RelayURL:       srv.srv.URL,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		DropMetrics:    dropMetrics,
		Interval:       time.Hour,
		Workers:        1,
		HostWorkers:    1,
		MaxDelay:       24 * time.Hour,
		SyncStateStore: syncState,
		NewHostXRPCClient: func(string) (*xrpc.Client, error) {
			return &xrpc.Client{Host: srv.srv.URL, HTTPClient: gtClient(srv.srv.Client())}, nil
		},
		now: func() time.Time { return now },
	})
	require.NoError(t, err)
	seqBefore := w.NextSeq()
	require.NoError(t, r.runPass(ctx))

	rs, err := bs.readRepoStatus(did)
	require.NoError(t, err)
	require.Equal(t, StatusFailed, rs.Backfill.Status, "promotion-blocked DID must stay retryable")
	require.Contains(t, rs.Backfill.LastError, syncstate.ErrChainPromotionBlocked.Error())
	require.Equal(t, seqBefore, w.NextSeq(), "blocked retry must not append duplicate replacement rows")
	require.Equal(t, 0.0, testutil.ToFloat64(dropMetrics.Counter(ingest.DropSourceBackfill, ingest.DropReasonRecordUnserved)),
		"blocked retry must not double-count dropped unserved records")

	syncState.UnblockChainPromotion(did)
	now = rs.Backfill.NextAttemptAt.Add(time.Second)
	require.NoError(t, r.runPass(ctx))

	rs, err = bs.readRepoStatus(did)
	require.NoError(t, err)
	require.Equal(t, StatusComplete, rs.Backfill.Status)
	require.Equal(t, 1.0, testutil.ToFloat64(dropMetrics.Counter(ingest.DropSourceBackfill, ingest.DropReasonRecordUnserved)),
		"drop counter increments exactly once when repair completes")
	events := collectActiveEvents(t, filepath.Join(segmentsDir, ingest.SegmentFilename(0)))
	require.Len(t, events, 2, "unblocked repair appends sync marker plus served record once")
}

func TestRecordClientForHost_NormalizesDefaultPortAndCase(t *testing.T) {
	t.Parallel()
	r := &retryRunner{
		cfg: RetryConfig{
			NewHostXRPCClient: NewHostXRPCClientBuilder("https://relay.example.com", nil),
		},
		xrpcHostClients: make(map[string]*xrpc.Client),
	}

	c1, err := r.recordClientForHost("PDS.Example.COM:443")
	require.NoError(t, err)
	require.Equal(t, "https://pds.example.com", c1.Host)

	c2, err := r.recordClientForHost("pds.example.com")
	require.NoError(t, err)
	require.Same(t, c1, c2, "normalized authority must share the cached host client")
}

// TestRetryRunner_UpstreamTextMatchingLocalErrorStaysRetryable pins that an
// upstream getRecord error whose message happens to contain local-error
// substrings stays on the per-DID retry schedule instead of aborting the runner.
func TestRetryRunner_UpstreamTextMatchingLocalErrorStaysRetryable(t *testing.T) {
	t.Parallel()
	st, w, _ := newRetryTestWriter(t)
	bs := NewStore(st, nil)
	ctx := context.Background()
	did := atmos.DID("did:plc:unservedlocaltxtaaaaaaa")
	complete := buildMultiRecordFixture(t, did, "rec0", "rec1")
	broken := buildBrokenFixture(t, complete, "app.bsky.feed.post", "rec1")

	carSrv := newStubServer(t, map[atmos.DID]repoFixture{did: {did: did, car: broken.car}})
	recordSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"InternalServerError","message":"ingest: complete repo: advance reconciled chain"}`))
	}))
	defer recordSrv.Close()

	host := mustURLHost(t, carSrv.srv.URL)
	now := time.Date(2026, 6, 23, 12, 0, 0, 0, time.UTC)
	require.NoError(t, bs.OnDiscover(ctx, atmossync.ListReposEntry{DID: did, Active: true}))
	require.NoError(t, bs.OnFail(ctx, did, host, errors.New("xrpc: HTTP 503: bootstrap unavailable"), 1))
	require.NoError(t, bs.RecordRetryFailure(ctx, did, host, errors.New("xrpc 503 unavailable"), now.Add(-time.Hour)))

	r, err := newRetryRunner(RetryConfig{
		Store:       st,
		Writer:      w,
		HTTPClient:  carSrv.srv.Client(),
		RelayURL:    carSrv.srv.URL,
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		Interval:    time.Hour,
		Workers:     1,
		HostWorkers: 1,
		MaxDelay:    24 * time.Hour,
		NewHostXRPCClient: func(string) (*xrpc.Client, error) {
			return &xrpc.Client{Host: recordSrv.URL, HTTPClient: gtClient(recordSrv.Client())}, nil
		},
		now: func() time.Time { return now },
	})
	require.NoError(t, err)
	require.NoError(t, r.runPass(ctx), "upstream diagnostic text must never abort RunFailedRepoRetry")

	rs, err := bs.readRepoStatus(did)
	require.NoError(t, err)
	require.Equal(t, StatusFailed, rs.Backfill.Status)
	require.Contains(t, rs.Backfill.LastError, "advance reconciled chain")
}
