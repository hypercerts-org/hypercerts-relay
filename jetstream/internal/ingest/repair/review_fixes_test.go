package repair

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/cbor"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

type reviewEnvOpts struct {
	mutateConfig   func(*Config)
	mutateWriter   func(*ingest.Config)
	storeOpts      []store.Option
	fs             vfs.FS
	dataDir        string
	run            bool
	noWriter       bool
	storeDirSuffix string
}

func newReviewEnv(t *testing.T, opts reviewEnvOpts) *testEnv {
	t.Helper()
	dir := t.TempDir()
	storeDir := filepath.Join(dir, "meta")
	db, err := store.Open(storeDir, nil, opts.storeOpts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	policy, err := selection.Open(db, []string{"app.bsky.feed.post"})
	require.NoError(t, err)
	history, err := attribution.Open(db, "stream", "repair-test")
	require.NoError(t, err)
	require.NoError(t, history.EnsureInitialPolicyHistory(attribution.Policy{Revision: 1, Collections: []string{"app.bsky.feed.post"}}, nil))
	state := syncstate.New(db)
	var writer *ingest.Writer
	if !opts.noWriter {
		wcfg := ingest.Config{
			CollectionPolicy:      policy,
			Attribution:           history,
			AttributionDomain:     "repair-test",
			SegmentsDir:           filepath.Join(dir, "segments"),
			DataDir:               dir,
			Store:                 db,
			Logger:                slog.New(slog.NewTextHandler(io.Discard, nil)),
			ReadLogRetentionBytes: 1 << 20,
		}
		if opts.mutateWriter != nil {
			opts.mutateWriter(&wcfg)
		}
		writer, err = ingest.Open(wcfg)
		require.NoError(t, err)
		t.Cleanup(func() { _ = writer.Close() })
	}
	dataDir := opts.dataDir
	blobFS := opts.fs
	if dataDir == "" {
		dataDir = dir
	}
	var gate *policygate.Gate
	if writer != nil {
		gate = policygate.New(policy, writer, "repair-test")
	}
	cfg := Config{
		Store: db, DataDir: dataDir, FS: blobFS, Policy: policy,
		PolicyGate:  func() *policygate.Gate { return gate },
		Writer:      func() *ingest.Writer { return writer },
		Attribution: history, StreamID: "stream", SyncStateStore: state,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		Workers: 1, ChunkRows: 2, MaxStageBytes: 1 << 20, MaxInboxRows: 64, MaxInboxBytes: 1 << 20,
	}
	if opts.mutateConfig != nil {
		opts.mutateConfig(&cfg)
	}
	coord, err := Open(cfg)
	require.NoError(t, err)
	e := &testEnv{dir: dataDir, store: db, policy: policy, history: history, writer: writer, state: state, coord: coord}
	if writer != nil {
		e.dir = cfg.DataDir
	}
	if opts.run {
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
				t.Error("coordinator did not stop")
			}
		}
	})
	return e
}

func stageTestResync(t *testing.T, coord *Coordinator, did, rev string, rows int, witnessedAt int64) {
	t.Helper()
	marker, err := syncMarkerPayloadForTest(did, rev)
	require.NoError(t, err)
	handled, err := coord.InterceptResync(t.Context(), ResyncRequest{
		DID: did, Rev: rev, EnvelopePayload: marker,
		WitnessedAt: witnessedAt, Source: "test", Reason: "async_resync", UnblockChain: true,
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			for i := 0; i < rows; i++ {
				row := segment.Event{
					Kind: segment.KindCreateResync, DID: did, Rev: rev,
					Collection: "app.bsky.feed.post", Rkey: "r" + string(rune('a'+i%26)) + string(rune('0'+i/26)),
					Payload: []byte(`{"v":true}`),
				}
				if err := emit(row); err != nil {
					return err
				}
			}
			return nil
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
}

// trackingFS models directory-entry durability: renamed files are lost on a
// simulated power loss unless their parent directory is fsynced.
type trackingFS struct {
	vfs.FS
	mu       sync.Mutex
	unsynced map[string]map[string]struct{}
	fail     map[string]error
}

func newTrackingFS() *trackingFS {
	return &trackingFS{FS: vfs.NewMem(), unsynced: map[string]map[string]struct{}{}, fail: map[string]error{}}
}

type trackingDir struct {
	vfs.File
	fs   *trackingFS
	name string
}

func (d *trackingDir) Sync() error {
	d.fs.mu.Lock()
	failErr := d.fs.fail[d.name]
	d.fs.mu.Unlock()
	if failErr != nil {
		return failErr
	}
	if err := d.File.Sync(); err != nil {
		return err
	}
	d.fs.mu.Lock()
	delete(d.fs.unsynced, d.name)
	d.fs.mu.Unlock()
	return nil
}

func (f *trackingFS) OpenDir(name string) (vfs.File, error) {
	file, err := f.FS.OpenDir(name)
	if err != nil {
		return nil, err
	}
	return &trackingDir{File: file, fs: f, name: name}, nil
}

func (f *trackingFS) Rename(oldname, newname string) error {
	if err := f.FS.Rename(oldname, newname); err != nil {
		return err
	}
	f.mu.Lock()
	parent := f.PathDir(newname)
	if f.unsynced[parent] == nil {
		f.unsynced[parent] = map[string]struct{}{}
	}
	f.unsynced[parent][newname] = struct{}{}
	f.mu.Unlock()
	return nil
}

func (f *trackingFS) Crash() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, paths := range f.unsynced {
		for path := range paths {
			_ = f.FS.Remove(path)
		}
	}
	f.unsynced = map[string]map[string]struct{}{}
}

func (f *trackingFS) FailSync(dir string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.fail, dir)
	} else {
		f.fail[dir] = err
	}
}

func TestTrackingFsyncPowerLossRename(t *testing.T) {
	fs := newTrackingFS()
	e := newReviewEnv(t, reviewEnvOpts{fs: fs, dataDir: "/memdata", noWriter: true})
	const did = "did:plc:durableblob"
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
	fs.Crash()
	reopened, err := Open(Config{
		Store: e.store, DataDir: "/memdata", FS: fs, Policy: e.policy,
		Attribution: e.history, StreamID: "stream", SyncStateStore: e.state,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Workers: 1,
	})
	require.NoError(t, err)
	status := reopened.Status()
	require.Len(t, status, 1)
	require.Equal(t, PhaseStaged, status[0].Phase, "stage blob must survive power loss after dir fsync")
	outcome, err := reopened.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 10, Kind: "commit", Rev: "3mmoojp7vgo2h", WitnessedAt: 222,
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "x", Payload: []byte(`{"x":true}`)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	fs.Crash()
	reopened2, err := Open(Config{
		Store: e.store, DataDir: "/memdata", FS: fs, Policy: e.policy,
		Attribution: e.history, StreamID: "stream", SyncStateStore: e.state,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Workers: 1,
	})
	require.NoError(t, err)
	status = reopened2.Status()
	require.Len(t, status, 1)
	require.Equal(t, 1, status[0].InboxRows, "inbox blob must survive power loss after dir fsync")
	require.Equal(t, PhaseStaged, status[0].Phase)

	// A directory sync failure must fail the operation before metadata commit.
	injected := errors.New("injected dir sync failure")
	fs.FailSync(reopened2.absPath("inbox/"+didHash(did)), injected)
	outcome, err = reopened2.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 11, Kind: "commit", Rev: "3mmoojp7vgo2i", WitnessedAt: 333,
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2i", Collection: "app.bsky.feed.post", Rkey: "y", Payload: []byte(`{"y":true}`)}},
	})
	require.Error(t, err)
	require.NotEqual(t, InboxEnqueued, outcome)
	require.False(t, fileExists(fs, reopened2.absPath(reopened2.inboxBlobRel(did, 11))),
		"post-rename directory-sync failure must remove the target blob")
	fs.FailSync(reopened2.absPath("inbox/"+didHash(did)), nil)
	// Only the first inbox record exists.
	rec, err := reopened2.nextInboxRecord(did)
	require.NoError(t, err)
	require.NotNil(t, rec)
	require.Equal(t, int64(10), rec.Seq)
	rows, _, err := readBlob(fs, reopened2.absPath(rec.BlobPath), rec.BlobSHA256, 1<<20)
	require.NoError(t, err)
	require.Len(t, rows, 1)

	// Stage sync failure also prevents job metadata commit.
	const did2 = "did:plc:durableblob2"
	fs.FailSync(reopened2.stageDir(), injected)
	handled, err := reopened2.InterceptResync(t.Context(), ResyncRequest{
		DID: did2, Rev: "3mmoojp7vgo2g", Source: "test", Reason: "async_resync",
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{Kind: segment.KindCreateResync, DID: did2, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "z", Payload: []byte(`{"z":true}`)})
		},
	})
	require.Error(t, err)
	require.False(t, handled)
	require.False(t, fileExists(fs, reopened2.absPath(reopened2.stagePath(did2, 1))),
		"failed stage directory sync must remove the target blob")
	fs.FailSync(reopened2.stageDir(), nil)
	for _, st := range reopened2.Status() {
		require.NotEqual(t, did2, st.DID)
	}
}

func TestConcurrentInboxEnqueuesSerializeOrderAndBlobWrites(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:concurrentenqueue"
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
	const n = 16
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			seq := int64(100 + i)
			outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
				DID: did, Seq: seq, Kind: "commit", Rev: "3mmoojp7vgo2h", WitnessedAt: int64(1000 + i),
				Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "k" + string(rune('a'+i%26)) + string(rune('0'+i/26)), Payload: []byte(`{"v":` + string(rune('0'+i%10)) + `}`)}},
			})
			if err != nil {
				errs <- err
				return
			}
			if outcome != InboxEnqueued {
				errs <- errors.New("enqueue rejected while gate active")
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	it, err := e.store.NewIter(nil)
	require.NoError(t, err)
	inboxCount := 0
	seenSeqs := map[int64]bool{}
	for it.First(); it.Valid(); it.Next() {
		if len(it.Key()) >= len(inboxKeyPrefix) && string(it.Key()[:len(inboxKeyPrefix)]) == inboxKeyPrefix {
			inboxCount++
			rec, err := decodeInbox(append([]byte(nil), it.Value()...))
			require.NoError(t, err)
			require.False(t, seenSeqs[rec.Seq], "duplicate inbox order seq %d", rec.Seq)
			seenSeqs[rec.Seq] = true
			rows, info, err := readBlob(e.coord.fs, e.coord.absPath(rec.BlobPath), rec.BlobSHA256, 1<<20)
			require.NoError(t, err)
			require.Equal(t, rec.RowCount, info.Rows)
			require.Len(t, rows, 1)
		}
	}
	_ = it.Close()
	require.Equal(t, n, inboxCount)
	status := e.coord.Status()
	require.Equal(t, n, status[0].InboxRows)
	e.startWorker(t)
	waitPhase(t, e.coord, did, PhaseComplete)
	// Empty per-DID inbox directories must not accumulate (L2).
	entries, err := e.coord.fs.List(e.coord.inboxDir())
	if err == nil {
		require.Empty(t, entries, "per-DID inbox directory must be cleaned after drain")
	}
}

func TestOverlappingGateCreationDoesNotOverwriteActiveJob(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:overlapgate"
	started := make(chan struct{})
	release := make(chan struct{})
	firstDone := make(chan error, 1)
	go func() {
		marker, _ := syncMarkerPayloadForTest(did, "3mmoojp7vgo2g")
		_, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
			DID: did, Rev: "3mmoojp7vgo2g", EnvelopePayload: marker,
			Source: "live", Reason: "async_resync", UnblockChain: true,
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				close(started)
				<-release
				return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "first", Payload: []byte(`{"first":true}`)})
			},
		})
		firstDone <- err
	}()
	<-started
	extDone := make(chan struct {
		gen uint64
		err error
	}, 1)
	go func() {
		gen, err := e.coord.BeginExternalGate(t.Context(), did, "3mmoojp7vgo2h", "pds_job")
		extDone <- struct {
			gen uint64
			err error
		}{gen, err}
	}()
	select {
	case <-extDone:
		t.Fatal("BeginExternalGate acquired gate while another creation reserved it")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	require.NoError(t, <-firstDone)
	status := e.coord.Status()
	require.Len(t, status, 1)
	require.Equal(t, uint64(1), status[0].Generation)
	require.Equal(t, PhaseStaged, status[0].Phase)
	select {
	case <-extDone:
		t.Fatal("BeginExternalGate overwrote active repair job")
	case <-time.After(100 * time.Millisecond):
	}
	e.startWorker(t)
	res := <-extDone
	require.NoError(t, res.err)
	require.Equal(t, uint64(2), res.gen)
	require.NoError(t, e.coord.FinishExternalGate(t.Context(), did, res.gen, true))
	waitPhase(t, e.coord, did, PhaseComplete)
}

func TestOverlappingRunRepairRoutesIntoActiveJob(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:overlaprunrepair"
	started := make(chan struct{})
	release := make(chan struct{})
	firstDone := make(chan error, 1)
	go func() {
		marker, _ := syncMarkerPayloadForTest(did, "3mmoojp7vgo2g")
		_, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
			DID: did, Rev: "3mmoojp7vgo2g", EnvelopePayload: marker,
			Source: "live", Reason: "async_resync", UnblockChain: true,
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				close(started)
				<-release
				return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "first", Payload: []byte(`{"first":true}`)})
			},
		})
		firstDone <- err
	}()
	<-started
	retryDone := make(chan error, 1)
	go func() {
		marker, _ := syncMarkerPayloadForTest(did, "3mmoojp7vgo2h")
		retryDone <- e.coord.RunRepair(t.Context(), ResyncRequest{
			DID: did, Rev: "3mmoojp7vgo2h", EnvelopePayload: marker,
			Source: "failed_repo_retry", Reason: "repository_retry",
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "second", Payload: []byte(`{"second":true}`)})
			},
		})
	}()
	time.Sleep(100 * time.Millisecond)
	close(release)
	require.NoError(t, <-firstDone)
	status := e.coord.Status()
	require.Len(t, status, 1)
	require.Equal(t, uint64(1), status[0].Generation)
	e.startWorker(t)
	require.NoError(t, <-retryDone)
}

type armedFault struct {
	mu         sync.Mutex
	prefix     []byte
	op         store.WriteOp
	armed      bool
	persistent bool
	err        error
	fired      atomic.Bool
}

func (f *armedFault) BeforeWrite(op store.WriteOp, keys [][]byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.armed || (f.op != "" && f.op != op) {
		return nil
	}
	for _, key := range keys {
		if len(key) >= len(f.prefix) && string(key[:len(f.prefix)]) == string(f.prefix) {
			if !f.persistent {
				f.armed = false
			}
			f.fired.Store(true)
			return f.err
		}
	}
	return nil
}

func (f *armedFault) Arm(err error) {
	f.mu.Lock()
	f.err = err
	f.armed = true
	f.persistent = false
	f.mu.Unlock()
}

func (f *armedFault) ArmPersistent(err error) {
	f.mu.Lock()
	f.err = err
	f.armed = true
	f.persistent = true
	f.mu.Unlock()
}

func TestInboxBudgetSkipsCommitAndBooksNoteWithoutFatalError(t *testing.T) {
	for _, tc := range []struct {
		name      string
		maxRows   int
		maxBytes  int64
		firstSeq  int64
		secondSeq int64
	}{
		{"row budget", 1, 1 << 20, 10, 11},
		{"byte budget", 64, 200, 20, 21},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
				c.MaxInboxRows = tc.maxRows
				c.MaxInboxBytes = tc.maxBytes
			}})
			const did = "did:plc:budgetskip"
			const snapRev = "3mmoojp7vgo2g"
			const skipRev = "3mmoojp7vgo2h"
			stageTestResync(t, e.coord, did, snapRev, 1, 111)
			outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
				DID: did, Seq: tc.firstSeq, Kind: "commit", Rev: skipRev, WitnessedAt: 1000,
				Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: skipRev, Collection: "app.bsky.feed.post", Rkey: "first", Payload: []byte(`{"first":true}`)}},
			})
			require.NoError(t, err)
			require.Equal(t, InboxEnqueued, outcome)
			type result struct {
				outcome InboxEnqueueOutcome
				err     error
			}
			done := make(chan result, 1)
			go func() {
				outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
					DID: did, Seq: tc.secondSeq, Kind: "commit", Rev: skipRev, WitnessedAt: 1001,
					Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: skipRev, Collection: "app.bsky.feed.post", Rkey: "second", Payload: []byte(`{"second":true}`)}},
				})
				done <- result{outcome, err}
			}()
			select {
			case res := <-done:
				require.NoError(t, res.err)
				require.Equal(t, InboxSkippedCommit, res.outcome)
			case <-time.After(2 * time.Second):
				t.Fatal("over-budget enqueue blocked instead of skipping")
			}
			require.Equal(t, 1, e.coord.Status()[0].InboxRows)
			require.Equal(t, skipRev, e.coord.Status()[0].SkippedRev)
			note, ok := e.coord.Need(did)
			require.True(t, ok, "skipped commit must book a durable repair note")
			require.Equal(t, skipRev, note.RequiredRev)
			require.Equal(t, inboxSkipReason, note.Reason)
			e.startWorker(t)
			waitPhase(t, e.coord, did, PhaseComplete)
			kept, ok := e.coord.Need(did)
			require.True(t, ok, "gate job completing below the skipped rev must keep the note")
			require.Equal(t, skipRev, kept.RequiredRev)
		})
	}
}

func TestRuntimeCorruptInboxRecordQuarantinesAndContinuesDrain(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:corruptinbox"
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 10, Kind: "commit", Rev: "3mmoojp7vgo2h", WitnessedAt: 1000,
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "corrupt", Payload: []byte(`{"corrupt":true}`)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	outcome, err = e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 11, Kind: "commit", Rev: "3mmoojp7vgo2h", WitnessedAt: 1001,
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "valid", Payload: []byte(`{"valid":true}`)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	rec, err := e.coord.nextInboxRecord(did)
	require.NoError(t, err)
	require.NotNil(t, rec)
	require.NoError(t, os.WriteFile(e.coord.absPath(rec.BlobPath), []byte("corrupt"), 0o600))
	e.startWorker(t)
	waitPhase(t, e.coord, did, PhaseIncomplete)
	status := e.coord.Status()
	require.Len(t, status, 1)
	require.Equal(t, "inbox_corrupt", status[0].FailureCode)
	require.NotNil(t, status[0])
	remaining, err := e.coord.nextInboxRecord(did)
	require.NoError(t, err)
	require.Nil(t, remaining, "corrupt record must be quarantined, not hot-retried")
	require.False(t, e.coord.IsGated(did))
	// The later valid gated record still drains explicitly under the failure.
	require.NoError(t, e.writer.Flush(t.Context()))
	entries, _, ok, _ := e.writer.ReadLog().ReadFrom(1, 20)
	require.True(t, ok)
	var sawValid bool
	for _, entry := range entries {
		ev := entry.Event()
		if ev.DID == did && ev.Kind.IsMaterialization() && ev.Rkey == "valid" {
			sawValid = true
		}
	}
	require.True(t, sawValid)
}

// waitPhaseAllowingRetries waits for a phase while forcing any durable
// RetryAt into the past so backoff tests do not sleep through real delays.
func waitPhaseAllowingRetries(t *testing.T, c *Coordinator, did string, phase Phase) {
	t.Helper()
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	for {
		c.mu.Lock()
		job := c.jobs[did]
		if job != nil && job.Phase == phase {
			c.mu.Unlock()
			return
		}
		if job != nil && job.Phase.active() && !job.RetryAt.IsZero() && job.RetryAt.After(c.now()) {
			job.RetryAt = c.now().Add(-time.Second)
			job.UpdatedAt = c.now()
			_ = c.putJobLocked(job)
			c.broadcastLocked(did)
			c.mu.Unlock()
			continue
		}
		ch := c.watchLocked(did)
		c.mu.Unlock()
		select {
		case <-ch:
		case <-deadline.C:
			t.Fatalf("job %s did not reach phase %s: %+v", did, phase, c.Status())
		}
	}
}

func TestInboxDrainCrashAfterSegmentFlushDoesNotDuplicateRows(t *testing.T) {
	fault := &armedFault{prefix: []byte(inboxKeyPrefix), op: store.WriteOpBatchCommit}
	e := newReviewEnv(t, reviewEnvOpts{storeOpts: []store.Option{store.WithFaultInjector(fault)}})
	const did = "did:plc:draincrash"
	snapRoot := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("drain-snap-root"))
	liveRoot := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("drain-live-root"))
	marker, err := syncMarkerPayloadForTest(did, "3mmoojp7vgo2g")
	require.NoError(t, err)
	handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
		DID: did, Rev: "3mmoojp7vgo2g", EnvelopePayload: marker, WitnessedAt: 111,
		Source: "test", Reason: "async_resync", ChainDataCID: snapRoot.String(), UnblockChain: true,
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "ra0", Payload: []byte(`{"snap":true}`)})
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 10, Kind: "commit", Rev: "3mmoojp7vgo2h", DataCID: liveRoot.String(), WitnessedAt: 1000,
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "later", Payload: []byte(`{"later":true}`)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	fault.Arm(errors.New("injected inbox drain commit failure"))
	e.startWorker(t)
	waitPhaseAllowingRetries(t, e.coord, did, PhaseComplete)
	require.True(t, fault.fired.Load(), "fault must fire after segment rows are fsynced")
	require.NoError(t, e.writer.Flush(t.Context()))
	entries, _, ok, _ := e.writer.ReadLog().ReadFrom(1, 50)
	require.True(t, ok)
	counts := map[string]int{}
	for _, entry := range entries {
		ev := entry.Event()
		if ev.DID != did {
			continue
		}
		if ev.Kind.IsMaterialization() {
			counts[ev.Rkey]++
		}
		if ev.Kind == segment.KindSync {
			counts["<marker>"]++
		}
	}
	require.Equal(t, 1, counts["later"], "failed drain final batch must not duplicate rows on retry")
	require.Equal(t, 1, counts["<marker>"], "marker must not duplicate on retry")
	require.Equal(t, 1, counts["ra0"])
	chain, err := syncstate.New(e.store).LoadChain(t.Context(), atmos.DID(did))
	require.NoError(t, err)
	require.NotNil(t, chain)
	require.Equal(t, "3mmoojp7vgo2h", chain.Rev, "drain retry must durably advance chain state")
	require.True(t, chain.Data.Equal(liveRoot))
}

func TestInboxDrainPolicyChangeReprojectsAndMismatchedSyncEndsIncomplete(t *testing.T) {
	t.Run("commit reprojects under new policy lease", func(t *testing.T) {
		e := newReviewEnv(t, reviewEnvOpts{})
		const did = "did:plc:drainpolicycommit"
		stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
		outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
			DID: did, Seq: 10, Kind: "commit", Rev: "3mmoojp7vgo2h", WitnessedAt: 1000,
			Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "keep", Payload: []byte(`{"keep":true}`)}},
		})
		require.NoError(t, err)
		require.Equal(t, InboxEnqueued, outcome)
		_, err = e.policy.Update(1, []string{"app.bsky.feed.like", "app.bsky.feed.post"}, func(selection.Policy, *pebble.Batch) error { return nil })
		require.NoError(t, err)
		require.NoError(t, e.history.EnsureInitialPolicyHistory(attribution.Policy{Revision: 2, Collections: []string{"app.bsky.feed.like", "app.bsky.feed.post"}}, nil))
		e.coord.mu.Lock()
		job := e.coord.jobs[did]
		job.Phase = PhaseDraining
		job.UpdatedAt = e.coord.now()
		require.NoError(t, e.coord.putJobLocked(job))
		e.coord.broadcastLocked(did)
		e.coord.mu.Unlock()
		e.startWorker(t)
		waitPhase(t, e.coord, did, PhaseComplete)
		require.NoError(t, e.writer.Flush(t.Context()))
		entries, _, ok, _ := e.writer.ReadLog().ReadFrom(1, 20)
		require.True(t, ok)
		var rowSeq uint64
		for _, entry := range entries {
			ev := entry.Event()
			if ev.DID == did && ev.Kind.IsMaterialization() && ev.Rkey == "keep" {
				rowSeq = ev.Seq
			}
		}
		require.NotZero(t, rowSeq)
		meta, err := e.history.Lookup(rowSeq)
		require.NoError(t, err)
		require.EqualValues(t, 2, *meta.PolicyRev, "drained row must commit under the revalidated current policy revision")
	})
	t.Run("gated sync under mismatched policy ends incomplete", func(t *testing.T) {
		e := newReviewEnv(t, reviewEnvOpts{})
		const did = "did:plc:drainpolicysync"
		stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
		marker, err := syncMarkerPayloadForTest(did, "3mmoojp7vgo2h")
		require.NoError(t, err)
		handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
			DID: did, Rev: "3mmoojp7vgo2h", EnvelopePayload: marker, WitnessedAt: 2000,
			Source: "live", Reason: "async_resync", UnblockChain: true,
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "syncrow", Payload: []byte(`{"syncrow":true}`)})
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		_, err = e.policy.Update(1, []string{"app.bsky.feed.like"}, func(selection.Policy, *pebble.Batch) error { return nil })
		require.NoError(t, err)
		require.NoError(t, e.history.EnsureInitialPolicyHistory(attribution.Policy{Revision: 2, Collections: []string{"app.bsky.feed.like"}}, nil))
		e.coord.mu.Lock()
		job := e.coord.jobs[did]
		job.Phase = PhaseDraining
		job.UpdatedAt = e.coord.now()
		require.NoError(t, e.coord.putJobLocked(job))
		e.coord.broadcastLocked(did)
		e.coord.mu.Unlock()
		e.startWorker(t)
		waitPhase(t, e.coord, did, PhaseIncomplete)
		status := e.coord.Status()
		require.Len(t, status, 1)
		require.Equal(t, "policy_changed", status[0].FailureCode)
		remaining, err := e.coord.nextInboxRecord(did)
		require.NoError(t, err)
		require.Nil(t, remaining)
		require.EqualValues(t, 1, e.writer.NextSeq(), "mismatched gated sync must not publish rows")
	})
}

func TestBlockedChainSemanticsForRetryAndGatedSync(t *testing.T) {
	t.Run("blocked failed-repo retry with chain data stays blocked and incomplete", func(t *testing.T) {
		e := newReviewEnv(t, reviewEnvOpts{})
		const did = "did:plc:blockedretry"
		e.state.BlockChainPromotion(atmos.DID(did))
		root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("retry-root"))
		handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
			DID: did, Rev: "3mmoojp7vgo2g", Source: "failed_repo_retry", Reason: "repository_retry",
			ChainDataCID: root.String(), UnblockChain: false,
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "r", Payload: []byte(`{"r":true}`)})
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		e.startWorker(t)
		waitPhase(t, e.coord, did, PhaseIncomplete)
		status := e.coord.Status()
		require.Equal(t, "chain_blocked", status[0].FailureCode)
		require.True(t, e.state.IsChainPromotionBlocked(atmos.DID(did)))
		require.EqualValues(t, 1, e.writer.NextSeq(), "blocked retry must publish no rows")
	})
	t.Run("blocked retry without chain data is rejected even when unblock-authorized flag absent", func(t *testing.T) {
		e := newReviewEnv(t, reviewEnvOpts{})
		const did = "did:plc:blockedemptydata"
		e.state.BlockChainPromotion(atmos.DID(did))
		handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
			DID: did, Rev: "3mmoojp7vgo2g", Source: "failed_repo_retry", Reason: "repository_retry",
			UnblockChain: false,
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "r", Payload: []byte(`{"r":true}`)})
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		e.startWorker(t)
		waitPhase(t, e.coord, did, PhaseIncomplete)
		status := e.coord.Status()
		require.Equal(t, "chain_blocked", status[0].FailureCode)
		require.True(t, e.state.IsChainPromotionBlocked(atmos.DID(did)))
		require.EqualValues(t, 1, e.writer.NextSeq())
	})
	t.Run("blocked retry with gated sync in inbox drains incomplete without lifting block", func(t *testing.T) {
		e := newReviewEnv(t, reviewEnvOpts{})
		const did = "did:plc:blockedsyncinbox"
		e.state.BlockChainPromotion(atmos.DID(did))
		handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
			DID: did, Rev: "3mmoojp7vgo2g", Source: "failed_repo_retry", Reason: "repository_retry",
			UnblockChain: false,
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "old", Payload: []byte(`{"old":true}`)})
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		marker, err := syncMarkerPayloadForTest(did, "3mmoojp7vgo2h")
		require.NoError(t, err)
		root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("sync-root"))
		handled, err = e.coord.InterceptResync(t.Context(), ResyncRequest{
			DID: did, Rev: "3mmoojp7vgo2h", EnvelopePayload: marker, WitnessedAt: 5000,
			Source: "live", Reason: "sync_event", ChainDataCID: root.String(), UnblockChain: true,
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "new", Payload: []byte(`{"new":true}`)})
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		e.startWorker(t)
		waitPhase(t, e.coord, did, PhaseIncomplete)
		status := e.coord.Status()
		require.Equal(t, "chain_blocked", status[0].FailureCode)
		require.True(t, e.state.IsChainPromotionBlocked(atmos.DID(did)), "failed drain must never lift a promotion block without chain advancement")
		require.EqualValues(t, 1, e.writer.NextSeq(), "blocked failed retry must not publish rows")
	})
	t.Run("gated valid sync unblocks only after durable chain advancement", func(t *testing.T) {
		e := newReviewEnv(t, reviewEnvOpts{})
		const did = "did:plc:blockedsync"
		handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
			DID: did, Rev: "3mmoojp7vgo2g", Source: "failed_repo_retry", Reason: "repository_retry",
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "old", Payload: []byte(`{"old":true}`)})
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		marker, err := syncMarkerPayloadForTest(did, "3mmoojp7vgo2h")
		require.NoError(t, err)
		root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("sync-root"))
		handled, err = e.coord.InterceptResync(t.Context(), ResyncRequest{
			DID: did, Rev: "3mmoojp7vgo2h", EnvelopePayload: marker, WitnessedAt: 5000,
			Source: "live", Reason: "sync_event", ChainDataCID: root.String(), UnblockChain: true,
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "new", Payload: []byte(`{"new":true}`)})
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		// Simulate the repair rows already published while the gated valid
		// sync drains with a promotion block present.
		e.state.BlockChainPromotion(atmos.DID(did))
		e.coord.mu.Lock()
		job := e.coord.jobs[did]
		job.Phase = PhaseDraining
		job.UpdatedAt = e.coord.now()
		require.NoError(t, e.coord.putJobLocked(job))
		e.coord.broadcastLocked(did)
		e.coord.mu.Unlock()
		e.startWorker(t)
		waitPhase(t, e.coord, did, PhaseComplete)
		require.False(t, e.state.IsChainPromotionBlocked(atmos.DID(did)))
		chain, err := syncstate.New(e.store).LoadChain(t.Context(), atmos.DID(did))
		require.NoError(t, err)
		require.NotNil(t, chain)
		require.Equal(t, "3mmoojp7vgo2h", chain.Rev)
		require.True(t, chain.Data.Equal(root))
	})
}

func TestRepairMarkerPreservesWitnessedAtAndNoopDoesNotPublish(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:witnessedmarker"
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 987654321)
	e.startWorker(t)
	waitPhase(t, e.coord, did, PhaseComplete)
	require.NoError(t, e.writer.Flush(t.Context()))
	entries, _, ok, _ := e.writer.ReadLog().ReadFrom(1, 20)
	require.True(t, ok)
	var marker segment.Event
	for _, entry := range entries {
		if ev := entry.Event(); ev.DID == did && ev.Kind == segment.KindSync {
			marker = *ev
		}
	}
	require.NotZero(t, marker.Seq)
	require.Equal(t, int64(987654321), marker.WitnessedAt)
}

func TestOversizedInboxRecordQuarantinesExplicitly(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{mutateWriter: func(c *ingest.Config) { c.MaxEventsPerBlock = 2 }})
	const did = "did:plc:oversizedinbox"
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 10, Kind: "commit", Rev: "3mmoojp7vgo2h", WitnessedAt: 1000,
		Rows: []segment.Event{
			{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "a", Payload: []byte(`{"a":true}`)},
			{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "b", Payload: []byte(`{"b":true}`)},
			{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "c", Payload: []byte(`{"c":true}`)},
		},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	e.startWorker(t)
	waitPhase(t, e.coord, did, PhaseIncomplete)
	status := e.coord.Status()
	require.Len(t, status, 1)
	require.Equal(t, "inbox_oversized", status[0].FailureCode)
	remaining, err := e.coord.nextInboxRecord(did)
	require.NoError(t, err)
	require.Nil(t, remaining)
	require.False(t, e.coord.IsGated(did))
}

func TestRecoverTerminalOrphanInboxAndStaleCounters(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:orphaninbox"
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 10, Kind: "commit", Rev: "3mmoojp7vgo2h", WitnessedAt: 1000,
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "orphan", Payload: []byte(`{"orphan":true}`)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	e.coord.mu.Lock()
	job := e.coord.jobs[did]
	job.Phase = PhaseComplete
	job.CompletedAt = e.coord.now()
	job.InboxRows = 99
	job.InboxBytes = 999999
	job.StageBytes = 777
	require.NoError(t, e.coord.putJobLocked(job))
	e.coord.mu.Unlock()
	reopened, err := Open(Config{
		Store: e.store, DataDir: e.coord.cfg.DataDir, Policy: e.policy,
		Writer:      func() *ingest.Writer { return e.writer },
		Attribution: e.history, StreamID: "stream", SyncStateStore: e.state,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Workers: 1,
	})
	require.NoError(t, err)
	status := reopened.Status()
	require.Len(t, status, 1)
	require.Equal(t, PhaseDraining, status[0].Phase, "terminal job with orphan inbox must reopen gate to drain")
	require.Equal(t, 1, status[0].InboxRows)
	require.NotEqual(t, 99, status[0].InboxRows)
	// StageBytes recomputed from the existing stage blob.
	require.NotEqual(t, int64(777), status[0].StageBytes)
	require.Greater(t, status[0].StageBytes, int64(0))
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
	var found bool
	for _, entry := range entries {
		if ev := entry.Event(); ev.DID == did && ev.Kind.IsMaterialization() && ev.Rkey == "orphan" {
			found = true
		}
	}
	require.True(t, found, "orphaned inbox record must drain after recovery")
}

func TestDrainCompletionRaceWithInboxEnqueueLeavesNoOrphan(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{run: true})
	const did = "did:plc:drainrace"
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
	var wg sync.WaitGroup
	var accepted []string
	var mu sync.Mutex
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rkey := "race" + string(rune('a'+i%26)) + string(rune('0'+i/26))
			outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
				DID: did, Seq: int64(100 + i), Kind: "commit", Rev: "3mmoojp7vgo2h", WitnessedAt: 1000,
				Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: rkey, Payload: []byte(`{"r":true}`)}},
			})
			require.NoError(t, err)
			if outcome == InboxEnqueued {
				mu.Lock()
				accepted = append(accepted, rkey)
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	waitPhase(t, e.coord, did, PhaseComplete)
	remaining, err := e.coord.nextInboxRecord(did)
	require.NoError(t, err)
	require.Nil(t, remaining)
	require.NoError(t, e.writer.Flush(t.Context()))
	entries, _, ok, _ := e.writer.ReadLog().ReadFrom(1, 100)
	require.True(t, ok)
	seen := map[string]bool{}
	for _, entry := range entries {
		if ev := entry.Event(); ev.DID == did && ev.Kind.IsMaterialization() {
			seen[ev.Rkey] = true
		}
	}
	for _, rkey := range accepted {
		require.True(t, seen[rkey], "accepted inbox record %s must drain before terminal completion", rkey)
	}
}

func TestBroadcastAcrossDIDsNeverDoubleClosesWatcher(t *testing.T) {
	c := &Coordinator{cfg: Config{Metrics: &Metrics{}}, now: time.Now, watchers: map[*watchEntry]struct{}{}}
	c.mu.Lock()
	chA := c.watchLocked("did:plc:watchA")
	chB := c.watchLocked("did:plc:watchB")
	c.mu.Unlock()
	c.mu.Lock()
	c.broadcastLocked("did:plc:watchB")
	c.mu.Unlock()
	for _, ch := range []chan struct{}{chA, chB} {
		select {
		case <-ch:
		default:
			t.Fatal("watcher was not closed by broadcast")
		}
	}
	// A later broadcast for another DID must not close the already-closed
	// channel a second time.
	c.mu.Lock()
	c.broadcastLocked("did:plc:watchA")
	c.mu.Unlock()
}

func TestTryEnqueueSingleOversizedEventSkipsAndBooksNote(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
		c.MaxInboxRows = 1
		c.MaxInboxBytes = 100
	}})
	const did = "did:plc:oversizedeventskip"
	const skipRev = "3mmoojp7vgo2h"
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
	done := make(chan struct {
		outcome InboxEnqueueOutcome
		err     error
	}, 1)
	go func() {
		outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
			DID: did, Seq: 10, Kind: "commit", Rev: skipRev, WitnessedAt: 1000,
			Rows: []segment.Event{
				{Kind: segment.KindCreate, DID: did, Rev: skipRev, Collection: "app.bsky.feed.post", Rkey: "a", Payload: []byte(`{"pad":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`)},
				{Kind: segment.KindCreate, DID: did, Rev: skipRev, Collection: "app.bsky.feed.post", Rkey: "b", Payload: []byte(`{"pad":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}`)},
			},
		})
		done <- struct {
			outcome InboxEnqueueOutcome
			err     error
		}{outcome, err}
	}()
	select {
	case res := <-done:
		require.NoError(t, res.err)
		require.Equal(t, InboxSkippedCommit, res.outcome)
	case <-time.After(2 * time.Second):
		t.Fatal("oversized enqueue blocked instead of skipping")
	}
	note, ok := e.coord.Need(did)
	require.True(t, ok)
	require.Equal(t, skipRev, note.RequiredRev)
	require.Equal(t, skipRev, e.coord.Status()[0].SkippedRev)
	e.startWorker(t)
	waitPhase(t, e.coord, did, PhaseComplete)
	_, ok = e.coord.Need(did)
	require.True(t, ok)
}

func TestDrainWaitWakesOnInboxWriterRelease(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:writerrelease"
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
	e.coord.mu.Lock()
	job := e.coord.jobs[did]
	job.Phase = PhaseDraining
	job.UpdatedAt = e.coord.now()
	require.NoError(t, e.coord.putJobLocked(job))
	e.coord.inboxWriters[did] = 1
	e.coord.mu.Unlock()
	e.startWorker(t)
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, PhaseDraining, e.coord.Status()[0].Phase, "worker must wait for in-flight inbox writer")
	e.coord.mu.Lock()
	e.coord.releaseInboxWriterLocked(did)
	e.coord.mu.Unlock()
	waitPhase(t, e.coord, did, PhaseComplete)
}

func TestStageBudgetWaitWakesOnRelease(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
		c.MaxStageBytes = 200
	}})
	const did1 = "did:plc:stagebudget1"
	const did2 = "did:plc:stagebudget2"
	stageTestResync(t, e.coord, did1, "3mmoojp7vgo2g", 1, 111)
	done := make(chan struct {
		ok  bool
		err error
	}, 1)
	go func() {
		marker, _ := syncMarkerPayloadForTest(did2, "3mmoojp7vgo2g")
		ok, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
			DID: did2, Rev: "3mmoojp7vgo2g", EnvelopePayload: marker, WitnessedAt: 111,
			Source: "test", Reason: "async_resync", UnblockChain: true,
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				return emit(segment.Event{Kind: segment.KindCreateResync, DID: did2, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "r", Payload: []byte(`{"r":true}`)})
			},
		})
		done <- struct {
			ok  bool
			err error
		}{ok, err}
	}()
	select {
	case res := <-done:
		t.Fatalf("second stage bypassed exhausted stage budget: %+v", res)
	case <-time.After(100 * time.Millisecond):
	}
	e.startWorker(t)
	select {
	case res := <-done:
		require.NoError(t, res.err)
		require.True(t, res.ok)
	case <-time.After(5 * time.Second):
		t.Fatal("stage budget waiter did not wake after first job finished")
	}
	waitPhase(t, e.coord, did1, PhaseComplete)
	waitPhase(t, e.coord, did2, PhaseComplete)
}

func TestDrainingJobCountsTowardMaxActiveJobs(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewMetrics(reg)
	e := newReviewEnv(t, reviewEnvOpts{mutateConfig: func(c *Config) {
		c.MaxActiveJobs = 1
		c.Metrics = metrics
	}})
	const did1 = "did:plc:drainingcap1"
	const did2 = "did:plc:drainingcap2"
	stageTestResync(t, e.coord, did1, "3mmoojp7vgo2g", 1, 111)
	e.coord.mu.Lock()
	job := e.coord.jobs[did1]
	job.Phase = PhaseDraining
	job.UpdatedAt = e.coord.now()
	require.NoError(t, e.coord.putJobLocked(job))
	e.coord.mu.Unlock()
	done := make(chan struct {
		ok  bool
		err error
	}, 1)
	go func() {
		marker, _ := syncMarkerPayloadForTest(did2, "3mmoojp7vgo2g")
		ok, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
			DID: did2, Rev: "3mmoojp7vgo2g", EnvelopePayload: marker, WitnessedAt: 111,
			Source: "test", Reason: "async_resync", UnblockChain: true,
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				return emit(segment.Event{Kind: segment.KindCreateResync, DID: did2, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "r", Payload: []byte(`{"r":true}`)})
			},
		})
		done <- struct {
			ok  bool
			err error
		}{ok, err}
	}()
	select {
	case res := <-done:
		t.Fatalf("new repair bypassed draining max-active cap: %+v", res)
	case <-time.After(100 * time.Millisecond):
	}
	require.GreaterOrEqual(t, testutil.ToFloat64(metrics.BackpressureEvents), 1.0)
	e.coord.mu.Lock()
	job = e.coord.jobs[did1]
	job.Phase = PhaseComplete
	job.CompletedAt = e.coord.now()
	require.NoError(t, e.coord.putJobLocked(job))
	e.coord.broadcastLocked(did1)
	e.coord.mu.Unlock()
	e.startWorker(t)
	select {
	case res := <-done:
		require.NoError(t, res.err)
		require.True(t, res.ok)
	case <-time.After(5 * time.Second):
		t.Fatal("new repair did not proceed after draining job terminalized")
	}
	waitPhase(t, e.coord, did2, PhaseComplete)
}

func TestMarkIncompleteClearsStageCounters(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:stagecounters"
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
	require.Greater(t, e.coord.Status()[0].StageBytes, int64(0))
	e.coord.mu.Lock()
	job := e.coord.jobs[did]
	e.coord.markBecameIncompleteLocked(job, "stage_corrupt", "test")
	e.coord.mu.Unlock()
	require.Zero(t, e.coord.Status()[0].StageBytes)
	job = e.coord.jobs[did]
	require.Empty(t, job.StagePath)
	require.Empty(t, job.StageSHA256)
}

func TestRecoverDeletesInboxRecordsWithoutJob(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:orphanrecord"
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 10, Kind: "commit", Rev: "3mmoojp7vgo2h", WitnessedAt: 1000,
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "orphan", Payload: []byte(`{"orphan":true}`)}},
	})
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	rec, err := e.coord.nextInboxRecord(did)
	require.NoError(t, err)
	require.NotNil(t, rec)
	blobPath := e.coord.absPath(rec.BlobPath)
	require.NoError(t, e.store.Delete(jobKey(did), store.SyncWrites))
	reopened, err := Open(Config{
		Store: e.store, DataDir: e.coord.cfg.DataDir, Policy: e.policy,
		Writer:      func() *ingest.Writer { return e.writer },
		Attribution: e.history, StreamID: "stream", SyncStateStore: e.state,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Workers: 1,
	})
	require.NoError(t, err)
	remaining, err := reopened.nextInboxRecord(did)
	require.NoError(t, err)
	require.Nil(t, remaining)
	require.Empty(t, reopened.Status())
	require.False(t, fileExists(e.coord.fs, blobPath), "orphan inbox blob must be removed")
}

func TestOldInboxRecordingWithoutCollectionsUsesCurrentPolicy(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:oldinboxrecord"
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
	marker, err := syncMarkerPayloadForTest(did, "3mmoojp7vgo2h")
	require.NoError(t, err)
	root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("legacy-sync-root"))
	handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
		DID: did, Rev: "3mmoojp7vgo2h", EnvelopePayload: marker, WitnessedAt: 2000,
		Source: "live", Reason: "sync_event", ChainDataCID: root.String(), UnblockChain: true,
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "legacy", Payload: []byte(`{"legacy":true}`)})
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
	rec, err := e.coord.nextInboxRecord(did)
	require.NoError(t, err)
	require.NotNil(t, rec)
	rec.Collections = nil
	rec.PolicyRevision = 0
	b, err := encodeInbox(rec)
	require.NoError(t, err)
	require.NoError(t, e.store.Set(inboxKey(did, rec.Seq), b, store.SyncWrites))
	e.coord.mu.Lock()
	job := e.coord.jobs[did]
	job.Phase = PhaseDraining
	job.UpdatedAt = e.coord.now()
	require.NoError(t, e.coord.putJobLocked(job))
	e.coord.broadcastLocked(did)
	e.coord.mu.Unlock()
	e.startWorker(t)
	waitPhase(t, e.coord, did, PhaseComplete)
}

func TestInboxSyncCrashRetryAdvancesChainWithoutDuplication(t *testing.T) {
	fault := &armedFault{prefix: []byte(inboxKeyPrefix), op: store.WriteOpBatchCommit}
	e := newReviewEnv(t, reviewEnvOpts{storeOpts: []store.Option{store.WithFaultInjector(fault)}})
	const did = "did:plc:syncinboxcrash"
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
	marker, err := syncMarkerPayloadForTest(did, "3mmoojp7vgo2h")
	require.NoError(t, err)
	root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("sync-crash-root"))
	handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
		DID: did, Rev: "3mmoojp7vgo2h", EnvelopePayload: marker, WitnessedAt: 2000,
		Source: "live", Reason: "sync_event", ChainDataCID: root.String(), UnblockChain: true,
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "syncrow", Payload: []byte(`{"syncrow":true}`)})
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
	fault.Arm(errors.New("injected sync drain commit failure"))
	e.startWorker(t)
	waitPhaseAllowingRetries(t, e.coord, did, PhaseComplete)
	require.True(t, fault.fired.Load())
	require.NoError(t, e.writer.Flush(t.Context()))
	entries, _, ok, _ := e.writer.ReadLog().ReadFrom(1, 50)
	require.True(t, ok)
	counts := map[string]int{}
	markersByRev := map[string]int{}
	for _, entry := range entries {
		ev := entry.Event()
		if ev.DID != did {
			continue
		}
		if ev.Kind.IsMaterialization() {
			counts[ev.Rkey]++
		}
		if ev.Kind == segment.KindSync {
			markersByRev[ev.Rev]++
		}
	}
	require.Equal(t, 1, counts["syncrow"], "sync crash retry must not duplicate rows")
	require.Equal(t, 1, markersByRev["3mmoojp7vgo2g"], "initial resync marker must appear once")
	require.Equal(t, 1, markersByRev["3mmoojp7vgo2h"], "gated sync crash retry must not duplicate marker")
	chain, err := syncstate.New(e.store).LoadChain(t.Context(), atmos.DID(did))
	require.NoError(t, err)
	require.NotNil(t, chain)
	require.Equal(t, "3mmoojp7vgo2h", chain.Rev)
	require.True(t, chain.Data.Equal(root))
}

func TestBeginExternalGateDoesNotMissFastActiveCompletion(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{run: true})
	for i := 0; i < 8; i++ {
		did := "did:plc:fastgate" + string(rune('a'+i))
		marker, err := syncMarkerPayloadForTest(did, "3mmoojp7vgo2g")
		require.NoError(t, err)
		handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
			DID: did, Rev: "3mmoojp7vgo2g", EnvelopePayload: marker, WitnessedAt: 111,
			Source: "live", Reason: "async_resync", UnblockChain: true,
			Iterate: func(_ []string, emit func(segment.Event) error) error {
				return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "r", Payload: []byte(`{"r":true}`)})
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		gen, err := e.coord.BeginExternalGate(ctx, did, "3mmoojp7vgo2h", "pds_job")
		cancel()
		require.NoError(t, err)
		require.NotZero(t, gen)
		require.NoError(t, e.coord.FinishExternalGate(t.Context(), did, gen, true))
	}
}

func concurrentGatedResync(t *testing.T, e *testEnv, did string, i int) error {
	t.Helper()
	marker, _ := syncMarkerPayloadForTest(did, "3mmoojp7vgo2h")
	ok, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
		DID: did, Rev: "3mmoojp7vgo2h", EnvelopePayload: marker, WitnessedAt: int64(2000 + i),
		Source: "live", Reason: "sync_event", UnblockChain: true,
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "sync" + string(rune('a'+i)), Payload: []byte(`{"sync":true}`)})
		},
	})
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("gated resync not handled")
	}
	return nil
}

func concurrentLiveEnqueue(t *testing.T, e *testEnv, did string, i int) error {
	t.Helper()
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: int64(100 + i), Kind: "commit", Rev: "3mmoojp7vgo2h", WitnessedAt: int64(3000 + i),
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "live" + string(rune('a'+i)), Payload: []byte(`{"live":true}`)}},
	})
	if err != nil {
		return err
	}
	if outcome != InboxEnqueued {
		return errors.New("live enqueue rejected while gate active")
	}
	return nil
}

func verifySerializedInbox(t *testing.T, e *testEnv, wantCount int) {
	t.Helper()
	it, err := e.store.NewIter(nil)
	require.NoError(t, err)
	defer func() { _ = it.Close() }()
	seen := map[int64]bool{}
	count := 0
	for it.First(); it.Valid(); it.Next() {
		if len(it.Key()) >= len(inboxKeyPrefix) && string(it.Key()[:len(inboxKeyPrefix)]) == inboxKeyPrefix {
			rec, err := decodeInbox(append([]byte(nil), it.Value()...))
			require.NoError(t, err)
			require.False(t, seen[rec.Seq])
			seen[rec.Seq] = true
			count++
			if rec.BlobPath != "" {
				_, info, err := readBlob(e.coord.fs, e.coord.absPath(rec.BlobPath), rec.BlobSHA256, 1<<20)
				require.NoError(t, err)
				require.Equal(t, rec.RowCount, info.Rows)
			}
		}
	}
	require.Equal(t, wantCount, count)
}

func TestConcurrentResyncInboxAndLiveEnqueueSerialize(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:mixedenqueue"
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			if err := concurrentGatedResync(t, e, did, i); err != nil {
				errs <- err
			}
		}(i)
		go func(i int) {
			defer wg.Done()
			if err := concurrentLiveEnqueue(t, e, did, i); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	// All records must have distinct sequence keys and valid blobs.
	if outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
		DID: did, Seq: 999, Kind: "commit", Rev: "3mmoojp7vgo2h",
		Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "sentinel", Payload: []byte(`{"sentinel":true}`)}},
	}); err != nil || outcome != InboxEnqueued {
		t.Fatalf("sentinel enqueue failed: outcome=%v err=%v", outcome, err)
	}
	verifySerializedInbox(t, e, 9)
	e.startWorker(t)
	waitPhase(t, e.coord, did, PhaseComplete)
}

func TestPublishFailureWithInboxDoesNotCompleteViaDrain(t *testing.T) {
	t.Run("transient publish failure retries then publishes before drain", func(t *testing.T) {
		fault := &armedFault{prefix: []byte("hypercerts/snapshot/"), op: store.WriteOpBatchCommit}
		e := newReviewEnv(t, reviewEnvOpts{storeOpts: []store.Option{store.WithFaultInjector(fault)}})
		const did = "did:plc:publishfailretry"
		stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
		outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
			DID: did, Seq: 10, Kind: "commit", Rev: "3mmoojp7vgo2h", WitnessedAt: 1000,
			Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "afterpublish", Payload: []byte(`{"afterpublish":true}`)}},
		})
		require.NoError(t, err)
		require.Equal(t, InboxEnqueued, outcome)
		fault.Arm(errors.New("injected publish boundary failure"))
		e.startWorker(t)
		waitPhaseAllowingRetries(t, e.coord, did, PhaseComplete)
		require.True(t, fault.fired.Load())
		reached, err := e.writer.SnapshotBoundaryReached(did, "3mmoojp7vgo2g", []string{"app.bsky.feed.post"})
		require.NoError(t, err)
		require.True(t, reached, "retry must durably publish the snapshot boundary")
		status := e.coord.Status()
		require.Equal(t, PhaseComplete, status[0].Phase)
		require.GreaterOrEqual(t, e.coord.jobs[did].Attempts, 1)
		require.NoError(t, e.writer.Flush(t.Context()))
		entries, _, ok, _ := e.writer.ReadLog().ReadFrom(1, 50)
		require.True(t, ok)
		var markers, inboxRows int
		for _, entry := range entries {
			ev := entry.Event()
			if ev.DID != did {
				continue
			}
			if ev.Kind == segment.KindSync {
				markers++
			}
			if ev.Kind.IsMaterialization() && ev.Rkey == "afterpublish" {
				inboxRows++
			}
		}
		require.Equal(t, 1, markers)
		require.Equal(t, 1, inboxRows)
	})
	t.Run("persistent publish failure ends incomplete with stage intact", func(t *testing.T) {
		fault := &armedFault{prefix: []byte("hypercerts/snapshot/"), op: store.WriteOpBatchCommit}
		e := newReviewEnv(t, reviewEnvOpts{storeOpts: []store.Option{store.WithFaultInjector(fault)}})
		const did = "did:plc:publishfailpermanent"
		stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
		outcome, err := e.coord.TryEnqueueInbox(t.Context(), InboxInput{
			DID: did, Seq: 10, Kind: "commit", Rev: "3mmoojp7vgo2h", WitnessedAt: 1000,
			Rows: []segment.Event{{Kind: segment.KindCreate, DID: did, Rev: "3mmoojp7vgo2h", Collection: "app.bsky.feed.post", Rkey: "never", Payload: []byte(`{"never":true}`)}},
		})
		require.NoError(t, err)
		require.Equal(t, InboxEnqueued, outcome)
		stagePath := e.coord.jobs[did].StagePath
		fault.ArmPersistent(errors.New("injected persistent publish failure"))
		e.startWorker(t)
		waitPhaseAllowingRetries(t, e.coord, did, PhaseIncomplete)
		status := e.coord.Status()
		require.Equal(t, "publish_failed", status[0].FailureCode)
		require.NotEqual(t, "worker_error", status[0].FailureCode)
		require.Zero(t, status[0].InboxRows)
		require.NotEmpty(t, e.coord.jobs[did].StagePath, "stage must remain intact for operator recovery")
		require.Equal(t, stagePath, e.coord.jobs[did].StagePath)
		require.True(t, fileExists(e.coord.fs, e.coord.absPath(stagePath)))
		reached, err := e.writer.SnapshotBoundaryReached(did, "3mmoojp7vgo2g", []string{"app.bsky.feed.post"})
		require.NoError(t, err)
		require.False(t, reached, "failed publish must not commit a snapshot boundary")
		remaining, err := e.coord.nextInboxRecord(did)
		require.NoError(t, err)
		require.Nil(t, remaining, "unpublished terminal job inbox must be discarded explicitly")
	})
}

func TestGatedSyncChainDataFallbackFromState(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:gatedsyncfallback"
	// Stage an existing repair job to create the per-DID gate.
	handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
		DID: did, Rev: "3mmoojp7vgo2g", Source: "failed_repo_retry", Reason: "repository_retry",
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "old", Payload: []byte(`{"old":true}`)})
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
	const liveRev = "3mmoojp7vgo2h"
	root := cbor.ComputeCID(cbor.CodecDagCBOR, []byte("gated-sync-root"))
	e.state.BlockChainPromotion(atmos.DID(did))
	require.NoError(t, e.state.SaveChain(t.Context(), atmos.DID(did), atmossync.ChainState{Rev: liveRev, Data: root}))
	marker, err := syncMarkerPayloadForTest(did, liveRev)
	require.NoError(t, err)
	// Deliberately omit ChainDataCID: enqueueResyncInbox must capture it from
	// the shared verifier state like the new-job staging path does.
	handled, err = e.coord.InterceptResync(t.Context(), ResyncRequest{
		DID: did, Rev: liveRev, EnvelopePayload: marker, WitnessedAt: 2000,
		Source: "live", Reason: "sync_event", UnblockChain: true,
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: liveRev, Collection: "app.bsky.feed.post", Rkey: "new", Payload: []byte(`{"new":true}`)})
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
	// Move the already-gated job to drain so the gated sync is applied with
	// chain promotion blocked and needs the captured fallback data.
	e.coord.mu.Lock()
	job := e.coord.jobs[did]
	job.Phase = PhaseDraining
	job.Published = true
	job.UpdatedAt = e.coord.now()
	require.NoError(t, e.coord.putJobLocked(job))
	e.coord.broadcastLocked(did)
	e.coord.mu.Unlock()
	e.startWorker(t)
	waitPhase(t, e.coord, did, PhaseComplete)
	require.False(t, e.state.IsChainPromotionBlocked(atmos.DID(did)))
	chain, err := syncstate.New(e.store).LoadChain(t.Context(), atmos.DID(did))
	require.NoError(t, err)
	require.NotNil(t, chain)
	require.Equal(t, liveRev, chain.Rev)
	require.True(t, chain.Data.Equal(root))
}

func TestInboxEnqueueOutcomeDistinguishesDuplicateAndGateClosed(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:enqueueoutcomes"
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
	accountEvent := func(seq int64) InboxInput {
		return InboxInput{DID: did, Seq: seq, Kind: "account", WitnessedAt: seq, Rows: []segment.Event{{Kind: segment.KindAccount, DID: did, UpstreamRelayCursor: seq, Payload: accountPayloadForTest(t, did, true)}}}
	}
	outcome, err := e.coord.TryEnqueueInbox(t.Context(), accountEvent(10))
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome)
	outcome, err = e.coord.TryEnqueueInbox(t.Context(), accountEvent(10))
	require.NoError(t, err)
	require.Equal(t, InboxDuplicate, outcome)
	// Close the old gate, then reopen a new generation before the next
	// enqueue. The explicit outcome must not be inferred via IsGated.
	e.coord.mu.Lock()
	job := e.coord.jobs[did]
	job.Phase = PhaseComplete
	job.CompletedAt = e.coord.now()
	require.NoError(t, e.coord.putJobLocked(job))
	e.coord.broadcastLocked(did)
	e.coord.mu.Unlock()
	outcome, err = e.coord.TryEnqueueInbox(t.Context(), accountEvent(11))
	require.NoError(t, err)
	require.Equal(t, InboxGateClosed, outcome)
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2i", 1, 222)
	outcome, err = e.coord.TryEnqueueInbox(t.Context(), accountEvent(11))
	require.NoError(t, err)
	require.Equal(t, InboxEnqueued, outcome, "new generation gate must accept a non-duplicate event")
}

func TestWaitBudgetSignalRechecksFitsPredicateUnderLock(t *testing.T) {
	e := newReviewEnv(t, reviewEnvOpts{})
	const did = "did:plc:waitpredicate"
	stageTestResync(t, e.coord, did, "3mmoojp7vgo2g", 1, 111)
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := e.coord.waitBudgetSignal(ctx, did, func(*Job) bool { return true })
	require.NoError(t, err, "already-fitting budget must return immediately")
	require.Less(t, time.Since(start), 100*time.Millisecond)
}

type blockingPublishSelector struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *blockingPublishSelector) SelectBlocksForDID(ctx context.Context, _ string) ([]ingest.SnapshotBlockSelection, error) {
	s.once.Do(func() { close(s.started) })
	select {
	case <-s.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return nil, ingest.ErrSnapshotSelectorUnavailable
}
func (s *blockingPublishSelector) ActiveSegmentPaths(context.Context) ([]string, error) {
	return nil, nil
}

func TestNonAdvancingPublishDoesNotClearIndependentlySetPromotionBlock(t *testing.T) {
	sel := &blockingPublishSelector{started: make(chan struct{}), release: make(chan struct{})}
	e := newReviewEnv(t, reviewEnvOpts{mutateWriter: func(c *ingest.Config) { c.SnapshotSelector = sel }})
	const did = "did:plc:noadvanceunblock"
	marker, err := syncMarkerPayloadForTest(did, "3mmoojp7vgo2g")
	require.NoError(t, err)
	handled, err := e.coord.InterceptResync(t.Context(), ResyncRequest{
		DID: did, Rev: "3mmoojp7vgo2g", EnvelopePayload: marker, WitnessedAt: 111,
		Source: "live", Reason: "async_resync", UnblockChain: true,
		Iterate: func(_ []string, emit func(segment.Event) error) error {
			return emit(segment.Event{Kind: segment.KindCreateResync, DID: did, Rev: "3mmoojp7vgo2g", Collection: "app.bsky.feed.post", Rkey: "r", Payload: []byte(`{"r":true}`)})
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
	e.startWorker(t)
	select {
	case <-sel.started:
	case <-time.After(2 * time.Second):
		t.Fatal("publish prepare did not start")
	}
	e.state.BlockChainPromotion(atmos.DID(did))
	close(sel.release)
	waitPhase(t, e.coord, did, PhaseComplete)
	require.True(t, e.state.IsChainPromotionBlocked(atmos.DID(did)),
		"non-advancing publish must not clear an independently set promotion block")
}
