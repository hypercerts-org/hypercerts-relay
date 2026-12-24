package ingest

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/jcalabro/atmos"
)

const reconcileBenchCollection = "org.hypercerts.claim.activity"

// delayedActiveSelector simulates a manifest/selector-backed slow scan and
// reports the captured active segment so both pre-two-phase and current
// implementations scan the active rows they are expected to inspect.
type delayedActiveSelector struct {
	delay      time.Duration
	activePath string
}

func (s *delayedActiveSelector) ActiveSegmentPaths(ctx context.Context) ([]string, error) {
	return []string{s.activePath}, nil
}

func (s *delayedActiveSelector) SelectBlocksForDID(ctx context.Context, _ string) ([]SnapshotBlockSelection, error) {
	if s.delay > 0 {
		timer := time.NewTimer(s.delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return nil, nil
}

func recordMax(dst *atomic.Int64, value int64) {
	for {
		current := dst.Load()
		if value <= current || dst.CompareAndSwap(current, value) {
			return
		}
	}
}

// BenchmarkWriterReconcileSnapshotConcurrentLive measures reconcile wall time
// and the wait/lock-hold stall a concurrent live append or DrainDurability sees.
// live-append/drain samples record the time spent waiting for writer locks plus
// the lock hold itself (the observed ingestion stall).
// The delayed selector models a slow archive scan so the benchmark captures the
// lock ownership shift (older implementations hold writer locks across the
// scan; the two-phase path scans off-lock and commits briefly).
type reconcileBenchLive struct {
	stop        chan struct{}
	wg          sync.WaitGroup
	appends     atomic.Int64
	drains      atomic.Int64
	appendTotal atomic.Int64
	maxAppend   atomic.Int64
	maxDrain    atomic.Int64
}

func openReconcileBenchWriter(b *testing.B, scanWait time.Duration) (*Writer, []byte) {
	b.Helper()
	fs := vfs.NewMem()
	st, err := store.Open("/meta", nil, store.WithFS(fs))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = st.Close() })
	policy, err := selection.Open(st, []string{reconcileBenchCollection})
	if err != nil {
		b.Fatal(err)
	}
	selector := &delayedActiveSelector{delay: scanWait}
	w, err := Open(Config{
		SegmentsDir:           "/segments",
		FS:                    fs,
		Store:                 st,
		CollectionPolicy:      policy,
		SnapshotSelector:      selector,
		Logger:                slog.New(slog.NewTextHandler(io.Discard, nil)),
		MaxSegmentBytes:       1 << 30,
		MaxEventsPerBlock:     4096,
		ReadLogRetentionBytes: 1 << 20,
	})
	if err != nil {
		b.Fatal(err)
	}
	selector.activePath = filepath.Join(w.SegmentsDir(), SegmentFilename(w.ActiveIndex()))
	b.Cleanup(func() { _ = w.Close() })
	return w, []byte(`{"$type":"org.hypercerts.claim.activity","title":"bench"}`)
}

func seedReconcileBenchRows(b *testing.B, w *Writer, payload []byte) {
	b.Helper()
	batch := make([]segment.Event, 0, 4096)
	for row := range 8192 {
		rev := fmt.Sprintf("benchrev%07d", row)
		batch = append(batch, segment.Event{
			Kind: segment.KindCreate, DID: fmt.Sprintf("did:plc:bench%011d", row%1024),
			Collection: reconcileBenchCollection, Rkey: rev, Rev: rev, Payload: payload,
		})
		if len(batch) == cap(batch) {
			if err := w.AppendBatch(context.Background(), batch); err != nil {
				b.Fatal(err)
			}
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		if err := w.AppendBatch(context.Background(), batch); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Flush(context.Background()); err != nil {
		b.Fatal(err)
	}
}

func startReconcileBenchLiveWriter(b *testing.B, w *Writer, payload []byte) *reconcileBenchLive {
	live := &reconcileBenchLive{stop: make(chan struct{})}
	live.wg.Add(1)
	go func() { live.run(b, w, payload) }()
	return live
}

func (l *reconcileBenchLive) run(b *testing.B, w *Writer, payload []byte) {
	defer l.wg.Done()
	clock := atmos.NewTIDClock(3)
	seq := 0
	for {
		select {
		case <-l.stop:
			return
		default:
		}
		ev := segment.Event{
			Kind: segment.KindCreate, DID: "did:plc:livelanebench",
			Collection: reconcileBenchCollection, Rkey: fmt.Sprintf("live%d", seq),
			Rev: clock.Next().String(), Payload: payload,
		}
		start := time.Now()
		if appendErr := w.Append(context.Background(), &ev); appendErr != nil {
			b.Error(appendErr)
			return
		}
		elapsed := time.Since(start).Nanoseconds()
		l.appendTotal.Add(elapsed)
		l.appends.Add(1)
		recordMax(&l.maxAppend, elapsed)
		seq++
		time.Sleep(200 * time.Microsecond)
		if seq%16 == 0 {
			start = time.Now()
			if drainErr := w.DrainDurability(context.Background()); drainErr != nil {
				b.Error(drainErr)
				return
			}
			recordMax(&l.maxDrain, time.Since(start).Nanoseconds())
			l.drains.Add(1)
		}
	}
}

func (l *reconcileBenchLive) stopAndWait() {
	close(l.stop)
	l.wg.Wait()
}

func BenchmarkWriterReconcileSnapshotConcurrentLive(b *testing.B) {
	for _, shape := range []struct {
		name     string
		scanWait time.Duration
	}{
		{name: "fast-scan", scanWait: 0},
		{name: "slow-scan-2ms", scanWait: 2 * time.Millisecond},
	} {
		b.Run(shape.name, func(b *testing.B) {
			w, payload := openReconcileBenchWriter(b, shape.scanWait)
			seedReconcileBenchRows(b, w, payload)
			live := startReconcileBenchLiveWriter(b, w, payload)

			const did = "did:plc:reconcilebench000000000"
			clock := atmos.NewTIDClock(2)
			var reconcileTotal, maxReconcile int64
			b.ResetTimer()
			for range b.N {
				rev := clock.Next().String()
				snapshot := Snapshot{
					DID: did, Rev: rev, Collections: []string{reconcileBenchCollection},
					Records: []segment.Event{{
						Kind: segment.KindCreateResync, DID: did, Rev: rev,
						Collection: reconcileBenchCollection, Rkey: "self", Payload: payload,
					}},
				}
				start := time.Now()
				if err := w.ReconcileSnapshot(context.Background(), snapshot); err != nil {
					b.Fatal(err)
				}
				elapsed := time.Since(start).Nanoseconds()
				reconcileTotal += elapsed
				if elapsed > maxReconcile {
					maxReconcile = elapsed
				}
			}
			b.StopTimer()
			live.stopAndWait()

			appends := live.appends.Load()
			if appends > 0 {
				b.ReportMetric(float64(live.appendTotal.Load())/float64(appends), "lock-wait-hold-avg-ns")
			}
			b.ReportMetric(float64(live.maxAppend.Load()), "lock-wait-hold-max-ns")
			b.ReportMetric(float64(live.maxDrain.Load()), "drain-lock-wait-hold-max-ns")
			b.ReportMetric(float64(appends)/float64(b.N), "live-appends/op")
			b.ReportMetric(float64(reconcileTotal)/float64(b.N), "reconcile-wall-avg-ns")
			b.ReportMetric(float64(maxReconcile), "reconcile-wall-max-ns")
			_ = live.drains.Load()
		})
	}
}
