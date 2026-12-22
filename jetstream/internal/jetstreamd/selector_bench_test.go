package jetstreamd

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/manifest"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/jcalabro/atmos"
)

const (
	manifestBenchCollection     = "org.hypercerts.claim.activity"
	manifestBenchArchiveRows    = 86_528
	manifestBenchEventsPerBlock = 256
	manifestBenchSegmentBytes   = 32 << 10
	manifestBenchPayloadBytes   = 300
	manifestBenchArchiveDIDs    = 4096
)

// sealedOpenCountingFS counts Open calls for the sealed segment files that
// were resident in the manifest at benchmark start. A direct archive scan
// opens every one of them, while the manifest selector must open none for a
// zero-hit absent DID.
type sealedOpenCountingFS struct {
	vfs.FS
	sealed map[string]struct{}
	opens  atomic.Int64
}

func (f *sealedOpenCountingFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	if _, ok := f.sealed[name]; ok {
		f.opens.Add(1)
	}
	return f.FS.Open(name, opts...)
}

func (f *sealedOpenCountingFS) reset() {
	f.opens.Store(0)
}

func seedManifestBenchArchive(b *testing.B, segmentsDir string, st *store.Store, logger *slog.Logger) {
	b.Helper()
	w, err := ingest.Open(ingest.Config{
		SegmentsDir:       segmentsDir,
		Store:             st,
		Logger:            logger,
		MaxSegmentBytes:   manifestBenchSegmentBytes,
		MaxEventsPerBlock: manifestBenchEventsPerBlock,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}()

	random := rand.New(rand.NewPCG(1, 2))
	payloads := make([]byte, manifestBenchPayloadBytes*manifestBenchArchiveRows)
	for i := range payloads {
		payloads[i] = byte(random.Uint32())
	}
	clock := atmos.NewTIDClock(1)
	batch := make([]segment.Event, 0, manifestBenchEventsPerBlock)
	for row := range manifestBenchArchiveRows {
		rev := clock.Next().String()
		batch = append(batch, segment.Event{
			Kind:       segment.KindCreate,
			DID:        fmt.Sprintf("did:plc:archive%017d", row%manifestBenchArchiveDIDs),
			Collection: manifestBenchCollection,
			Rkey:       rev,
			Rev:        rev,
			Payload:    payloads[row*manifestBenchPayloadBytes : (row+1)*manifestBenchPayloadBytes],
		})
		if len(batch) == cap(batch) || row == manifestBenchArchiveRows-1 {
			if err := w.AppendBatch(context.Background(), batch); err != nil {
				b.Fatal(err)
			}
			batch = batch[:0]
		}
	}
	if err := w.Flush(context.Background()); err != nil {
		b.Fatal(err)
	}
	if err := w.ForceRotate(context.Background()); err != nil {
		b.Fatal(err)
	}
}

func manifestBenchAbsentDID(b *testing.B, m *manifest.Manifest) string {
	b.Helper()
	for i := range 16 {
		did := fmt.Sprintf("did:plc:reconciletarget%09d", i)
		selections, err := m.SelectBlocksForDID(did)
		if err != nil {
			b.Fatal(err)
		}
		if len(selections) == 0 {
			return did
		}
	}
	b.Fatal("no absent DID avoided every resident segment bloom")
	return ""
}

// BenchmarkWriterReconcileSnapshotManifestSelectorAbsentDID measures one
// direct-PDS reconciliation on the production snapshot-selector path: a real
// manifest-backed SnapshotArchiveSelector scans ~338 resident sealed segments'
// blooms, skips every sealed file, walks the active segment directly, and
// writes a one-record replacement plus snapshot boundary. The target DID is
// absent from the archive; the benchmark fails if the timed path opens any
// resident sealed segment, proving it did not fall back to the direct scan
// measured by ingest.BenchmarkWriterReconcileSnapshot.
func BenchmarkWriterReconcileSnapshotManifestSelectorAbsentDID(b *testing.B) {
	root := b.TempDir()
	segmentsDir := filepath.Join(root, "segments")
	st, err := store.Open(filepath.Join(root, "meta"), nil)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = st.Close() })
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	seedManifestBenchArchive(b, segmentsDir, st, logger)
	files, err := ingest.SegmentFilesFS(nil, segmentsDir)
	if err != nil {
		b.Fatal(err)
	}

	trackingFS := &sealedOpenCountingFS{FS: vfs.Default}
	m, err := manifest.OpenBackground(context.Background(), manifest.Options{
		SegmentsDir: segmentsDir,
		FS:          trackingFS,
		Logger:      logger,
	})
	if err != nil {
		b.Fatal(err)
	}
	if err := m.Wait(context.Background()); err != nil {
		b.Fatal(err)
	}
	sealedCount := m.SegmentCount()
	if sealedCount < 300 || sealedCount > 380 {
		b.Fatalf("manifest benchmark archive has %d sealed segments; want about 338", sealedCount)
	}
	trackingFS.sealed = make(map[string]struct{}, sealedCount)
	for _, bounds := range m.AllBounds() {
		trackingFS.sealed[bounds.Path] = struct{}{}
	}

	w, err := ingest.Open(ingest.Config{
		SegmentsDir:       segmentsDir,
		Store:             st,
		FS:                trackingFS,
		Logger:            logger,
		MaxSegmentBytes:   256 << 20,
		MaxEventsPerBlock: manifestBenchEventsPerBlock,
		SnapshotSelector:  newManifestSnapshotSelector(m),
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = w.Close() })

	absentDID := manifestBenchAbsentDID(b, m)
	selector := newManifestSnapshotSelector(m)
	selections, err := selector.SelectBlocksForDID(context.Background(), absentDID)
	if err != nil {
		b.Fatal(err)
	}
	if len(selections) != 0 {
		b.Fatalf("absent DID %s unexpectedly selects %d sealed segments", absentDID, len(selections))
	}
	trackingFS.reset()

	clock := atmos.NewTIDClock(2)
	payload := []byte(`{"$type":"org.hypercerts.claim.activity","title":"bench"}`)
	b.ResetTimer()
	for range b.N {
		rev := clock.Next().String()
		snapshot := ingest.Snapshot{
			DID:         absentDID,
			Rev:         rev,
			Collections: []string{manifestBenchCollection},
			Records: []segment.Event{{
				Kind:       segment.KindCreateResync,
				DID:        absentDID,
				Rev:        rev,
				Collection: manifestBenchCollection,
				Rkey:       "self",
				Payload:    payload,
			}},
		}
		if err := w.ReconcileSnapshot(context.Background(), snapshot); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if opened := trackingFS.opens.Load(); opened != 0 {
		b.Fatalf("manifest reconcile opened %d resident sealed segments; selector must not fall back to direct scan", opened)
	}
	b.ReportMetric(float64(sealedCount), "segments-at-start")
	b.ReportMetric(float64(len(files)), "segment-files-at-start")
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/(float64(b.N)*float64(sealedCount)), "ns/segment")
}
