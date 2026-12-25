package repair

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"sync/atomic"

	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble/vfs"
)

const (
	blobMagic       = "JSRP1\n"
	maxBlobMetaSize = 64 << 10
)

type blobRowMeta struct {
	Kind                segment.Kind `json:"kind"`
	DID                 string       `json:"did"`
	Collection          string       `json:"collection,omitempty"`
	Rkey                string       `json:"rkey,omitempty"`
	Rev                 string       `json:"rev,omitempty"`
	WitnessedAt         int64        `json:"witnessedAt,omitempty"`
	IndexedAt           int64        `json:"indexedAt,omitempty"`
	UpstreamRelayCursor int64        `json:"upstreamSeq,omitempty"`
	PayloadLen          uint32       `json:"payloadLen"`
}

type blobInfo struct {
	SHA256 string
	Bytes  int64
	Rows   int
}

func repairFS(fs vfs.FS) vfs.FS {
	if fs == nil {
		return vfs.Default
	}
	return fs
}

// syncDir makes a directory entry change (rename, create, unlink) durable
// before callers commit metadata that references it.
func syncDir(fs vfs.FS, dir string) error {
	f, err := repairFS(fs).OpenDir(dir)
	if err != nil {
		return fmt.Errorf("repair: open dir %s for sync: %w", dir, err)
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return fmt.Errorf("repair: sync dir %s: %w", dir, syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("repair: close dir %s: %w", dir, closeErr)
	}
	return nil
}

func syncParent(fs vfs.FS, path string) error {
	return syncDir(fs, repairFS(fs).PathDir(path))
}

var blobTempSeq atomic.Uint64

type blobWriter struct {
	fs          vfs.FS
	path        string
	tmp         string
	file        vfs.File
	hash        hash.Hash
	written     int64
	maxBytes    int64
	maxJobBytes int64
	rows        int
}

func newBlobWriterLimits(fs vfs.FS, dir, path string, maxBytes, maxJobBytes int64) (*blobWriter, error) {
	if err := ingest.MkdirAllSyncedFS(repairFS(fs), dir, 0o755, "repair"); err != nil {
		return nil, err
	}
	tmp := fmt.Sprintf("%s.tmp.%d", path, blobTempSeq.Add(1))
	f, err := repairFS(fs).Create(tmp)
	if err != nil {
		return nil, fmt.Errorf("repair: create blob temp: %w", err)
	}
	w := &blobWriter{fs: fs, path: path, tmp: tmp, file: f, hash: sha256.New(), maxBytes: maxBytes, maxJobBytes: maxJobBytes}
	if err := w.writeBytes([]byte(blobMagic)); err != nil {
		w.Abort()
		return nil, err
	}
	return w, nil
}

func (w *blobWriter) writeBytes(b []byte) error {
	if w.maxJobBytes > 0 && w.written+int64(len(b)) > w.maxJobBytes {
		return errBlobTooLarge
	}
	if w.maxBytes > 0 && w.written+int64(len(b)) > w.maxBytes {
		return errStageBudgetFull
	}
	// Hash before handing b to file.Write: test/vfs implementations such as
	// Pebble's invariant-enabled MemFS may mutate the caller's buffer after
	// writing it (to catch aliasing bugs). The file write must still observe
	// the original bytes.
	if _, err := w.hash.Write(b); err != nil {
		return err
	}
	n, err := w.file.Write(b)
	w.written += int64(n)
	if err != nil {
		return err
	}
	if n != len(b) {
		return fmt.Errorf("repair: short blob write: wrote %d of %d bytes", n, len(b))
	}
	return nil
}

var (
	errBlobTooLarge    = errors.New("repair: blob exceeds configured byte budget")
	errStageBudgetFull = errors.New("repair: stage byte budget is temporarily exhausted")
)

func (w *blobWriter) Add(row segment.Event) error {
	meta := blobRowMeta{
		Kind:                row.Kind,
		DID:                 row.DID,
		Collection:          row.Collection,
		Rkey:                row.Rkey,
		Rev:                 row.Rev,
		WitnessedAt:         row.WitnessedAt,
		IndexedAt:           row.IndexedAt,
		UpstreamRelayCursor: row.UpstreamRelayCursor,
		PayloadLen:          uint32(len(row.Payload)),
	}
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("repair: encode blob row meta: %w", err)
	}
	if len(metaBytes) > maxBlobMetaSize {
		return errors.New("repair: blob row metadata too large")
	}
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(metaBytes)))
	if err := w.writeBytes(lenBuf[:]); err != nil {
		return err
	}
	if err := w.writeBytes(metaBytes); err != nil {
		return err
	}
	if len(row.Payload) > 0 {
		if err := w.writeBytes(row.Payload); err != nil {
			return err
		}
	}
	w.rows++
	return nil
}

func (w *blobWriter) Finish() (blobInfo, error) {
	if err := w.file.Sync(); err != nil {
		w.Abort()
		return blobInfo{}, fmt.Errorf("repair: sync blob: %w", err)
	}
	if err := w.file.Close(); err != nil {
		_ = repairFS(w.fs).Remove(w.tmp)
		return blobInfo{}, fmt.Errorf("repair: close blob: %w", err)
	}
	if err := repairFS(w.fs).Rename(w.tmp, w.path); err != nil {
		_ = repairFS(w.fs).Remove(w.tmp)
		return blobInfo{}, fmt.Errorf("repair: rename blob: %w", err)
	}
	if err := syncParent(w.fs, w.path); err != nil {
		_ = repairFS(w.fs).Remove(w.path)
		_ = syncParent(w.fs, w.path)
		return blobInfo{}, err
	}
	return blobInfo{SHA256: hex.EncodeToString(w.hash.Sum(nil)), Bytes: w.written, Rows: w.rows}, nil
}

func (w *blobWriter) Abort() {
	if w == nil || w.file == nil {
		return
	}
	_ = w.file.Close()
	_ = repairFS(w.fs).Remove(w.tmp)
	_ = syncParent(w.fs, w.tmp)
	w.file = nil
}

func blobSizeForRows(rows []segment.Event) int64 {
	total := int64(len(blobMagic))
	for i := range rows {
		meta := blobRowMeta{
			Kind: rows[i].Kind, DID: rows[i].DID,
			Collection: rows[i].Collection, Rkey: rows[i].Rkey, Rev: rows[i].Rev,
			WitnessedAt: rows[i].WitnessedAt, IndexedAt: rows[i].IndexedAt,
			UpstreamRelayCursor: rows[i].UpstreamRelayCursor, PayloadLen: uint32(len(rows[i].Payload)),
		}
		metaBytes, _ := json.Marshal(meta)
		total += 4 + int64(len(metaBytes)) + int64(len(rows[i].Payload))
	}
	return total
}

func readBlob(fs vfs.FS, path, wantSHA string, maxBytes int64) ([]segment.Event, blobInfo, error) {
	data, info, err := readBlobData(fs, path, wantSHA, maxBytes)
	if err != nil {
		return nil, info, err
	}
	rows, err := decodeBlobRows(data)
	if err != nil {
		return nil, info, err
	}
	info.Rows = len(rows)
	return rows, info, nil
}

func readBlobData(fs vfs.FS, path, wantSHA string, maxBytes int64) ([]byte, blobInfo, error) {
	info := blobInfo{}
	file, err := repairFS(fs).Open(path)
	if err != nil {
		return nil, info, fmt.Errorf("repair: open blob: %w", err)
	}
	defer func() { _ = file.Close() }()
	var buf bytes.Buffer
	h := sha256.New()
	limited := io.LimitReader(file, maxBytes+1)
	n, err := io.Copy(io.MultiWriter(&buf, h), limited)
	if err != nil {
		return nil, info, fmt.Errorf("repair: read blob: %w", err)
	}
	info.Bytes = n
	info.SHA256 = hex.EncodeToString(h.Sum(nil))
	if n > maxBytes {
		return nil, info, fmt.Errorf("repair: blob exceeds %d bytes", maxBytes)
	}
	if wantSHA != "" && info.SHA256 != wantSHA {
		return nil, info, errors.New("repair: blob checksum mismatch")
	}
	data := buf.Bytes()
	if len(data) < len(blobMagic) || string(data[:len(blobMagic)]) != blobMagic {
		return nil, info, errors.New("repair: invalid blob magic")
	}
	return data[len(blobMagic):], info, nil
}

func decodeBlobRows(data []byte) ([]segment.Event, error) {
	var rows []segment.Event
	for len(data) > 0 {
		row, rest, err := decodeBlobRow(data)
		if err != nil {
			return nil, err
		}
		rows = append(rows, row)
		data = rest
	}
	return rows, nil
}

func decodeBlobRow(data []byte) (segment.Event, []byte, error) {
	if len(data) < 4 {
		return segment.Event{}, nil, errors.New("repair: truncated blob row length")
	}
	metaLen := int(binary.BigEndian.Uint32(data[:4]))
	data = data[4:]
	if metaLen <= 0 || metaLen > maxBlobMetaSize || metaLen > len(data) {
		return segment.Event{}, nil, errors.New("repair: invalid blob row metadata length")
	}
	var meta blobRowMeta
	if err := json.Unmarshal(data[:metaLen], &meta); err != nil {
		return segment.Event{}, nil, fmt.Errorf("repair: decode blob row metadata: %w", err)
	}
	data = data[metaLen:]
	if int(meta.PayloadLen) < 0 || int(meta.PayloadLen) > len(data) {
		return segment.Event{}, nil, errors.New("repair: truncated blob payload")
	}
	row := segment.Event{
		Kind:                meta.Kind,
		DID:                 meta.DID,
		Collection:          meta.Collection,
		Rkey:                meta.Rkey,
		Rev:                 meta.Rev,
		WitnessedAt:         meta.WitnessedAt,
		IndexedAt:           meta.IndexedAt,
		UpstreamRelayCursor: meta.UpstreamRelayCursor,
	}
	if meta.PayloadLen > 0 {
		row.Payload = append([]byte(nil), data[:meta.PayloadLen]...)
	}
	return row, data[meta.PayloadLen:], nil
}

func removePath(fs vfs.FS, path string) error {
	err := repairFS(fs).Remove(path)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("repair: remove %s: %w", path, err)
	}
	if err := syncParent(fs, path); err != nil {
		return err
	}
	return nil
}

func fileExists(fs vfs.FS, path string) bool {
	_, err := repairFS(fs).Stat(path)
	return err == nil
}
