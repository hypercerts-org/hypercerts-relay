package pebblepersist

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	atproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/events"
	lexutil "github.com/bluesky-social/indigo/lex/util"
	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"
)

func openTestPersist(t *testing.T) *PebblePersist {
	t.Helper()
	options := DefaultPebblePersistOptions
	options.DbPath = filepath.Join(t.TempDir(), "pebble.db")
	options.PersistDuration = 0 // every stored event is expired at GC time
	persistence, err := NewPebblePersistance(&options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if persistence.db != nil {
			if err := persistence.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		}
	})
	persistence.SetEventBroadcaster(func(*events.XRPCStreamEvent) {})
	return persistence
}

func TestGetLastEmptyReleasesIterator(t *testing.T) {
	ctx := context.Background()
	persistence := openTestPersist(t)

	if _, _, _, err := persistence.GetLast(ctx); !errors.Is(err, ErrNoLast) {
		t.Fatalf("expected ErrNoLast, got %v", err)
	}
	// Pebble reports leaked iterators when the database closes.
	if err := persistence.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestGetLastReturnsDecodeError(t *testing.T) {
	ctx := context.Background()
	persistence := openTestPersist(t)

	var key [16]byte
	setKeySeqMillis(key[:], 1, time.Now().UnixMilli())
	if err := persistence.db.Set(key[:], []byte("not an event"), nil); err != nil {
		t.Fatal(err)
	}

	seq, millis, evt, err := persistence.GetLast(ctx)
	if err == nil || errors.Is(err, ErrNoLast) {
		t.Fatalf("expected a decode error, got %v", err)
	}
	if seq != 0 || millis != 0 || evt != nil {
		t.Fatalf("expected zero results with the error, got seq=%d millis=%d evt=%v", seq, millis, evt)
	}
	if err := persistence.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestGetLastDoesNotPinExpiredTablesAfterGC(t *testing.T) {
	ctx := context.Background()
	persistence := openTestPersist(t)

	// Three flushes stay below Pebble's L0 compaction threshold, so the
	// tables are still present when GetLast runs.
	const rounds, perRound = 3, 50
	persistFlushedRounds(t, persistence, rounds, perRound)

	before := persistence.db.Metrics().Total()
	if before.NumFiles < 2 {
		t.Fatalf("expected at least 2 sstables before GC, got %d", before.NumFiles)
	}

	seq, _, evt, err := persistence.GetLast(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if seq != rounds*perRound || evt == nil || evt.RepoCommit == nil || evt.RepoCommit.Seq != seq {
		t.Fatalf("unexpected last event: seq=%d evt=%v", seq, evt)
	}

	if err := persistence.GarbageCollect(ctx); err != nil {
		t.Fatal(err)
	}
	waitForExpiredTablesReleased(t, persistence)

	live := persistence.db.Metrics().Total().Size
	if live >= before.Size {
		t.Fatalf("GC did not reclaim data: live size %d, before %d", live, before.Size)
	}
	if onDisk := tableBytesOnDisk(t, persistence.options.DbPath); onDisk != live {
		t.Fatalf("sstables on disk (%d bytes) do not match the live size (%d bytes)", onDisk, live)
	}

	if err := persistence.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

// persistFlushedRounds stores events with sequences starting at 1, flushing
// after each round so that every round produces its own sstable.
func persistFlushedRounds(t *testing.T, persistence *PebblePersist, rounds, perRound int) {
	t.Helper()
	ctx := context.Background()
	value, err := cid.NewPrefixV1(cid.Raw, mh.SHA2_256).Sum([]byte("test"))
	if err != nil {
		t.Fatal(err)
	}
	link := lexutil.LexLink(value)
	for i := range rounds * perRound {
		event := &events.XRPCStreamEvent{
			RepoCommit: &atproto.SyncSubscribeRepos_Commit{
				Repo:   "did:example:123",
				Commit: link,
				Blocks: make([]byte, 4096),
				Seq:    int64(i + 1),
				Time:   time.Now().UTC().Format(time.RFC3339Nano),
			},
		}
		if err := persistence.Persist(ctx, event); err != nil {
			t.Fatal(err)
		}
		if (i+1)%perRound == 0 {
			if err := persistence.Flush(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// waitForExpiredTablesReleased waits until Pebble's background work has settled
// and no table is pinned. Background jobs such as table statistics collection
// hold references briefly, whereas a leaked iterator never releases them.
func waitForExpiredTablesReleased(t *testing.T, persistence *PebblePersist) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		metrics := persistence.db.Metrics()
		if metrics.Compact.NumInProgress == 0 && metrics.Flush.NumInProgress == 0 &&
			metrics.Table.ZombieCount == 0 && metrics.Table.ZombieSize == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expired tables are still pinned or Pebble is still busy: zombies=%d bytes=%d compactions=%d flushes=%d",
				metrics.Table.ZombieCount, metrics.Table.ZombieSize, metrics.Compact.NumInProgress, metrics.Flush.NumInProgress)
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Obsolete files are deleted asynchronously.
	persistence.db.TestOnlyWaitForCleaning()
}

func tableBytesOnDisk(t *testing.T, dir string) (total int64) {
	t.Helper()
	tables, err := filepath.Glob(filepath.Join(dir, "*.sst"))
	if err != nil {
		t.Fatal(err)
	}
	for _, table := range tables {
		info, err := os.Stat(table)
		if err != nil {
			t.Fatal(err)
		}
		total += info.Size()
	}
	return total
}
