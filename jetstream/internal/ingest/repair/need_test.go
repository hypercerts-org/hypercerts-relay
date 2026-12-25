package repair

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/stretchr/testify/require"
)

type needWriteCounter struct {
	mu     sync.Mutex
	writes int
}

func (c *needWriteCounter) BeforeWrite(op store.WriteOp, keys [][]byte) error {
	if op != store.WriteOpSet {
		return nil
	}
	for _, key := range keys {
		if strings.HasPrefix(string(key), needKeyPrefix) {
			c.mu.Lock()
			c.writes++
			c.mu.Unlock()
		}
	}
	return nil
}

func (c *needWriteCounter) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writes
}

func openNeedTestStore(t *testing.T, opts ...store.Option) (*store.Store, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "meta")
	st, err := store.Open(dir, nil, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	return st, dir
}

func TestNeedStore_MergesMaxAndSkipsCoveredWrites(t *testing.T) {
	t.Parallel()

	counter := &needWriteCounter{}
	st, _ := openNeedTestStore(t, store.WithFaultInjector(counter))
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	clock := func() time.Time { return now }
	needs, err := OpenNeedStore(st, clock)
	require.NoError(t, err)
	require.Zero(t, needs.Count())
	require.Zero(t, needs.OldestAge())

	const did = "did:plc:needmerge"
	require.NoError(t, needs.RequireRepair(did, "chain_break", "3mmoojp7vgo2h"))
	require.Equal(t, 1, counter.count())
	first, ok := needs.Get(did)
	require.True(t, ok)
	require.Equal(t, needSchemaVer, first.Version)
	require.Equal(t, did, first.DID)
	require.Equal(t, "chain_break", first.Reason)
	require.Equal(t, "3mmoojp7vgo2h", first.RequiredRev)
	require.Empty(t, first.AfterRev)
	require.NotZero(t, first.Token)
	firstToken := first.Token
	require.Equal(t, now, first.CreatedAt)
	require.Equal(t, now, first.UpdatedAt)
	require.Equal(t, 1, needs.Count())

	// Same or lower requirement is already covered: no fsync and no token bump.
	require.NoError(t, needs.RequireRepair(did, "chain_break", "3mmoojp7vgo2h"))
	require.NoError(t, needs.RequireRepair(did, "other_reason", "3mmoojp7vgo2a"))
	covered, ok := needs.Get(did)
	require.True(t, ok)
	require.Equal(t, firstToken, covered.Token)
	require.Equal(t, "chain_break", covered.Reason)
	require.Equal(t, int64(1), int64(counter.count()))
	require.Equal(t, now, covered.UpdatedAt)

	now = now.Add(30 * time.Second)
	require.NoError(t, needs.RequireRepair(did, "inversion_failure", "3mmoojp7vgo2i"))
	require.Equal(t, 2, counter.count())
	second, _ := needs.Get(did)
	require.Equal(t, "inversion_failure", second.Reason)
	require.Equal(t, "3mmoojp7vgo2i", second.RequiredRev)
	require.Empty(t, second.AfterRev)
	require.Greater(t, second.Token, firstToken)
	secondToken := second.Token
	require.Equal(t, first.CreatedAt, second.CreatedAt)
	require.Equal(t, now, second.UpdatedAt)
	require.Equal(t, 30*time.Second, needs.OldestAge())

	now = now.Add(15 * time.Second)
	require.NoError(t, needs.RequireSyncRepair(did, "sync_event", "3mmoojp7vgo2g"))
	require.Equal(t, 3, counter.count())
	third, _ := needs.Get(did)
	require.Equal(t, "3mmoojp7vgo2i", third.RequiredRev, "requiredRev max-merges")
	require.Equal(t, "3mmoojp7vgo2g", third.AfterRev)
	require.Greater(t, third.Token, secondToken)
	require.Equal(t, 45*time.Second, needs.OldestAge())

	// A sync booking always writes and bumps the token, while afterRev
	// max-merges (a lower afterRev cannot reduce it).
	require.NoError(t, needs.RequireSyncRepair(did, "sync_event", "3mmoojp7vgo2a"))
	require.Equal(t, 4, counter.count())
	fourth, _ := needs.Get(did)
	require.Greater(t, fourth.Token, third.Token)
	require.Equal(t, "3mmoojp7vgo2g", fourth.AfterRev)
}

func TestNeedStore_CrashReopenKeepsNotes(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "meta")
	st, err := store.Open(dir, nil)
	require.NoError(t, err)
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	needs, err := OpenNeedStore(st, func() time.Time { return now })
	require.NoError(t, err)

	const didA = "did:plc:needreopena"
	const didB = "did:plc:needreopenb"
	require.NoError(t, needs.RequireRepair(didA, "chain_break", "3mmoojp7vgo2g"))
	require.NoError(t, needs.RequireSyncRepair(didB, "sync_event", "3mmoojp7vgo2h"))
	wantA, _ := needs.Get(didA)
	wantB, _ := needs.Get(didB)

	require.NoError(t, st.Close())
	reopenedStore, err := store.Open(dir, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopenedStore.Close() })
	reopened, err := OpenNeedStore(reopenedStore, func() time.Time { return now.Add(time.Minute) })
	require.NoError(t, err)

	require.Equal(t, 2, reopened.Count())
	gotA, ok := reopened.Get(didA)
	require.True(t, ok)
	gotA.gen = wantA.gen
	require.Equal(t, wantA, gotA)
	gotB, ok := reopened.Get(didB)
	require.True(t, ok)
	gotB.gen = wantB.gen
	require.Equal(t, wantB, gotB)
	require.Equal(t, time.Minute, reopened.OldestAge())
}

func TestNeedStore_BookingFailureReturnsErrorAndLatches(t *testing.T) {
	t.Parallel()

	injected := errors.New("injected: repair need write failed")
	st, _ := openNeedTestStore(t, store.WithFaultInjector(&store.KeyPrefixFault{
		Prefix: []byte(needKeyPrefix), Op: store.WriteOpSet, Ordinal: 1, Err: injected,
	}))
	needs, err := OpenNeedStore(st, nil)
	require.NoError(t, err)

	const did = "did:plc:needfailure"
	err = needs.RequireRepair(did, "chain_break", "3mmoojp7vgo2g")
	require.ErrorIs(t, err, injected)
	require.Contains(t, err.Error(), "book durable repair note")
	require.Contains(t, err.Error(), "without advancing the upstream cursor")
	require.ErrorIs(t, needs.BookingFailed(), injected)
	_, ok := needs.Get(did)
	require.False(t, ok, "failed booking must not enter the in-memory map")
	require.Zero(t, needs.Count())
	_, closer, getErr := st.Get(needKey(did))
	require.Error(t, getErr)
	if closer != nil {
		_ = closer.Close()
	}

	// The latch is sticky even if a later write succeeds.
	require.NoError(t, needs.RequireRepair(did, "chain_break", "3mmoojp7vgo2g"))
	require.Equal(t, 1, needs.Count())
	require.ErrorIs(t, needs.BookingFailed(), injected)
}

func TestNeedStore_SyncBookingAlwaysBumpsToken(t *testing.T) {
	t.Parallel()

	counter := &needWriteCounter{}
	st, _ := openNeedTestStore(t, store.WithFaultInjector(counter))
	needs, err := OpenNeedStore(st, nil)
	require.NoError(t, err)

	const did = "did:plc:needsyncbump"
	require.NoError(t, needs.RequireSyncRepair(did, "sync_event", "3mmoojp7vgo2g"))
	first, ok := needs.Get(did)
	require.True(t, ok)
	require.Equal(t, "3mmoojp7vgo2g", first.AfterRev)
	require.NotZero(t, first.Token)

	// A second #sync while the chain rev is still the same must bump the
	// token durably even though afterRev is unchanged, so an in-flight fetch
	// cannot complete against the old token and clear the new obligation.
	require.NoError(t, needs.RequireSyncRepair(did, "sync_event", "3mmoojp7vgo2g"))
	second, _ := needs.Get(did)
	require.Equal(t, 2, counter.count(), "unchanged #sync still writes durably")
	require.Greater(t, second.Token, first.Token)
	require.Equal(t, first.AfterRev, second.AfterRev)

	require.NoError(t, needs.RequireSyncRepair(did, "sync_event", "3mmoojp7vgo2h"))
	third, _ := needs.Get(did)
	require.Equal(t, 3, counter.count())
	require.Greater(t, third.Token, second.Token)
	require.Equal(t, "3mmoojp7vgo2h", third.AfterRev)

	// Exact-rev bookings still skip the write when already covered.
	require.NoError(t, needs.RequireRepair(did, "chain_break", "3mmoojp7vgo2h"))
	fourth, _ := needs.Get(did)
	require.Equal(t, 4, counter.count())
	require.Greater(t, fourth.Token, third.Token)
	require.NoError(t, needs.RequireRepair(did, "chain_break", "3mmoojp7vgo2h"))
	covered, _ := needs.Get(did)
	require.Equal(t, 4, counter.count(), "covered exact-rev booking must not write")
	require.Equal(t, fourth.Token, covered.Token)
}

func TestNeedStore_TokensStayUniqueAcrossDeleteAndRestart(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "meta")
	st, err := store.Open(dir, nil)
	require.NoError(t, err)
	needs, err := OpenNeedStore(st, nil)
	require.NoError(t, err)
	const did = "did:plc:needtokenaba"
	require.NoError(t, needs.RequireRepair(did, "chain_break", "3mmoojp7vgo2g"))
	first, _ := needs.Get(did)
	require.NotZero(t, first.Token)
	require.NoError(t, st.Close())

	reopened, err := store.Open(dir, nil)
	require.NoError(t, err)
	require.NoError(t, reopened.Delete(needKey(did), store.SyncWrites))
	require.NoError(t, reopened.Close())

	reopenedAgain, err := store.Open(dir, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopenedAgain.Close() })
	fresh, err := OpenNeedStore(reopenedAgain, nil)
	require.NoError(t, err)
	require.Zero(t, fresh.Count(), "deleted note must not reload")
	require.NoError(t, fresh.RequireRepair(did, "chain_break", "3mmoojp7vgo2g"))
	second, ok := fresh.Get(did)
	require.True(t, ok)
	require.NotEqual(t, first.Token, second.Token, "recreated note must not reuse the old token")
	require.Greater(t, second.Token, first.Token)
}

func TestNeedStore_InputErrorsAlsoLatch(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		call func(*NeedStore) error
	}{
		{"empty did exact", func(n *NeedStore) error { return n.RequireRepair("", "chain_break", "3mmoojp7vgo2g") }},
		{"empty required rev", func(n *NeedStore) error { return n.RequireRepair("did:plc:needlatchempty", "chain_break", "") }},
		{"empty did sync", func(n *NeedStore) error { return n.RequireSyncRepair("", "sync_event", "3mmoojp7vgo2g") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, _ := openNeedTestStore(t)
			needs, err := OpenNeedStore(st, nil)
			require.NoError(t, err)
			err = tc.call(needs)
			require.Error(t, err)
			require.Contains(t, err.Error(), "failed; stopping ingestion without advancing the upstream cursor")
			require.ErrorIs(t, needs.BookingFailed(), err)
			require.Zero(t, needs.Count())
		})
	}
}

func TestNeedStore_Concurrent500DIDsFrom128Goroutines(t *testing.T) {
	t.Parallel()

	st, _ := openNeedTestStore(t)
	needs, err := OpenNeedStore(st, nil)
	require.NoError(t, err)

	const didCount = 500
	const goroutines = 128
	dids := make([]string, didCount)
	for i := range dids {
		dids[i] = fmt.Sprintf("did:plc:needstorm%04d", i)
	}
	start := make(chan struct{})
	var next atomic.Int64
	var wg sync.WaitGroup
	errCh := make(chan error, didCount)
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for {
				i := int(next.Add(1)) - 1
				if i >= didCount {
					return
				}
				if err := needs.RequireRepair(dids[i], "chain_break", "3mmoojp7vgo2g"); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	begin := time.Now()
	close(start)
	wg.Wait()
	elapsed := time.Since(begin)
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}
	require.Equal(t, didCount, needs.Count())
	tokens := make(map[uint64]string, didCount)
	for _, did := range dids {
		need, ok := needs.Get(did)
		require.True(t, ok, "missing need for %s", did)
		require.Equal(t, "3mmoojp7vgo2g", need.RequiredRev)
		require.NotZero(t, need.Token)
		require.NotContains(t, tokens, need.Token, "tokens must be unique")
		tokens[need.Token] = did
	}
	t.Logf("booked %d durable need records on the on-disk Pebble store under t.TempDir() from %d goroutines in %s (%s/record, %.0f records/s)",
		didCount, goroutines, elapsed.Round(time.Millisecond),
		(elapsed / didCount).Round(time.Microsecond), float64(didCount)/elapsed.Seconds())
}

func TestNeedStore_ClearNeedRequiresRevBounds(t *testing.T) {
	t.Parallel()

	t.Run("snapshot rev below requiredRev keeps note", func(t *testing.T) {
		t.Parallel()
		st, _ := openNeedTestStore(t)
		needs, err := OpenNeedStore(st, nil)
		require.NoError(t, err)
		const did = "did:plc:needclearboundreq"
		require.NoError(t, needs.RequireRepair(did, "chain_break", "3mmoojp7vgo2h"))
		note, _ := needs.Get(did)
		cleared, err := needs.clearNeedForJob(did, "3mmoojp7vgo2g", note.Token)
		require.NoError(t, err)
		require.False(t, cleared)
		kept, ok := needs.Get(did)
		require.True(t, ok)
		require.Equal(t, note.Token, kept.Token)
		require.Equal(t, "3mmoojp7vgo2h", kept.RequiredRev)
	})

	t.Run("snapshot rev equal to afterRev keeps note", func(t *testing.T) {
		t.Parallel()
		st, _ := openNeedTestStore(t)
		needs, err := OpenNeedStore(st, nil)
		require.NoError(t, err)
		const did = "did:plc:needclearboundafter"
		require.NoError(t, needs.RequireSyncRepair(did, "sync_event", "3mmoojp7vgo2g"))
		note, _ := needs.Get(did)
		cleared, err := needs.clearNeedForJob(did, "3mmoojp7vgo2g", note.Token)
		require.NoError(t, err)
		require.False(t, cleared, "snapshotRev must be strictly greater than afterRev")
		kept, ok := needs.Get(did)
		require.True(t, ok)
		require.Equal(t, note.Token, kept.Token)
		require.Equal(t, "3mmoojp7vgo2g", kept.AfterRev)
	})
}
