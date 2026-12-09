package syncstate

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
	"unsafe"

	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/jcalabro/atmos"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/stretchr/testify/require"
)

// commitChain stages, promotes and flushes one chain state for did, the
// same sequence the live consumer drives through StageFlush/CommitStaged
// via Flush.
func commitChain(t *testing.T, s *PebbleStateStore, did atmos.DID, rev string) {
	t.Helper()
	require.NoError(t, s.SaveChain(t.Context(), did, atmossync.ChainState{Rev: rev, Data: fixedCID(t)}))
	s.PromoteChain(did, rev)
	require.NoError(t, s.Flush())
}

func loadRev(t *testing.T, s *PebbleStateStore, did atmos.DID) string {
	t.Helper()
	got, err := s.LoadChain(t.Context(), did)
	require.NoError(t, err)
	if got == nil {
		return ""
	}
	return got.Rev
}

// A DID's chain state, once this store commits it, loads without a pebble
// read: deleting the durable key under the store does not change what the
// same instance returns, while a fresh instance (cache empty) sees the
// deletion.
func TestStateStore_LoadChainServesCommitted(t *testing.T) {
	t.Parallel()
	raw := newTestStore(t)
	s := New(raw)
	did := parseDID(t, "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa")

	require.Empty(t, loadRev(t, s, did))
	commitChain(t, s, did, "3lrev1")
	require.Equal(t, "3lrev1", loadRev(t, s, did))
	commitChain(t, s, did, "3lrev2")
	require.Equal(t, "3lrev2", loadRev(t, s, did))

	require.NoError(t, raw.Delete(chainKey(did), nil))
	require.Equal(t, "3lrev2", loadRev(t, s, did), "the committed cache serves the state")
	fresh := New(raw)
	require.Empty(t, loadRev(t, fresh, did), "a fresh instance reads pebble")
}

// A batch that commits a state a later promotion already superseded caches
// what it committed; the promotion shadows it until its own batch commits.
func TestStateStore_CommittedCacheUnderLatePromotion(t *testing.T) {
	t.Parallel()
	raw := newTestStore(t)
	s := New(raw)
	did := parseDID(t, "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb")

	require.NoError(t, s.SaveChain(t.Context(), did, atmossync.ChainState{Rev: "3lrev1", Data: fixedCID(t)}))
	s.PromoteChain(did, "3lrev1")
	b := raw.NewBatch()
	require.NoError(t, s.StageFlush(b))
	require.NoError(t, s.SaveChain(t.Context(), did, atmossync.ChainState{Rev: "3lrev2", Data: fixedCID(t)}))
	s.PromoteChain(did, "3lrev2")
	require.NoError(t, raw.Commit(b, nil))
	s.CommitStaged()

	require.Equal(t, "3lrev2", loadRev(t, s, did), "the promotion shadows the committed value")
	require.NoError(t, s.Flush())
	require.Equal(t, "3lrev2", loadRev(t, s, did))
}

// A batch that fails caches nothing: the next load still sees the promoted
// state, and after a successful retry, the committed one.
func TestStateStore_FailedCommitCachesNothing(t *testing.T) {
	t.Parallel()
	fault := &store.KeyPrefixFault{
		Prefix:  []byte("sync/"),
		Op:      store.WriteOpBatchCommit,
		Ordinal: 2,
		Err:     errors.New("injected"),
	}
	faulty, err := store.Open(t.TempDir(), nil, store.WithFaultInjector(fault))
	require.NoError(t, err)
	t.Cleanup(func() { _ = faulty.Close() })
	s := New(faulty)
	did := parseDID(t, "did:plc:cccccccccccccccccccccccc")

	commitChain(t, s, did, "3lrev1")
	require.NoError(t, s.SaveChain(t.Context(), did, atmossync.ChainState{Rev: "3lrev2", Data: fixedCID(t)}))
	s.PromoteChain(did, "3lrev2")
	require.Error(t, s.Flush(), "the injected fault fails the second flush")
	require.Equal(t, "3lrev2", loadRev(t, s, did), "the promoted state still wins")
	fresh := New(faulty)
	require.Equal(t, "3lrev1", loadRev(t, fresh, did), "the failed batch committed nothing")
	require.NoError(t, s.Flush(), "the fault is spent; the retry commits")
	require.Equal(t, "3lrev2", loadRev(t, s, did))
	fresh = New(faulty)
	require.Equal(t, "3lrev2", loadRev(t, fresh, did))
}

// Delete drops the cached state with the durable one.
func TestStateStore_DeleteDropsCommitted(t *testing.T) {
	t.Parallel()
	raw := newTestStore(t)
	s := New(raw)
	did := parseDID(t, "did:plc:dddddddddddddddddddddddd")
	commitChain(t, s, did, "3lrev1")
	require.NoError(t, s.Delete(t.Context(), did))
	require.Empty(t, loadRev(t, s, did), "a cached state must not outlive Delete")
	fresh := New(raw)
	require.Empty(t, loadRev(t, fresh, did))
}

// The cache is bounded and keeps what was used recently. What it evicted
// still loads, from pebble.
func TestStateStore_CommittedCacheBounded(t *testing.T) {
	t.Parallel()
	raw := newTestStore(t)
	s := newStateStore(raw, 8)
	dids := make([]atmos.DID, 20)
	for i := range dids {
		dids[i] = parseDID(t, fmt.Sprintf("did:plc:%024d", i))
		commitChain(t, s, dids[i], fmt.Sprintf("3lrev%02d", i))
		if i >= 1 {
			// dids[0] is used throughout, so it stays.
			require.Equal(t, "3lrev00", loadRev(t, s, dids[0]))
		}
	}
	require.LessOrEqual(t, len(s.committedChain.cur)+len(s.committedChain.prev), 8)
	for i, did := range dids {
		require.Equal(t, fmt.Sprintf("3lrev%02d", i), loadRev(t, s, did), "evicted entries still load")
	}
}

// within reports whether p points inside [base, base+n).
func within(base *byte, n int, p *byte) bool {
	b, x := uintptr(unsafe.Pointer(base)), uintptr(unsafe.Pointer(p))
	return x >= b && x < b+uintptr(n)
}

// recentCache keys are cloned: a DID backed by a large buffer does not pin
// the buffer through the map's string header (TECH-1011, alluvium 4a1b98d).
func TestRecentCache_ClonesKeys(t *testing.T) {
	t.Parallel()
	pad := make([]byte, 1<<16)
	backed := string(pad) + "did:plc:eeeeeeeeeeeeeeeeeeeeeeee"
	did := atmos.DID(backed[len(backed)-30:])
	full := unsafe.StringData(backed)
	require.True(t, within(full, len(backed), unsafe.StringData(string(did))),
		"precondition: key shares the large backing array")

	c := newRecentCache(8)
	c.put(did, []byte("state"))

	var storedKey atmos.DID
	for k := range c.cur {
		storedKey = k
	}
	require.False(t, within(full, len(backed), unsafe.StringData(string(storedKey))),
		"the cache must not retain the input backing array")
	got, ok := c.get(did)
	require.True(t, ok)
	require.Equal(t, []byte("state"), got)
}

// AdvanceReconciledChain moves chain state to a repaired replacement's
// commit, ratchet-only, and the advanced state is durable.
func TestStateStore_AdvanceReconciledChain(t *testing.T) {
	t.Parallel()
	raw := newTestStore(t)
	s := New(raw)
	did := parseDID(t, "did:plc:ffffffffffffffffffffffff")

	older := fixedCID(t)
	require.NoError(t, s.AdvanceReconciledChain(t.Context(), did, "3lbase", older))
	got, err := s.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, "3lbase", got.Rev)
	require.True(t, older.Equal(got.Data))
	fresh := New(raw)
	durable, err := fresh.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.Equal(t, "3lbase", durable.Rev, "the advanced state is durable")

	// Ratchet: an older rev never regresses the state.
	newer := fixedCID(t)
	require.NoError(t, s.AdvanceReconciledChain(t.Context(), did, "3lzzzzzzzzzzzzz", newer))
	require.NoError(t, s.AdvanceReconciledChain(t.Context(), did, "3laaaaaaaaaaaa", older))
	got, err = s.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.Equal(t, "3lzzzzzzzzzzzzz", got.Rev)

	// A promotion-blocked DID returns ErrChainPromotionBlocked and does not
	// advance; the consumer's own reconciliation owns lifting the block.
	s.BlockChainPromotion(did)
	err = s.AdvanceReconciledChain(t.Context(), did, "3lmmmmmmmmmmmmm", newer)
	require.ErrorIs(t, err, ErrChainPromotionBlocked)
	got, err = s.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.Equal(t, "3lzzzzzzzzzzzzz", got.Rev, "a blocked DID does not advance")
	s.UnblockChainPromotion(did)

	// A stale pending entry older than an already-committed revision
	// must not let a repair older than the committed revision regress
	// durable or cached committed state.
	require.NoError(t, s.SaveChain(t.Context(), did, atmossync.ChainState{Rev: "3l0000000000000", Data: fixedCID(t)}))
	require.NoError(t, s.AdvanceReconciledChain(t.Context(), did, "3lnnnnnnnnnnnnn", newer))
	fresh = New(raw)
	durable, err = fresh.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.Equal(t, "3lzzzzzzzzzzzzz", durable.Rev, "newer committed revision must remain when pending is stale")

	// A stale pending entry on a DID with no newer committed state is
	// replaced by a newer repair.
	stalePendingDID := parseDID(t, "did:plc:eeeeeeeeeeeeeeeeeeeeeeee")
	require.NoError(t, s.SaveChain(t.Context(), stalePendingDID, atmossync.ChainState{Rev: "3l0000000000000", Data: fixedCID(t)}))
	require.NoError(t, s.AdvanceReconciledChain(t.Context(), stalePendingDID, "3lnnnnnnnnnnnnn", newer))
	got, err = s.LoadChain(t.Context(), stalePendingDID)
	require.NoError(t, err)
	require.Equal(t, "3lnnnnnnnnnnnnn", got.Rev, "the repair replaces the stale pending entry")

	// The advance's durable write is scoped to its DID: another DID's
	// promoted-but-unflushed entry stays out of pebble until the consumer's
	// own flush commits it.
	other := parseDID(t, "did:plc:aaaaaaaaaaaaaaaabbbbbbbb")
	require.NoError(t, s.SaveChain(t.Context(), other, atmossync.ChainState{Rev: "3lotherrev", Data: fixedCID(t)}))
	s.PromoteChain(other, "3lotherrev")
	require.NoError(t, s.AdvanceReconciledChain(t.Context(), did, "3m0000000000000", newer))
	fresh = New(raw)
	freshOther, err := fresh.LoadChain(t.Context(), other)
	require.NoError(t, err)
	require.Nil(t, freshOther, "the advance must not commit other DIDs' promoted state")
	require.NoError(t, s.Flush())
	freshOther, err = fresh.LoadChain(t.Context(), other)
	require.NoError(t, err)
	require.Equal(t, "3lotherrev", freshOther.Rev, "the consumer's flush commits it afterwards")
}

// TestStateStore_AdvanceReconciledChain_WaitsForInFlightFlush pins that an
// in-flight consumer batch staged before a repair cannot roll back the repaired
// revision in pebble or in the cache.
func TestStateStore_AdvanceReconciledChain_WaitsForInFlightFlush(t *testing.T) {
	t.Parallel()
	raw := newTestStore(t)
	s := New(raw)
	did := parseDID(t, "did:plc:gggggggggggggggggggggggg")

	require.NoError(t, s.SaveChain(t.Context(), did, atmossync.ChainState{Rev: "3laaaaaaaaaaaaa", Data: fixedCID(t)}))
	s.PromoteChain(did, "3laaaaaaaaaaaaa")

	b := raw.NewBatch()
	defer func() { _ = b.Close() }()
	require.NoError(t, s.StageFlush(b))

	done := make(chan error, 1)
	go func() {
		done <- s.AdvanceReconciledChain(t.Context(), did, "3lzzzzzzzzzzzzz", fixedCID(t))
	}()

	// Give the goroutine a moment to block on the in-flight flush, then
	// commit the older consumer batch and complete CommitStaged.
	select {
	case err := <-done:
		t.Fatalf("AdvanceReconciledChain returned before CommitStaged: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	require.NoError(t, raw.Commit(b, store.SyncWrites))
	s.CommitStaged()

	require.NoError(t, <-done)

	got, err := s.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.Equal(t, "3lzzzzzzzzzzzzz", got.Rev)

	fresh := New(raw)
	durable, err := fresh.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.Equal(t, "3lzzzzzzzzzzzzz", durable.Rev)
}

// TestStateStore_RepairedFloorRejectsStaleSaveAndPromote pins that SaveChain
// and PromoteChain ignore stale revisions below a repaired floor while
// allowing newer revisions to advance.
func TestStateStore_RepairedFloorRejectsStaleSaveAndPromote(t *testing.T) {
	t.Parallel()
	raw := newTestStore(t)
	s := New(raw)
	did := parseDID(t, "did:plc:hhhhhhhhhhhhhhhhhhhhhhhh")

	require.NoError(t, s.AdvanceReconciledChain(t.Context(), did, "3lrepaired00000", fixedCID(t)))

	// Stale SaveChain below the repaired floor is ignored.
	require.NoError(t, s.SaveChain(t.Context(), did, atmossync.ChainState{Rev: "3laaaaaaaaaaaaa", Data: fixedCID(t)}))
	s.PromoteChain(did, "3laaaaaaaaaaaaa")
	require.NoError(t, s.Flush())

	got, err := s.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.Equal(t, "3lrepaired00000", got.Rev)

	// Valid commit newer than the repaired floor still saves and promotes.
	require.NoError(t, s.SaveChain(t.Context(), did, atmossync.ChainState{Rev: "3lzzzzzzzzzzzzz", Data: fixedCID(t)}))
	s.PromoteChain(did, "3lzzzzzzzzzzzzz")
	require.NoError(t, s.Flush())

	fresh := New(raw)
	durable, err := fresh.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.Equal(t, "3lzzzzzzzzzzzzz", durable.Rev)
}

// TestStateStore_AdvanceReconciledChain_DoesNotSkipOnNewerPending pins that an
// unpromoted pending entry newer than the repair revision never suppresses the
// durable Pebble commit (so a crash or dropped pending event cannot leave
// durable chain state stale), while preserving the newer pending entry in
// memory so it can still promote and advance Pebble later.
func TestStateStore_AdvanceReconciledChain_DoesNotSkipOnNewerPending(t *testing.T) {
	t.Parallel()
	raw := newTestStore(t)
	s := New(raw)
	did := parseDID(t, "did:plc:iiiiiiiiiiiiiiiiiiiiiiii")

	// Stage a newer unpromoted live event (not yet appended or durable).
	require.NoError(t, s.SaveChain(t.Context(), did, atmossync.ChainState{Rev: "3lzzzzzzzzzzzzz", Data: fixedCID(t)}))

	// Repair finishes durably at an intermediate rev.
	repairCID := fixedCID(t)
	require.NoError(t, s.AdvanceReconciledChain(t.Context(), did, "3lmmmmmmmmmmmmm", repairCID))

	// Durable state in Pebble MUST advance to the repair rev even though a
	// newer unpromoted pending entry exists.
	fresh := New(raw)
	durable, err := fresh.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.NotNil(t, durable)
	require.Equal(t, "3lmmmmmmmmmmmmm", durable.Rev)
	require.True(t, repairCID.Equal(durable.Data))

	// In-memory LoadChain still sees the newer pending entry, and promoting +
	// flushing it advances Pebble cleanly from the repair rev to the newer rev.
	inMem, err := s.LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.Equal(t, "3lzzzzzzzzzzzzz", inMem.Rev)

	s.PromoteChain(did, "3lzzzzzzzzzzzzz")
	require.NoError(t, s.Flush())
	durableAfterFlush, err := New(raw).LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.Equal(t, "3lzzzzzzzzzzzzz", durableAfterFlush.Rev)
}

// TestStateStore_AdvanceReconciledChain_UnblocksOnAbortStaged pins that
// aborting a failed StageFlush batch wakes a waiting AdvanceReconciledChain
// without wedging until context cancellation.
func TestStateStore_AdvanceReconciledChain_UnblocksOnAbortStaged(t *testing.T) {
	t.Parallel()
	raw := newTestStore(t)
	s := New(raw)
	did := parseDID(t, "did:plc:jjjjjjjjjjjjjjjjjjjjjjjj")

	require.NoError(t, s.SaveChain(t.Context(), did, atmossync.ChainState{Rev: "3laaaaaaaaaaaaa", Data: fixedCID(t)}))
	s.PromoteChain(did, "3laaaaaaaaaaaaa")

	b := raw.NewBatch()
	defer func() { _ = b.Close() }()
	require.NoError(t, s.StageFlush(b))

	advanceCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- s.AdvanceReconciledChain(advanceCtx, did, "3lzzzzzzzzzzzzz", fixedCID(t))
	}()

	select {
	case err := <-done:
		t.Fatalf("AdvanceReconciledChain returned before AbortStaged: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	// Simulate commit failure of b: AbortStaged clears capturedChain and wakes waiters.
	s.AbortStaged()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("AdvanceReconciledChain did not wake after AbortStaged")
	}

	durable, err := New(raw).LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.Equal(t, "3lzzzzzzzzzzzzz", durable.Rev)

	// A subsequent Flush must NOT roll back Pebble with the older promoted entry
	// because AdvanceReconciledChain removed stale promotedChain[did].
	require.NoError(t, s.Flush())
	durableAfterFlush, err := New(raw).LoadChain(t.Context(), did)
	require.NoError(t, err)
	require.Equal(t, "3lzzzzzzzzzzzzz", durableAfterFlush.Rev)
}

// TestStateStore_StageFlush_SkipsAdvancingDID pins that StageFlush skips a DID
// with an in-flight AdvanceReconciledChain while still staging other DIDs.
func TestStateStore_StageFlush_SkipsAdvancingDID(t *testing.T) {
	t.Parallel()
	raw := newTestStore(t)
	s := New(raw)
	repairDID := parseDID(t, "did:plc:kkkkkkkkkkkkkkkkkkkkkkkk")
	otherDID := parseDID(t, "did:plc:llllllllllllllllllllllll")

	require.NoError(t, s.SaveChain(t.Context(), repairDID, atmossync.ChainState{Rev: "3laaaaaaaaaaaaa", Data: fixedCID(t)}))
	s.PromoteChain(repairDID, "3laaaaaaaaaaaaa")
	require.NoError(t, s.SaveChain(t.Context(), otherDID, atmossync.ChainState{Rev: "3lbbbbbbbbbbbbb", Data: fixedCID(t)}))
	s.PromoteChain(otherDID, "3lbbbbbbbbbbbbb")

	// Mark repairDID as mid-AdvanceReconciledChain (simulating the out-of-lock Pebble I/O window).
	s.mu.Lock()
	s.advancingChain[repairDID] = struct{}{}
	s.mu.Unlock()

	require.NoError(t, s.Flush())

	// otherDID flushed normally; repairDID was skipped so it cannot race an in-flight repair.
	durableOther, err := New(raw).LoadChain(t.Context(), otherDID)
	require.NoError(t, err)
	require.NotNil(t, durableOther)
	require.Equal(t, "3lbbbbbbbbbbbbb", durableOther.Rev)

	durableRepair, err := New(raw).LoadChain(t.Context(), repairDID)
	require.NoError(t, err)
	require.Nil(t, durableRepair)

	// Once advancing finishes, a subsequent Flush persists repairDID if still promoted.
	s.mu.Lock()
	delete(s.advancingChain, repairDID)
	s.mu.Unlock()
	require.NoError(t, s.Flush())
	durableRepair, err = New(raw).LoadChain(t.Context(), repairDID)
	require.NoError(t, err)
	require.NotNil(t, durableRepair)
	require.Equal(t, "3laaaaaaaaaaaaa", durableRepair.Rev)
}
