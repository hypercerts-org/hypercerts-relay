package syncstate

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/cockroachdb/pebble"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/cbor"
	atmossync "github.com/jcalabro/atmos/sync"
)

const (
	chainPrefix = "sync/chain/"
	hostPrefix  = "sync/host/"
	identPrefix = "sync/ident/"
	acctPrefix  = "sync/acct/"
)

// PebbleStateStore implements sync.StateStore against a *store.Store.
// Construction is cheap; one instance per process is enough — the
// underlying pebble db is concurrency-safe.
//
// Durability is two-phase so verifier state can never run ahead of the
// archive (docs/README.md invariant 1 / compaction spec §2.2):
//
//  1. SaveChain/SaveHosting land in PENDING maps. atmos calls them at
//     verification time, from its worker goroutines, before the event's
//     rows have been appended to a segment — let alone fsynced. Pending
//     entries are visible to LoadChain/LoadHosting (the verifier must
//     observe its own writes) but are never written to pebble; if the
//     process dies, they die with it, the relay redelivers from the
//     cursor, and re-verification regenerates them.
//
//  2. The live consumer PROMOTES an entry once every row of the upstream
//     event that produced it has been appended to the segment writer.
//     Promoted entries are flushed to pebble by StageFlush in the same
//     batch that advances relay/cursor, which the consumer commits only
//     after the segment fsync — so a durable chain/hosting entry always
//     has its event rows durable too. A crash mid-resync therefore
//     leaves chain state at the pre-resync rev: the #sync redelivers (or
//     the next commit chain-breaks) and a fresh resync re-archives the
//     full replacement set, instead of a durable KindSync tombstone
//     silently orphaning a partial one.
//
// Chain promotion is rev-keyed (TIDs sort lexicographically) and
// hosting promotion is seq-keyed (HostingState.Seq is the source
// #account event's upstream seq): a pending entry staged by a LATER
// pipelined event for the same DID stays pending until that event's
// own rows land, and a redelivered (verifier-replay-dropped) account
// row can never promote a newer event's state.
type PebbleStateStore struct {
	s  *store.Store
	mu sync.Mutex

	pendingChain   map[atmos.DID]pendingChainState
	pendingHosting map[atmos.DID]pendingHostingState

	promotedChain   map[atmos.DID][]byte
	promotedHosting map[atmos.DID][]byte

	// hypercerts: committedChain holds chain states this store has committed to
	// pebble, which are exactly what pebble holds for those DIDs:
	// nothing else writes sync/chain/ keys, and a failed batch commit
	// leaves both the promoted entries and this cache untouched
	// (CommitStaged runs only after a successful commit). Without it,
	// every commit after a DID's first fell through to a pebble point
	// read before the event was witnessed. LoadChain consults it after
	// the promoted entries, which shadow it until their own batch
	// commits. Guarded by mu, like every other field. Keys are cloned
	// on insertion so a cache entry cannot pin the backing array of an
	// event buffer the DID string was sliced from (TECH-1011, upstream
	// 63415ac + alluvium 4a1b98d).
	committedChain recentCache
	// hypercerts: flushCond coordinates AdvanceReconciledChain with in-flight
	// StageFlush/CommitStaged/AbortStaged windows and concurrent advances for
	// the same DID (TECH-1011).
	flushCond *sync.Cond
	// hypercerts: advancingChain tracks DIDs currently executing an
	// out-of-lock durable AdvanceReconciledChain read/commit so StageFlush
	// skips them instead of racing their batch and no global mutex is held
	// across Pebble disk I/O (TECH-1011).
	advancingChain map[atmos.DID]struct{}

	// promotedIdent is the per-DID applied #identity seq ratchet
	// (#234). Unlike chain/hosting it is jetstream-owned, not verifier
	// state — atmos does not process #identity events, so there is no
	// pending phase: the consumer records the seq from the writer's
	// OnAppend hook (under the writer mutex, before the row's block can
	// flush), and StageFlush persists it with the cursor batch. Values
	// only ratchet upward.
	promotedIdent map[atmos.DID]int64

	// promotedAccount is the per-DID applied #account seq ratchet. It is
	// intentionally separate from verifier hosting state: hosting promotion
	// is gated by the pending event that produced it, but archival replay
	// dedupe only needs to know that this account row was appended.
	promotedAccount map[atmos.DID]int64

	// captured* record exactly which promoted values the most recent
	// StageFlush wrote into its batch. CommitStaged clears only those,
	// so a promotion that lands between StageFlush and CommitStaged is
	// never silently discarded (it flushes with the next batch).
	capturedChain   map[atmos.DID][]byte
	capturedHosting map[atmos.DID][]byte
	capturedIdent   map[atmos.DID]int64
	capturedAccount map[atmos.DID]int64

	// hypercerts: DIDs whose chain state must not be promoted; see
	// BlockChainPromotion.
	blockedChain map[atmos.DID]struct{}

	// hypercerts: repairedFloor records the minimum rev established by
	// AdvanceReconciledChain for a DID so stale in-flight SaveChain or
	// PromoteChain calls cannot regress chain state (TECH-1011).
	repairedFloor map[atmos.DID]string
}

// hypercerts: ErrChainPromotionBlocked is returned by AdvanceReconciledChain
// when the DID is promotion-blocked pending syncReconciled; callers must defer
// completion rather than marking the repair complete (TECH-1011).
var ErrChainPromotionBlocked = errors.New("syncstate: chain promotion blocked")

type pendingChainState struct {
	buf []byte
	rev string
}

// hypercerts: committedChainCap and recentCache back PebbleStateStore.committedChain
// (TECH-1011, upstream 63415ac + alluvium 4a1b98d).
// committedChainCap bounds PebbleStateStore.committedChain. An entry is
// a cloned DID key (24 bytes) plus a chain-state buffer, so the cache
// stays well under 100 MB at the cap; halves rotate as generations.
const committedChainCap = 1 << 18

// recentCache is a map bounded to about limit entries that keeps the
// recently used ones: when the current generation fills, it becomes the
// previous one and the one before is dropped, and a hit in the previous
// generation moves into the current one. Not safe for concurrent use;
// callers guard it (PebbleStateStore.mu).
type recentCache struct {
	limit     int
	cur, prev map[atmos.DID][]byte
}

func newRecentCache(limit int) recentCache {
	return recentCache{limit: limit, cur: make(map[atmos.DID][]byte)}
}

func (c *recentCache) get(did atmos.DID) ([]byte, bool) {
	if v, ok := c.cur[did]; ok {
		return v, true
	}
	v, ok := c.prev[did]
	if ok {
		delete(c.prev, did)
		c.put(did, v)
	}
	return v, ok
}

func (c *recentCache) put(did atmos.DID, v []byte) {
	// hypercerts: Clone the key (alluvium 4a1b98d, TECH-1011): a DID sliced
	// out of a large event buffer keeps that buffer alive through the map's
	// string header, and a cache entry outlives the event by the cache's
	// whole lifetime.
	key := atmos.DID(strings.Clone(string(did)))
	if _, ok := c.cur[key]; !ok && len(c.cur) >= c.limit/2 {
		c.prev, c.cur = c.cur, make(map[atmos.DID][]byte, len(c.cur))
	}
	delete(c.prev, key)
	c.cur[key] = v
}

func (c *recentCache) delete(did atmos.DID) {
	delete(c.cur, did)
	delete(c.prev, did)
}

type pendingHostingState struct {
	buf []byte
	seq int64
}

// New returns a PebbleStateStore that stores chain and hosting state
// in the supplied pebble db under the keyspaces "sync/chain/<did>"
// and "sync/host/<did>".
func New(s *store.Store) *PebbleStateStore {
	return newStateStore(s, committedChainCap)
}

func newStateStore(s *store.Store, chainCap int) *PebbleStateStore {
	p := &PebbleStateStore{
		s:               s,
		committedChain:  newRecentCache(chainCap), // hypercerts: TECH-1011, upstream 63415ac
		pendingChain:    make(map[atmos.DID]pendingChainState),
		pendingHosting:  make(map[atmos.DID]pendingHostingState),
		promotedChain:   make(map[atmos.DID][]byte),
		promotedHosting: make(map[atmos.DID][]byte),
		promotedIdent:   make(map[atmos.DID]int64),
		promotedAccount: make(map[atmos.DID]int64),
		advancingChain:  make(map[atmos.DID]struct{}), // hypercerts: TECH-1011
		repairedFloor:   make(map[atmos.DID]string),   // hypercerts: TECH-1011
	}
	p.flushCond = sync.NewCond(&p.mu) // hypercerts: TECH-1011
	return p
}

func chainKey(did atmos.DID) []byte {
	return []byte(chainPrefix + string(did))
}

func hostKey(did atmos.DID) []byte {
	return []byte(hostPrefix + string(did))
}

func identKey(did atmos.DID) []byte {
	return []byte(identPrefix + string(did))
}

func acctKey(did atmos.DID) []byte {
	return []byte(acctPrefix + string(did))
}

func (p *PebbleStateStore) LoadChain(_ context.Context, did atmos.DID) (*atmossync.ChainState, error) {
	p.mu.Lock()
	var buf []byte
	if pending, ok := p.pendingChain[did]; ok {
		buf = append([]byte(nil), pending.buf...)
	} else if promoted, ok := p.promotedChain[did]; ok {
		buf = append([]byte(nil), promoted...)
	} else if committed, ok := p.committedChain.get(did); ok { // hypercerts: TECH-1011, upstream 63415ac
		buf = append([]byte(nil), committed...)
	}
	_, blocked := p.blockedChain[did]
	p.mu.Unlock()
	if buf != nil {
		state, err := decodeChainState(buf)
		if err != nil {
			return nil, fmt.Errorf("syncstate: load staged chain %s: %w", did, err)
		}
		return &state, nil
	}

	val, closer, err := p.s.Get(chainKey(did))
	if errors.Is(err, store.ErrNotFound) {
		if blocked {
			// hypercerts: see blockedChainPlaceholder.
			return blockedChainPlaceholder(), nil
		}
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("syncstate: load chain %s: %w", did, err)
	}
	defer func() { _ = closer.Close() }()

	state, err := decodeChainState(val)
	if err != nil {
		return nil, fmt.Errorf("syncstate: load chain %s: %w", did, err)
	}
	return &state, nil
}

func (p *PebbleStateStore) SaveChain(_ context.Context, did atmos.DID, state atmossync.ChainState) error {
	buf, err := encodeChainState(state)
	if err != nil {
		return fmt.Errorf("syncstate: save chain %s: %w", did, err)
	}
	p.mu.Lock()
	// hypercerts: ignore stale SaveChain below a repaired floor (TECH-1011).
	if floor, ok := p.repairedFloor[did]; ok && state.Rev < floor {
		p.mu.Unlock()
		return nil
	}
	p.pendingChain[did] = pendingChainState{buf: append([]byte(nil), buf...), rev: state.Rev}
	p.mu.Unlock()
	return nil
}

func (p *PebbleStateStore) LoadHosting(_ context.Context, did atmos.DID) (*atmossync.HostingState, error) {
	p.mu.Lock()
	var buf []byte
	if pending, ok := p.pendingHosting[did]; ok {
		buf = append([]byte(nil), pending.buf...)
	} else if promoted, ok := p.promotedHosting[did]; ok {
		buf = append([]byte(nil), promoted...)
	}
	p.mu.Unlock()
	if buf != nil {
		state, err := decodeHostingState(buf)
		if err != nil {
			return nil, fmt.Errorf("syncstate: load staged hosting %s: %w", did, err)
		}
		return &state, nil
	}

	val, closer, err := p.s.Get(hostKey(did))
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("syncstate: load hosting %s: %w", did, err)
	}
	defer func() { _ = closer.Close() }()

	state, err := decodeHostingState(val)
	if err != nil {
		return nil, fmt.Errorf("syncstate: load hosting %s: %w", did, err)
	}
	return &state, nil
}

// LoadAppliedHosting returns the hosting state for did EXCLUDING pending
// entries: promoted-but-unflushed state first, then pebble. Pending state
// is staged at verification time, possibly by a later pipelined event
// whose rows have not been appended yet, so it must not inform decisions
// about what has already been applied to the archive. The live consumer
// uses this view to detect relay-replayed #account events: an event whose
// seq is at or below this seq has already had its row appended (per-DID
// delivery is seq-ordered and promotion happens synchronously after
// append), so a second delivery is a relay duplicate, not new data.
func (p *PebbleStateStore) LoadAppliedHosting(_ context.Context, did atmos.DID) (*atmossync.HostingState, error) {
	p.mu.Lock()
	var buf []byte
	if promoted, ok := p.promotedHosting[did]; ok {
		buf = append([]byte(nil), promoted...)
	}
	p.mu.Unlock()
	if buf == nil {
		return p.loadDurableHosting(did)
	}
	state, err := decodeHostingState(buf)
	if err != nil {
		return nil, fmt.Errorf("syncstate: load applied hosting %s: %w", did, err)
	}
	return &state, nil
}

// hypercerts: LoadDurableHosting returns the hosting state persisted in Pebble,
// excluding pending and promoted in-memory entries. Repair drain uses
// it to decide whether an inbox account row is superseded: a durable
// row/state pair written in the same batch can never be ahead of the
// archive, while in-memory promotion could be left behind by a failed
// append.
func (p *PebbleStateStore) LoadDurableHosting(_ context.Context, did atmos.DID) (*atmossync.HostingState, error) {
	return p.loadDurableHosting(did)
}

func (p *PebbleStateStore) loadDurableHosting(did atmos.DID) (*atmossync.HostingState, error) {
	val, closer, err := p.s.Get(hostKey(did))
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("syncstate: load applied hosting %s: %w", did, err)
	}
	buf := append([]byte(nil), val...)
	_ = closer.Close()
	state, err := decodeHostingState(buf)
	if err != nil {
		return nil, fmt.Errorf("syncstate: load applied hosting %s: %w", did, err)
	}
	return &state, nil
}

func (p *PebbleStateStore) SaveHosting(_ context.Context, did atmos.DID, state atmossync.HostingState) error {
	buf, err := encodeHostingState(state)
	if err != nil {
		return fmt.Errorf("syncstate: save hosting %s: %w", did, err)
	}
	p.mu.Lock()
	p.pendingHosting[did] = pendingHostingState{buf: append([]byte(nil), buf...), seq: state.Seq}
	p.mu.Unlock()
	return nil
}

// LoadAppliedIdentitySeq returns the highest #identity seq whose row
// has been appended for did (promoted-but-unflushed first, then
// pebble), or 0 when the DID has never had an identity row. The live
// consumer uses it to detect relay-replayed #identity events (#234) —
// the exact analogue of LoadAppliedHosting for a kind atmos does not
// verify, so jetstream owns the whole lifecycle.
func (p *PebbleStateStore) LoadAppliedIdentitySeq(_ context.Context, did atmos.DID) (int64, error) {
	p.mu.Lock()
	seq, ok := p.promotedIdent[did]
	p.mu.Unlock()
	if ok {
		return seq, nil
	}
	return p.loadDurableIdentitySeq(did)
}

// hypercerts: LoadDurableIdentitySeq returns the applied #identity seq persisted in
// Pebble, excluding promoted-but-unflushed in-memory state.
func (p *PebbleStateStore) LoadDurableIdentitySeq(_ context.Context, did atmos.DID) (int64, error) {
	return p.loadDurableIdentitySeq(did)
}

func (p *PebbleStateStore) loadDurableIdentitySeq(did atmos.DID) (int64, error) {
	val, closer, err := p.s.Get(identKey(did))
	if errors.Is(err, store.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("syncstate: load applied identity seq %s: %w", did, err)
	}
	defer func() { _ = closer.Close() }()
	got, err := decodeIdentitySeq(val)
	if err != nil {
		return 0, fmt.Errorf("syncstate: load applied identity seq %s: %w", did, err)
	}
	return got, nil
}

// LoadAppliedAccountSeq returns the highest #account seq whose row has
// been appended for did (promoted-but-unflushed first, then pebble), or
// 0 when the DID has never had an account row. This is Jetstream's
// archive-owned replay ratchet; it deliberately does not consult verifier
// hosting state, whose pending/promotion lifecycle has a different contract.
func (p *PebbleStateStore) LoadAppliedAccountSeq(_ context.Context, did atmos.DID) (int64, error) {
	p.mu.Lock()
	seq, ok := p.promotedAccount[did]
	p.mu.Unlock()
	if ok {
		return seq, nil
	}
	return p.loadDurableAccountSeq(did)
}

// hypercerts: LoadDurableAccountSeq returns the applied #account seq persisted in
// Pebble, excluding promoted-but-unflushed in-memory state.
func (p *PebbleStateStore) LoadDurableAccountSeq(_ context.Context, did atmos.DID) (int64, error) {
	return p.loadDurableAccountSeq(did)
}

func (p *PebbleStateStore) loadDurableAccountSeq(did atmos.DID) (int64, error) {
	val, closer, err := p.s.Get(acctKey(did))
	if errors.Is(err, store.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("syncstate: load applied account seq %s: %w", did, err)
	}
	defer func() { _ = closer.Close() }()
	got, err := decodeIdentitySeq(val)
	if err != nil {
		return 0, fmt.Errorf("syncstate: load applied account seq %s: %w", did, err)
	}
	return got, nil
}

// RecordIdentitySeq stages the applied #identity seq for did, to be
// flushed by the next StageFlush batch. Ratchet-only: a seq at or
// below the staged value is ignored, so out-of-order calls can never
// move the guard backwards. Callers must invoke it from the writer's
// OnAppend hook — after the row is buffered, before its block can
// flush. That ordering guarantees the ratchet is staged before ANY
// cursor batch that could cover the row commits (a full-block flush inside
// Append stages the durable batch synchronously), so a durable identity row
// always has a durable ratchet, and the flush batch commits after the segment
// fsync, so a durable ratchet value always has its row durable too.
func (p *PebbleStateStore) RecordIdentitySeq(did atmos.DID, seq int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cur, ok := p.promotedIdent[did]; ok && cur >= seq {
		return
	}
	p.promotedIdent[did] = seq
}

// RecordAccountSeq stages the applied #account seq for did, to be flushed
// by the next StageFlush batch. Ratchet-only, with the same append-before-
// flush ordering requirement as RecordIdentitySeq.
func (p *PebbleStateStore) RecordAccountSeq(did atmos.DID, seq int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cur, ok := p.promotedAccount[did]; ok && cur >= seq {
		return
	}
	p.promotedAccount[did] = seq
}

// hypercerts: StageAppliedIdentitySeq writes the #identity applied-seq ratchet into the
// caller's durable batch and keeps the in-memory promoted view in step until
// the batch commits. Repair drain calls it from the writer's finalize hook so
// the ratchet and the archived row commit atomically: a failed append leaves
// no in-memory ratchet ahead of the archive, and a crash after the commit
// leaves both durable. finish(committed) must be called after the commit
// attempt; it restores the previous promoted view on failure.
func (p *PebbleStateStore) StageAppliedIdentitySeq(b *pebble.Batch, did atmos.DID, seq int64) (func(bool), error) {
	if seq <= 0 {
		return func(bool) {
			// hypercerts: no applied identity state to stage.
		}, nil
	}
	durable, err := p.loadDurableIdentitySeq(did)
	if err != nil {
		return nil, err
	}
	if seq <= durable {
		return func(bool) {
			// hypercerts: durable ratchet already covers seq.
		}, nil
	}
	buf := encodeIdentitySeq(seq)
	if err := b.Set(identKey(did), buf, nil); err != nil {
		return nil, fmt.Errorf("syncstate: stage applied identity seq %s: %w", did, err)
	}
	prev, hadPrev, staged := p.promoteStagedIdentity(did, seq)
	return p.finishStagedIdentity(did, seq, prev, hadPrev, staged), nil
}

// hypercerts: promoteStagedIdentity updates the in-memory identity ratchet for
// a durable batch write and returns the previous state needed to roll it back.
func (p *PebbleStateStore) promoteStagedIdentity(did atmos.DID, seq int64) (prev int64, hadPrev bool, staged int64) {
	p.mu.Lock()
	prev, hadPrev = p.promotedIdent[did]
	staged = seq
	if hadPrev && prev > staged {
		staged = prev
	} else {
		p.promotedIdent[did] = seq
	}
	p.mu.Unlock()
	return prev, hadPrev, staged
}

// hypercerts: finishStagedIdentity builds the one-shot finish callback for a
// staged identity ratchet write.
func (p *PebbleStateStore) finishStagedIdentity(did atmos.DID, seq, prev int64, hadPrev bool, staged int64) func(bool) {
	finished := false
	return func(committed bool) {
		if finished {
			return
		}
		finished = true
		p.mu.Lock()
		defer p.mu.Unlock()
		if committed {
			p.commitStagedIdentityLocked(did, seq)
			return
		}
		p.rollbackStagedIdentityLocked(did, prev, hadPrev, staged)
	}
}

// hypercerts: commitStagedIdentityLocked clears a promoted identity ratchet
// covered by the committed durable batch.
func (p *PebbleStateStore) commitStagedIdentityLocked(did atmos.DID, seq int64) {
	if cur, ok := p.promotedIdent[did]; ok && cur <= seq {
		delete(p.promotedIdent, did)
	}
}

// hypercerts: rollbackStagedIdentityLocked restores the promoted identity
// ratchet after a failed batch commit.
func (p *PebbleStateStore) rollbackStagedIdentityLocked(did atmos.DID, prev int64, hadPrev bool, staged int64) {
	cur, ok := p.promotedIdent[did]
	if !ok || cur != staged {
		return
	}
	if hadPrev {
		p.promotedIdent[did] = prev
	} else {
		delete(p.promotedIdent, did)
	}
}

// hypercerts: StageAppliedAccountRow writes the #account applied-seq ratchet and, when
// present, verifier hosting state into the caller's durable batch. It mirrors
// StageAppliedIdentitySeq: both durable keys and the archived account row
// commit atomically, and a failed commit restores any promoted entries it
// touched so no applied state can run ahead of the archive.
func (p *PebbleStateStore) StageAppliedAccountRow(b *pebble.Batch, did atmos.DID, seq int64, hosting *atmossync.HostingState) (func(bool), error) {
	var writeAccount bool
	if seq > 0 {
		durable, err := p.loadDurableAccountSeq(did)
		if err != nil {
			return nil, err
		}
		if seq > durable {
			if err := b.Set(acctKey(did), encodeIdentitySeq(seq), nil); err != nil {
				return nil, fmt.Errorf("syncstate: stage applied account seq %s: %w", did, err)
			}
			writeAccount = true
		}
	}

	var hostingBuf []byte
	var hostingSeq int64
	if hosting != nil && hosting.Seq > 0 {
		durable, err := p.loadDurableHosting(did)
		if err != nil {
			return nil, err
		}
		if durable == nil || hosting.Seq > durable.Seq {
			buf, err := encodeHostingState(*hosting)
			if err != nil {
				return nil, fmt.Errorf("syncstate: stage applied hosting %s: %w", did, err)
			}
			if err := b.Set(hostKey(did), buf, nil); err != nil {
				return nil, fmt.Errorf("syncstate: stage applied hosting %s: %w", did, err)
			}
			hostingBuf = buf
			hostingSeq = hosting.Seq
		}
	}
	if !writeAccount && hostingBuf == nil {
		return func(bool) {
			// hypercerts: no applied account state to stage.
		}, nil
	}

	p.mu.Lock()
	prevAccount, hadAccount := p.promotedAccount[did]
	stagedAccount := prevAccount
	if writeAccount && (!hadAccount || prevAccount < seq) {
		p.promotedAccount[did] = seq
		stagedAccount = seq
	}
	prevHosting, hadHosting := p.promotedHosting[did]
	stagedHosting := prevHosting
	if hostingBuf != nil {
		replace := !hadHosting
		if hadHosting {
			if st, err := decodeHostingState(prevHosting); err != nil || st.Seq < hostingSeq {
				replace = true
			}
		}
		if replace {
			stagedHosting = append([]byte(nil), hostingBuf...)
			p.promotedHosting[did] = stagedHosting
		}
	}
	p.mu.Unlock()

	finished := false
	return func(committed bool) {
		if finished {
			return
		}
		finished = true
		p.mu.Lock()
		defer p.mu.Unlock()
		if committed {
			if writeAccount {
				if cur, ok := p.promotedAccount[did]; ok && cur <= seq {
					delete(p.promotedAccount, did)
				}
			}
			if hostingBuf != nil {
				if cur, ok := p.promotedHosting[did]; ok {
					if st, err := decodeHostingState(cur); err != nil || st.Seq <= hostingSeq {
						delete(p.promotedHosting, did)
					}
				}
				if pending, ok := p.pendingHosting[did]; ok && pending.seq <= hostingSeq {
					delete(p.pendingHosting, did)
				}
			}
			return
		}
		if writeAccount {
			if cur, ok := p.promotedAccount[did]; ok && cur == stagedAccount {
				if hadAccount {
					p.promotedAccount[did] = prevAccount
				} else {
					delete(p.promotedAccount, did)
				}
			}
		}
		if hostingBuf != nil {
			if cur, ok := p.promotedHosting[did]; ok && bytes.Equal(cur, stagedHosting) {
				if hadHosting {
					p.promotedHosting[did] = prevHosting
				} else {
					delete(p.promotedHosting, did)
				}
			}
		}
	}, nil
}

// PromoteChain marks the pending chain entry for did as flushable iff
// its rev is <= maxRev — i.e. it was produced by the upstream event
// whose rows the caller just finished appending (or an earlier one).
// A pending entry with a newer rev belongs to a later pipelined event
// whose rows have not landed yet; it stays pending.
func (p *PebbleStateStore) PromoteChain(did atmos.DID, maxRev string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, blocked := p.blockedChain[did]; blocked {
		delete(p.pendingChain, did)
		return
	}
	pending, ok := p.pendingChain[did]
	if !ok || pending.rev > maxRev {
		return
	}
	// hypercerts: drop stale pending entries below a repaired floor (TECH-1011).
	if floor, ok := p.repairedFloor[did]; ok && pending.rev < floor {
		delete(p.pendingChain, did)
		return
	}
	p.promotedChain[did] = pending.buf
	delete(p.pendingChain, did)
}

// hypercerts: BlockChainPromotion records that the consumer refused to archive
// a verified repository state for did. Until a later sync for the DID is
// reconciled, no chain state for it is promoted, so durable verifier state
// cannot move across the archive gap, whichever event staged it and whenever.
// Staged state is dropped now and again at each promotion attempt. Where the
// DID has earlier chain state, the verifier falls back to it and the DID's
// next commit repairs through the ordinary resync path. The block is in
// memory only.
//
// Where the DID has no earlier chain state, LoadChain returns
// blockedChainPlaceholder instead of nil, so the next commit takes the same
// chain-break path, which attempts a resync, rather than being verified as a
// first sighting. Either way the DID's commits are not archived until a resync
// for it is reconciled.
//
// Known limitation: the block does not survive a restart. After one, a DID
// that still has no chain state is verified as a first sighting and its
// commit deltas are archived without repairing the gap, until a later sync
// for the DID is reconciled; records present only in the dropped sync stay
// missing until recovery. A durable marker was deliberately not added, to
// keep this store close to upstream Jetstream; the recovery sink covers the
// gap on a best-effort basis. Three cases are not repaired while blocked
// either, for a DID with or without earlier state: a commit already verified
// against the dropped sync's staged state before the block, a commit the
// verifier accepts without a chain check (Sync 1.0 shape), and a commit
// buffered during a resync whose fetched state is discarded before the
// verifier replays it, which is reported as a failed replay and not retried.
func (p *PebbleStateStore) BlockChainPromotion(did atmos.DID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.blockedChain == nil {
		p.blockedChain = map[atmos.DID]struct{}{}
	}
	p.blockedChain[did] = struct{}{}
	delete(p.pendingChain, did)
}

// hypercerts: blockedChainPlaceholder stands in for the chain state of a
// blocked DID that has none, so the verifier takes its chain-break path (a
// resync whose replacement can be reconciled and lift the block) instead of
// its first-sighting path. The empty revision sorts below every valid
// revision, so no commit is dropped as a replay and no fetched repository is
// rejected as a regression; a sync or fetched commit that itself carries an
// empty revision is malformed and is not processed. The data root is a fresh
// random CID on every load, so an inverted root, an upstream-declared
// prevData or a sync data root cannot be made to match it; a zero CID would
// not do, because the verifier's lenient inversion accepts a commit without
// prevData against it. The value is only ever returned: it is never staged or
// promoted, and the verifier saves the commit's own or the fetched root,
// never the loaded one, when they differ.
func blockedChainPlaceholder() *atmossync.ChainState {
	var nonce [32]byte
	_, _ = rand.Read(nonce[:])
	return &atmossync.ChainState{Data: cbor.ComputeCID(cbor.CodecRaw, nonce[:])}
}

// UnblockChainPromotion lifts the block once a sync for did was reconciled
// into the archive.
func (p *PebbleStateStore) UnblockChainPromotion(did atmos.DID) {
	p.mu.Lock()
	delete(p.blockedChain, did)
	p.mu.Unlock()
}

// hypercerts: IsChainPromotionBlocked reports whether did is currently
// promotion-blocked pending syncReconciled (TECH-1011).
func (p *PebbleStateStore) IsChainPromotionBlocked(did atmos.DID) bool {
	p.mu.Lock()
	_, blocked := p.blockedChain[did]
	p.mu.Unlock()
	return blocked
}

// hypercerts: StageRepairedChain prepares a chain-state advance to be written
// into the caller's own durable batch (for example the snapshot publisher's
// final chunk batch). The returned stage callback sets the chain key; finish
// must be called after the batch commit attempt so in-memory promotion/cache
// state is updated only when the batch committed. advancingChain prevents
// StageFlush from staging a stale promoted value for the same DID into the
// same or a concurrent batch while the caller owns the write. Ratchet-only:
// an advance at or below the known durable revision returns a no-op stage.
// A promotion-blocked DID returns ErrChainPromotionBlocked unless the caller
// explicitly authorizes lifting the block after a successful durable
// reconciliation (allowUnblock=true, e.g. a valid scoped sync). The caller
// must lift the block only after its durable batch commits.
func (p *PebbleStateStore) StageRepairedChain(ctx context.Context, did atmos.DID, rev string, data cbor.CID, allowUnblock bool) (func(*pebble.Batch) error, func(bool), error) {
	buf, err := encodeChainState(atmossync.ChainState{Rev: rev, Data: data})
	if err != nil {
		return nil, nil, fmt.Errorf("syncstate: stage repaired chain %s: %w", did, err)
	}
	committedBuf, hasCommitted, floor, hasFloor, stop, err := p.reserveChainAdvance(ctx, did, allowUnblock)
	defer stop()
	if err != nil {
		return nil, nil, err
	}
	release := func(committed bool) {
		p.releaseChainAdvance(did, rev, buf, committed)
	}

	durableRev, hasDurable, err := p.durableChainRev(did, committedBuf, hasCommitted, floor, hasFloor)
	if err != nil {
		release(false)
		return nil, nil, fmt.Errorf("syncstate: stage repaired chain %s: %w", did, err)
	}
	if hasDurable && rev <= durableRev {
		release(false)
		return func(*pebble.Batch) error { return nil }, func(bool) {
			// hypercerts: no repaired chain write is needed.
		}, nil
	}

	stage := func(b *pebble.Batch) error {
		if err := b.Set(chainKey(did), buf, nil); err != nil {
			return fmt.Errorf("syncstate: stage repaired chain %s: %w", did, err)
		}
		return nil
	}
	return stage, singleShotChainFinish(release), nil
}

// hypercerts: reserveChainAdvance waits for in-flight flush/advance windows on
// did, rejects a promotion-blocked DID unless allowed, and marks the advance
// in flight while returning the durable inputs needed by StageRepairedChain.
func (p *PebbleStateStore) reserveChainAdvance(ctx context.Context, did atmos.DID, allowUnblock bool) (committedBuf []byte, hasCommitted bool, floor string, hasFloor bool, stop func() bool, err error) {
	p.mu.Lock()
	stop = context.AfterFunc(ctx, func() {
		p.mu.Lock()
		p.flushCond.Broadcast()
		p.mu.Unlock()
	})
	for {
		_, inFlightFlush := p.capturedChain[did]
		_, inFlightAdvance := p.advancingChain[did]
		if !inFlightFlush && !inFlightAdvance {
			break
		}
		if ctx.Err() != nil {
			p.mu.Unlock()
			return nil, false, "", false, stop, ctx.Err()
		}
		p.flushCond.Wait()
	}
	committedBuf, hasCommitted = p.committedChain.get(did)
	if hasCommitted {
		committedBuf = append([]byte(nil), committedBuf...)
	}
	floor, hasFloor = p.repairedFloor[did]
	if _, blocked := p.blockedChain[did]; blocked && !allowUnblock {
		p.mu.Unlock()
		return nil, false, "", false, stop, ErrChainPromotionBlocked
	}
	if p.advancingChain == nil {
		p.advancingChain = make(map[atmos.DID]struct{})
	}
	p.advancingChain[did] = struct{}{}
	p.mu.Unlock()
	return committedBuf, hasCommitted, floor, hasFloor, stop, nil
}

// hypercerts: releaseChainAdvance applies the committed chain advance or
// releases the in-flight marker after a failed/no-op stage.
func (p *PebbleStateStore) releaseChainAdvance(did atmos.DID, rev string, buf []byte, committed bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if committed {
		p.commitRepairedChainLocked(did, rev, buf)
	}
	delete(p.advancingChain, did)
	p.flushCond.Broadcast()
}

// hypercerts: commitRepairedChainLocked updates promoted/pending/committed
// chain state and the repaired floor after a repaired chain batch commits.
func (p *PebbleStateStore) commitRepairedChainLocked(did atmos.DID, rev string, buf []byte) {
	if pend, ok := p.pendingChain[did]; ok && pend.rev <= rev {
		delete(p.pendingChain, did)
	}
	if promoted, ok := p.promotedChain[did]; ok {
		if st, decErr := decodeChainState(promoted); decErr != nil || st.Rev <= rev {
			delete(p.promotedChain, did)
		}
	}
	p.committedChain.put(did, buf)
	if cur, ok := p.repairedFloor[did]; !ok || rev > cur {
		p.repairedFloor[did] = rev
	}
}

// hypercerts: singleShotChainFinish wraps a release callback so it runs at
// most once.
func singleShotChainFinish(release func(bool)) func(bool) {
	finished := false
	return func(committed bool) {
		if finished {
			return
		}
		finished = true
		release(committed)
	}
}

// hypercerts: AdvanceReconciledChain moves a DID's durable chain state to a
// repaired full-repo replacement the verifier can never reach itself: the
// PDS's getRepo CAR omits record blocks its own MST references, so the
// verifier's resync walk fails forever, while the fork-owned retry runner
// applied the replacement (minus PDS-confirmed unserved records) durably.
// Advancing to the fetched commit's (rev, data) lets the DID's next live
// commit verify against the repaired state instead of chain-breaking into
// a resync loop forever (TECH-1011, alluvium c103e90's recovery half).
//
// Ratchet-only against durable state: a rev at or below the durable committed
// state (or an existing repairedFloor) is ignored, so a stale repair can never
// regress durable chain state. Unpromoted pending or promoted entries newer
// than rev do NOT suppress the durable commit (otherwise a crash or dropped
// pending event would leave durable state stale) and are preserved in memory;
// older pending/promoted entries (<= rev) are removed. A promotion-blocked DID
// returns ErrChainPromotionBlocked without advancing: its block is the
// consumer's reconciliation decision, lifted by syncReconciled, not by this
// path. Pebble I/O runs outside p.mu while advancingChain[did] prevents
// StageFlush from racing the same DID. Callers must invoke it only after the
// repaired rows are durable — the retry runner does, after DrainDurability and
// before OnComplete.
func (p *PebbleStateStore) AdvanceReconciledChain(ctx context.Context, did atmos.DID, rev string, data cbor.CID) error {
	buf, err := encodeChainState(atmossync.ChainState{Rev: rev, Data: data})
	if err != nil {
		return fmt.Errorf("syncstate: advance reconciled chain %s: %w", did, err)
	}

	p.mu.Lock()
	stop := context.AfterFunc(ctx, func() {
		p.mu.Lock()
		p.flushCond.Broadcast()
		p.mu.Unlock()
	})
	defer stop()

	for {
		_, inFlightFlush := p.capturedChain[did]
		_, inFlightAdvance := p.advancingChain[did]
		if !inFlightFlush && !inFlightAdvance {
			break
		}
		if ctx.Err() != nil {
			p.mu.Unlock()
			return ctx.Err()
		}
		p.flushCond.Wait()
	}

	if _, blocked := p.blockedChain[did]; blocked {
		p.mu.Unlock()
		return ErrChainPromotionBlocked
	}
	if p.advancingChain == nil {
		p.advancingChain = make(map[atmos.DID]struct{})
	}
	p.advancingChain[did] = struct{}{}
	committedBuf, hasCommitted := p.committedChain.get(did)
	if hasCommitted {
		committedBuf = append([]byte(nil), committedBuf...)
	}
	floor, hasFloor := p.repairedFloor[did]
	p.mu.Unlock()

	releaseAdvance := func() {
		p.mu.Lock()
		delete(p.advancingChain, did)
		p.flushCond.Broadcast()
		p.mu.Unlock()
	}
	released := false
	defer func() {
		if !released {
			releaseAdvance()
		}
	}()

	durableRev, hasDurable, err := p.durableChainRev(did, committedBuf, hasCommitted, floor, hasFloor)
	if err != nil {
		return fmt.Errorf("syncstate: advance reconciled chain %s: %w", did, err)
	}
	if hasDurable && rev <= durableRev {
		p.mu.Lock()
		_, blocked := p.blockedChain[did]
		delete(p.advancingChain, did)
		p.flushCond.Broadcast()
		released = true
		p.mu.Unlock()
		if blocked {
			return ErrChainPromotionBlocked
		}
		return nil
	}

	// hypercerts: The durable write is scoped to this DID's own key in its
	// own batch and runs outside p.mu so live LoadChain/SaveChain/PromoteChain
	// never stall on Pebble fsync. advancingChain[did] keeps StageFlush from
	// staging an older promoted value for this DID concurrently. Flush must
	// not run from the retry goroutine: it would commit other DIDs' entries
	// whose event rows the consumer has not fsynced yet (TECH-1011).
	b := p.s.NewBatch()
	defer func() { _ = b.Close() }()
	if err := b.Set(chainKey(did), buf, nil); err != nil {
		return fmt.Errorf("syncstate: advance reconciled chain %s: %w", did, err)
	}
	if err := p.s.Commit(b, store.SyncWrites); err != nil {
		return fmt.Errorf("syncstate: advance reconciled chain %s: %w", did, err)
	}

	p.mu.Lock()
	if pend, ok := p.pendingChain[did]; ok && pend.rev <= rev {
		delete(p.pendingChain, did)
	}
	if promoted, ok := p.promotedChain[did]; ok {
		if st, decErr := decodeChainState(promoted); decErr != nil || st.Rev <= rev {
			delete(p.promotedChain, did)
		}
	}
	p.committedChain.put(did, buf)
	if cur, ok := p.repairedFloor[did]; !ok || rev > cur {
		p.repairedFloor[did] = rev
	}
	_, blocked := p.blockedChain[did]
	delete(p.advancingChain, did)
	p.flushCond.Broadcast()
	released = true
	p.mu.Unlock()
	if blocked {
		return ErrChainPromotionBlocked
	}
	return nil
}

// hypercerts: durableChainRev reads the highest durable chain revision for did
// from committedChain (or Pebble when uncached) and repairedFloor, without
// holding p.mu across disk I/O (TECH-1011).
func (p *PebbleStateStore) durableChainRev(did atmos.DID, committedBuf []byte, hasCommitted bool, floor string, hasFloor bool) (string, bool, error) {
	var newest string
	var has bool
	consider := func(rev string) {
		if !has || rev > newest {
			newest = rev
			has = true
		}
	}
	if hasFloor {
		consider(floor)
	}
	if hasCommitted {
		st, err := decodeChainState(committedBuf)
		if err != nil {
			return "", false, err
		}
		consider(st.Rev)
		return newest, has, nil
	}
	val, closer, err := p.s.Get(chainKey(did))
	if errors.Is(err, store.ErrNotFound) {
		return newest, has, nil
	}
	if err != nil {
		return "", false, err
	}
	st, err := decodeChainState(val)
	_ = closer.Close()
	if err != nil {
		return "", false, err
	}
	consider(st.Rev)
	return newest, has, nil
}

// PromoteHosting marks the pending hosting entry for did as flushable
// iff its source #account event seq is <= maxSeq — i.e. the archived
// KindAccount row the caller just appended (UpstreamRelayCursor) is
// the event that produced it, or a later one. A redelivered account
// row (which the verifier replay-drops without re-staging) carries an
// older seq and can never promote a newer event's pending state.
func (p *PebbleStateStore) PromoteHosting(did atmos.DID, maxSeq int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pending, ok := p.pendingHosting[did]
	if !ok || pending.seq > maxSeq {
		return
	}
	p.promotedHosting[did] = pending.buf
	delete(p.pendingHosting, did)
}

// StageFlush adds all PROMOTED verifier state writes to b and records
// the staged values so CommitStaged can clear exactly them. Pending
// (not yet promoted) entries are never flushed — their event rows are
// not durable yet.
func (p *PebbleStateStore) StageFlush(b *pebble.Batch) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.capturedChain = make(map[atmos.DID][]byte, len(p.promotedChain))
	p.capturedHosting = make(map[atmos.DID][]byte, len(p.promotedHosting))
	p.capturedIdent = make(map[atmos.DID]int64, len(p.promotedIdent))
	p.capturedAccount = make(map[atmos.DID]int64, len(p.promotedAccount))
	for did, val := range p.promotedChain {
		// hypercerts: defer DIDs with an in-flight AdvanceReconciledChain to the
		// next flush batch so an older promoted value cannot race and overwrite
		// the repair commit (TECH-1011).
		if _, advancing := p.advancingChain[did]; advancing {
			continue
		}
		if err := b.Set(chainKey(did), val, nil); err != nil {
			p.clearCapturedLocked() // hypercerts: TECH-1011
			return fmt.Errorf("syncstate: stage chain %s: %w", did, err)
		}
		p.capturedChain[did] = val
	}
	for did, val := range p.promotedHosting {
		if err := b.Set(hostKey(did), val, nil); err != nil {
			p.clearCapturedLocked() // hypercerts: TECH-1011
			return fmt.Errorf("syncstate: stage hosting %s: %w", did, err)
		}
		p.capturedHosting[did] = val
	}
	for did, seq := range p.promotedIdent {
		if err := b.Set(identKey(did), encodeIdentitySeq(seq), nil); err != nil {
			p.clearCapturedLocked() // hypercerts: TECH-1011
			return fmt.Errorf("syncstate: stage identity seq %s: %w", did, err)
		}
		p.capturedIdent[did] = seq
	}
	for did, seq := range p.promotedAccount {
		if err := b.Set(acctKey(did), encodeIdentitySeq(seq), nil); err != nil {
			p.clearCapturedLocked() // hypercerts: TECH-1011
			return fmt.Errorf("syncstate: stage account seq %s: %w", did, err)
		}
		p.capturedAccount[did] = seq
	}
	return nil
}

// CommitStaged clears the promoted entries captured by the most recent
// StageFlush after that batch commits successfully, and caches the chain
// states it wrote for LoadChain. Entries promoted
// (or re-saved) after the capture are left in place for the next flush
// — clearing the whole map here would silently discard a write that
// was never in the batch.
func (p *PebbleStateStore) CommitStaged() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for did, captured := range p.capturedChain {
		if cur, ok := p.promotedChain[did]; ok && bytes.Equal(cur, captured) {
			delete(p.promotedChain, did)
		}
		// hypercerts: Even when a newer promotion superseded it, this is
		// what pebble now holds and the promotion still shadows it in
		// LoadChain (TECH-1011, upstream 63415ac).
		p.committedChain.put(did, captured)
	}
	for did, captured := range p.capturedHosting {
		if cur, ok := p.promotedHosting[did]; ok && bytes.Equal(cur, captured) {
			delete(p.promotedHosting, did)
		}
	}
	for did, captured := range p.capturedIdent {
		if cur, ok := p.promotedIdent[did]; ok && cur == captured {
			delete(p.promotedIdent, did)
		}
	}
	for did, captured := range p.capturedAccount {
		if cur, ok := p.promotedAccount[did]; ok && cur == captured {
			delete(p.promotedAccount, did)
		}
	}
	p.clearCapturedLocked()
}

// hypercerts: clearCapturedLocked drops captured flush maps and wakes any
// AdvanceReconciledChain waiters. Caller must hold p.mu (TECH-1011).
func (p *PebbleStateStore) clearCapturedLocked() {
	p.capturedChain = nil
	p.capturedHosting = nil
	p.capturedIdent = nil
	p.capturedAccount = nil
	p.flushCond.Broadcast()
}

// hypercerts: AbortStaged clears the captured-flush snapshot after a staged
// batch fails to commit, leaving promoted entries intact for the next flush
// and waking any AdvanceReconciledChain waiters (TECH-1011).
func (p *PebbleStateStore) AbortStaged() {
	p.mu.Lock()
	p.clearCapturedLocked()
	p.mu.Unlock()
}

// Flush commits promoted state by itself, outside the consumer's
// cursor batch. Used on shutdown paths (after the consumer's writer
// has fsynced everything it appended) and by tests. Pending entries
// are deliberately NOT flushed: their events' rows may never have been
// appended, and committing them would let verifier state run ahead of
// the archive across a restart.
func (p *PebbleStateStore) Flush() error {
	b := p.s.NewBatch()
	defer func() { _ = b.Close() }()
	if err := p.StageFlush(b); err != nil {
		return err
	}
	if err := p.s.Commit(b, store.SyncWrites); err != nil {
		p.AbortStaged() // hypercerts: TECH-1011
		return fmt.Errorf("syncstate: flush: %w", err)
	}
	p.CommitStaged()
	return nil
}

// Delete atomically removes both chain and hosting state for did via
// a single pebble batch with Sync. Atomicity is required by the
// StateStore contract.
//
// Delete must not race the consumer's StageFlush/CommitStaged window:
// today nothing calls it (atmos documents it for operator tooling), but
// a future caller must run it on the consumer goroutine or while the
// consumer is stopped, or a captured promoted entry could be re-written
// by the in-flight cursor batch after this delete commits.
func (p *PebbleStateStore) Delete(_ context.Context, did atmos.DID) error {
	p.mu.Lock()
	delete(p.pendingChain, did)
	delete(p.pendingHosting, did)
	delete(p.promotedChain, did)
	delete(p.promotedHosting, did)
	delete(p.promotedIdent, did)
	delete(p.promotedAccount, did)
	delete(p.capturedChain, did)
	delete(p.capturedHosting, did)
	delete(p.capturedIdent, did)
	delete(p.capturedAccount, did)
	p.committedChain.delete(did) // hypercerts: TECH-1011, upstream 63415ac
	delete(p.repairedFloor, did) // hypercerts: TECH-1011
	p.mu.Unlock()

	b := p.s.NewBatch()
	defer func() { _ = b.Close() }()

	if err := b.Delete(chainKey(did), nil); err != nil {
		return fmt.Errorf("syncstate: delete chain %s: %w", did, err)
	}
	if err := b.Delete(hostKey(did), nil); err != nil {
		return fmt.Errorf("syncstate: delete hosting %s: %w", did, err)
	}
	if err := b.Delete(identKey(did), nil); err != nil {
		return fmt.Errorf("syncstate: delete identity seq %s: %w", did, err)
	}
	if err := b.Delete(acctKey(did), nil); err != nil {
		return fmt.Errorf("syncstate: delete account seq %s: %w", did, err)
	}
	if err := p.s.Commit(b, store.SyncWrites); err != nil {
		return fmt.Errorf("syncstate: delete %s: %w", did, err)
	}
	return nil
}
