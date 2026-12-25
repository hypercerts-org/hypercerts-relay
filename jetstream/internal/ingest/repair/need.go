package repair

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/cockroachdb/pebble"
)

const (
	needKeyPrefix      = "hypercerts/repair/need/"
	lastFetchKeyPrefix = "hypercerts/repair/lastfetch/"
	needSchemaVer      = 1
	lastFetchSchemaVer = 1
)

type lastFetchRecord struct {
	Version   int       `json:"version"`
	DID       string    `json:"did"`
	FetchedAt time.Time `json:"fetchedAt"`
}

// Need is the durable payload-free repair obligation for one DID. RequiredRev
// requires a fetched rev at or above it (the exact failing commit rev);
// AfterRev requires a fetched rev strictly above it (the current chain rev
// when a #sync arrived and the target rev is unknown). Token changes on every
// obligation mutation so an older fetch cannot clear a newer note; Attempts,
// NextAttemptAt, and LastError carry durable retry state.
type Need struct {
	Version       int       `json:"version"`
	DID           string    `json:"did"`
	Reason        string    `json:"reason,omitempty"`
	RequiredRev   string    `json:"requiredRev,omitempty"`
	AfterRev      string    `json:"afterRev,omitempty"`
	Token         uint64    `json:"token"`
	Attempts      int       `json:"attempts,omitempty"`
	HardFailures  int       `json:"hardFailures,omitempty"`
	NextAttemptAt time.Time `json:"nextAttemptAt,omitempty"`
	LastError     string    `json:"lastError,omitempty"`
	CreatedAt     time.Time `json:"createdAt"`
	UpdatedAt     time.Time `json:"updatedAt"`

	// gen is an in-memory mutation generation used by the fetch scheduler's
	// lazy-delete heaps. It is never serialized.
	gen uint64
}

type bookingFailure struct{ err error }

type keyedMutex struct {
	mu    sync.Mutex
	locks map[string]*keyedEntry
}

type keyedEntry struct {
	mu   sync.Mutex
	refs int
}

func (k *keyedMutex) lock(key string) func() {
	k.mu.Lock()
	if k.locks == nil {
		k.locks = map[string]*keyedEntry{}
	}
	entry := k.locks[key]
	if entry == nil {
		entry = &keyedEntry{}
		k.locks[key] = entry
	}
	entry.refs++
	k.mu.Unlock()
	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		k.mu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(k.locks, key)
		}
		k.mu.Unlock()
	}
}

// NeedStore owns the durable per-DID repair need records. It never waits on
// job slots, stage/inbox budgets, downloads or workers: RequireRepair only
// merges the small payload-free record and fsyncs it through Pebble (which
// group-commits concurrent Sync writes). Fetch-scheduling updates preserve
// obligation fields and signal the scheduler.
type NeedStore struct {
	s           *store.Store
	now         func() time.Time
	mu          sync.Mutex
	needs       map[string]*Need
	lastFetches map[string]time.Time
	locks       keyedMutex

	lastToken     atomic.Uint64
	nextGenSeq    atomic.Uint64
	bookingFailed atomic.Pointer[bookingFailure]

	changed   map[string]struct{}
	changedCh chan struct{}

	// onAbandon runs after a note is durably abandoned (deleted) and before
	// it is removed from the in-memory map so the coordinator can log and
	// count it. onAbandoned runs after the per-DID lock is released so the
	// coordinator can persist the DID/job marker without a lock cycle.
	onAbandon   func(need *Need, cause, code string)
	onAbandoned func(need *Need)
}

// OpenNeedStore loads all durable repair needs from s. Notes are small
// payload-free records, so the count is deliberately uncapped; callers expose
// Count and OldestAge as gauges.
func OpenNeedStore(s *store.Store, now func() time.Time) (*NeedStore, error) {
	if s == nil {
		return nil, errors.New("repair: open need store: Store is required")
	}
	if now == nil {
		now = time.Now
	}
	n := &NeedStore{
		s: s, now: now, needs: map[string]*Need{}, lastFetches: map[string]time.Time{},
		changed: map[string]struct{}{}, changedCh: make(chan struct{}, 1),
	}
	if err := n.load(); err != nil {
		return nil, err
	}
	return n, nil
}

func needKey(did string) []byte { return []byte(needKeyPrefix + didHash(did)) }

func lastFetchKey(did string) []byte {
	return []byte(lastFetchKeyPrefix + didHash(did))
}

func encodeLastFetch(did string, at time.Time) ([]byte, error) {
	return json.Marshal(&lastFetchRecord{Version: lastFetchSchemaVer, DID: did, FetchedAt: at})
}

func decodeLastFetch(b []byte) (string, time.Time, error) {
	var rec lastFetchRecord
	if err := json.Unmarshal(b, &rec); err != nil {
		return "", time.Time{}, fmt.Errorf("repair: decode last fetch attempt: %w", err)
	}
	if rec.Version != lastFetchSchemaVer || rec.DID == "" || rec.FetchedAt.IsZero() {
		return "", time.Time{}, errors.New("repair: invalid durable last fetch attempt")
	}
	return rec.DID, rec.FetchedAt, nil
}

func encodeNeed(need *Need) ([]byte, error) {
	cp := *need
	cp.Version = needSchemaVer
	if len(cp.LastError) > 512 {
		cp.LastError = cp.LastError[:512]
	}
	return json.Marshal(&cp)
}

func decodeNeed(b []byte) (*Need, error) {
	var need Need
	if err := json.Unmarshal(b, &need); err != nil {
		return nil, fmt.Errorf("repair: decode need: %w", err)
	}
	if need.Version != needSchemaVer || need.DID == "" || need.Token == 0 || need.CreatedAt.IsZero() || need.UpdatedAt.IsZero() {
		return nil, errors.New("repair: invalid durable need metadata")
	}
	return &need, nil
}

func maxRev(a, b string) string {
	if b > a {
		return b
	}
	return a
}

func (n *NeedStore) load() error {
	loaded, err := n.loadNeeds()
	if err != nil {
		return err
	}
	lastFetches, err := n.loadLastFetches()
	if err != nil {
		return err
	}
	n.mu.Lock()
	n.needs = loaded
	n.lastFetches = lastFetches
	n.mu.Unlock()
	return nil
}

func (n *NeedStore) loadNeeds() (map[string]*Need, error) {
	loaded := map[string]*Need{}
	iter, err := n.s.NewIter(&pebble.IterOptions{
		LowerBound: []byte(needKeyPrefix),
		UpperBound: store.PrefixUpperBound([]byte(needKeyPrefix)),
	})
	if err != nil {
		return nil, fmt.Errorf("repair: open need scan: %w", err)
	}
	for iter.First(); iter.Valid(); iter.Next() {
		val, err := iter.ValueAndErr()
		if err != nil {
			_ = iter.Close()
			return nil, fmt.Errorf("repair: read need: %w", err)
		}
		need, err := decodeNeed(val)
		if err != nil {
			_ = iter.Close()
			return nil, err
		}
		need.gen = n.nextGen()
		loaded[need.DID] = need
	}
	if err := iter.Error(); err != nil {
		_ = iter.Close()
		return nil, fmt.Errorf("repair: iterate needs: %w", err)
	}
	_ = iter.Close()
	return loaded, nil
}

func (n *NeedStore) loadLastFetches() (map[string]time.Time, error) {
	lastFetches := map[string]time.Time{}
	fetchIter, err := n.s.NewIter(&pebble.IterOptions{
		LowerBound: []byte(lastFetchKeyPrefix),
		UpperBound: store.PrefixUpperBound([]byte(lastFetchKeyPrefix)),
	})
	if err != nil {
		return nil, fmt.Errorf("repair: open last fetch scan: %w", err)
	}
	for fetchIter.First(); fetchIter.Valid(); fetchIter.Next() {
		val, err := fetchIter.ValueAndErr()
		if err != nil {
			_ = fetchIter.Close()
			return nil, fmt.Errorf("repair: read last fetch attempt: %w", err)
		}
		did, at, err := decodeLastFetch(val)
		if err != nil {
			_ = fetchIter.Close()
			return nil, err
		}
		if old, ok := lastFetches[did]; !ok || at.After(old) {
			lastFetches[did] = at
		}
	}
	if err := fetchIter.Error(); err != nil {
		_ = fetchIter.Close()
		return nil, fmt.Errorf("repair: iterate last fetch attempts: %w", err)
	}
	_ = fetchIter.Close()
	return lastFetches, nil
}

// RequireRepair durably books or merges an exact-rev repair need for did
// before returning. It is idempotent: when an existing record already covers
// the requested requiredRev no write happens and the token does not change.
// Concurrent callers for different DIDs do not serialize their fsyncs behind
// a global lock.
func (n *NeedStore) RequireRepair(did, reason, requiredRev string) error {
	if did == "" {
		return n.noteBookingFailure(did, reason, errors.New("DID is required"))
	}
	if requiredRev == "" {
		return n.noteBookingFailure(did, reason, errors.New("requiredRev is required"))
	}
	return n.require(did, reason, requiredRev, "", false)
}

// RequireSyncRepair durably books a #sync need whose target rev is unknown; it
// carries afterRev (the current chain rev, or empty on first sighting) and
// always bumps the token durably even when afterRev is unchanged, so a fetch
// already in flight cannot clear the note while missing a newer #sync.
func (n *NeedStore) RequireSyncRepair(did, reason, afterRev string) error {
	if did == "" {
		return n.noteBookingFailure(did, reason, errors.New("DID is required for #sync"))
	}
	return n.require(did, reason, "", afterRev, true)
}

func (n *NeedStore) require(did, reason, requiredRev, afterRev string, alwaysBump bool) error {
	unlock := n.locks.lock(did)
	defer unlock()

	now := n.now()
	n.mu.Lock()
	existing := n.needs[did]
	var next *Need
	if existing != nil {
		nextRequired := maxRev(existing.RequiredRev, requiredRev)
		nextAfter := maxRev(existing.AfterRev, afterRev)
		if !alwaysBump && nextRequired == existing.RequiredRev && nextAfter == existing.AfterRev {
			n.mu.Unlock()
			return nil
		}
		cp := *existing
		cp.RequiredRev = nextRequired
		cp.AfterRev = nextAfter
		if cp.RequiredRev != existing.RequiredRev || cp.AfterRev != existing.AfterRev {
			// A new break/obligation starts a fresh consecutive-failure count;
			// an old repo_not_found streak must not abandon the new note.
			cp.HardFailures = 0
		}
		if reason != "" {
			cp.Reason = reason
		}
		cp.Token = n.nextToken(existing.Token)
		cp.UpdatedAt = now
		cp.gen = n.nextGen()
		next = &cp
	} else {
		next = &Need{
			Version:     needSchemaVer,
			DID:         did,
			Reason:      reason,
			RequiredRev: requiredRev,
			AfterRev:    afterRev,
			Token:       n.nextToken(0),
			CreatedAt:   now,
			UpdatedAt:   now,
			gen:         n.nextGen(),
		}
	}
	n.mu.Unlock()

	if err := n.persist(next); err != nil {
		return n.noteBookingFailure(did, reason, err)
	}

	n.mu.Lock()
	n.needs[did] = next
	n.markChangedLocked(did)
	n.mu.Unlock()
	n.signalChanged()
	return nil
}

func (n *NeedStore) markChangedLocked(did string) {
	if n.changed == nil {
		n.changed = map[string]struct{}{}
	}
	n.changed[did] = struct{}{}
}

func (n *NeedStore) signalChanged() {
	if n.changedCh == nil {
		return
	}
	select {
	case n.changedCh <- struct{}{}:
	default:
	}
}

func (n *NeedStore) changes() <-chan struct{} { return n.changedCh }

func (n *NeedStore) takeChanged() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.changed) == 0 {
		return nil
	}
	out := make([]string, 0, len(n.changed))
	for did := range n.changed {
		out = append(out, did)
	}
	n.changed = map[string]struct{}{}
	return out
}

// snapshotAndResetChanged returns copies of all notes for the scheduler's
// initial index and clears the pending-change set atomically under the same
// map lock, so a concurrent booking either lands in the snapshot or in the
// next change wake.
func (n *NeedStore) snapshotAndResetChanged() []Need {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]Need, 0, len(n.needs))
	for _, need := range n.needs {
		out = append(out, *need)
	}
	n.changed = map[string]struct{}{}
	return out
}

func (n *NeedStore) nextGen() uint64 { return n.nextGenSeq.Add(1) }

// nextToken allocates a token greater than after and than every token this
// process has allocated. Wall-clock nanoseconds keep tokens unique across a
// restart even after the old note was deleted, so a stale holder cannot match
// a recreated note at the same token.
func (n *NeedStore) nextToken(after uint64) uint64 {
	for {
		last := n.lastToken.Load()
		next := uint64(time.Now().UnixNano())
		if next == 0 {
			next = 1
		}
		if next <= after {
			next = after + 1
		}
		if next <= last {
			next = last + 1
		}
		if n.lastToken.CompareAndSwap(last, next) {
			return next
		}
	}
}

func (n *NeedStore) persist(need *Need) error {
	b, err := encodeNeed(need)
	if err != nil {
		return fmt.Errorf("encode need: %w", err)
	}
	if err := n.s.Set(needKey(need.DID), b, store.SyncWrites); err != nil {
		return err
	}
	return nil
}

func (n *NeedStore) noteBookingFailure(did, reason string, err error) error {
	wrapped := fmt.Errorf("repair: book durable repair note for %s (reason=%s) failed; stopping ingestion without advancing the upstream cursor: %w", did, reason, err)
	n.bookingFailed.CompareAndSwap(nil, &bookingFailure{err: wrapped})
	return wrapped
}

// Get returns a copy of the durable need for did, if present.
func (n *NeedStore) Get(did string) (*Need, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	need, ok := n.needs[did]
	if !ok {
		return nil, false
	}
	cp := *need
	return &cp, true
}

// Count returns the number of durable repair need records loaded.
func (n *NeedStore) Count() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.needs)
}

// ErrorCounts returns the number of durable notes carrying each non-empty
// LastError code. It is used by the periodic metrics refresh to expose notes
// parked on long retries or deterministic failures; broadcasts never call it.
func (n *NeedStore) ErrorCounts() map[string]int {
	n.mu.Lock()
	defer n.mu.Unlock()
	counts := map[string]int{}
	for _, need := range n.needs {
		if need.LastError != "" {
			counts[need.LastError]++
		}
	}
	return counts
}

// OldestAge returns the age of the oldest need record, or 0 when none exist.
func (n *NeedStore) OldestAge() time.Duration {
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.needs) == 0 {
		return 0
	}
	var oldest time.Time
	for _, need := range n.needs {
		if oldest.IsZero() || need.CreatedAt.Before(oldest) {
			oldest = need.CreatedAt
		}
	}
	age := n.now().Sub(oldest)
	if age < 0 {
		return 0
	}
	return age
}

// BookingFailed returns the sticky first booking failure, if any. Once set,
// callers must stop the process and must not persist an upstream cursor past
// the event whose booking failed.
func (n *NeedStore) BookingFailed() error {
	if failed := n.bookingFailed.Load(); failed != nil {
		return failed.err
	}
	return nil
}

type fetchScheduleDecision int

const (
	fetchScheduleApply fetchScheduleDecision = iota
	fetchScheduleLeave
	fetchScheduleAbandon
)

// applyFetchSchedule atomically updates or abandons a note's fetch schedule
// under the per-DID lock. Identity/obligation fields (token, revs, reason,
// created time) come from the latest record and cannot be changed here, so a
// concurrent booking is preserved. The callback returns Leave to keep the
// record untouched, Abandon to delete it durably (and run onAbandon), or
// Apply to persist the scheduling fields.
func (n *NeedStore) applyFetchSchedule(did string, fn func(*Need) fetchScheduleDecision) (*Need, bool, bool, error) {
	unlock := n.locks.lock(did)
	var abandoned *Need
	defer func() {
		unlock()
		if abandoned != nil {
			if hook := n.onAbandoned; hook != nil {
				hook(abandoned)
			}
		}
	}()
	n.mu.Lock()
	existing := n.needs[did]
	if existing == nil {
		n.mu.Unlock()
		return nil, false, false, nil
	}
	next := *existing
	n.mu.Unlock()

	decision := fn(&next)
	if decision == fetchScheduleLeave {
		cp := *existing
		return &cp, true, false, nil
	}
	if decision == fetchScheduleAbandon {
		if err := n.s.Delete(needKey(did), store.SyncWrites); err != nil {
			return nil, false, false, n.notePersistenceFailure(did, "fetch_abandon", err)
		}
		code := next.LastError
		if code == "" {
			code = existing.LastError
		}
		// Log/count before the note disappears from the in-memory map so an
		// observer that sees needs drop to zero also sees the abandoned count.
		if hook := n.onAbandon; hook != nil {
			hook(existing, "permanent_failure", code)
		}
		n.mu.Lock()
		if cur := n.needs[did]; cur != nil && cur.Token == existing.Token {
			delete(n.needs, did)
			n.markChangedLocked(did)
		}
		n.mu.Unlock()
		n.signalChanged()
		abandoned = existing
		return nil, true, true, nil
	}
	next.Token = existing.Token
	next.DID = existing.DID
	next.Reason = existing.Reason
	next.RequiredRev = existing.RequiredRev
	next.AfterRev = existing.AfterRev
	next.CreatedAt = existing.CreatedAt
	next.gen = n.nextGen()
	if err := n.persist(&next); err != nil {
		return nil, false, false, n.notePersistenceFailure(did, "fetch_attempt", err)
	}

	n.mu.Lock()
	n.needs[did] = &next
	n.mu.Unlock()
	cp := next
	return &cp, true, false, nil
}

// updateFetchSchedule durably updates only the fetch-scheduling fields of did
// under the per-DID lock. fn returns false to leave the record untouched.
func (n *NeedStore) updateFetchSchedule(did string, fn func(*Need) bool) (*Need, bool, error) {
	updated, ok, _, err := n.applyFetchSchedule(did, func(need *Need) fetchScheduleDecision {
		if !fn(need) {
			return fetchScheduleLeave
		}
		return fetchScheduleApply
	})
	return updated, ok, err
}

// AbandonNeed durably deletes the note for did when a gated account event
// proves the account was deleted. It runs onAbandon after the delete commits.
// Returns false when no note exists.
func (n *NeedStore) AbandonNeed(did, cause string) (bool, error) {
	unlock := n.locks.lock(did)
	var abandoned *Need
	defer func() {
		unlock()
		if abandoned != nil {
			if hook := n.onAbandoned; hook != nil {
				hook(abandoned)
			}
		}
	}()
	n.mu.Lock()
	existing := n.needs[did]
	n.mu.Unlock()
	if existing == nil {
		return false, nil
	}
	if err := n.s.Delete(needKey(did), store.SyncWrites); err != nil {
		return false, fmt.Errorf("repair: abandon durable repair note for %s (cause=%s): %w", did, cause, err)
	}
	code := existing.LastError
	if code == "" {
		code = cause
	}
	if hook := n.onAbandon; hook != nil {
		hook(existing, cause, code)
	}
	n.mu.Lock()
	if cur := n.needs[did]; cur != nil && cur.Token == existing.Token {
		delete(n.needs, did)
		n.markChangedLocked(did)
	}
	n.mu.Unlock()
	n.signalChanged()
	abandoned = existing
	return true, nil
}

// RecordFetchAttempt durably records when a fetch attempt started for did.
// The fetch scheduler uses this bounded per-DID cooldown to enforce
// ResyncInterval even when the note is cleared and recreated by a new break.
func (n *NeedStore) RecordFetchAttempt(did string, at time.Time) error {
	if did == "" || at.IsZero() {
		return errors.New("repair: record fetch attempt requires DID and time")
	}
	unlock := n.locks.lock(did)
	defer unlock()
	n.mu.Lock()
	existing, ok := n.lastFetches[did]
	n.mu.Unlock()
	if ok && !at.After(existing) {
		return nil
	}
	buf, err := encodeLastFetch(did, at)
	if err != nil {
		return err
	}
	if err := n.s.Set(lastFetchKey(did), buf, store.SyncWrites); err != nil {
		return fmt.Errorf("repair: record last fetch attempt for %s: %w", did, err)
	}
	n.mu.Lock()
	if cur, ok := n.lastFetches[did]; !ok || at.After(cur) {
		n.lastFetches[did] = at
	}
	n.mu.Unlock()
	return nil
}

// LastFetchAttempt returns the durably recorded last fetch attempt time for
// did, if any.
func (n *NeedStore) LastFetchAttempt(did string) (time.Time, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	at, ok := n.lastFetches[did]
	return at, ok
}

// ForgetFetchAttempt removes the durable last-attempt record for did only if
// it still equals at, so a concurrent newer attempt is never deleted.
func (n *NeedStore) ForgetFetchAttempt(did string, at time.Time) error {
	if did == "" || at.IsZero() {
		return nil
	}
	unlock := n.locks.lock(did)
	defer unlock()
	n.mu.Lock()
	existing, ok := n.lastFetches[did]
	n.mu.Unlock()
	if !ok || !existing.Equal(at) {
		return nil
	}
	if err := n.s.Delete(lastFetchKey(did), store.SyncWrites); err != nil {
		return fmt.Errorf("repair: forget last fetch attempt for %s: %w", did, err)
	}
	n.mu.Lock()
	if cur, ok := n.lastFetches[did]; ok && cur.Equal(at) {
		delete(n.lastFetches, did)
	}
	n.mu.Unlock()
	return nil
}

// PruneFetchAttempts removes durable last-attempt records older than before.
// Expired records no longer enforce a ResyncInterval cooldown.
func (n *NeedStore) PruneFetchAttempts(before time.Time) error {
	if before.IsZero() {
		return nil
	}
	n.mu.Lock()
	expired := make([]struct {
		did string
		at  time.Time
	}, 0)
	for did, at := range n.lastFetches {
		if at.Before(before) {
			expired = append(expired, struct {
				did string
				at  time.Time
			}{did: did, at: at})
		}
	}
	n.mu.Unlock()
	for _, rec := range expired {
		if err := n.ForgetFetchAttempt(rec.did, rec.at); err != nil {
			return err
		}
	}
	return nil
}

// scheduleAfterJobFailure durably reschedules an existing note after its
// coordinator job ended incomplete. It preserves the note's token, revs,
// reason, and creation time so concurrent bookings are never overwritten.
func (n *NeedStore) scheduleAfterJobFailure(did, code string, delay time.Duration) (*Need, bool, error) {
	unlock := n.locks.lock(did)
	defer unlock()
	n.mu.Lock()
	existing := n.needs[did]
	if existing == nil {
		n.mu.Unlock()
		return nil, false, nil
	}
	next := *existing
	n.mu.Unlock()

	now := n.now()
	next.LastError = code
	next.NextAttemptAt = now.Add(delay)
	next.UpdatedAt = now
	next.Token = existing.Token
	next.DID = existing.DID
	next.Reason = existing.Reason
	next.RequiredRev = existing.RequiredRev
	next.AfterRev = existing.AfterRev
	next.CreatedAt = existing.CreatedAt
	next.gen = n.nextGen()
	if err := n.persist(&next); err != nil {
		return nil, false, n.notePersistenceFailure(did, "job_failure", err)
	}

	n.mu.Lock()
	n.needs[did] = &next
	n.markChangedLocked(did)
	n.mu.Unlock()
	n.signalChanged()
	cp := next
	return &cp, true, nil
}

func (n *NeedStore) notePersistenceFailure(did, reason string, err error) error {
	wrapped := fmt.Errorf("repair: persist durable repair need for %s (reason=%s) failed; stopping ingestion without advancing the upstream cursor: %w", did, reason, err)
	n.bookingFailed.CompareAndSwap(nil, &bookingFailure{err: wrapped})
	return wrapped
}

// clearNeedForJob deletes the note for did only when a note-driven job reached
// PhaseComplete with a snapshot rev that satisfies the note's rev bounds and
// the note token is unchanged since the fetch started. Check and delete run
// under the same per-DID lock as RequireRepair. It returns true when deleted.
func (n *NeedStore) clearNeedForJob(did, snapshotRev string, token uint64) (bool, error) {
	if did == "" || snapshotRev == "" || token == 0 {
		return false, nil
	}
	unlock := n.locks.lock(did)
	defer unlock()
	n.mu.Lock()
	existing := n.needs[did]
	if existing == nil {
		n.mu.Unlock()
		return false, nil
	}
	if existing.Token != token || snapshotRev < existing.RequiredRev ||
		(existing.AfterRev != "" && snapshotRev <= existing.AfterRev) {
		n.mu.Unlock()
		return false, nil
	}
	n.mu.Unlock()
	if err := n.s.Delete(needKey(did), store.SyncWrites); err != nil {
		return false, n.notePersistenceFailure(did, "clear", err)
	}
	n.mu.Lock()
	delete(n.needs, did)
	n.markChangedLocked(did)
	n.mu.Unlock()
	n.signalChanged()
	return true, nil
}
