package repair

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"
)

const (
	// DefaultFetchWorkers is the default size of the repair fetch pool.
	DefaultFetchWorkers = 4
	// FetchBackoffBase and FetchBackoffMax bound exponential retry backoff for
	// failed repair fetches: 30s doubling up to 1h (plus jitter), floored by
	// ResyncInterval unless UnlimitedResyncs is set.
	FetchBackoffBase = 30 * time.Second
	FetchBackoffMax  = time.Hour
	// FetchHardDelay is the fixed retry delay for unavailable repo/account
	// states and bad commit signatures (repo_deactivated, repo_suspended,
	// repo_takendown, repo_not_found, account_inactive, signature): try again
	// rarely rather than hammering the upstream. Only repeated repo_not_found
	// failures abandon the note; the other states keep parking on this delay.
	FetchHardDelay = 6 * time.Hour
	// FetchHardFailureAbandonLimit is the number of consecutive repo_not_found
	// fetch failures after which the durable note is abandoned (logged and
	// counted in jetstream_repair_abandoned_total) instead of retrying
	// forever. Temporary account/repo states, signature failures, and
	// transient failures reset the consecutive count and keep retrying.
	FetchHardFailureAbandonLimit = 3
	// DefaultFetchResyncInterval matches the runtime default per-DID resync
	// interval. The scheduler enforces it unless UnlimitedResyncs is set.
	DefaultFetchResyncInterval = 10 * time.Minute
)

// FetchOutcome carries the retry classification for one repair fetch attempt.
// Code is persisted as the need's lastError on failure. FixedDelay, when > 0,
// overrides exponential backoff (used for 6h account/repo/signature/terminal
// states).
type FetchOutcome struct {
	Code       string
	FixedDelay time.Duration
	// Fetched is populated on a successful repair fetch with the captured
	// revision/data root, retained ops, and fetch-time projection stats.
	Fetched *FetchedRepo
	// Deferred means the fetch succeeded but an existing gate/job owns the DID,
	// so the scheduler should defer the note until a gate-change wake.
	Deferred bool
}

// NoteFetcher performs one repair fetch. Returning a non-nil error marks the
// attempt failed and schedules a retry; nil is success (the real fetcher also
// stages the repair through the coordinator).
type NoteFetcher interface {
	Fetch(ctx context.Context, need Need, token uint64) (FetchOutcome, error)
}

type NoteFetchFunc func(ctx context.Context, need Need, token uint64) (FetchOutcome, error)

func (f NoteFetchFunc) Fetch(ctx context.Context, need Need, token uint64) (FetchOutcome, error) {
	return f(ctx, need, token)
}

// FetchSchedulerConfig configures the separate repair fetch worker pool.
type FetchSchedulerConfig struct {
	Needs            *NeedStore
	Fetcher          NoteFetcher
	Workers          int
	ResyncInterval   time.Duration
	UnlimitedResyncs bool
	Jitter           func() float64
	Now              func() time.Time
	// Skip reports DIDs that must not be fetched right now because they have an
	// active repair job or a pending gate. FetchSkipped on Coordinator is the
	// production implementation.
	Skip func(did string) bool
	// GateChanges is signalled by Coordinator when a gate closes or a job ends.
	GateChanges <-chan struct{}
	Logger      *slog.Logger
}

// FetchScheduler is a bounded pool of repair fetch workers with a due-note
// index. It is separate from the publish workers in Coordinator.Run so fetch
// downloads or budget waits cannot starve publication.
type FetchScheduler struct {
	cfg    FetchSchedulerConfig
	wakeCh chan struct{}
}

func NewFetchScheduler(cfg FetchSchedulerConfig) (*FetchScheduler, error) {
	if cfg.Needs == nil {
		return nil, errors.New("repair: fetch scheduler: NeedStore is required")
	}
	if cfg.Fetcher == nil {
		return nil, errors.New("repair: fetch scheduler: Fetcher is required")
	}
	if cfg.Workers < 0 {
		return nil, fmt.Errorf("repair: fetch scheduler: Workers must be >= 0, got %d", cfg.Workers)
	}
	if cfg.Workers == 0 {
		cfg.Workers = DefaultFetchWorkers
	}
	if cfg.ResyncInterval <= 0 {
		cfg.ResyncInterval = DefaultFetchResyncInterval
	}
	if cfg.Jitter == nil {
		cfg.Jitter = rand.Float64
	}
	if cfg.Now == nil {
		cfg.Now = cfg.Needs.now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &FetchScheduler{cfg: cfg, wakeCh: make(chan struct{}, 1)}, nil
}

// Wake asks the scheduler to recompute time-based eligibility and its next
// timer (used after a test clock jump or an external state change).
func (s *FetchScheduler) Wake() {
	select {
	case s.wakeCh <- struct{}{}:
	default:
	}
}

// FetchSkipped reports whether did has an active repair job or pending gate.
func (c *Coordinator) FetchSkipped(did string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if job := c.jobs[did]; job != nil && job.Phase.active() {
		return true
	}
	_, pending := c.pendingGates[did]
	return pending
}

type fetchEntry struct {
	did       string
	createdAt time.Time
	next      time.Time
	gen       uint64
}

type dueHeap []fetchEntry

func (h dueHeap) Len() int { return len(h) }
func (h dueHeap) Less(i, j int) bool {
	// Never-tried notes (zero NextAttemptAt) go before retries so old failing
	// notes cannot starve a fresh break. Retries are ordered by their due time.
	iNew := h[i].next.IsZero()
	jNew := h[j].next.IsZero()
	if iNew != jNew {
		return iNew
	}
	if !h[i].next.Equal(h[j].next) {
		return h[i].next.Before(h[j].next)
	}
	if !h[i].createdAt.Equal(h[j].createdAt) {
		return h[i].createdAt.Before(h[j].createdAt)
	}
	return h[i].did < h[j].did
}
func (h dueHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *dueHeap) Push(x any)   { *h = append(*h, x.(fetchEntry)) }
func (h *dueHeap) Pop() any     { old := *h; n := len(old); e := old[n-1]; *h = old[:n-1]; return e }

type futureHeap []fetchEntry

func (h futureHeap) Len() int { return len(h) }
func (h futureHeap) Less(i, j int) bool {
	if !h[i].next.Equal(h[j].next) {
		return h[i].next.Before(h[j].next)
	}
	if !h[i].createdAt.Equal(h[j].createdAt) {
		return h[i].createdAt.Before(h[j].createdAt)
	}
	return h[i].did < h[j].did
}
func (h futureHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *futureHeap) Push(x any)   { *h = append(*h, x.(fetchEntry)) }
func (h *futureHeap) Pop() any     { old := *h; n := len(old); e := old[n-1]; *h = old[:n-1]; return e }

type fetchIndex struct {
	due    dueHeap
	future futureHeap
	seen   map[string]uint64
}

func newFetchIndex() *fetchIndex { return &fetchIndex{seen: map[string]uint64{}} }

func (x *fetchIndex) remove(did string) {
	delete(x.seen, did)
}

func (x *fetchIndex) upsert(need Need, now time.Time) {
	if prev, ok := x.seen[need.DID]; ok && prev >= need.gen {
		return
	}
	x.seen[need.DID] = need.gen
	entry := fetchEntry{did: need.DID, createdAt: need.CreatedAt, next: need.NextAttemptAt, gen: need.gen}
	if need.NextAttemptAt.IsZero() || !need.NextAttemptAt.After(now) {
		heap.Push(&x.due, entry)
	} else {
		heap.Push(&x.future, entry)
	}
}

func (x *fetchIndex) promote(now time.Time, needs *NeedStore) {
	for len(x.future) > 0 {
		e := x.future[0]
		current, ok := needs.Get(e.did)
		if !ok || current.gen != e.gen || x.seen[e.did] != e.gen || !current.NextAttemptAt.Equal(e.next) {
			heap.Pop(&x.future)
			continue
		}
		if !current.NextAttemptAt.IsZero() && current.NextAttemptAt.After(now) {
			return
		}
		heap.Pop(&x.future)
		heap.Push(&x.due, fetchEntry{did: current.DID, createdAt: current.CreatedAt, next: current.NextAttemptAt, gen: current.gen})
	}
}

// popDue returns the next due note (never-tried notes before retries, then
// due-time order), discarding stale heap entries.
// It removes the entry from the index; callers either claim it as in-flight or
// defer it and later re-upsert it.
func (x *fetchIndex) popDue(now time.Time, needs *NeedStore) *Need {
	for len(x.due) > 0 {
		e := heap.Pop(&x.due).(fetchEntry)
		current, ok := needs.Get(e.did)
		if !ok || current.gen != e.gen || x.seen[e.did] != e.gen || !current.CreatedAt.Equal(e.createdAt) {
			continue
		}
		if current.NextAttemptAt.After(now) {
			// The note was rescheduled without a gen change (not expected);
			// reinsert as future rather than dropping it.
			heap.Push(&x.future, fetchEntry{did: current.DID, createdAt: current.CreatedAt, next: current.NextAttemptAt, gen: current.gen})
			continue
		}
		delete(x.seen, e.did)
		cp := *current
		return &cp
	}
	return nil
}

func (x *fetchIndex) earliestFuture(now time.Time, needs *NeedStore) (time.Time, bool) {
	for len(x.future) > 0 {
		e := x.future[0]
		current, ok := needs.Get(e.did)
		if !ok || current.gen != e.gen || x.seen[e.did] != e.gen || !current.NextAttemptAt.Equal(e.next) {
			heap.Pop(&x.future)
			continue
		}
		if !current.NextAttemptAt.IsZero() && !current.NextAttemptAt.After(now) {
			return now, true
		}
		return current.NextAttemptAt, true
	}
	return time.Time{}, false
}

// backoffDelay returns the exponential retry delay for attempts (1-based):
// 30s, 60s, 120s, ... capped at 1h, plus jitter in [0, base/2) while below
// the cap. The jitter source is injectable for deterministic tests.
func (s *FetchScheduler) backoffDelay(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	base := FetchBackoffBase
	exp := min(attempts-1, 20)
	if exp > 0 {
		if base > FetchBackoffMax>>exp {
			base = FetchBackoffMax
		} else {
			base <<= exp
			if base > FetchBackoffMax {
				base = FetchBackoffMax
			}
		}
	}
	if base < FetchBackoffMax {
		r := s.cfg.Jitter()
		if r < 0 {
			r = 0
		}
		if r > 1 {
			r = 1
		}
		base += time.Duration(float64(base) * 0.5 * r)
		if base > FetchBackoffMax {
			base = FetchBackoffMax
		}
	}
	return base
}

type fetchJob struct {
	need  Need
	token uint64
}

type fetchResult struct {
	did       string
	token     uint64
	updated   *Need
	success   bool
	deferred  bool
	updateErr error
}

func (s *FetchScheduler) Run(ctx context.Context) error {
	jobs := make(chan fetchJob, s.cfg.Workers)
	results := make(chan fetchResult, s.cfg.Workers)
	var wg sync.WaitGroup
	for range s.cfg.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case job, ok := <-jobs:
					if !ok {
						return
					}
					s.runJob(ctx, job, results)
				}
			}
		}()
	}
	defer func() {
		close(jobs)
		wg.Wait()
	}()

	idx := newFetchIndex()
	for _, need := range s.cfg.Needs.snapshotAndResetChanged() {
		idx.upsert(need, s.cfg.Now())
	}
	inflight := map[string]bool{}
	deferred := map[string]uint64{}
	completed := map[string]uint64{}

	var timer *time.Timer
	var timerC <-chan time.Time
	stopTimer := func() {
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
		timerC = nil
	}
	defer stopTimer()
	armTimer := func() {
		now := s.cfg.Now()
		earliest, ok := idx.earliestFuture(now, s.cfg.Needs)
		if !ok {
			stopTimer()
			return
		}
		d := earliest.Sub(now)
		if d < 0 {
			d = 0
		}
		if timer == nil {
			timer = time.NewTimer(d)
		} else {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(d)
		}
		timerC = timer.C
	}
	requeueDeferred := func() {
		now := s.cfg.Now()
		for did := range deferred {
			delete(deferred, did)
			if need, ok := s.cfg.Needs.Get(did); ok {
				idx.upsert(*need, now)
			}
		}
	}
	processChanges := func() {
		now := s.cfg.Now()
		for _, did := range s.cfg.Needs.takeChanged() {
			if _, ok := deferred[did]; ok {
				delete(deferred, did)
			}
			if need, ok := s.cfg.Needs.Get(did); ok {
				if doneGen, done := completed[did]; done && doneGen != need.gen {
					delete(completed, did)
				}
				idx.upsert(*need, now)
			} else {
				delete(completed, did)
				idx.remove(did)
			}
		}
	}

	var lastPrune time.Time
	for {
		if ctx.Err() != nil {
			return nil
		}
		now := s.cfg.Now()
		if !s.cfg.UnlimitedResyncs && (lastPrune.IsZero() || now.Sub(lastPrune) >= s.cfg.ResyncInterval) {
			if err := s.cfg.Needs.PruneFetchAttempts(now.Add(-s.cfg.ResyncInterval)); err != nil {
				return err
			}
			lastPrune = now
		}
		idx.promote(now, s.cfg.Needs)
		// Dispatch as many due notes as free workers. Never-tried notes come
		// first, then retries in due-time order (creation time breaks ties).
		for len(inflight) < s.cfg.Workers {
			need := idx.popDue(now, s.cfg.Needs)
			if need == nil {
				break
			}
			if completed[need.DID] == need.gen && !need.NextAttemptAt.After(now) {
				continue
			}
			if inflight[need.DID] {
				// A concurrent booking re-indexed an in-flight DID; leave the
				// completion path to re-upsert the latest note.
				continue
			}
			if until, cooling := s.fetchCooldownUntil(need.DID, now); cooling {
				updated, ok, err := s.cfg.Needs.updateFetchSchedule(need.DID, func(n *Need) bool {
					if !n.NextAttemptAt.Before(until) {
						return false
					}
					n.NextAttemptAt = until
					n.UpdatedAt = now
					return true
				})
				if err != nil {
					return err
				}
				if ok && updated != nil {
					idx.upsert(*updated, now)
				}
				continue
			}
			if s.cfg.Skip != nil && s.cfg.Skip(need.DID) {
				deferred[need.DID] = need.gen
				continue
			}
			inflight[need.DID] = true
			jobs <- fetchJob{need: *need, token: need.Token}
		}
		armTimer()
		select {
		case res := <-results:
			delete(inflight, res.did)
			if res.updateErr != nil {
				return res.updateErr
			}
			now := s.cfg.Now()
			if latest, ok := s.cfg.Needs.Get(res.did); ok {
				if doneGen, done := completed[res.did]; done && doneGen != latest.gen {
					delete(completed, res.did)
				}
				if res.deferred {
					delete(completed, res.did)
					deferred[res.did] = latest.gen
					idx.remove(res.did)
					if s.cfg.Skip == nil || !s.cfg.Skip(res.did) {
						delete(deferred, res.did)
						idx.upsert(*latest, now)
					}
				} else {
					if res.success && res.updated != nil && latest.Token == res.token &&
						latest.gen == res.updated.gen && !latest.NextAttemptAt.After(now) {
						completed[res.did] = latest.gen
					}
					idx.upsert(*latest, now)
				}
			} else {
				delete(completed, res.did)
				idx.remove(res.did)
			}
		case <-s.cfg.Needs.changes():
			processChanges()
		case <-s.cfg.GateChanges:
			requeueDeferred()
		case <-s.wakeCh:
		case <-timerC:
			timerC = nil
		case <-ctx.Done():
			return nil
		}
	}
}

// fetchCooldownUntil returns the durable per-DID resync-interval deadline
// that still applies even after the note was cleared and recreated. Expired
// records are forgotten lazily; UnlimitedResyncs disables the cooldown.
func (s *FetchScheduler) fetchCooldownUntil(did string, now time.Time) (time.Time, bool) {
	if s.cfg.UnlimitedResyncs {
		return time.Time{}, false
	}
	last, ok := s.cfg.Needs.LastFetchAttempt(did)
	if !ok {
		return time.Time{}, false
	}
	until := last.Add(s.cfg.ResyncInterval)
	if !until.After(now) {
		if err := s.cfg.Needs.ForgetFetchAttempt(did, last); err != nil {
			s.cfg.Logger.Warn("repair: prune expired last fetch attempt failed", "did", did, "err", err)
		}
		return time.Time{}, false
	}
	return until, true
}

func (s *FetchScheduler) recordFetchAttempt(job fetchJob, results chan<- fetchResult) bool {
	if s.cfg.UnlimitedResyncs {
		return true
	}
	if err := s.cfg.Needs.RecordFetchAttempt(job.need.DID, s.cfg.Now()); err != nil {
		results <- fetchResult{did: job.need.DID, updateErr: err}
		return false
	}
	return true
}

func isCurrentRepoNotFound(job fetchJob, need *Need, code string) bool {
	return code == "repo_not_found" && need.Token == job.need.Token
}

func (s *FetchScheduler) applyFetchFailureSchedule(job fetchJob, need *Need, outcome FetchOutcome, code string, now time.Time) fetchScheduleDecision {
	need.UpdatedAt = now
	need.LastError = code
	if isCurrentRepoNotFound(job, need, code) {
		need.HardFailures++
		if need.HardFailures >= FetchHardFailureAbandonLimit {
			return fetchScheduleAbandon
		}
	} else {
		// A booking changed the note during the fetch, or this is a
		// non-permanent failure: never carry an old abandon streak
		// into the new/changed obligation.
		need.HardFailures = 0
	}
	need.Attempts++
	delay := outcome.FixedDelay
	if delay <= 0 {
		delay = s.backoffDelay(need.Attempts)
	}
	if !s.cfg.UnlimitedResyncs && delay < s.cfg.ResyncInterval {
		delay = s.cfg.ResyncInterval
	}
	need.NextAttemptAt = now.Add(delay)
	return fetchScheduleApply
}

func (s *FetchScheduler) applyFetchSuccessSchedule(job fetchJob, need *Need, now time.Time) fetchScheduleDecision {
	// A fetch can stage/publish inline and fail the job, which schedules
	// the note (for example stage_oversize -> 6h hard delay) while the
	// fetch still returns success. Do not overwrite a schedule that a
	// failure path set for this attempt. A concurrent booking bumps the
	// token/revs but leaves scheduling to this success path.
	if need.Token != job.need.Token || need.LastError != job.need.LastError || !need.NextAttemptAt.Equal(job.need.NextAttemptAt) {
		return fetchScheduleLeave
	}
	need.UpdatedAt = now
	need.Attempts = 0
	need.HardFailures = 0
	need.LastError = ""
	if !s.cfg.UnlimitedResyncs {
		need.NextAttemptAt = now.Add(s.cfg.ResyncInterval)
	} else {
		need.NextAttemptAt = now
	}
	return fetchScheduleApply
}

func (s *FetchScheduler) finishFetchJob(job fetchJob, outcome FetchOutcome, fetchErr error) fetchResult {
	now := s.cfg.Now()
	code := outcome.Code
	if fetchErr != nil && code == "" {
		code = "fetch_failed"
	}
	updated, ok, abandoned, updateErr := s.cfg.Needs.applyFetchSchedule(job.need.DID, func(need *Need) fetchScheduleDecision {
		if fetchErr != nil {
			return s.applyFetchFailureSchedule(job, need, outcome, code, now)
		}
		return s.applyFetchSuccessSchedule(job, need, now)
	})
	if abandoned {
		s.cfg.Logger.Warn("repair: abandoned durable repair note after repeated permanent fetch failures",
			"did", job.need.DID, "code", code, "limit", FetchHardFailureAbandonLimit)
	}
	res := fetchResult{did: job.need.DID, token: job.need.Token, success: fetchErr == nil && !abandoned, deferred: outcome.Deferred, updateErr: updateErr}
	if ok && updated != nil {
		res.updated = updated
	}
	return res
}

func (s *FetchScheduler) runJob(ctx context.Context, job fetchJob, results chan<- fetchResult) {
	if ctx.Err() != nil {
		results <- fetchResult{did: job.need.DID}
		return
	}
	if !s.recordFetchAttempt(job, results) {
		return
	}
	outcome, fetchErr := s.cfg.Fetcher.Fetch(ctx, job.need, job.token)
	if ctx.Err() != nil {
		// Shutdown cancellation is not a fetch failure; leave the note as-is
		// for the restarted process.
		results <- fetchResult{did: job.need.DID}
		return
	}
	results <- s.finishFetchJob(job, outcome, fetchErr)
}
