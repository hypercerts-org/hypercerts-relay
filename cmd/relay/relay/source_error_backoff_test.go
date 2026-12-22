package relay

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/cmd/relay/relay/models"
	"github.com/bluesky-social/indigo/cmd/relay/stream"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

func hostProcessingFailureCount(t *testing.T, host, reason string) float64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, hostProcessingFailures.WithLabelValues(host, reason).Write(&m))
	return m.GetCounter().GetValue()
}

func requireRetryAttempt(t *testing.T, waiting <-chan int, want int) {
	t.Helper()
	select {
	case got := <-waiting:
		require.Equal(t, want, got, "unexpected retry attempt")
	case <-time.After(5 * time.Second):
		t.Fatalf("source did not wait for retry attempt %d", want)
	}
}

func requireProcessedSequence(t *testing.T, processed <-chan int64, want int64) {
	t.Helper()
	select {
	case got := <-processed:
		require.Equal(t, want, got, "unexpected processed sequence")
	case <-time.After(5 * time.Second):
		t.Fatalf("source did not process sequence %d", want)
	}
}

// hypercerts: a non-panic handler error without cursor progress waits before
// redialing and then retries the same source position.
func TestSourceHandlerErrorBacksOffAndRetries(t *testing.T) {
	f := newSourceFixture(t)
	r, db := testRelayWithHostDB(t)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	host := models.Host{Hostname: f.host, NoSSL: true, LastSeq: 10, AccountLimit: 100}
	require.NoError(t, db.Create(&host).Error)

	var calls atomic.Int64
	processed := make(chan int64, 1)
	config := DefaultSlurperConfig()
	config.ConcurrencyPerHost = 1
	config.PersistCursorCallback = r.PersistHostCursors
	config.PersistHostStatusCallback = r.UpdateHostStatus
	config.TestDialContext = (&net.Dialer{}).DialContext
	s, err := NewSlurper(func(_ context.Context, evt *stream.XRPCStreamEvent, _ string, _ uint64) error {
		if calls.Add(1) <= 1 {
			return fmt.Errorf("injected commit verification failure: %w", ErrCommitSignature)
		}
		processed <- evt.Sequence()
		return nil
	}, config)
	require.NoError(t, err)
	waiting := make(chan int)
	release := make(chan struct{})
	s.waitAfterHandlerPanic = func(ctx context.Context, attempt int) bool {
		select {
		case waiting <- attempt:
		case <-ctx.Done():
			return false
		}
		select {
		case <-release:
			return true
		case <-ctx.Done():
			return false
		}
	}
	t.Cleanup(func() {
		_ = s.KillUpstreamConnection(context.Background(), host.Hostname, false)
		require.NoError(t, s.Shutdown())
	})

	before := hostProcessingFailureCount(t, host.Hostname, "commit_verification")
	require.NoError(t, s.Subscribe(&host))
	evt := &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{Seq: 11, Did: "did:plc:abcdefghijklmnopqrstuvwx", Time: "2026-09-07T12:00:00Z"}}

	conn := f.next(t)
	require.Equal(t, "10", conn.cursor)
	conn.emit(t, evt)
	requireRetryAttempt(t, waiting, 1)
	require.Equal(t, before+1, hostProcessingFailureCount(t, host.Hostname, "commit_verification"))
	select {
	case <-f.connections:
		t.Fatal("source redialed before the backoff was released")
	case <-time.After(100 * time.Millisecond):
	}
	release <- struct{}{}

	retry := f.next(t)
	require.Equal(t, "10", retry.cursor)
	retry.emit(t, evt)
	requireProcessedSequence(t, processed, 11)
}

// hypercerts: one acknowledged event does not reset the failure wait, but
// progress past the previously failed position does.
func TestSourceHandlerErrorBackoffGrowsPastSingleAckAndResetsAfterSustainedProgress(t *testing.T) {
	f := newSourceFixture(t)
	r, db := testRelayWithHostDB(t)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	host := models.Host{Hostname: f.host, NoSSL: true, LastSeq: 10, AccountLimit: 100}
	require.NoError(t, db.Create(&host).Error)

	var fail11, fail12, fail14 atomic.Int64
	processed := make(chan int64, 8)
	config := DefaultSlurperConfig()
	config.ConcurrencyPerHost = 1
	config.PersistCursorCallback = r.PersistHostCursors
	config.PersistHostStatusCallback = r.UpdateHostStatus
	config.TestDialContext = (&net.Dialer{}).DialContext
	s, err := NewSlurper(func(_ context.Context, evt *stream.XRPCStreamEvent, _ string, _ uint64) error {
		switch evt.Sequence() {
		case 11:
			if fail11.Add(1) == 1 {
				return errors.New("injected handler failure at 11")
			}
		case 12:
			if fail12.Add(1) == 1 {
				return errors.New("injected handler failure at 12")
			}
		case 14:
			if fail14.Add(1) == 1 {
				return errors.New("injected handler failure at 14")
			}
		}
		processed <- evt.Sequence()
		return nil
	}, config)
	require.NoError(t, err)
	waiting := make(chan int, 4)
	release := make(chan struct{}, 4)
	s.waitAfterHandlerPanic = func(ctx context.Context, attempt int) bool {
		select {
		case waiting <- attempt:
		case <-ctx.Done():
			return false
		}
		select {
		case <-release:
			return true
		case <-ctx.Done():
			return false
		}
	}
	t.Cleanup(func() {
		_ = s.KillUpstreamConnection(context.Background(), host.Hostname, false)
		require.NoError(t, s.Shutdown())
	})

	require.NoError(t, s.Subscribe(&host))
	evt11 := &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{Seq: 11, Did: "did:plc:abcdefghijklmnopqrstuvwx", Time: "2026-09-07T12:00:00Z"}}
	evt12 := &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{Seq: 12, Did: "did:plc:abcdefghijklmnopqrstuvwx", Time: "2026-09-07T12:00:00Z"}}
	evt13 := &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{Seq: 13, Did: "did:plc:abcdefghijklmnopqrstuvwx", Time: "2026-09-07T12:00:00Z"}}
	evt14 := &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{Seq: 14, Did: "did:plc:abcdefghijklmnopqrstuvwx", Time: "2026-09-07T12:00:00Z"}}

	first := f.next(t)
	first.emit(t, evt11)
	requireRetryAttempt(t, waiting, 1)
	release <- struct{}{}

	// Seq 11 succeeds and advances the cursor, but seq 12 fails. Because that
	// is only one acknowledged event, the redial still waits, now on attempt 2.
	second := f.next(t)
	require.Equal(t, "10", second.cursor)
	second.emit(t, evt11)
	requireProcessedSequence(t, processed, 11)
	second.emit(t, evt12)
	requireRetryAttempt(t, waiting, 2)
	release <- struct{}{}

	// Processing seq 12 and 13 moves the cursor past the failed seq 12, so the
	// next failure starts again at attempt 1.
	third := f.next(t)
	require.Equal(t, "11", third.cursor)
	third.emit(t, evt12)
	requireProcessedSequence(t, processed, 12)
	third.emit(t, evt13)
	requireProcessedSequence(t, processed, 13)
	third.emit(t, evt14)
	requireRetryAttempt(t, waiting, 1)
	release <- struct{}{}

	fourth := f.next(t)
	require.Equal(t, "13", fourth.cursor)
	fourth.emit(t, evt14)
	requireProcessedSequence(t, processed, 14)
}

// hypercerts: a disconnect with no failed handler position resets the failure
// wait when the source acknowledged cursor progress; otherwise repeated socket
// disconnects would escalate to the capped wait despite making progress.
func TestSourceDisconnectResetsBackoffAfterCursorProgress(t *testing.T) {
	f := newSourceFixture(t)
	r, db := testRelayWithHostDB(t)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	host := models.Host{Hostname: f.host, NoSSL: true, LastSeq: 10, AccountLimit: 100}
	require.NoError(t, db.Create(&host).Error)

	processed := make(chan int64, 4)
	config := DefaultSlurperConfig()
	config.ConcurrencyPerHost = 1
	config.PersistCursorCallback = r.PersistHostCursors
	config.PersistHostStatusCallback = r.UpdateHostStatus
	config.TestDialContext = (&net.Dialer{}).DialContext
	s, err := NewSlurper(func(_ context.Context, evt *stream.XRPCStreamEvent, _ string, _ uint64) error {
		processed <- evt.Sequence()
		return nil
	}, config)
	require.NoError(t, err)
	waiting := make(chan int, 4)
	release := make(chan struct{}, 4)
	s.waitAfterHandlerPanic = func(ctx context.Context, attempt int) bool {
		select {
		case waiting <- attempt:
		case <-ctx.Done():
			return false
		}
		select {
		case <-release:
			return true
		case <-ctx.Done():
			return false
		}
	}
	t.Cleanup(func() {
		_ = s.KillUpstreamConnection(context.Background(), host.Hostname, false)
		require.NoError(t, s.Shutdown())
	})

	require.NoError(t, s.Subscribe(&host))
	for step := 1; step <= 2; step++ {
		conn := f.next(t)
		require.Equal(t, fmt.Sprintf("%d", 9+step), conn.cursor)
		seq := int64(10 + step)
		conn.emit(t, &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
			Seq: seq, Did: "did:plc:abcdefghijklmnopqrstuvwx", Time: "2026-09-07T12:00:00Z",
		}})
		requireProcessedSequence(t, processed, seq)
		require.Eventually(t, func() bool {
			s.subsLk.Lock()
			sub := s.subs[host.Hostname]
			s.subsLk.Unlock()
			if sub == nil {
				return false
			}
			sub.lk.RLock()
			defer sub.lk.RUnlock()
			return sub.scheduler != nil && sub.scheduler.LastSeq() == seq
		}, 5*time.Second, time.Millisecond)
		require.NoError(t, conn.conn.Close())
		requireRetryAttempt(t, waiting, 1)
		release <- struct{}{}
	}
}

// hypercerts: repeated no-progress failures keep growing the retry attempt and
// stay at the cap.
func TestSourceHandlerErrorBackoffAttemptsAreCapped(t *testing.T) {
	f := newSourceFixture(t)
	r, db := testRelayWithHostDB(t)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	host := models.Host{Hostname: f.host, NoSSL: true, LastSeq: 10, AccountLimit: 100}
	require.NoError(t, db.Create(&host).Error)

	config := DefaultSlurperConfig()
	config.ConcurrencyPerHost = 1
	config.PersistCursorCallback = r.PersistHostCursors
	config.PersistHostStatusCallback = r.UpdateHostStatus
	config.TestDialContext = (&net.Dialer{}).DialContext
	s, err := NewSlurper(func(context.Context, *stream.XRPCStreamEvent, string, uint64) error {
		return errors.New("injected handler failure")
	}, config)
	require.NoError(t, err)
	waiting := make(chan int)
	release := make(chan struct{})
	s.waitAfterHandlerPanic = func(ctx context.Context, attempt int) bool {
		select {
		case waiting <- attempt:
		case <-ctx.Done():
			return false
		}
		select {
		case <-release:
			return true
		case <-ctx.Done():
			return false
		}
	}
	t.Cleanup(func() {
		_ = s.KillUpstreamConnection(context.Background(), host.Hostname, false)
		require.NoError(t, s.Shutdown())
	})

	require.NoError(t, s.Subscribe(&host))
	evt := &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{Seq: 11, Did: "did:plc:abcdefghijklmnopqrstuvwx", Time: "2026-09-07T12:00:00Z"}}

	conn := f.next(t)
	for i := 1; i <= 12; i++ {
		require.Equal(t, "10", conn.cursor)
		conn.emit(t, evt)
		want := min(i, 10)
		requireRetryAttempt(t, waiting, want)
		release <- struct{}{}
		if i < 12 {
			conn = f.next(t)
		}
	}
}

// hypercerts: an ordinary handler failure without an acknowledged cursor must
// not let the redial resume at the live tail and skip the failed event.
func TestSourceHandlerErrorWithoutCursorRetainsReplayBoundary(t *testing.T) {
	f := newSourceFixture(t)
	r, db := testRelayWithHostDB(t)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	host := models.Host{Hostname: f.host, NoSSL: true, LastSeq: -1, AccountLimit: 100}
	require.NoError(t, db.Create(&host).Error)

	var calls atomic.Int64
	processed := make(chan int64, 1)
	config := DefaultSlurperConfig()
	config.ConcurrencyPerHost = 1
	config.PersistCursorCallback = r.PersistHostCursors
	config.PersistHostStatusCallback = r.UpdateHostStatus
	config.TestDialContext = (&net.Dialer{}).DialContext
	s, err := NewSlurper(func(_ context.Context, evt *stream.XRPCStreamEvent, _ string, _ uint64) error {
		if calls.Add(1) <= 1 {
			return errors.New("injected handler failure")
		}
		processed <- evt.Sequence()
		return nil
	}, config)
	require.NoError(t, err)
	waiting := make(chan int)
	release := make(chan struct{})
	s.waitAfterHandlerPanic = func(ctx context.Context, attempt int) bool {
		select {
		case waiting <- attempt:
		case <-ctx.Done():
			return false
		}
		select {
		case <-release:
			return true
		case <-ctx.Done():
			return false
		}
	}
	t.Cleanup(func() {
		_ = s.KillUpstreamConnection(context.Background(), host.Hostname, false)
		require.NoError(t, s.Shutdown())
	})

	require.NoError(t, s.Subscribe(&host))
	evt := &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{Seq: 11, Did: "did:plc:abcdefghijklmnopqrstuvwx", Time: "2026-09-07T12:00:00Z"}}

	conn := f.next(t)
	require.Empty(t, conn.cursor, "a source without an acknowledged cursor subscribes cursorless")
	conn.emit(t, evt)
	requireRetryAttempt(t, waiting, 1)
	select {
	case <-f.connections:
		t.Fatal("source redialed before the backoff was released")
	case <-time.After(100 * time.Millisecond):
	}
	release <- struct{}{}

	retry := f.next(t)
	require.Equal(t, "10", retry.cursor, "the redial replays the failed event and the events emitted during backoff")
	retry.emit(t, evt)
	requireProcessedSequence(t, processed, 11)
}

// hypercerts: a fresh source whose first failed event is sequence 1 must send
// an explicit cursor=0 so the retry replays sequence 1 instead of resuming at
// the live tail.
func TestSourceHandlerErrorWithoutCursorReplaysSequenceOne(t *testing.T) {
	f := newSourceFixture(t)
	r, db := testRelayWithHostDB(t)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	host := models.Host{Hostname: f.host, NoSSL: true, LastSeq: -1, AccountLimit: 100}
	require.NoError(t, db.Create(&host).Error)

	var calls atomic.Int64
	processed := make(chan int64, 1)
	config := DefaultSlurperConfig()
	config.ConcurrencyPerHost = 1
	config.PersistCursorCallback = r.PersistHostCursors
	config.PersistHostStatusCallback = r.UpdateHostStatus
	config.TestDialContext = (&net.Dialer{}).DialContext
	s, err := NewSlurper(func(_ context.Context, evt *stream.XRPCStreamEvent, _ string, _ uint64) error {
		if calls.Add(1) <= 1 {
			return errors.New("injected handler failure at sequence 1")
		}
		processed <- evt.Sequence()
		return nil
	}, config)
	require.NoError(t, err)
	waiting := make(chan int)
	release := make(chan struct{})
	s.waitAfterHandlerPanic = func(ctx context.Context, attempt int) bool {
		select {
		case waiting <- attempt:
		case <-ctx.Done():
			return false
		}
		select {
		case <-release:
			return true
		case <-ctx.Done():
			return false
		}
	}
	t.Cleanup(func() {
		_ = s.KillUpstreamConnection(context.Background(), host.Hostname, false)
		require.NoError(t, s.Shutdown())
	})

	require.NoError(t, s.Subscribe(&host))
	evt := &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{Seq: 1, Did: "did:plc:abcdefghijklmnopqrstuvwx", Time: "2026-09-07T12:00:00Z"}}

	conn := f.next(t)
	require.Empty(t, conn.cursor, "a fresh source subscribes cursorless")
	conn.emit(t, evt)
	requireRetryAttempt(t, waiting, 1)
	release <- struct{}{}

	retry := f.next(t)
	require.Equal(t, "0", retry.cursor, "the retry sends an explicit zero cursor to replay sequence 1")
	retry.emit(t, evt)
	requireProcessedSequence(t, processed, 1)
}
