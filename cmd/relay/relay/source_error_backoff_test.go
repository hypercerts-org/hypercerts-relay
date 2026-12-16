package relay

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/cmd/relay/relay/models"
	"github.com/bluesky-social/indigo/cmd/relay/stream"
	"github.com/stretchr/testify/require"
)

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
	require.Equal(t, "10", conn.cursor)
	conn.emit(t, evt)
	select {
	case got := <-waiting:
		require.Equal(t, 1, got)
	case <-time.After(5 * time.Second):
		t.Fatal("source did not wait after the handler error")
	}
	select {
	case <-f.connections:
		t.Fatal("source redialed before the backoff was released")
	case <-time.After(100 * time.Millisecond):
	}
	release <- struct{}{}

	retry := f.next(t)
	require.Equal(t, "10", retry.cursor)
	retry.emit(t, evt)
	select {
	case seq := <-processed:
		require.Equal(t, int64(11), seq)
	case <-time.After(5 * time.Second):
		t.Fatal("source event was not retried")
	}
}

// hypercerts: acknowledged cursor progress resets the no-progress failure wait.
func TestSourceHandlerErrorBackoffResetsAfterProgress(t *testing.T) {
	f := newSourceFixture(t)
	r, db := testRelayWithHostDB(t)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	host := models.Host{Hostname: f.host, NoSSL: true, LastSeq: 10, AccountLimit: 100}
	require.NoError(t, db.Create(&host).Error)

	var firstFailures atomic.Int64
	var lateFailures atomic.Int64
	processed := make(chan int64, 4)
	config := DefaultSlurperConfig()
	config.ConcurrencyPerHost = 1
	config.PersistCursorCallback = r.PersistHostCursors
	config.PersistHostStatusCallback = r.UpdateHostStatus
	config.TestDialContext = (&net.Dialer{}).DialContext
	s, err := NewSlurper(func(_ context.Context, evt *stream.XRPCStreamEvent, _ string, _ uint64) error {
		switch evt.Sequence() {
		case 11:
			if firstFailures.Add(1) == 1 {
				return errors.New("injected handler failure at 11")
			}
		case 12:
			if lateFailures.Add(1) <= 2 {
				return errors.New("injected handler failure at 12")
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

	first := f.next(t)
	first.emit(t, evt11)
	require.Equal(t, 1, <-waiting)
	release <- struct{}{}

	second := f.next(t)
	require.Equal(t, "10", second.cursor)
	second.emit(t, evt11)
	require.Equal(t, int64(11), <-processed)
	second.emit(t, evt12)

	// Seq 11 advanced the cursor, so the seq 12 failure redials immediately and
	// the next no-progress failure starts again at attempt 1.
	third := f.next(t)
	require.Equal(t, "11", third.cursor)
	third.emit(t, evt12)
	require.Equal(t, 1, <-waiting)
	release <- struct{}{}

	fourth := f.next(t)
	require.Equal(t, "11", fourth.cursor)
	fourth.emit(t, evt12)
	require.Equal(t, int64(12), <-processed)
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
	require.Equal(t, 1, <-waiting)
	select {
	case <-f.connections:
		t.Fatal("source redialed before the backoff was released")
	case <-time.After(100 * time.Millisecond):
	}
	release <- struct{}{}

	retry := f.next(t)
	require.Equal(t, "10", retry.cursor, "the redial replays the failed event and the events emitted during backoff")
	retry.emit(t, evt)
	select {
	case seq := <-processed:
		require.Equal(t, int64(11), seq)
	case <-time.After(5 * time.Second):
		t.Fatal("source event was not retried")
	}
}
