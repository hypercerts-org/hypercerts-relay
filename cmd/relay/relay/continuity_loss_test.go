package relay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/indigo/cmd/relay/relay/models"
	"github.com/bluesky-social/indigo/cmd/relay/stream"
	"github.com/bluesky-social/indigo/cmd/relay/stream/eventmgr"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

func outdatedCursorEvent(message string) *stream.XRPCStreamEvent {
	return &stream.XRPCStreamEvent{RepoInfo: &comatproto.SyncSubscribeRepos_Info{
		Name:    "OutdatedCursor",
		Message: &message,
	}}
}

func sourceIdentityEvent(seq int64) *stream.XRPCStreamEvent {
	return &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
		Seq: seq, Did: "did:plc:abcdefghijklmnopqrstuvwx", Time: "2026-09-07T12:00:00Z",
	}}
}

func continuityContextForEpisode(ctx context.Context, episodeID uint64) context.Context {
	ctx = withContinuityConnectionState(ctx)
	setContinuityEpisodeInContext(ctx, episodeID)
	return ctx
}

func continuityMetricCount(t *testing.T, host, outcome string) float64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, continuityLossNotices.WithLabelValues(host, outcome).Write(&m))
	return m.GetCounter().GetValue()
}

func continuityFailureMetricCount(t *testing.T, host string) float64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, continuityLossPersistenceFailures.WithLabelValues(host).Write(&m))
	return m.GetCounter().GetValue()
}

func addConnectedSourceAtCursor(t *testing.T, r *Relay, fixture *sourceFixture, cursor int64) (*SourceView, *sourceConnection) {
	t.Helper()
	ctx := context.Background()
	added, err := r.AddSource(ctx, "http://"+fixture.host)
	require.NoError(t, err)
	require.NoError(t, r.db.Model(&models.Host{}).Where("id = ?", added.HostID).Update("last_seq", cursor).Error)
	validated, err := r.ValidateSource(ctx, added.HostID, added.Revision)
	require.NoError(t, err)
	conn := fixture.next(t)
	require.Equal(t, fmt.Sprintf("%d", cursor), conn.cursor)
	return validated, conn
}

func clearSourceRecoveryAndHandoff(t *testing.T, r *Relay, view *SourceView) {
	t.Helper()
	acknowledged, err := r.AcknowledgeSourceRecovery(context.Background(), RecoveryReceiptInput{
		PDS:             sourceOrigin(view),
		SourceRevision:  view.Revision,
		PolicyRevision:  1,
		JobID:           "test-recovery-job",
		DurableBoundary: "completed:2026-09-16T12:00:00Z",
	})
	require.NoError(t, err)
	require.False(t, acknowledged.RecoveryRequired)
	require.NoError(t, r.db.Where("host_id = ?", view.HostID).Delete(&models.SourceHandoff{}).Error)
}

func requireContinuityLossRows(t *testing.T, r *Relay, hostID uint64) []models.ContinuityLoss {
	t.Helper()
	var rows []models.ContinuityLoss
	require.NoError(t, r.db.Where("host_id = ?", hostID).Order("id ASC").Find(&rows).Error)
	return rows
}

func openPersistentSourceRelay(t *testing.T, path, fixtureHost string, did syntax.DID) (*Relay, *gorm.DB, func()) {
	t.Helper()
	directory := identity.NewMockDirectory()
	directory.Insert(identity.Identity{
		DID: did, Handle: syntax.HandleInvalid,
		Services: map[string]identity.ServiceEndpoint{
			"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: "http://" + fixtureHost},
		},
	})
	db, err := gorm.Open(sqlite.Open(path), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	events := eventmgr.NewEventManager(&testEventPersistence{})
	config := DefaultRelayConfig()
	config.TestDialContext = (&net.Dialer{}).DialContext
	r, err := NewRelay(db, events, directory, config)
	require.NoError(t, err)
	r.HostChecker = NewMockHostChecker()
	r.HostChecker.(*MockHostChecker).Hosts["http://"+fixtureHost] = true
	r.Logger = slog.Default()
	closed := false
	cleanup := func() {
		if closed {
			return
		}
		closed = true
		require.NoError(t, r.Slurper.Shutdown())
		require.NoError(t, events.Shutdown(context.Background()))
		sqlDB, err := db.DB()
		require.NoError(t, err)
		require.NoError(t, sqlDB.Close())
	}
	return r, db, cleanup
}

type blockingContinuityCreate struct {
	entered chan struct{}
	release chan error
	name    string
	once    sync.Once
}

func blockContinuityLossCreate(t *testing.T, db *gorm.DB) *blockingContinuityCreate {
	t.Helper()
	block := &blockingContinuityCreate{
		entered: make(chan struct{}),
		release: make(chan error, 1),
		name:    "test:block-continuity-create:" + t.Name(),
	}
	require.NoError(t, db.Callback().Create().Before("gorm:create").Register(block.name, func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != (models.ContinuityLoss{}).TableName() {
			return
		}
		block.once.Do(func() {
			close(block.entered)
			if failure := <-block.release; failure != nil {
				tx.AddError(failure)
			}
		})
	}))
	t.Cleanup(func() {
		db.Callback().Create().Remove(block.name)
		select {
		case block.release <- errors.New("test cleanup"):
		default:
		}
	})
	return block
}

type blockingContinuityUpdate struct {
	entered     chan struct{}
	release     chan struct{}
	name        string
	once        sync.Once
	releaseOnce sync.Once
}

func (b *blockingContinuityUpdate) letGo() {
	b.releaseOnce.Do(func() { close(b.release) })
}

func blockContinuityLossUpdate(t *testing.T, db *gorm.DB) *blockingContinuityUpdate {
	t.Helper()
	block := &blockingContinuityUpdate{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		name:    "test:block-continuity-update:" + t.Name(),
	}
	require.NoError(t, db.Callback().Update().Before("gorm:update").Register(block.name, func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != (models.ContinuityLoss{}).TableName() {
			return
		}
		block.once.Do(func() {
			close(block.entered)
			<-block.release
		})
	}))
	t.Cleanup(func() {
		db.Callback().Update().Remove(block.name)
		block.letGo()
	})
	return block
}

type blockingHostQuery struct {
	entered chan struct{}
	release chan struct{}
	name    string
}

func blockNextHostQuery(t *testing.T, db *gorm.DB) *blockingHostQuery {
	t.Helper()
	block := &blockingHostQuery{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		name:    "test:block-host-query:" + t.Name(),
	}
	var once sync.Once
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register(block.name, func(tx *gorm.DB) {
		if tx.Statement == nil {
			return
		}
		if _, ok := tx.Statement.Model.(*models.Host); !ok {
			return
		}
		blocked := false
		once.Do(func() { blocked = true })
		if !blocked {
			return
		}
		close(block.entered)
		<-block.release
	}))
	t.Cleanup(func() {
		db.Callback().Query().Remove(block.name)
		select {
		case <-block.release:
		default:
			close(block.release)
		}
	})
	return block
}

type blockingSourceQueryAfter struct {
	entered     chan struct{}
	release     chan struct{}
	name        string
	releaseOnce sync.Once
}

func (b *blockingSourceQueryAfter) letGo() {
	b.releaseOnce.Do(func() { close(b.release) })
}

func blockNextSourceQueryAfter(t *testing.T, db *gorm.DB) *blockingSourceQueryAfter {
	t.Helper()
	block := &blockingSourceQueryAfter{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		name:    "test:block-source-query-after:" + t.Name(),
	}
	var once sync.Once
	require.NoError(t, db.Callback().Query().After("gorm:query").Register(block.name, func(tx *gorm.DB) {
		if tx.Statement == nil {
			return
		}
		if _, ok := tx.Statement.Model.(*models.Source); !ok {
			return
		}
		blocked := false
		once.Do(func() { blocked = true })
		if !blocked {
			return
		}
		close(block.entered)
		<-block.release
	}))
	t.Cleanup(func() {
		db.Callback().Query().Remove(block.name)
		block.letGo()
	})
	return block
}

type blockingInfoLogState struct {
	entered     chan struct{}
	release     chan struct{}
	enterOnce   sync.Once
	releaseOnce sync.Once
}

func (s *blockingInfoLogState) letGo() {
	s.releaseOnce.Do(func() { close(s.release) })
}

type blockingInfoLogHandler struct {
	next  slog.Handler
	state *blockingInfoLogState
}

func (h *blockingInfoLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *blockingInfoLogHandler) Handle(ctx context.Context, record slog.Record) error {
	if record.Message == "info event" {
		h.state.enterOnce.Do(func() {
			close(h.state.entered)
			<-h.state.release
		})
	}
	return h.next.Handle(ctx, record)
}

func (h *blockingInfoLogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &blockingInfoLogHandler{next: h.next.WithAttrs(attrs), state: h.state}
}

func (h *blockingInfoLogHandler) WithGroup(name string) slog.Handler {
	return &blockingInfoLogHandler{next: h.next.WithGroup(name), state: h.state}
}

func installBlockingInfoLogger() (*blockingInfoLogState, func()) {
	state := &blockingInfoLogState{entered: make(chan struct{}), release: make(chan struct{})}
	previous := slog.Default()
	slog.SetDefault(slog.New(&blockingInfoLogHandler{
		next:  slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}),
		state: state,
	}))
	return state, func() {
		state.letGo()
		slog.SetDefault(previous)
	}
}

func newCustomSourceLifecycleRelay(t *testing.T, concurrency int, process ProcessMessageFunc) (*Relay, sourceTestDB) {
	t.Helper()
	r, db := newSourceRelay(t)
	config := DefaultSlurperConfig()
	config.ConcurrencyPerHost = concurrency
	config.PersistCursorPeriod = time.Hour
	config.PersistCursorCallback = r.PersistHostCursors
	config.PersistHostStatusCallback = r.UpdateHostStatus
	config.ContinuityLossCallback = r.handleContinuityLoss
	config.ResolvePendingContinuityEpisode = r.pendingContinuityEpisode
	config.TestDialContext = (&net.Dialer{}).DialContext
	r.Config.TestDialContext = config.TestDialContext
	slurper, err := NewSlurper(process, config)
	require.NoError(t, err)
	r.Slurper = slurper
	r.HostChecker = &HostClient{Client: &http.Client{Timeout: time.Second}}
	t.Cleanup(func() { require.NoError(t, slurper.Shutdown()) })
	return r, db
}

func TestOutdatedCursorRecordsContinuityLossAndContinuesIngestion(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	r, db, processed := newSourceLifecycleRelay(t)
	var logs bytes.Buffer
	r.Logger = slog.New(slog.NewTextHandler(&logs, nil))

	view, conn := addConnectedSourceAtCursor(t, r, fixture, 10)
	clearSourceRecoveryAndHandoff(t, r, view)
	beforeArmed := continuityMetricCount(t, fixture.host, continuityOutcomeRecoveryArmed)

	conn.emit(t, outdatedCursorEvent("cursor older than retained history"))
	conn.emit(t, sourceIdentityEvent(50))
	requireProcessedSequence(t, processed, 50)
	require.Eventually(t, func() bool {
		if err := r.Slurper.persistCursors(ctx); err != nil {
			return false
		}
		host, err := r.GetHostByID(ctx, view.HostID)
		return err == nil && host.LastSeq == 50
	}, 5*time.Second, 10*time.Millisecond)
	conn.emit(t, sourceIdentityEvent(51))
	requireProcessedSequence(t, processed, 51)

	rows := requireContinuityLossRows(t, r, view.HostID)
	require.Len(t, rows, 1)
	loss := rows[0]
	require.Equal(t, view.HostID, loss.HostID)
	require.Equal(t, sourceOrigin(view), loss.PDS)
	require.Equal(t, int64(10), loss.RequestedCursor)
	require.Equal(t, "cursor older than retained history", loss.Notice)
	require.Equal(t, uint64(1), loss.NoticeCount)
	require.Equal(t, int64(50), loss.FirstResumedSeq)
	require.Nil(t, loss.ResolvedAt)

	var source models.Source
	require.NoError(t, db.First(&source, "host_id = ?", view.HostID).Error)
	require.True(t, source.RecoveryRequired)
	require.Equal(t, view.Revision+1, source.Revision)
	require.Equal(t, "continuity_loss", source.LastOperation)
	require.Equal(t, source.Revision, loss.SourceRevision)

	var handoff models.SourceHandoff
	require.NoError(t, db.First(&handoff, "host_id = ?", view.HostID).Error)
	require.Equal(t, source.Revision, handoff.SourceRevision)
	require.Equal(t, string(models.SourceStateEnabled), handoff.State)
	require.Zero(t, handoff.Attempts)

	require.Equal(t, beforeArmed+1, continuityMetricCount(t, fixture.host, continuityOutcomeRecoveryArmed))
	require.Contains(t, logs.String(), "upstream source continuity loss")
	require.Contains(t, logs.String(), "level=ERROR")
	require.Contains(t, logs.String(), "host="+fixture.host)
	require.Contains(t, logs.String(), "requestedCursor=10")

	sourceView, err := r.InspectSource(ctx, "http://"+fixture.host)
	require.NoError(t, err)
	require.True(t, sourceView.RecoveryRequired)
	require.NotNil(t, sourceView.ContinuityLoss)
	require.Equal(t, loss.ID, sourceView.ContinuityLoss.ID)
	require.Equal(t, int64(10), sourceView.ContinuityLoss.RequestedCursor)
	require.Equal(t, int64(50), sourceView.ContinuityLoss.FirstResumedSeq)
	require.Equal(t, loss.Notice, sourceView.ContinuityLoss.Notice)
}

func TestOutdatedCursorCoalescesRepeatedNoticesAndRearmsAfterReceipt(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	r, db, _ := newSourceLifecycleRelay(t)

	view, conn := addConnectedSourceAtCursor(t, r, fixture, 10)
	clearSourceRecoveryAndHandoff(t, r, view)

	conn.emit(t, outdatedCursorEvent("first gap"))
	require.Eventually(t, func() bool {
		return len(requireContinuityLossRows(t, r, view.HostID)) == 1
	}, 5*time.Second, 10*time.Millisecond)
	first := requireContinuityLossRows(t, r, view.HostID)[0]
	require.Equal(t, view.Revision+1, first.SourceRevision)
	require.NoError(t, db.Model(&models.SourceHandoff{}).Where("host_id = ?", view.HostID).Update("attempts", 5).Error)

	conn.emit(t, outdatedCursorEvent("second gap"))
	require.Eventually(t, func() bool {
		rows := requireContinuityLossRows(t, r, view.HostID)
		return len(rows) == 1 && rows[0].NoticeCount == 2
	}, 5*time.Second, 10*time.Millisecond)
	rows := requireContinuityLossRows(t, r, view.HostID)
	require.Len(t, rows, 1)
	require.Equal(t, first.ID, rows[0].ID)
	require.Equal(t, int64(10), rows[0].RequestedCursor)
	require.Equal(t, "second gap", rows[0].Notice)
	require.Equal(t, first.ObservedAt, rows[0].ObservedAt)
	require.False(t, rows[0].LastObservedAt.Before(first.ObservedAt))

	var source models.Source
	require.NoError(t, db.First(&source, "host_id = ?", view.HostID).Error)
	require.Equal(t, view.Revision+1, source.Revision, "repeated notices must not bump revision again")
	require.True(t, source.RecoveryRequired)
	require.Equal(t, "continuity_loss", source.LastOperation)
	require.True(t, rows[0].FollowupRequired, "notice observed while recovery is pending requires a fresh covering recovery")

	var handoff models.SourceHandoff
	require.NoError(t, db.First(&handoff, "host_id = ?", view.HostID).Error)
	require.Equal(t, source.Revision, handoff.SourceRevision)
	require.EqualValues(t, 5, handoff.Attempts, "repeated notices must not requeue the handoff")

	// A receipt for the pre-loss revision must not clear the newer requirement.
	_, err := r.AcknowledgeSourceRecovery(ctx, RecoveryReceiptInput{
		PDS:             sourceOrigin(view),
		SourceRevision:  view.Revision,
		PolicyRevision:  1,
		JobID:           "stale-job",
		DurableBoundary: "completed:2026-09-16T12:00:00Z",
	})
	require.ErrorIs(t, err, ErrRecoveryReceiptConflict)
	require.NoError(t, db.First(&source, "host_id = ?", view.HostID).Error)
	require.True(t, source.RecoveryRequired)
	require.Nil(t, requireContinuityLossRows(t, r, view.HostID)[0].ResolvedAt)

	// The matching receipt completes the first recovery but must not resolve a
	// notice observed after that recovery may have crossed its durable boundary.
	acknowledged, err := r.AcknowledgeSourceRecovery(ctx, RecoveryReceiptInput{
		PDS:             sourceOrigin(view),
		SourceRevision:  source.Revision,
		PolicyRevision:  1,
		JobID:           "matching-job",
		DurableBoundary: "completed:2026-09-16T12:01:00Z",
	})
	require.NoError(t, err)
	require.True(t, acknowledged.RecoveryRequired)
	require.Equal(t, view.Revision+2, acknowledged.Revision)
	rows = requireContinuityLossRows(t, r, view.HostID)
	require.Nil(t, rows[0].ResolvedAt)
	require.Equal(t, acknowledged.Revision, rows[0].SourceRevision)
	require.False(t, rows[0].FollowupRequired)
	require.NoError(t, db.First(&source, "host_id = ?", view.HostID).Error)
	require.True(t, source.RecoveryRequired)
	require.Equal(t, view.Revision+2, source.Revision)
	require.Equal(t, "continuity_loss", source.LastOperation)
	require.NoError(t, db.First(&handoff, "host_id = ?", view.HostID).Error)
	require.Equal(t, source.Revision, handoff.SourceRevision)
	require.Zero(t, handoff.Attempts)

	// The old revision receipt is now stale; only the follow-up receipt clears.
	_, err = r.AcknowledgeSourceRecovery(ctx, RecoveryReceiptInput{
		PDS:             sourceOrigin(view),
		SourceRevision:  view.Revision + 1,
		PolicyRevision:  1,
		JobID:           "matching-job",
		DurableBoundary: "completed:2026-09-16T12:01:00Z",
	})
	require.ErrorIs(t, err, ErrRecoveryReceiptConflict)
	acknowledged, err = r.AcknowledgeSourceRecovery(ctx, RecoveryReceiptInput{
		PDS:             sourceOrigin(view),
		SourceRevision:  source.Revision,
		PolicyRevision:  1,
		JobID:           "followup-job",
		DurableBoundary: "completed:2026-09-16T12:02:00Z",
	})
	require.NoError(t, err)
	require.False(t, acknowledged.RecoveryRequired)
	rows = requireContinuityLossRows(t, r, view.HostID)
	require.NotNil(t, rows[0].ResolvedAt)

	// A new notice after recovery clears arms exactly one new recovery.
	conn.emit(t, outdatedCursorEvent("third gap"))
	require.Eventually(t, func() bool {
		return len(requireContinuityLossRows(t, r, view.HostID)) == 2
	}, 5*time.Second, 10*time.Millisecond)
	rows = requireContinuityLossRows(t, r, view.HostID)
	require.Len(t, rows, 2)
	require.Equal(t, uint64(1), rows[1].NoticeCount)
	require.Equal(t, "third gap", rows[1].Notice)
	require.Nil(t, rows[1].ResolvedAt)

	require.NoError(t, db.First(&source, "host_id = ?", view.HostID).Error)
	require.True(t, source.RecoveryRequired)
	require.Equal(t, view.Revision+3, source.Revision)
	require.Equal(t, "continuity_loss", source.LastOperation)
	require.Equal(t, source.Revision, rows[1].SourceRevision)
	require.NoError(t, db.First(&handoff, "host_id = ?", view.HostID).Error)
	require.Equal(t, source.Revision, handoff.SourceRevision)
	require.Zero(t, handoff.Attempts)

	conn.emit(t, outdatedCursorEvent("fourth gap"))
	require.Eventually(t, func() bool {
		rows := requireContinuityLossRows(t, r, view.HostID)
		return len(rows) == 2 && rows[1].NoticeCount == 2
	}, 5*time.Second, 10*time.Millisecond)
	rows = requireContinuityLossRows(t, r, view.HostID)
	require.True(t, rows[1].FollowupRequired)
	require.NoError(t, db.First(&source, "host_id = ?", view.HostID).Error)
	require.Equal(t, view.Revision+3, source.Revision)
	require.NoError(t, db.First(&handoff, "host_id = ?", view.HostID).Error)
	require.Equal(t, source.Revision, handoff.SourceRevision)
}

func TestOutdatedCursorPersistenceFailureStopsConnectionBeforeCursorAdvance(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	infoLog, restoreInfoLog := installBlockingInfoLogger()
	r, db, processed := newSourceLifecycleRelayWithConcurrency(t, 2)
	t.Cleanup(restoreInfoLog)
	var logs bytes.Buffer
	r.Logger = slog.New(slog.NewTextHandler(&logs, nil))

	view, conn := addConnectedSourceAtCursor(t, r, fixture, 10)
	clearSourceRecoveryAndHandoff(t, r, view)
	waiting := make(chan int, 4)
	release := make(chan struct{}, 4)
	r.Slurper.waitAfterHandlerPanic = func(ctx context.Context, attempt int) bool {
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
	blocked := blockContinuityLossCreate(t, db.DB)
	beforeFailure := continuityFailureMetricCount(t, fixture.host)
	beforeError := continuityMetricCount(t, fixture.host, continuityOutcomePersistError)

	// A non-Outdated #info immediately before OutdatedCursor must not let the
	// first callback release the second info's barrier early. Gate the first
	// callback so the second frame is definitely submitted while it is active.
	firstNotice := "harmless info notice"
	conn.emit(t, &stream.XRPCStreamEvent{RepoInfo: &comatproto.SyncSubscribeRepos_Info{
		Name: "SomeNotice", Message: &firstNotice,
	}})
	select {
	case <-infoLog.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("non-Outdated info callback did not block")
	}
	conn.emit(t, outdatedCursorEvent("cursor gap before failure"))
	conn.emit(t, sourceIdentityEvent(50))
	select {
	case <-blocked.entered:
		t.Fatal("OutdatedCursor callback started before the prior #info callback completed")
	case <-time.After(200 * time.Millisecond):
	}
	infoLog.letGo()
	select {
	case <-blocked.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("continuity loss persistence did not block")
	}

	select {
	case seq := <-processed:
		t.Fatalf("resumed event %d was processed before continuity evidence was durable", seq)
	case <-time.After(200 * time.Millisecond):
	}
	r.Slurper.subsLk.Lock()
	sub := r.Slurper.subs[fixture.host]
	r.Slurper.subsLk.Unlock()
	if sub != nil {
		require.Equal(t, int64(10), sub.LastSeq.Load(), "resumed event must not be acknowledged while persistence is pending")
	}

	blocked.release <- errors.New("injected continuity loss failure")
	requireRetryAttempt(t, waiting, 1)

	select {
	case seq := <-processed:
		t.Fatalf("resumed event %d was processed after continuity persistence failed", seq)
	case <-time.After(150 * time.Millisecond):
	}
	require.Empty(t, requireContinuityLossRows(t, r, view.HostID))
	var source models.Source
	require.NoError(t, db.First(&source, "host_id = ?", view.HostID).Error)
	require.False(t, source.RecoveryRequired)
	require.Equal(t, view.Revision, source.Revision)
	var handoffCount int64
	require.NoError(t, db.Model(&models.SourceHandoff{}).Where("host_id = ?", view.HostID).Count(&handoffCount).Error)
	require.Zero(t, handoffCount)
	host, err := r.GetHostByID(ctx, view.HostID)
	require.NoError(t, err)
	require.Equal(t, int64(10), host.LastSeq)
	require.Equal(t, beforeFailure+1, continuityFailureMetricCount(t, fixture.host))
	require.Equal(t, beforeError+1, continuityMetricCount(t, fixture.host, continuityOutcomePersistError))
	require.Contains(t, logs.String(), "failed to persist source continuity loss")
	require.Contains(t, logs.String(), "level=ERROR")
	require.Contains(t, logs.String(), "host="+fixture.host)
	require.Contains(t, logs.String(), "requestedCursor=10")
	select {
	case retry := <-fixture.connections:
		t.Fatalf("source redialed before backoff was released: cursor=%s", retry.cursor)
	case <-time.After(100 * time.Millisecond):
	}

	release <- struct{}{}
	retry := fixture.next(t)
	require.Equal(t, "10", retry.cursor, "the reconnect must request the pre-loss persisted cursor")

	// The reconnecting PDS resends the signal; this time it persists and ingestion continues.
	retry.emit(t, outdatedCursorEvent("cursor gap retry"))
	retry.emit(t, sourceIdentityEvent(50))
	requireProcessedSequence(t, processed, 50)
	require.Eventually(t, func() bool {
		if err := r.Slurper.persistCursors(ctx); err != nil {
			return false
		}
		host, err := r.GetHostByID(ctx, view.HostID)
		return err == nil && host.LastSeq == 50
	}, 5*time.Second, 10*time.Millisecond)
	rows := requireContinuityLossRows(t, r, view.HostID)
	require.Len(t, rows, 1)
	require.Equal(t, uint64(1), rows[0].NoticeCount)
	require.Equal(t, int64(10), rows[0].RequestedCursor)
	require.Equal(t, int64(50), rows[0].FirstResumedSeq)
	require.NoError(t, db.First(&source, "host_id = ?", view.HostID).Error)
	require.True(t, source.RecoveryRequired)
	require.Equal(t, view.Revision+1, source.Revision)
}

func TestInfoBarrierSerializesConsecutiveInfos(t *testing.T) {
	ctx := t.Context()
	barrier := &infoBarrier{}
	require.NoError(t, barrier.start(ctx))
	second := make(chan error, 1)
	go func() { second <- barrier.start(ctx) }()
	select {
	case err := <-second:
		t.Fatalf("second info started while first info was pending: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	barrier.end()
	select {
	case err := <-second:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("second info did not start after first completed")
	}
	waiter := make(chan error, 1)
	go func() { waiter <- barrier.waitFor(ctx) }()
	select {
	case err := <-waiter:
		t.Fatalf("later frame bypassed second info barrier: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	barrier.end()
	select {
	case err := <-waiter:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("later frame did not resume after second info completed")
	}
}

func TestContinuityCoalesceLocksNewerSourceRevision(t *testing.T) {
	ctx := context.Background()
	r, db := newSourceRelay(t)
	r.Logger = slog.Default()
	r.HostChecker = NewMockHostChecker()
	r.HostChecker.(*MockHostChecker).Hosts["https://revision-race.example.com"] = true
	host := &models.Host{Hostname: "revision-race.example.com", Status: models.HostStatusActive}
	require.NoError(t, db.Create(host))
	require.NoError(t, db.Create(&models.Source{
		HostID:                 host.ID,
		State:                  models.SourceStateEnabled,
		Revision:               3,
		ValidationStatus:       models.SourceValidationPassed,
		RecoveryRequired:       true,
		RecoveryPolicyRevision: 1,
	}))
	block := blockNextSourceQueryAfter(t, db.DB)
	result := make(chan error, 1)
	go func() { result <- r.recordContinuityLoss(ctx, host.ID, 7, "gap during lifecycle") }()
	select {
	case <-block.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("continuity coalesce did not pause after loading source")
	}
	validated, err := r.ValidateSource(ctx, host.ID, 3)
	require.NoError(t, err)
	require.Equal(t, uint64(4), validated.Revision)
	block.letGo()
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("continuity coalesce did not finish")
	}
	rows := requireContinuityLossRows(t, r, host.ID)
	require.Len(t, rows, 1)
	require.Equal(t, uint64(4), rows[0].SourceRevision, "stale coalesce must not regress the carried revision")
	require.Equal(t, uint64(1), rows[0].PolicyRevision)
	require.True(t, rows[0].FollowupRequired)

	acknowledged, err := r.AcknowledgeSourceRecovery(ctx, RecoveryReceiptInput{
		PDS:             "https://revision-race.example.com",
		SourceRevision:  4,
		PolicyRevision:  1,
		JobID:           "revision-race-1",
		DurableBoundary: "completed:2026-09-16T12:00:00Z",
	})
	require.NoError(t, err)
	require.True(t, acknowledged.RecoveryRequired)
	require.Equal(t, uint64(5), acknowledged.Revision)
	rows = requireContinuityLossRows(t, r, host.ID)
	require.Len(t, rows, 1)
	require.Nil(t, rows[0].ResolvedAt)
	require.Equal(t, uint64(5), rows[0].SourceRevision)
	require.False(t, rows[0].FollowupRequired)

	acknowledged, err = r.AcknowledgeSourceRecovery(ctx, RecoveryReceiptInput{
		PDS:             "https://revision-race.example.com",
		SourceRevision:  5,
		PolicyRevision:  1,
		JobID:           "revision-race-2",
		DurableBoundary: "completed:2026-09-16T12:01:00Z",
	})
	require.NoError(t, err)
	require.False(t, acknowledged.RecoveryRequired)
	rows = requireContinuityLossRows(t, r, host.ID)
	require.NotNil(t, rows[0].ResolvedAt)
}

func TestContinuityResumedSequenceBindsAtAdmissionOnSameConnection(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	oldStarted := make(chan struct{})
	releaseOld := make(chan struct{})
	var releaseOnce sync.Once
	processed := make(chan int64, 8)
	var r *Relay
	r, db := newCustomSourceLifecycleRelay(t, 2, func(ctx context.Context, evt *stream.XRPCStreamEvent, _ string, hostID uint64) error {
		if evt.Sequence() == 41 {
			close(oldStarted)
			<-releaseOld
		}
		if seq := evt.Sequence(); seq > 0 {
			if err := r.recordContinuityResumedSeq(ctx, hostID, seq); err != nil {
				return err
			}
		}
		processed <- evt.Sequence()
		return nil
	})
	// Register after the relay helper so this release runs before slurper shutdown.
	t.Cleanup(func() { releaseOnce.Do(func() { close(releaseOld) }) })
	r.Logger = slog.Default()

	view, conn := addConnectedSourceAtCursor(t, r, fixture, 10)
	clearSourceRecoveryAndHandoff(t, r, view)
	conn.emit(t, outdatedCursorEvent("first gap"))
	require.Eventually(t, func() bool {
		return len(requireContinuityLossRows(t, r, view.HostID)) == 1
	}, 5*time.Second, 10*time.Millisecond)
	first := requireContinuityLossRows(t, r, view.HostID)[0]

	// Event 41 is admitted while episode 1 is active, then delayed in its callback.
	conn.emit(t, sourceIdentityEvent(41))
	select {
	case <-oldStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("old episode callback did not start")
	}
	acknowledged, err := r.AcknowledgeSourceRecovery(ctx, RecoveryReceiptInput{
		PDS:             sourceOrigin(view),
		SourceRevision:  first.SourceRevision,
		PolicyRevision:  1,
		JobID:           "same-connection-first",
		DurableBoundary: "completed:2026-09-16T12:00:00Z",
	})
	require.NoError(t, err)
	require.False(t, acknowledged.RecoveryRequired)

	// Activate episode 2 on the same connection while event 41 is still blocked.
	conn.emit(t, outdatedCursorEvent("second gap"))
	var second models.ContinuityLoss
	require.Eventually(t, func() bool {
		var rows []models.ContinuityLoss
		if err := r.db.Where("host_id = ?", view.HostID).Order("id ASC").Find(&rows).Error; err != nil || len(rows) != 2 {
			return false
		}
		second = rows[1]
		value, ok := r.continuityResume.Load(view.HostID)
		if !ok {
			return false
		}
		state, ok := value.(*continuityResumeState)
		return ok && state.lossID == second.ID
	}, 5*time.Second, 10*time.Millisecond)
	require.Nil(t, second.ResolvedAt)

	releaseOnce.Do(func() { close(releaseOld) })
	requireProcessedSequence(t, processed, 41)
	require.NoError(t, db.First(&second, second.ID).Error)
	require.Zero(t, second.FirstResumedSeq, "old admitted event must not write into the replacement episode")

	conn.emit(t, sourceIdentityEvent(50))
	requireProcessedSequence(t, processed, 50)
	require.NoError(t, db.First(&second, second.ID).Error)
	require.Equal(t, int64(50), second.FirstResumedSeq)
}

func TestContinuityEpisodeBindsReconnectWithoutRepeatNotice(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	r, db, processed := newSourceLifecycleRelay(t)

	view, conn := addConnectedSourceAtCursor(t, r, fixture, 10)
	clearSourceRecoveryAndHandoff(t, r, view)
	conn.emit(t, outdatedCursorEvent("first gap"))
	var loss models.ContinuityLoss
	require.Eventually(t, func() bool {
		var rows []models.ContinuityLoss
		if err := db.Where("host_id = ?", view.HostID).Find(&rows).Error; err != nil || len(rows) != 1 {
			return false
		}
		loss = rows[0]
		value, ok := r.continuityResume.Load(view.HostID)
		if !ok {
			return false
		}
		state, ok := value.(*continuityResumeState)
		return ok && state.lossID == loss.ID && loss.FirstResumedSeq == 0
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, r.Slurper.StopSource(ctx, fixture.host))
	host, err := r.GetHostByID(ctx, view.HostID)
	require.NoError(t, err)
	require.NoError(t, r.Slurper.Subscribe(host))
	retry := fixture.next(t)
	retry.emit(t, sourceIdentityEvent(50))
	requireProcessedSequence(t, processed, 50)
	require.NoError(t, db.First(&loss, loss.ID).Error)
	require.Equal(t, int64(50), loss.FirstResumedSeq, "reconnect without a repeat notice must bind the open episode")
}

func TestRestoredContinuityEpisodeBindsNewConnection(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	did := syntax.DID("did:plc:abcdefghijklmnopqrstuvwx")
	path := filepath.Join(t.TempDir(), "relay.db")
	openRelay := func() (*Relay, *gorm.DB, func()) {
		return openPersistentSourceRelay(t, path, fixture.host, did)
	}

	r1, db1, cleanup1 := openRelay()
	t.Cleanup(cleanup1)
	added, err := r1.AddSource(ctx, "http://"+fixture.host)
	require.NoError(t, err)
	require.NoError(t, db1.Model(&models.Host{}).Where("id = ?", added.HostID).Update("last_seq", 10).Error)
	_, err = r1.ValidateSource(ctx, added.HostID, added.Revision)
	require.NoError(t, err)
	conn1 := fixture.next(t)
	conn1.emit(t, outdatedCursorEvent("gap before restart"))
	require.Eventually(t, func() bool {
		rows := requireContinuityLossRows(t, r1, added.HostID)
		return len(rows) == 1 && rows[0].FirstResumedSeq == 0 && rows[0].ResolvedAt == nil
	}, 5*time.Second, 10*time.Millisecond)
	cleanup1()

	r2, db2, cleanup2 := openRelay()
	t.Cleanup(cleanup2)
	host, err := r2.GetHostByID(ctx, added.HostID)
	require.NoError(t, err)
	require.NoError(t, r2.Slurper.Subscribe(host))
	conn2 := fixture.next(t)
	conn2.emit(t, &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
		Seq: 50, Did: did.String(), Time: "2026-09-07T12:00:00Z",
	}})
	var loss models.ContinuityLoss
	require.Eventually(t, func() bool {
		var rows []models.ContinuityLoss
		if err := db2.Where("host_id = ?", added.HostID).Find(&rows).Error; err != nil || len(rows) != 1 {
			return false
		}
		loss = rows[0]
		return loss.FirstResumedSeq == 50
	}, 5*time.Second, 10*time.Millisecond, "restored open loss must bind to the new connection")
	require.Nil(t, loss.ResolvedAt)
}

func TestRestoredContinuityEpisodeLowersStoredResumedSequence(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	did := syntax.DID("did:plc:abcdefghijklmnopqrstuvwx")
	path := filepath.Join(t.TempDir(), "relay.db")
	openRelay := func() (*Relay, *gorm.DB, func()) {
		return openPersistentSourceRelay(t, path, fixture.host, did)
	}

	r1, db1, cleanup1 := openRelay()
	t.Cleanup(cleanup1)
	added, err := r1.AddSource(ctx, "http://"+fixture.host)
	require.NoError(t, err)
	require.NoError(t, db1.Model(&models.Host{}).Where("id = ?", added.HostID).Update("last_seq", 10).Error)
	_, err = r1.ValidateSource(ctx, added.HostID, added.Revision)
	require.NoError(t, err)
	conn1 := fixture.next(t)
	conn1.emit(t, outdatedCursorEvent("gap before restart"))
	var loss models.ContinuityLoss
	require.Eventually(t, func() bool {
		rows := requireContinuityLossRows(t, r1, added.HostID)
		return len(rows) == 1 && rows[0].ResolvedAt == nil
	}, 5*time.Second, 10*time.Millisecond)
	conn1.emit(t, &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
		Seq: 51, Did: did.String(), Time: "2026-09-07T12:00:00Z",
	}})
	require.Eventually(t, func() bool {
		rows := requireContinuityLossRows(t, r1, added.HostID)
		if len(rows) != 1 {
			return false
		}
		loss = rows[0]
		return loss.FirstResumedSeq == 51
	}, 5*time.Second, 10*time.Millisecond)
	cleanup1()

	r2, db2, cleanup2 := openRelay()
	t.Cleanup(cleanup2)
	host, err := r2.GetHostByID(ctx, added.HostID)
	require.NoError(t, err)
	require.NoError(t, r2.Slurper.Subscribe(host))
	conn2 := fixture.next(t)
	conn2.emit(t, &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
		Seq: 50, Did: did.String(), Time: "2026-09-07T12:00:00Z",
	}})
	require.Eventually(t, func() bool {
		var reloaded models.ContinuityLoss
		if err := db2.First(&reloaded, loss.ID).Error; err != nil {
			return false
		}
		return reloaded.FirstResumedSeq == 50
	}, 5*time.Second, 10*time.Millisecond, "replayed sequence 50 must lower the restored episode minimum")
}

func TestContinuityResumedSequenceZeroRowUpdateKeepsOpenEpisode(t *testing.T) {
	r, db := newSourceRelay(t)
	r.Logger = slog.Default()
	now := time.Now().UTC()
	loss := models.ContinuityLoss{
		HostID: 9, PDS: "https://replay.example.com",
		SourceRevision: 1, RequestedCursor: 10,
		ObservedAt: now, LastObservedAt: now,
		Notice: "gap", NoticeCount: 1, FirstResumedSeq: 51,
	}
	require.NoError(t, db.Create(&loss))
	// Simulate stale in-memory state that has not observed the stored minimum.
	r.markContinuityAwaitingResume(loss.HostID, &models.ContinuityLoss{ID: loss.ID})
	ctx := continuityContextForEpisode(context.Background(), loss.ID)

	require.NoError(t, r.recordContinuityResumedSeq(ctx, loss.HostID, 60))
	require.NoError(t, db.First(&loss, loss.ID).Error)
	require.Equal(t, int64(51), loss.FirstResumedSeq)
	value, ok := r.continuityResume.Load(loss.HostID)
	require.True(t, ok, "zero-row update must not clear an open episode")
	state, ok := value.(*continuityResumeState)
	require.True(t, ok)
	require.Equal(t, int64(51), state.lowest.Load())

	require.NoError(t, r.recordContinuityResumedSeq(ctx, loss.HostID, 50))
	require.NoError(t, db.First(&loss, loss.ID).Error)
	require.Equal(t, int64(50), loss.FirstResumedSeq)
}

func TestContinuityResumedSequenceClearsResolvedEpisodeOnZeroRowUpdate(t *testing.T) {
	r, db := newSourceRelay(t)
	r.Logger = slog.Default()
	now := time.Now().UTC()
	resolvedAt := now
	loss := models.ContinuityLoss{
		HostID: 10, PDS: "https://resolved-replay.example.com",
		SourceRevision: 1, RequestedCursor: 10,
		ObservedAt: now, LastObservedAt: now,
		Notice: "gap", NoticeCount: 1, FirstResumedSeq: 51, ResolvedAt: &resolvedAt,
	}
	require.NoError(t, db.Create(&loss))
	r.markContinuityAwaitingResume(loss.HostID, &loss)
	ctx := continuityContextForEpisode(context.Background(), loss.ID)

	require.NoError(t, r.recordContinuityResumedSeq(ctx, loss.HostID, 50))
	require.NoError(t, db.First(&loss, loss.ID).Error)
	require.Equal(t, int64(51), loss.FirstResumedSeq, "resolved episode must not receive a resumed sequence")
	_, ok := r.continuityResume.Load(loss.HostID)
	require.False(t, ok, "resolved episode must clear stale in-memory state")
}

func TestContinuityResumedSequenceClearsMissingEpisodeOnZeroRowUpdate(t *testing.T) {
	r, db := newSourceRelay(t)
	r.Logger = slog.Default()
	const missingLossID = uint64(4242)
	const hostID = uint64(11)
	r.markContinuityAwaitingResume(hostID, &models.ContinuityLoss{ID: missingLossID})
	ctx := continuityContextForEpisode(context.Background(), missingLossID)

	require.NoError(t, r.recordContinuityResumedSeq(ctx, hostID, 50))
	var count int64
	require.NoError(t, db.Model(&models.ContinuityLoss{}).Where("id = ?", missingLossID).Count(&count).Error)
	require.Zero(t, count)
	_, ok := r.continuityResume.Load(hostID)
	require.False(t, ok, "missing episode must clear stale in-memory state")
}

func TestPendingContinuityLookupErrorPreventsUnboundConnectionStart(t *testing.T) {
	fixture := newSourceFixture(t)
	processed := make(chan int64, 8)
	var r *Relay
	r, db := newCustomSourceLifecycleRelay(t, 1, func(ctx context.Context, evt *stream.XRPCStreamEvent, _ string, hostID uint64) error {
		if seq := evt.Sequence(); seq > 0 {
			if err := r.recordContinuityResumedSeq(ctx, hostID, seq); err != nil {
				return err
			}
		}
		processed <- evt.Sequence()
		return nil
	})
	r.Logger = slog.Default()
	host := &models.Host{Hostname: fixture.host, NoSSL: true, LastSeq: 10, AccountLimit: 100}
	require.NoError(t, db.Create(host))
	now := time.Now().UTC()
	loss := models.ContinuityLoss{
		HostID: host.ID, PDS: "http://" + fixture.host,
		SourceRevision: 1, RequestedCursor: 10,
		ObservedAt: now, LastObservedAt: now,
		Notice: "gap", NoticeCount: 1,
	}
	require.NoError(t, db.Create(&loss))
	r.markContinuityAwaitingResume(host.ID, &loss)

	waiting := make(chan int, 4)
	release := make(chan struct{}, 4)
	r.Slurper.waitAfterHandlerPanic = func(ctx context.Context, attempt int) bool {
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
	var failLookup atomic.Bool
	failLookup.Store(true)
	lookupFailure := errors.New("injected pending episode lookup failure")
	const callbackName = "test:fail-pending-continuity-lookup"
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register(callbackName, func(tx *gorm.DB) {
		if !failLookup.Load() || tx.Statement == nil {
			return
		}
		if _, ok := tx.Statement.Model.(*models.ContinuityLoss); ok {
			tx.AddError(lookupFailure)
		}
	}))
	t.Cleanup(func() {
		failLookup.Store(false)
		db.Callback().Query().Remove(callbackName)
	})

	require.NoError(t, r.Slurper.Subscribe(host))
	_ = fixture.next(t)
	requireRetryAttempt(t, waiting, 1)
	select {
	case seq := <-processed:
		t.Fatalf("event %d was processed while pending episode lookup failed", seq)
	case <-time.After(100 * time.Millisecond):
	}
	failLookup.Store(false)
	release <- struct{}{}
	conn := fixture.next(t)
	conn.emit(t, sourceIdentityEvent(50))
	requireProcessedSequence(t, processed, 50)
	require.Eventually(t, func() bool {
		var reloaded models.ContinuityLoss
		if err := db.First(&reloaded, loss.ID).Error; err != nil {
			return false
		}
		return reloaded.FirstResumedSeq == 50
	}, 5*time.Second, 10*time.Millisecond, "retry must bind the open episode before processing resumed events")
}

func TestClearContinuityResumeStateKeepsReplacementEpisode(t *testing.T) {
	r := &Relay{}
	oldState := &continuityResumeState{lossID: 1}
	newState := &continuityResumeState{lossID: 2}
	r.continuityResume.Store(uint64(42), oldState)
	loaded, ok := r.continuityResume.Load(uint64(42))
	require.True(t, ok)
	r.continuityResume.Store(uint64(42), newState)
	r.clearContinuityResumeStateValue(uint64(42), loaded, []uint64{1})
	current, ok := r.continuityResume.Load(uint64(42))
	require.True(t, ok)
	require.Same(t, newState, current, "stale removal must not delete a replacement episode")

	r.continuityResume.Store(uint64(43), "stale-non-state")
	r.clearContinuityResumeStateValue(uint64(43), "other-value", []uint64{1})
	current, ok = r.continuityResume.Load(uint64(43))
	require.True(t, ok)
	require.Equal(t, "stale-non-state", current)
	r.clearContinuityResumeStateValue(uint64(43), "stale-non-state", []uint64{1})
	_, ok = r.continuityResume.Load(uint64(43))
	require.False(t, ok)
}

func TestContinuityCoalesceAndCarryNeverRegressRevision(t *testing.T) {
	r, db := newSourceRelay(t)
	r.Logger = slog.Default()
	host := &models.Host{Hostname: "monotonic.example.com", Status: models.HostStatusActive}
	require.NoError(t, db.Create(host))
	now := time.Now().UTC()
	require.NoError(t, db.Create(&models.ContinuityLoss{
		HostID: host.ID, PDS: "https://monotonic.example.com",
		SourceRevision: 5, PolicyRevision: 3, RequestedCursor: 9,
		ObservedAt: now, LastObservedAt: now, Notice: "current", NoticeCount: 1,
	}))
	require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
		_, _, err := coalesceOrCreateContinuityLoss(tx, host, continuityEvidence{sourceRevision: 4, policyRevision: 2, requestedCursor: 9, notice: "stale coalesce", now: now.Add(time.Second)})
		return err
	}))
	rows := requireContinuityLossRows(t, r, host.ID)
	require.Len(t, rows, 1)
	require.Equal(t, uint64(5), rows[0].SourceRevision)
	require.Equal(t, uint64(3), rows[0].PolicyRevision)
	require.Equal(t, uint64(2), rows[0].NoticeCount)
	require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
		return carryOpenContinuityLoss(tx, host.ID, 3, 1)
	}))
	rows = requireContinuityLossRows(t, r, host.ID)
	require.Equal(t, uint64(5), rows[0].SourceRevision)
	require.Equal(t, uint64(3), rows[0].PolicyRevision)
}

func TestContinuityEvidenceSourceRowLockBlocksLifecycleTransition(t *testing.T) {
	ctx := context.Background()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "lock.db")+"?_busy_timeout=5000"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	require.NoError(t, db.AutoMigrate(&models.Host{}, &models.Source{}, &models.ContinuityLoss{}, &models.SourceHandoff{}))
	r := &Relay{db: db, Logger: slog.Default(), Config: *DefaultRelayConfig()}
	host := &models.Host{Hostname: "lock-race.example.com", Status: models.HostStatusActive}
	require.NoError(t, db.Create(host).Error)
	require.NoError(t, db.Create(&models.Source{
		HostID: host.ID, State: models.SourceStateEnabled, Revision: 3,
		ValidationStatus: models.SourceValidationPassed, RecoveryRequired: true, RecoveryPolicyRevision: 1,
	}).Error)
	now := time.Now().UTC()
	require.NoError(t, db.Create(&models.ContinuityLoss{
		HostID: host.ID, PDS: "https://lock-race.example.com",
		SourceRevision: 3, PolicyRevision: 1, RequestedCursor: 1,
		ObservedAt: now, LastObservedAt: now, Notice: "open", NoticeCount: 1,
	}).Error)
	block := blockContinuityLossUpdate(t, db)
	result := make(chan error, 1)
	go func() { result <- r.recordContinuityLoss(ctx, host.ID, 7, "coalesce while lifecycle waits") }()
	select {
	case <-block.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("continuity coalesce did not pause holding the source lock")
	}
	lifecycleAttempted := make(chan struct{})
	lifecycleUpdated := make(chan struct{})
	var attemptOnce, updatedOnce sync.Once
	sourceUpdate := func(tx *gorm.DB) bool {
		if tx.Statement == nil || tx.Statement.Table != (models.Source{}).TableName() {
			return false
		}
		values, ok := tx.Statement.Dest.(map[string]interface{})
		if !ok {
			return false
		}
		_, hasState := values["state"]
		return hasState
	}
	require.NoError(t, db.Callback().Update().Before("gorm:update").Register("test:lifecycle-source-attempt", func(tx *gorm.DB) {
		if sourceUpdate(tx) {
			attemptOnce.Do(func() { close(lifecycleAttempted) })
		}
	}))
	require.NoError(t, db.Callback().Update().After("gorm:update").Register("test:lifecycle-source-updated", func(tx *gorm.DB) {
		if sourceUpdate(tx) {
			updatedOnce.Do(func() { close(lifecycleUpdated) })
		}
	}))
	t.Cleanup(func() {
		db.Callback().Update().Remove("test:lifecycle-source-attempt")
		db.Callback().Update().Remove("test:lifecycle-source-updated")
	})
	type lifecycleResult struct {
		view *SourceView
		err  error
	}
	lifecycle := make(chan lifecycleResult, 1)
	go func() {
		view, err := r.SetSourceState(ctx, host.ID, 3, models.SourceStateDisabled)
		lifecycle <- lifecycleResult{view: view, err: err}
	}()
	select {
	case <-lifecycleAttempted:
	case <-time.After(5 * time.Second):
		t.Fatal("lifecycle transition did not attempt its source update")
	}
	select {
	case <-lifecycleUpdated:
		t.Fatal("lifecycle source update committed while evidence held the source row lock")
	case <-time.After(200 * time.Millisecond):
	}
	block.letGo()
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("evidence transaction did not finish")
	}
	select {
	case res := <-lifecycle:
		require.NoError(t, res.err)
		require.NotNil(t, res.view)
		require.Equal(t, models.SourceStateDisabled, res.view.DesiredState)
		require.Equal(t, uint64(4), res.view.Revision)
	case <-time.After(5 * time.Second):
		t.Fatal("lifecycle transition did not finish after evidence committed")
	}
	rows := requireContinuityLossRows(t, r, host.ID)
	require.Len(t, rows, 1)
	require.Equal(t, uint64(4), rows[0].SourceRevision)
	require.Equal(t, uint64(1), rows[0].PolicyRevision)
}

func TestOutdatedCursorPersistencePendingDoesNotDeadlockSourceDisable(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	r, db, _ := newSourceLifecycleRelay(t)

	view, conn := addConnectedSourceAtCursor(t, r, fixture, 10)
	clearSourceRecoveryAndHandoff(t, r, view)
	block := blockNextHostQuery(t, db.DB)
	conn.emit(t, outdatedCursorEvent("gap while source is disabled"))
	select {
	case <-block.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("continuity persistence did not block at host load")
	}

	type disableResult struct {
		view *SourceView
		err  error
	}
	disabled := make(chan disableResult, 1)
	go func() {
		result, err := r.SetSourceState(ctx, view.HostID, view.Revision, models.SourceStateDisabled)
		disabled <- disableResult{view: result, err: err}
	}()

	// Wait until SetSourceState has committed the disable and reached
	// StopSource, which waits for the continuity callback worker.
	require.Eventually(t, func() bool {
		r.Slurper.subsLk.Lock()
		sub := r.Slurper.subs[fixture.host]
		r.Slurper.subsLk.Unlock()
		return sub != nil && sub.ctx.Err() != nil
	}, 5*time.Second, time.Millisecond)
	select {
	case result := <-disabled:
		t.Fatalf("SetSourceState returned before pending persistence was released: view=%+v err=%v", result.view, result.err)
	default:
	}
	close(block.release)

	select {
	case result := <-disabled:
		require.NoError(t, result.err)
		require.NotNil(t, result.view)
		require.Equal(t, models.SourceStateDisabled, result.view.DesiredState)
		require.Equal(t, view.Revision+1, result.view.Revision)
		require.True(t, result.view.RecoveryRequired)
	case <-time.After(5 * time.Second):
		t.Fatal("SetSourceState deadlocked waiting for pending continuity persistence")
	}

	var source models.Source
	require.NoError(t, db.First(&source, "host_id = ?", view.HostID).Error)
	require.Equal(t, models.SourceStateDisabled, source.State)
	require.Equal(t, view.Revision+1, source.Revision)
	require.True(t, source.RecoveryRequired)
	require.Equal(t, "state:disabled", source.LastOperation)
	var handoff models.SourceHandoff
	require.NoError(t, db.First(&handoff, "host_id = ?", view.HostID).Error)
	require.Equal(t, view.Revision+1, handoff.SourceRevision)
	require.Equal(t, string(models.SourceStateDisabled), handoff.State)
	require.Zero(t, handoff.Attempts)

	_, err := r.AcknowledgeSourceRecovery(ctx, RecoveryReceiptInput{
		PDS:             sourceOrigin(view),
		SourceRevision:  view.Revision,
		PolicyRevision:  1,
		JobID:           "stale-after-disable",
		DurableBoundary: "completed:2026-09-16T12:00:00Z",
	})
	require.ErrorIs(t, err, ErrRecoveryReceiptConflict)
	require.NoError(t, db.First(&source, "host_id = ?", view.HostID).Error)
	require.True(t, source.RecoveryRequired)
	require.Equal(t, view.Revision+1, source.Revision)
}

func TestProcessSourceEventRecordsContinuityResumedSequence(t *testing.T) {
	ident, _ := loadIngestFixture(t)
	r, db, _ := newIngestTestRelay(t, newFixtureDirectory(ident), ident.DID, true, nil)
	now := time.Now().UTC()
	loss := models.ContinuityLoss{
		HostID:          ingestTestHostID,
		PDS:             "https://source.example",
		SourceRevision:  1,
		RequestedCursor: 5,
		ObservedAt:      now,
		LastObservedAt:  now,
		Notice:          "cursor gap",
		NoticeCount:     1,
	}
	require.NoError(t, db.Create(&loss).Error)
	r.markContinuityAwaitingResume(ingestTestHostID, &loss)
	event := func(seq int64) *stream.XRPCStreamEvent {
		return &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
			Seq: seq, Did: ident.DID.String(), Time: "2026-09-07T12:00:00Z",
		}}
	}
	ctx := continuityContextForEpisode(t.Context(), loss.ID)

	// Process through the production callback path, including a lower sequence
	// arriving after the first resumed event.
	require.NoError(t, r.processSourceEvent(ctx, event(51), "source.example", ingestTestHostID))
	require.NoError(t, db.First(&loss, loss.ID).Error)
	require.Equal(t, int64(51), loss.FirstResumedSeq)
	require.NoError(t, r.processSourceEvent(ctx, event(50), "source.example", ingestTestHostID))
	require.NoError(t, db.First(&loss, loss.ID).Error)
	require.Equal(t, int64(50), loss.FirstResumedSeq)
}

func TestContinuityResumedSequenceIgnoresResolvedAndOldEpisodes(t *testing.T) {
	ident, _ := loadIngestFixture(t)
	r, db, _ := newIngestTestRelay(t, newFixtureDirectory(ident), ident.DID, true, nil)
	var source models.Source
	require.NoError(t, db.First(&source, "host_id = ?", ingestTestHostID).Error)
	event := func(seq int64) *stream.XRPCStreamEvent {
		return &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
			Seq: seq, Did: ident.DID.String(), Time: "2026-09-07T12:00:00Z",
		}}
	}
	now := time.Now().UTC()
	first := models.ContinuityLoss{
		HostID:          ingestTestHostID,
		PDS:             "https://source.example",
		SourceRevision:  source.Revision,
		PolicyRevision:  source.RecoveryPolicyRevision,
		RequestedCursor: 5,
		ObservedAt:      now,
		LastObservedAt:  now,
		Notice:          "first gap",
		NoticeCount:     1,
	}
	require.NoError(t, db.Create(&first).Error)
	r.markContinuityAwaitingResume(ingestTestHostID, &first)
	firstCtx := continuityContextForEpisode(t.Context(), first.ID)
	_, err := r.AcknowledgeSourceRecovery(t.Context(), RecoveryReceiptInput{
		PDS:             "https://source.example",
		SourceRevision:  source.Revision,
		PolicyRevision:  1,
		JobID:           "receipt-before-resume",
		DurableBoundary: "completed:2026-09-16T12:00:00Z",
	})
	require.NoError(t, err)
	require.NoError(t, db.First(&first, first.ID).Error)
	require.NotNil(t, first.ResolvedAt)
	require.NoError(t, r.processSourceEvent(firstCtx, event(40), "source.example", ingestTestHostID))
	require.NoError(t, db.First(&first, first.ID).Error)
	require.Zero(t, first.FirstResumedSeq, "resolved episode must not receive a resumed sequence")
	_, awaiting := r.continuityResume.Load(ingestTestHostID)
	require.False(t, awaiting, "resolved episode resume state must be cleared")

	second := models.ContinuityLoss{
		HostID:          ingestTestHostID,
		PDS:             "https://source.example",
		SourceRevision:  source.Revision,
		PolicyRevision:  source.RecoveryPolicyRevision,
		RequestedCursor: 40,
		ObservedAt:      now,
		LastObservedAt:  now,
		Notice:          "second gap",
		NoticeCount:     1,
	}
	require.NoError(t, db.Create(&second).Error)
	r.markContinuityAwaitingResume(ingestTestHostID, &second)
	secondCtx := continuityContextForEpisode(t.Context(), second.ID)
	// A delayed callback from the resolved episode must not write into the new one.
	require.NoError(t, r.processSourceEvent(firstCtx, event(41), "source.example", ingestTestHostID))
	require.NoError(t, db.First(&second, second.ID).Error)
	require.Zero(t, second.FirstResumedSeq)
	require.NoError(t, r.processSourceEvent(secondCtx, event(50), "source.example", ingestTestHostID))
	require.NoError(t, db.First(&second, second.ID).Error)
	require.Equal(t, int64(50), second.FirstResumedSeq)
}

func TestContinuityLossResolutionMatchesExactSourceAndPolicyRevision(t *testing.T) {
	ctx := context.Background()
	r, db := newSourceRelay(t)
	r.Logger = slog.Default()
	host := &models.Host{Hostname: "revision-scope.example.com", Status: models.HostStatusActive}
	require.NoError(t, db.Create(host))
	require.NoError(t, db.Create(&models.Source{
		HostID:                 host.ID,
		State:                  models.SourceStateEnabled,
		Revision:               5,
		ValidationStatus:       models.SourceValidationPassed,
		RecoveryRequired:       true,
		RecoveryPolicyRevision: 3,
	}))
	now := time.Now().UTC()
	oldLoss := models.ContinuityLoss{
		HostID:          host.ID,
		PDS:             "https://revision-scope.example.com",
		SourceRevision:  4,
		PolicyRevision:  2,
		RequestedCursor: 1,
		ObservedAt:      now,
		LastObservedAt:  now,
		Notice:          "older revision evidence",
		NoticeCount:     1,
	}
	matchingLoss := models.ContinuityLoss{
		HostID:          host.ID,
		PDS:             "https://revision-scope.example.com",
		SourceRevision:  5,
		PolicyRevision:  3,
		RequestedCursor: 2,
		ObservedAt:      now,
		LastObservedAt:  now,
		Notice:          "matching revision evidence",
		NoticeCount:     1,
	}
	require.NoError(t, db.Create(&oldLoss))
	require.NoError(t, db.Create(&matchingLoss))
	_, err := r.AcknowledgeSourceRecovery(ctx, RecoveryReceiptInput{
		PDS:             "https://revision-scope.example.com",
		SourceRevision:  5,
		PolicyRevision:  3,
		JobID:           "exact-match",
		DurableBoundary: "completed:2026-09-16T12:00:00Z",
	})
	require.NoError(t, err)
	require.NoError(t, db.First(&oldLoss, oldLoss.ID).Error)
	require.NoError(t, db.First(&matchingLoss, matchingLoss.ID).Error)
	require.Nil(t, oldLoss.ResolvedAt, "evidence from another revision must stay unresolved")
	require.NotNil(t, matchingLoss.ResolvedAt, "matching source/policy evidence resolves")

	// Lifecycle revision changes carry open evidence forward so it does not
	// retain a stale revision that a later receipt cannot resolve.
	host2 := &models.Host{Hostname: "revision-carry.example.com", Status: models.HostStatusActive}
	require.NoError(t, db.Create(host2))
	require.NoError(t, db.Create(&models.Source{
		HostID:                 host2.ID,
		State:                  models.SourceStateEnabled,
		Revision:               2,
		ValidationStatus:       models.SourceValidationPassed,
		RecoveryRequired:       false,
		RecoveryPolicyRevision: 1,
	}))
	require.NoError(t, r.recordContinuityLoss(ctx, host2.ID, 9, "gap before lifecycle change"))
	rows := requireContinuityLossRows(t, r, host2.ID)
	require.Len(t, rows, 1)
	require.Equal(t, uint64(3), rows[0].SourceRevision)
	require.Equal(t, uint64(1), rows[0].PolicyRevision)
	_, err = r.SetSourceState(ctx, host2.ID, 3, models.SourceStateDisabled)
	require.NoError(t, err)
	rows = requireContinuityLossRows(t, r, host2.ID)
	require.Len(t, rows, 1)
	require.Equal(t, uint64(4), rows[0].SourceRevision)
	require.Equal(t, uint64(1), rows[0].PolicyRevision)
	require.Nil(t, rows[0].ResolvedAt)
}

func TestOutdatedCursorDoesNotActivateDisabledRemovedBannedOrUnmanagedSources(t *testing.T) {
	ctx := context.Background()
	r, db := newSourceRelay(t)
	r.Logger = slog.Default()

	cases := []struct {
		name       string
		state      models.SourceState
		hostStatus models.HostStatus
	}{
		{"disabled", models.SourceStateDisabled, models.HostStatusActive},
		{"removed", models.SourceStateRemoved, models.HostStatusActive},
		{"banned", models.SourceStateEnabled, models.HostStatusBanned},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			host := &models.Host{Hostname: fmt.Sprintf("inactive-%d.example.com", i), Status: tc.hostStatus}
			require.NoError(t, db.Create(host))
			require.NoError(t, db.Create(&models.Source{
				HostID:           host.ID,
				State:            tc.state,
				Revision:         7,
				LastOperation:    "state:" + string(tc.state),
				ValidationStatus: models.SourceValidationPassed,
				RecoveryRequired: false,
			}))
			before := continuityMetricCount(t, host.Hostname, continuityOutcomeDisabledSource)
			require.NoError(t, r.recordContinuityLoss(ctx, host.ID, 7, "gap one"))
			require.NoError(t, r.recordContinuityLoss(ctx, host.ID, 7, "gap two"))

			var source models.Source
			require.NoError(t, db.First(&source, "host_id = ?", host.ID).Error)
			require.Equal(t, tc.state, source.State)
			require.Equal(t, uint64(7), source.Revision)
			require.False(t, source.RecoveryRequired)
			require.Equal(t, "state:"+string(tc.state), source.LastOperation)
			var handoffCount int64
			require.NoError(t, db.Model(&models.SourceHandoff{}).Where("host_id = ?", host.ID).Count(&handoffCount).Error)
			require.Zero(t, handoffCount)

			rows := requireContinuityLossRows(t, r, host.ID)
			require.Len(t, rows, 1)
			require.Equal(t, uint64(2), rows[0].NoticeCount)
			require.Equal(t, "gap two", rows[0].Notice)
			require.Equal(t, before+2, continuityMetricCount(t, host.Hostname, continuityOutcomeDisabledSource))
		})
	}

	t.Run("unmanaged", func(t *testing.T) {
		host := &models.Host{Hostname: "unmanaged.example.com", Status: models.HostStatusActive}
		require.NoError(t, db.Create(host))
		require.NoError(t, r.recordContinuityLoss(ctx, host.ID, 3, "unmanaged gap"))
		var sourceCount int64
		require.NoError(t, db.Model(&models.Source{}).Where("host_id = ?", host.ID).Count(&sourceCount).Error)
		require.Zero(t, sourceCount)
		var handoffCount int64
		require.NoError(t, db.Model(&models.SourceHandoff{}).Where("host_id = ?", host.ID).Count(&handoffCount).Error)
		require.Zero(t, handoffCount)
		rows := requireContinuityLossRows(t, r, host.ID)
		require.Len(t, rows, 1)
		require.Equal(t, int64(3), rows[0].RequestedCursor)
		require.Equal(t, "unmanaged gap", rows[0].Notice)
	})
}

func TestOutdatedCursorEvidenceSurvivesRelayRestart(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	path := filepath.Join(t.TempDir(), "relay.db")
	openRelay := func() (*Relay, *gorm.DB) {
		db, err := gorm.Open(sqlite.Open(path), &gorm.Config{})
		require.NoError(t, err)
		sqlDB, err := db.DB()
		require.NoError(t, err)
		sqlDB.SetMaxOpenConns(1)
		config := DefaultRelayConfig()
		config.TestDialContext = (&net.Dialer{}).DialContext
		r, err := NewRelay(db, nil, nil, config)
		require.NoError(t, err)
		r.Logger = slog.Default()
		return r, db
	}
	r, db := openRelay()
	r.HostChecker = NewMockHostChecker()
	r.HostChecker.(*MockHostChecker).Hosts["http://"+fixture.host] = true
	added, err := r.AddSource(ctx, "http://"+fixture.host)
	require.NoError(t, err)
	require.NoError(t, db.Model(&models.Host{}).Where("id = ?", added.HostID).Update("last_seq", 10).Error)
	validated, err := r.ValidateSource(ctx, added.HostID, added.Revision)
	require.NoError(t, err)
	conn := fixture.next(t)
	require.Equal(t, "10", conn.cursor)
	clearSourceRecoveryAndHandoff(t, r, validated)

	conn.emit(t, outdatedCursorEvent("cursor older than retained history"))
	require.Eventually(t, func() bool {
		return len(requireContinuityLossRows(t, r, added.HostID)) == 1
	}, 5*time.Second, 10*time.Millisecond)
	stored := requireContinuityLossRows(t, r, added.HostID)[0]
	require.NoError(t, r.Slurper.Shutdown())
	sqlDB, err := db.DB()
	require.NoError(t, err)
	require.NoError(t, sqlDB.Close())

	restarted, restartedDB := openRelay()
	t.Cleanup(func() {
		require.NoError(t, restarted.Slurper.Shutdown())
		sqlDB, err := restartedDB.DB()
		require.NoError(t, err)
		require.NoError(t, sqlDB.Close())
	})
	var reloaded models.ContinuityLoss
	require.NoError(t, restartedDB.First(&reloaded, stored.ID).Error)
	require.Equal(t, stored.RequestedCursor, reloaded.RequestedCursor)
	require.Equal(t, stored.Notice, reloaded.Notice)
	require.Equal(t, stored.SourceRevision, reloaded.SourceRevision)
	_, awaiting := restarted.continuityResume.Load(added.HostID)
	require.True(t, awaiting, "pending first-resumed tracking must be restored after restart")
	view, err := restarted.InspectSource(ctx, "http://"+fixture.host)
	require.NoError(t, err)
	require.True(t, view.RecoveryRequired)
	require.NotNil(t, view.ContinuityLoss)
	require.Equal(t, stored.ID, view.ContinuityLoss.ID)
	require.Equal(t, stored.RequestedCursor, view.ContinuityLoss.RequestedCursor)
	require.Equal(t, stored.Notice, view.ContinuityLoss.Notice)

	// View exposure bounds oversized notice text even if a legacy row is large.
	require.NoError(t, restartedDB.Model(&models.ContinuityLoss{}).Where("id = ?", stored.ID).
		Update("notice", strings.Repeat("x", 2000)).Error)
	view, err = restarted.InspectSource(ctx, "http://"+fixture.host)
	require.NoError(t, err)
	require.LessOrEqual(t, len(view.ContinuityLoss.Notice), maxContinuityNoticeBytes)
	require.True(t, strings.HasSuffix(view.ContinuityLoss.Notice, "…"))
}
