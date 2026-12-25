package relay

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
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
	"github.com/bluesky-social/indigo/cmd/relay/stream/persist/diskpersist"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

func newSourceLifecycleRelay(t *testing.T) (*Relay, sourceTestDB, chan int64) {
	t.Helper()

	r, db := newSourceRelay(t)
	processed := make(chan int64, 8)
	config := DefaultSlurperConfig()
	config.ConcurrencyPerHost = 1
	config.PersistCursorPeriod = time.Hour
	config.PersistCursorCallback = r.PersistHostCursors
	config.PersistHostStatusCallback = r.UpdateHostStatus
	config.TestDialContext = (&net.Dialer{}).DialContext
	r.Config.TestDialContext = config.TestDialContext
	slurper, err := NewSlurper(func(_ context.Context, evt *stream.XRPCStreamEvent, _ string, _ uint64) error {
		processed <- evt.Sequence()
		return nil
	}, config)
	require.NoError(t, err)
	r.Slurper = slurper
	r.HostChecker = &HostClient{Client: &http.Client{Timeout: time.Second}}
	t.Cleanup(func() { require.NoError(t, slurper.Shutdown()) })

	return r, db, processed
}

func requireNoSourceConnection(t *testing.T, fixture *sourceFixture) {
	t.Helper()

	select {
	case connection := <-fixture.connections:
		_ = connection.conn.Close()
		t.Fatal("unexpected source connection")
	case <-time.After(200 * time.Millisecond):
	}
}

func addPassedSource(t *testing.T, r *Relay, fixture *sourceFixture) (*SourceView, *sourceConnection) {
	t.Helper()

	added, err := r.AddSource(context.Background(), "http://"+fixture.host)
	require.NoError(t, err)
	require.Equal(t, models.SourceStateEnabled, added.DesiredState)
	require.Equal(t, models.SourceValidationPending, added.Validation.Status)
	require.False(t, r.Slurper.CheckIfSubscribed(fixture.host))
	requireNoSourceConnection(t, fixture)

	validated, err := r.ValidateSource(context.Background(), added.HostID, added.Revision)
	require.NoError(t, err)
	require.Equal(t, models.SourceValidationPassed, validated.Validation.Status)
	return validated, fixture.next(t)
}

func TestSourceAddDefersConnectionAndListsQuietSource(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	r, _, _ := newSourceLifecycleRelay(t)

	added, err := r.AddSource(ctx, "http://"+fixture.host)
	require.NoError(t, err)
	require.Equal(t, models.SourceStateEnabled, added.DesiredState)
	require.Equal(t, models.SourceValidationPending, added.Validation.Status)
	require.Equal(t, "configured", added.RuntimeState)
	require.False(t, r.Slurper.CheckIfSubscribed(fixture.host))
	requireNoSourceConnection(t, fixture)

	page, err := r.ListSources(ctx, 0, 1)
	require.NoError(t, err)
	require.Len(t, page.Sources, 1)
	require.Equal(t, added.HostID, page.Sources[0].HostID)
	require.Equal(t, int64(-1), page.Sources[0].LastDurableCursor)

	validated, err := r.ValidateSource(ctx, added.HostID, added.Revision)
	require.NoError(t, err)
	require.Equal(t, models.SourceValidationPassed, validated.Validation.Status)
	_ = fixture.next(t)
}

func TestSourceEnableAndRetryPreserveActiveSubscription(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	r, _, processed := newSourceLifecycleRelay(t)
	validated, connection := addPassedSource(t, r, fixture)

	// The private control adapter enables the source after validating it, then
	// repeats AddSource and SetSourceState when an administrator retries.
	enabled, err := r.SetSourceState(ctx, validated.HostID, validated.Revision, models.SourceStateEnabled)
	require.NoError(t, err)
	require.Equal(t, validated.Revision, enabled.Revision)
	duplicate, err := r.AddSource(ctx, "http://"+fixture.host)
	require.NoError(t, err)
	retried, err := r.SetSourceState(ctx, duplicate.HostID, duplicate.Revision, models.SourceStateEnabled)
	require.NoError(t, err)
	require.Equal(t, enabled.Revision, retried.Revision)
	requireNoSourceConnection(t, fixture)

	connection.emit(t, &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
		Seq: 7, Did: "did:plc:abcdefghijklmnopqrstuvwx", Time: "2026-09-07T12:00:00Z",
	}})
	select {
	case sequence := <-processed:
		require.Equal(t, int64(7), sequence)
	case <-time.After(5 * time.Second):
		t.Fatal("original source connection stopped processing events")
	}
}

func TestSubscribeRejectsDrainingSubscription(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	host := &models.Host{Hostname: "draining.example"}
	sub := &Subscription{Hostname: host.Hostname, ctx: ctx}
	slurper := &Slurper{subs: map[string]*Subscription{host.Hostname: sub}}

	require.ErrorContains(t, slurper.Subscribe(host), "subscription is stopping")
	require.Same(t, sub, slurper.subs[host.Hostname])
}

func TestSourceDisableDuplicateAddAndReenableResumeDurableCursor(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	r, _, processed := newSourceLifecycleRelay(t)
	validated, connection := addPassedSource(t, r, fixture)

	connection.emit(t, &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
		Seq: 7, Did: "did:plc:abcdefghijklmnopqrstuvwx", Time: "2026-09-07T12:00:00Z",
	}})
	select {
	case sequence := <-processed:
		require.Equal(t, int64(7), sequence)
	case <-time.After(5 * time.Second):
		t.Fatal("source event was not processed")
	}
	require.Eventually(t, func() bool {
		r.Slurper.subsLk.Lock()
		sub := r.Slurper.subs[fixture.host]
		r.Slurper.subsLk.Unlock()
		if sub == nil {
			return false
		}
		sub.UpdateSeq()
		return sub.LastSeq.Load() == 7
	}, 5*time.Second, time.Millisecond)
	host, err := r.GetHostByID(ctx, validated.HostID)
	require.NoError(t, err)
	require.Equal(t, int64(-1), host.LastSeq)
	disabled, err := r.SetSourceState(ctx, validated.HostID, validated.Revision, models.SourceStateDisabled)
	require.NoError(t, err)
	require.Equal(t, models.SourceStateDisabled, disabled.DesiredState)
	require.Eventually(t, func() bool {
		select {
		case <-connection.closed:
			return true
		default:
			return false
		}
	}, 5*time.Second, time.Millisecond)
	require.False(t, r.Slurper.CheckIfSubscribed(fixture.host))
	require.Eventually(t, func() bool {
		host, err := r.GetHostByID(ctx, validated.HostID)
		return err == nil && host.LastSeq == 7 && host.Status == models.HostStatusOffline
	}, 5*time.Second, time.Millisecond)

	duplicate, err := r.AddSource(ctx, "http://"+fixture.host)
	require.NoError(t, err)
	require.Equal(t, models.SourceStateDisabled, duplicate.DesiredState)
	require.Equal(t, disabled.Revision, duplicate.Revision)
	requireNoSourceConnection(t, fixture)

	enabled, err := r.SetSourceState(ctx, disabled.HostID, disabled.Revision, models.SourceStateEnabled)
	require.NoError(t, err)
	require.Equal(t, models.SourceValidationPassed, enabled.Validation.Status)
	resumed := fixture.next(t)
	require.Equal(t, "7", resumed.cursor)
	host, err = r.GetHostByID(ctx, validated.HostID)
	require.NoError(t, err)
	require.Equal(t, models.HostStatusOffline, host.Status)
	require.NoError(t, r.Slurper.persistCursors(ctx))
	host, err = r.GetHostByID(ctx, validated.HostID)
	require.NoError(t, err)
	require.Equal(t, models.HostStatusOffline, host.Status, "reconnect without cursor progress must stay offline")

	resumed.emit(t, &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
		Seq: 8, Did: "did:plc:abcdefghijklmnopqrstuvwx", Time: "2026-09-07T12:00:00Z",
	}})
	select {
	case sequence := <-processed:
		require.Equal(t, int64(8), sequence)
	case <-time.After(5 * time.Second):
		t.Fatal("source event after re-enable was not processed")
	}
	require.Eventually(t, func() bool {
		if err := r.Slurper.persistCursors(ctx); err != nil {
			return false
		}
		host, err := r.GetHostByID(ctx, validated.HostID)
		return err == nil && host.LastSeq == 8 && host.Status == models.HostStatusActive
	}, 5*time.Second, time.Millisecond)
}

func TestSourceStopUnblocksCancelledStatusCallbackAndStopsBeforeRetry(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	r, db, _ := newSourceLifecycleRelay(t)
	callbackEntered := make(chan struct{})
	releaseCallback := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseCallback) }) }
	t.Cleanup(release)
	r.Slurper.Config.PersistHostStatusCallback = func(ctx context.Context, hostID uint64, status models.HostStatus) error {
		close(callbackEntered)
		<-releaseCallback
		return r.UpdateHostStatus(ctx, hostID, status)
	}

	validated, connection := addPassedSource(t, r, fixture)
	connection.emit(t, &stream.XRPCStreamEvent{Error: &stream.ErrorFrame{Error: "FutureCursor", Message: "future cursor"}})
	select {
	case <-callbackEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("status callback did not start")
	}

	result := make(chan error, 1)
	go func() {
		_, err := r.SetSourceState(ctx, validated.HostID, validated.Revision, models.SourceStateDisabled)
		result <- err
	}()
	require.Eventually(t, func() bool {
		r.Slurper.subsLk.Lock()
		sub := r.Slurper.subs[fixture.host]
		r.Slurper.subsLk.Unlock()
		return sub != nil && sub.ctx.Err() != nil
	}, 5*time.Second, time.Millisecond)
	release()

	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("source stop deadlocked waiting for the cancelled status callback")
	}
	require.False(t, r.Slurper.CheckIfSubscribed(fixture.host))
	select {
	case <-connection.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("disabled source connection was not stopped before retry")
	}

	var storedSource models.Source
	require.NoError(t, db.Where("host_id = ?", validated.HostID).First(&storedSource).Error)
	require.Equal(t, models.SourceStateDisabled, storedSource.State)
	var storedHost models.Host
	require.NoError(t, db.First(&storedHost, validated.HostID).Error)
	require.Equal(t, models.HostStatusOffline, storedHost.Status)

	enabled, err := r.SetSourceState(ctx, validated.HostID, storedSource.Revision, models.SourceStateEnabled)
	require.NoError(t, err)
	require.Equal(t, models.SourceStateEnabled, enabled.DesiredState)
	_ = fixture.next(t)
}

func TestReenableWaitsForDrainingSubscriptionBeforeCursorFlush(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	r, db, processed := newSourceLifecycleRelay(t)
	flushEntered := make(chan struct{})
	releaseFlush := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseFlush) }) }
	t.Cleanup(release)
	var blockOnce sync.Once
	r.Slurper.Config.PersistCursorCallback = func(ctx context.Context, cursors *[]HostCursor) error {
		blockOnce.Do(func() {
			close(flushEntered)
			<-releaseFlush
		})
		return r.PersistHostCursors(ctx, cursors)
	}

	validated, connection := addPassedSource(t, r, fixture)
	connection.emit(t, &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
		Seq: 7, Did: "did:plc:abcdefghijklmnopqrstuvwx", Time: "2026-09-07T12:00:00Z",
	}})
	select {
	case sequence := <-processed:
		require.Equal(t, int64(7), sequence)
	case <-time.After(5 * time.Second):
		t.Fatal("source event was not processed")
	}

	disableCtx, cancelDisable := context.WithCancel(ctx)
	disableResult := make(chan error, 1)
	go func() {
		_, err := r.SetSourceState(disableCtx, validated.HostID, validated.Revision, models.SourceStateDisabled)
		disableResult <- err
	}()
	select {
	case <-flushEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("draining subscription did not start its final cursor flush")
	}
	cancelDisable()
	select {
	case err := <-disableResult:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("disable did not return when its wait context was cancelled")
	}
	require.True(t, r.Slurper.CheckIfSubscribed(fixture.host), "the cancelled subscription is still draining")

	enableResult := make(chan error, 1)
	var enabled *SourceView
	go func() {
		var err error
		enabled, err = r.SetSourceState(ctx, validated.HostID, validated.Revision+1, models.SourceStateEnabled)
		enableResult <- err
	}()
	select {
	case err := <-enableResult:
		t.Fatalf("enable completed while the old subscription was draining: %v", err)
	default:
	}
	require.Eventually(t, func() bool {
		probeCtx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
		defer cancel()
		if err := r.sourcesLk.LockContext(probeCtx); err != nil {
			return true
		}
		r.sourcesLk.Unlock()
		return false
	}, 5*time.Second, time.Millisecond, "enable did not block on the draining subscription")
	select {
	case err := <-enableResult:
		t.Fatalf("enable completed while the old subscription was draining: %v", err)
	default:
	}
	var duringDrain models.Source
	require.NoError(t, db.Where("host_id = ?", validated.HostID).First(&duringDrain).Error)
	require.Equal(t, models.SourceStateDisabled, duringDrain.State)

	release()
	select {
	case err := <-enableResult:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("enable did not finish after the old subscription drained")
	}
	require.Equal(t, models.SourceStateEnabled, enabled.DesiredState)
	resumed := fixture.next(t)
	require.Equal(t, "7", resumed.cursor, "reconnect uses the cursor persisted by the drained subscription")
	host, err := r.GetHostByID(ctx, validated.HostID)
	require.NoError(t, err)
	require.Equal(t, int64(7), host.LastSeq)
	require.Equal(t, models.HostStatusOffline, host.Status, "old cursor flush must not activate the re-enabled host")
}

func TestSourceStopWaitIsBoundedAndRetryable(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	r, db, processed := newSourceLifecycleRelay(t)
	r.Slurper.sourceDrainTimeout = 50 * time.Millisecond

	const did = "did:plc:abcdefghijklmnopqrstuvwx"
	workerEntered := make(chan struct{})
	var workerOnce sync.Once
	// Model an event worker that is stuck waiting for the account event lock
	// after the subscription has been canceled.
	accountLock := r.accountEventLock(did)
	accountLock.Lock()
	lockHeld := true
	unlockAccount := func() {
		if lockHeld {
			lockHeld = false
			accountLock.Unlock()
		}
	}
	t.Cleanup(unlockAccount)
	r.Slurper.processCallback = func(_ context.Context, evt *stream.XRPCStreamEvent, _ string, _ uint64) error {
		workerOnce.Do(func() { close(workerEntered) })
		lock := r.accountEventLock(did)
		lock.Lock()
		defer lock.Unlock()
		processed <- evt.Sequence()
		return nil
	}

	validated, connection := addPassedSource(t, r, fixture)
	connection.emit(t, &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
		Seq: 7, Did: did, Time: "2026-09-07T12:00:00Z",
	}})
	select {
	case <-workerEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("source worker did not start")
	}

	const operationBound = time.Second
	disableResult := make(chan error, 1)
	go func() {
		_, err := r.SetSourceState(ctx, validated.HostID, validated.Revision, models.SourceStateDisabled)
		disableResult <- err
	}()
	select {
	case err := <-disableResult:
		require.ErrorIs(t, err, ErrSourceDrainTimeout)
	case <-time.After(operationBound):
		t.Fatal("source disable did not return within the bounded stop wait")
	}

	var disabled models.Source
	require.NoError(t, db.Where("host_id = ?", validated.HostID).First(&disabled).Error)
	require.Equal(t, models.SourceStateDisabled, disabled.State)
	require.Equal(t, validated.Revision+1, disabled.Revision)
	require.Eventually(t, func() bool {
		r.Slurper.subsLk.Lock()
		sub := r.Slurper.subs[fixture.host]
		r.Slurper.subsLk.Unlock()
		return sub != nil && sub.ctx.Err() != nil
	}, time.Second, time.Millisecond, "canceled subscription did not remain registered while stalled")

	enableResult := make(chan error, 1)
	go func() {
		_, err := r.SetSourceState(ctx, validated.HostID, disabled.Revision, models.SourceStateEnabled)
		enableResult <- err
	}()
	select {
	case err := <-enableResult:
		require.ErrorIs(t, err, ErrSourceDrainTimeout)
	case <-time.After(operationBound):
		t.Fatal("source enable did not return within the bounded stop wait")
	}

	var duringWait models.Source
	require.NoError(t, db.Where("host_id = ?", validated.HostID).First(&duringWait).Error)
	require.Equal(t, models.SourceStateDisabled, duringWait.State, "enable must not commit while the old subscription is still draining")
	require.Equal(t, disabled.Revision, duringWait.Revision)
	requireNoSourceConnection(t, fixture)

	unlockAccount()
	select {
	case sequence := <-processed:
		require.Equal(t, int64(7), sequence)
	case <-time.After(5 * time.Second):
		t.Fatal("stalled source worker did not finish after unblocking")
	}
	require.Eventually(t, func() bool {
		return !r.Slurper.CheckIfSubscribed(fixture.host)
	}, 5*time.Second, time.Millisecond, "canceled subscription did not drain after unblocking")

	enabled, err := r.SetSourceState(ctx, validated.HostID, disabled.Revision, models.SourceStateEnabled)
	require.NoError(t, err)
	require.Equal(t, models.SourceStateEnabled, enabled.DesiredState)
	require.Equal(t, disabled.Revision+1, enabled.Revision)
	resumed := fixture.next(t)
	resumed.emit(t, &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
		Seq: 8, Did: did, Time: "2026-09-07T12:00:00Z",
	}})
	select {
	case sequence := <-processed:
		require.Equal(t, int64(8), sequence)
	case <-time.After(5 * time.Second):
		t.Fatal("re-enabled source did not process events after retry")
	}
}

func TestSourceRestartOnlyReconnectsEnabledPassedPolicies(t *testing.T) {
	ctx := context.Background()
	enabledIdle := newSourceFixture(t)
	enabledOffline := newSourceFixture(t)
	pending := newSourceFixture(t)
	disabled := newSourceFixture(t)
	r, db, _ := newSourceLifecycleRelay(t)

	for _, source := range []struct {
		fixture    *sourceFixture
		status     models.HostStatus
		state      models.SourceState
		validation models.SourceValidationStatus
	}{
		{enabledIdle, models.HostStatusIdle, models.SourceStateEnabled, models.SourceValidationPassed},
		{enabledOffline, models.HostStatusOffline, models.SourceStateEnabled, models.SourceValidationPassed},
		{pending, models.HostStatusActive, models.SourceStateEnabled, models.SourceValidationPending},
		{disabled, models.HostStatusActive, models.SourceStateDisabled, models.SourceValidationPassed},
	} {
		host := &models.Host{Hostname: source.fixture.host, NoSSL: true, Status: source.status, AccountLimit: 100}
		require.NoError(t, db.Create(host))
		require.NoError(t, db.Create(&models.Source{
			HostID:           host.ID,
			State:            source.state,
			Revision:         1,
			ValidationStatus: source.validation,
			RecoveryRequired: true,
		}))
	}

	restarted, err := NewSlurper(r.Slurper.processCallback, r.Slurper.Config)
	require.NoError(t, err)
	previous := r.Slurper
	r.Slurper = restarted
	require.NoError(t, previous.Shutdown())
	t.Cleanup(func() { require.NoError(t, restarted.Shutdown()) })

	require.NoError(t, r.ResubscribeAllHosts(ctx))
	_ = enabledIdle.next(t)
	_ = enabledOffline.next(t)
	requireNoSourceConnection(t, pending)
	requireNoSourceConnection(t, disabled)
}

func TestNewRelayMigratesSourcePolicyWithoutOverwritingExistingState(t *testing.T) {
	ctx := context.Background()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "relay.db")), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&models.Host{}, &models.Source{}))

	legacy := &models.Host{Hostname: "legacy.example.com", Status: models.HostStatusIdle}
	banned := &models.Host{Hostname: "banned.example.com", Status: models.HostStatusBanned}
	existing := &models.Host{Hostname: "policy.example.com", Status: models.HostStatusActive}
	for _, host := range []*models.Host{legacy, banned, existing} {
		require.NoError(t, db.Create(host).Error)
	}
	existingSource := &models.Source{
		HostID:           existing.ID,
		State:            models.SourceStateRemoved,
		Revision:         9,
		LastOperation:    "state:removed",
		ValidationStatus: models.SourceValidationFailed,
		RecoveryRequired: false,
	}
	require.NoError(t, db.Create(existingSource).Error)
	require.False(t, existingSource.RecoveryRequired, "inserting a completed recovery must preserve false")

	events := eventmgr.NewEventManager(&testEventPersistence{})
	r, err := NewRelay(db, events, identity.NewMockDirectory(), nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, r.Slurper.Shutdown())
		require.NoError(t, events.Shutdown(ctx))
	})

	require.True(t, db.Migrator().HasTable(&models.AccountSourceObservation{}))
	for _, expected := range []struct {
		hostID     uint64
		state      models.SourceState
		validation models.SourceValidationStatus
		revision   uint64
	}{
		{legacy.ID, models.SourceStateEnabled, models.SourceValidationPassed, 1},
		{banned.ID, models.SourceStateDisabled, models.SourceValidationPassed, 1},
		{existing.ID, models.SourceStateRemoved, models.SourceValidationFailed, 9},
	} {
		var got models.Source
		require.NoError(t, db.Where("host_id = ?", expected.hostID).First(&got).Error)
		require.Equal(t, expected.state, got.State)
		require.Equal(t, expected.validation, got.ValidationStatus)
		require.Equal(t, expected.revision, got.Revision)
	}
	var preserved models.Source
	require.NoError(t, db.Where("host_id = ?", existing.ID).First(&preserved).Error)
	require.Equal(t, *existingSource, preserved)
	require.False(t, preserved.RecoveryRequired)
}

func TestSourceRemovalRetainsRawReplay(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	did := syntax.DID("did:plc:abcdefghijklmnopqrstuvwx")
	directory := identity.NewMockDirectory()
	directory.Insert(identity.Identity{
		DID: did, Handle: syntax.HandleInvalid,
		Services: map[string]identity.ServiceEndpoint{
			"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: "http://" + fixture.host},
		},
	})

	root := t.TempDir()
	db, err := gorm.Open(sqlite.Open(filepath.Join(root, "relay.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	persistence, err := diskpersist.NewDiskPersistence(filepath.Join(root, "events"), "", db, nil)
	require.NoError(t, err)
	events := eventmgr.NewEventManager(persistence)
	config := DefaultRelayConfig()
	config.TestDialContext = (&net.Dialer{}).DialContext
	r, err := NewRelay(db, events, directory, config)
	require.NoError(t, err)
	persistence.SetUidSource(r)
	r.HostChecker = &HostClient{Client: &http.Client{Timeout: time.Second}}
	t.Cleanup(func() {
		require.NoError(t, r.Slurper.Shutdown())
		require.NoError(t, events.Shutdown(ctx))
	})

	added, err := r.AddSource(ctx, "http://"+fixture.host)
	require.NoError(t, err)
	validated, err := r.ValidateSource(ctx, added.HostID, added.Revision)
	require.NoError(t, err)
	connection := fixture.next(t)
	connection.emit(t, &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
		Seq: 1, Did: did.String(), Time: "2026-09-07T12:00:00Z",
	}})
	require.Eventually(t, func() bool {
		if err := r.Slurper.persistCursors(ctx); err != nil {
			return false
		}
		host, err := r.GetHostByID(ctx, validated.HostID)
		return err == nil && host.LastSeq == 1
	}, 5*time.Second, time.Millisecond)

	removed, err := r.SetSourceState(ctx, validated.HostID, validated.Revision, models.SourceStateRemoved)
	require.NoError(t, err)
	require.Equal(t, models.SourceStateRemoved, removed.DesiredState)
	select {
	case <-connection.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("removed source connection was not stopped")
	}
	host, err := r.GetHostByID(ctx, validated.HostID)
	require.NoError(t, err)
	require.Equal(t, models.HostStatusOffline, host.Status)
	require.Equal(t, int64(1), host.LastSeq, "deferred final cursor flush is preserved")

	since := int64(0)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_ = r.HandleSubscribeRepos(w, req, &since, "127.0.0.1")
	}))
	t.Cleanup(server.Close)
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/xrpc/com.atproto.sync.subscribeRepos", nil)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	kind, reader, err := conn.NextReader()
	require.NoError(t, err)
	require.Equal(t, websocket.BinaryMessage, kind)
	var header stream.EventHeader
	require.NoError(t, header.UnmarshalCBOR(reader))
	require.Equal(t, "#identity", header.MsgType)
	var replayed comatproto.SyncSubscribeRepos_Identity
	require.NoError(t, replayed.UnmarshalCBOR(reader))
	require.Equal(t, did.String(), replayed.Did)
}

func TestPublicSubscribeCanCreateNewButCannotReviveDisabledSources(t *testing.T) {
	ctx := context.Background()
	r, db, _ := newSourceLifecycleRelay(t)
	unknown := newSourceFixture(t)
	r.HostChecker = NewMockHostChecker()
	r.HostChecker.(*MockHostChecker).Hosts["http://"+unknown.host] = true

	require.NoError(t, r.SubscribeToHost(ctx, unknown.host, true, false))
	var unknownCount int64
	require.NoError(t, db.Model(&models.Host{}).Where("hostname = ?", unknown.host).Count(&unknownCount).Error)
	require.EqualValues(t, 1, unknownCount)
	var admitted models.Source
	require.NoError(t, db.Where("host_id = (SELECT id FROM host WHERE hostname = ?)", unknown.host).First(&admitted).Error)
	require.Equal(t, models.SourceValidationPassed, admitted.ValidationStatus)

	disabledFixture := newSourceFixture(t)
	r.HostChecker.(*MockHostChecker).Hosts["http://"+disabledFixture.host] = true
	validated, connection := addPassedSource(t, r, disabledFixture)
	disabled, err := r.SetSourceState(ctx, validated.HostID, validated.Revision, models.SourceStateDisabled)
	require.NoError(t, err)
	select {
	case <-connection.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("disabled source connection did not close")
	}
	require.Error(t, r.SubscribeToHost(ctx, disabledFixture.host, true, false))
	require.Equal(t, models.SourceStateDisabled, disabled.DesiredState)
	requireNoSourceConnection(t, disabledFixture)
}

func TestSourceReconnectFromOfflineHostRequiresCursorProgress(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	r, db, processed := newSourceLifecycleRelay(t)
	host := &models.Host{Hostname: fixture.host, NoSSL: true, Status: models.HostStatusOffline, LastSeq: 10, AccountLimit: 100}
	require.NoError(t, db.Create(host))

	added, err := r.AddSource(ctx, "http://"+fixture.host)
	require.NoError(t, err)
	got, err := r.GetHostByID(ctx, added.HostID)
	require.NoError(t, err)
	require.Equal(t, models.HostStatusOffline, got.Status)

	validated, err := r.ValidateSource(ctx, added.HostID, added.Revision)
	require.NoError(t, err)
	connection := fixture.next(t)
	require.Equal(t, "10", connection.cursor)
	// Handshake and a flush at the saved cursor do not clear offline.
	require.NoError(t, r.Slurper.persistCursors(ctx))
	got, err = r.GetHostByID(ctx, validated.HostID)
	require.NoError(t, err)
	require.Equal(t, models.HostStatusOffline, got.Status)
	require.Equal(t, int64(10), got.LastSeq)

	connection.emit(t, &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
		Seq: 11, Did: "did:plc:abcdefghijklmnopqrstuvwx", Time: "2026-09-07T12:00:00Z",
	}})
	select {
	case sequence := <-processed:
		require.Equal(t, int64(11), sequence)
	case <-time.After(5 * time.Second):
		t.Fatal("source event was not processed")
	}
	require.Eventually(t, func() bool {
		if err := r.Slurper.persistCursors(ctx); err != nil {
			return false
		}
		got, err := r.GetHostByID(ctx, validated.HostID)
		return err == nil && got.LastSeq == 11 && got.Status == models.HostStatusActive
	}, 5*time.Second, time.Millisecond)
}

func TestSourceStateTransitionsLeaveHostOfflineUnlessBanned(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name         string
		initialState models.SourceState
		initialHost  models.HostStatus
		target       models.SourceState
		wantStatus   models.HostStatus
		wantRevision uint64
	}{
		{"active disabled", models.SourceStateEnabled, models.HostStatusActive, models.SourceStateDisabled, models.HostStatusOffline, 2},
		{"idle disabled", models.SourceStateEnabled, models.HostStatusIdle, models.SourceStateDisabled, models.HostStatusOffline, 2},
		{"active removed", models.SourceStateEnabled, models.HostStatusActive, models.SourceStateRemoved, models.HostStatusOffline, 2},
		{"idle removed", models.SourceStateEnabled, models.HostStatusIdle, models.SourceStateRemoved, models.HostStatusOffline, 2},
		{"banned disabled", models.SourceStateEnabled, models.HostStatusBanned, models.SourceStateDisabled, models.HostStatusBanned, 2},
		{"banned removed", models.SourceStateEnabled, models.HostStatusBanned, models.SourceStateRemoved, models.HostStatusBanned, 2},
		{"idempotent disabled normalize", models.SourceStateDisabled, models.HostStatusActive, models.SourceStateDisabled, models.HostStatusOffline, 1},
		{"idempotent removed normalize", models.SourceStateRemoved, models.HostStatusIdle, models.SourceStateRemoved, models.HostStatusOffline, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, db := newSourceRelay(t)
			host := &models.Host{Hostname: "transition.example.com", Status: tc.initialHost, LastSeq: 42}
			require.NoError(t, db.Create(host))
			require.NoError(t, db.Create(&models.Source{
				HostID:           host.ID,
				State:            tc.initialState,
				Revision:         1,
				ValidationStatus: models.SourceValidationPassed,
				RecoveryRequired: true,
			}))

			view, err := r.SetSourceState(ctx, host.ID, 1, tc.target)
			require.NoError(t, err)
			require.Equal(t, tc.target, view.DesiredState)
			require.Equal(t, tc.wantRevision, view.Revision)

			var storedHost models.Host
			require.NoError(t, db.Where("id = ?", host.ID).First(&storedHost).Error)
			require.Equal(t, tc.wantStatus, storedHost.Status)
			require.Equal(t, int64(42), storedHost.LastSeq)
		})
	}
}

func TestNewRelayReconcilesDisabledAndRemovedHostStatus(t *testing.T) {
	ctx := context.Background()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "relay.db")), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&models.Host{}, &models.Source{}))

	cases := []struct {
		hostname string
		status   models.HostStatus
		state    models.SourceState
		want     models.HostStatus
	}{
		{"disabled-active.example.com", models.HostStatusActive, models.SourceStateDisabled, models.HostStatusOffline},
		{"removed-idle.example.com", models.HostStatusIdle, models.SourceStateRemoved, models.HostStatusOffline},
		{"disabled-banned.example.com", models.HostStatusBanned, models.SourceStateDisabled, models.HostStatusBanned},
		{"enabled-active.example.com", models.HostStatusActive, models.SourceStateEnabled, models.HostStatusActive},
	}
	for _, tc := range cases {
		host := &models.Host{Hostname: tc.hostname, Status: tc.status, LastSeq: 42}
		require.NoError(t, db.Create(host).Error)
		require.NoError(t, db.Create(&models.Source{
			HostID:           host.ID,
			State:            tc.state,
			Revision:         1,
			ValidationStatus: models.SourceValidationPassed,
			RecoveryRequired: true,
		}).Error)
	}

	events := eventmgr.NewEventManager(&testEventPersistence{})
	r, err := NewRelay(db, events, identity.NewMockDirectory(), nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, r.Slurper.Shutdown())
		require.NoError(t, events.Shutdown(ctx))
	})

	for _, tc := range cases {
		var storedHost models.Host
		require.NoError(t, db.Where("hostname = ?", tc.hostname).First(&storedHost).Error)
		require.Equal(t, tc.want, storedHost.Status)
		require.Equal(t, int64(42), storedHost.LastSeq)
	}
}

func TestUnblockWaitsForNaturallyExitingSubscriptionBeforeReconnect(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	fixture.relayHeaderAttempt.Store(2)
	r, db, _ := newSourceLifecycleRelay(t)
	r.Slurper.waitAfterHandlerPanic = func(context.Context, int) bool { return true }

	flushEntered := make(chan struct{})
	releaseFlush := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseFlush) }) }
	t.Cleanup(release)
	var flushCalls atomic.Int32
	r.Slurper.Config.PersistCursorCallback = func(ctx context.Context, cursors *[]HostCursor) error {
		if flushCalls.Add(1) == 1 {
			close(flushEntered)
			<-releaseFlush
		}
		return r.PersistHostCursors(ctx, cursors)
	}

	validated, first := addPassedSource(t, r, fixture)
	require.Eventually(t, func() bool {
		return r.Slurper.SourceState(fixture.host) == "connected"
	}, 5*time.Second, time.Millisecond)
	require.NoError(t, first.conn.Close())

	select {
	case <-flushEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("naturally exiting subscription did not start its final cursor flush")
	}
	require.Eventually(t, func() bool {
		var host models.Host
		var source models.Source
		if db.First(&host, validated.HostID).Error != nil {
			return false
		}
		if db.Where("host_id = ?", validated.HostID).First(&source).Error != nil {
			return false
		}
		return host.Status == models.HostStatusBanned && source.State == models.SourceStateDisabled
	}, 5*time.Second, time.Millisecond)

	unblockResult := make(chan error, 1)
	go func() {
		unblockResult <- r.SetSourceBlocked(ctx, fixture.host, false)
	}()
	select {
	case err := <-unblockResult:
		t.Fatalf("unblock completed before the naturally exiting subscription drained: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	var duringWait models.Source
	require.NoError(t, db.Where("host_id = ?", validated.HostID).First(&duringWait).Error)
	require.Equal(t, models.SourceStateDisabled, duringWait.State)

	release()
	select {
	case err := <-unblockResult:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("unblock did not finish after the old subscription drained")
	}
	replacement := fixture.next(t)
	require.NotNil(t, replacement)
	host, err := r.GetHostByID(ctx, validated.HostID)
	require.NoError(t, err)
	require.Equal(t, models.HostStatusOffline, host.Status)
}

func TestEnableWaitsForOutstandingCursorBatchAfterOldSubscriptionDrains(t *testing.T) {
	ctx := context.Background()
	fixture := newSourceFixture(t)
	r, db, processed := newSourceLifecycleRelay(t)
	validated, connection := addPassedSource(t, r, fixture)

	connection.emit(t, &stream.XRPCStreamEvent{RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
		Seq: 7, Did: "did:plc:abcdefghijklmnopqrstuvwx", Time: "2026-09-07T12:00:00Z",
	}})
	select {
	case sequence := <-processed:
		require.Equal(t, int64(7), sequence)
	case <-time.After(5 * time.Second):
		t.Fatal("source event was not processed")
	}
	require.Eventually(t, func() bool {
		r.Slurper.subsLk.Lock()
		sub := r.Slurper.subs[fixture.host]
		r.Slurper.subsLk.Unlock()
		if sub == nil {
			return false
		}
		sub.UpdateSeq()
		return sub.LastSeq.Load() == 7
	}, 5*time.Second, time.Millisecond)

	periodicEntered := make(chan struct{})
	releasePeriodic := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releasePeriodic) }) }
	t.Cleanup(release)
	var callbackCalls atomic.Int32
	r.Slurper.Config.PersistCursorCallback = func(ctx context.Context, cursors *[]HostCursor) error {
		if callbackCalls.Add(1) == 1 {
			close(periodicEntered)
			<-releasePeriodic
			return r.PersistHostCursors(ctx, cursors)
		}
		return errors.New("injected final flush failure")
	}
	r.Slurper.sourceDrainTimeout = 50 * time.Millisecond

	periodicResult := make(chan error, 1)
	go func() {
		periodicResult <- r.Slurper.persistCursors(ctx)
	}()
	select {
	case <-periodicEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("periodic cursor batch did not start")
	}

	_, err := r.SetSourceState(ctx, validated.HostID, validated.Revision, models.SourceStateDisabled)
	require.ErrorIs(t, err, ErrSourceDrainTimeout)
	var disabled models.Source
	require.NoError(t, db.Where("host_id = ?", validated.HostID).First(&disabled).Error)
	require.Equal(t, models.SourceStateDisabled, disabled.State)
	require.Equal(t, validated.Revision+1, disabled.Revision)
	require.False(t, r.Slurper.CheckIfSubscribed(fixture.host), "the old subscription should have left the registry")

	_, err = r.SetSourceState(ctx, disabled.HostID, disabled.Revision, models.SourceStateEnabled)
	require.ErrorIs(t, err, ErrSourceDrainTimeout)
	var duringWait models.Source
	require.NoError(t, db.Where("host_id = ?", validated.HostID).First(&duringWait).Error)
	require.Equal(t, models.SourceStateDisabled, duringWait.State)
	require.Equal(t, disabled.Revision, duringWait.Revision)
	requireNoSourceConnection(t, fixture)

	release()
	select {
	case err := <-periodicResult:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("periodic cursor batch did not finish")
	}
	host, err := r.GetHostByID(ctx, validated.HostID)
	require.NoError(t, err)
	require.Equal(t, int64(7), host.LastSeq)
	require.Equal(t, models.HostStatusOffline, host.Status, "old batch must save while still disabled")

	r.Slurper.sourceDrainTimeout = time.Second
	enabled, err := r.SetSourceState(ctx, disabled.HostID, disabled.Revision, models.SourceStateEnabled)
	require.NoError(t, err)
	require.Equal(t, models.SourceStateEnabled, enabled.DesiredState)
	resumed := fixture.next(t)
	require.Equal(t, "7", resumed.cursor)
	host, err = r.GetHostByID(ctx, validated.HostID)
	require.NoError(t, err)
	require.Equal(t, models.HostStatusOffline, host.Status, "replacement connection must not be active before cursor progress")
	r.Slurper.Config.PersistCursorCallback = r.PersistHostCursors
}
