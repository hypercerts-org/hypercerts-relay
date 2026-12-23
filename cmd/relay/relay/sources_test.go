package relay

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/cmd/relay/relay/models"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type sourceTestDB struct {
	*gorm.DB
}

func (db sourceTestDB) Create(value interface{}) error {
	return db.DB.Create(value).Error
}

func newSourceRelay(t *testing.T) (*Relay, sourceTestDB) {
	t.Helper()
	r, db := testRelayWithHostDB(t)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	require.NoError(t, db.AutoMigrate(
		&models.DomainBan{},
		&models.Source{},
		&models.RecoveryReceipt{},
		&models.Account{},
		&models.AccountSourceObservation{},
		&models.SourceHandoff{},
		&models.ContinuityLoss{},
	))
	r.Config = *DefaultRelayConfig()
	r.HostChecker = NewMockHostChecker()
	return r, sourceTestDB{DB: db}
}

func TestRecoveryReceiptRequiresCurrentEnabledSourceRevision(t *testing.T) {
	ctx := context.Background()
	r, db := newSourceRelay(t)
	host := &models.Host{Hostname: "recovery.example.com", Status: models.HostStatusActive}
	require.NoError(t, db.Create(host))
	require.NoError(t, db.Create(&models.Source{
		HostID:                 host.ID,
		State:                  models.SourceStateEnabled,
		Revision:               3,
		ValidationStatus:       models.SourceValidationPassed,
		RecoveryRequired:       true,
		RecoveryPolicyRevision: 9,
	}))

	receipt := RecoveryReceiptInput{
		PDS:             "https://recovery.example.com",
		SourceRevision:  3,
		PolicyRevision:  9,
		JobID:           "0123456789abcdef0123456789abcdef",
		DurableBoundary: "completed:2026-09-16T12:00:00Z",
	}
	acknowledged, err := r.AcknowledgeSourceRecovery(ctx, receipt)
	require.NoError(t, err)
	require.False(t, acknowledged.RecoveryRequired)

	// Retrying the exact delivery is safe and does not add a second receipt.
	acknowledged, err = r.AcknowledgeSourceRecovery(ctx, receipt)
	require.NoError(t, err)
	require.False(t, acknowledged.RecoveryRequired)
	var count int64
	require.NoError(t, db.Model(&models.RecoveryReceipt{}).Count(&count).Error)
	require.Equal(t, int64(1), count)

	// A lifecycle revision invalidates the previous receipt and re-arms recovery.
	disabled, err := r.SetSourceState(ctx, host.ID, acknowledged.Revision, models.SourceStateDisabled)
	require.NoError(t, err)
	require.True(t, disabled.RecoveryRequired)
	_, err = r.AcknowledgeSourceRecovery(ctx, receipt)
	require.ErrorIs(t, err, ErrRecoveryReceiptConflict)

	enabled, err := r.SetSourceState(ctx, host.ID, disabled.Revision, models.SourceStateEnabled)
	require.NoError(t, err)
	require.True(t, enabled.RecoveryRequired)
	_, err = r.AcknowledgeSourceRecovery(ctx, receipt)
	require.ErrorIs(t, err, ErrRecoveryReceiptConflict)

	receipt.SourceRevision = enabled.Revision
	receipt.DurableBoundary = "completed:2026-09-16T12:01:00Z"
	acknowledged, err = r.AcknowledgeSourceRecovery(ctx, receipt)
	require.NoError(t, err)
	require.False(t, acknowledged.RecoveryRequired)
}

func TestRecoveryPolicyAdvanceRearmsAndRejectsOlderReceipt(t *testing.T) {
	ctx := context.Background()
	r, db := newSourceRelay(t)
	host := &models.Host{Hostname: "policy-receipt.example.com", Status: models.HostStatusActive}
	require.NoError(t, db.Create(host))
	require.NoError(t, db.Create(&models.Source{
		HostID:                 host.ID,
		State:                  models.SourceStateEnabled,
		Revision:               3,
		ValidationStatus:       models.SourceValidationPassed,
		RecoveryRequired:       false,
		RecoveryPolicyRevision: 1,
	}))

	advanced, err := r.AdvanceSourceRecoveryPolicy(ctx, RecoveryPolicyAdvanceInput{
		PDS:            "https://policy-receipt.example.com",
		SourceRevision: 3,
		PolicyRevision: 2,
	})
	require.NoError(t, err)
	require.True(t, advanced.RecoveryRequired)

	_, err = r.AcknowledgeSourceRecovery(ctx, RecoveryReceiptInput{
		PDS:             "https://policy-receipt.example.com",
		SourceRevision:  3,
		PolicyRevision:  1,
		JobID:           "0123456789abcdef0123456789abcdef",
		DurableBoundary: "current_state_complete",
	})
	require.ErrorIs(t, err, ErrRecoveryReceiptConflict)

	acknowledged, err := r.AcknowledgeSourceRecovery(ctx, RecoveryReceiptInput{
		PDS:             "https://policy-receipt.example.com",
		SourceRevision:  3,
		PolicyRevision:  2,
		JobID:           "abcdef0123456789abcdef0123456789",
		DurableBoundary: "current_state_complete",
	})
	require.NoError(t, err)
	require.False(t, acknowledged.RecoveryRequired)

	_, err = r.AdvanceSourceRecoveryPolicy(ctx, RecoveryPolicyAdvanceInput{
		PDS:            "https://policy-receipt.example.com",
		SourceRevision: 3,
		PolicyRevision: 1,
	})
	require.ErrorIs(t, err, ErrRecoveryReceiptConflict)
}

func TestRecoveryReceiptRejectsMalformedOrStaleCoordinates(t *testing.T) {
	ctx := context.Background()
	r, db := newSourceRelay(t)
	host := &models.Host{Hostname: "receipt-input.example.com", Status: models.HostStatusActive}
	require.NoError(t, db.Create(host))
	require.NoError(t, db.Create(&models.Source{HostID: host.ID, State: models.SourceStateEnabled, Revision: 2, ValidationStatus: models.SourceValidationPassed, RecoveryRequired: true}))

	_, err := r.AcknowledgeSourceRecovery(ctx, RecoveryReceiptInput{PDS: "https://receipt-input.example.com", SourceRevision: 2, PolicyRevision: 1, JobID: "job id", DurableBoundary: "complete"})
	require.ErrorIs(t, err, ErrInvalidRecoveryReceipt)
	_, err = r.AcknowledgeSourceRecovery(ctx, RecoveryReceiptInput{PDS: "https://receipt-input.example.com", SourceRevision: 1, PolicyRevision: 1, JobID: "job-1", DurableBoundary: "complete"})
	require.ErrorIs(t, err, ErrRecoveryReceiptConflict)

	var source models.Source
	require.NoError(t, db.Where("host_id = ?", host.ID).First(&source).Error)
	require.True(t, source.RecoveryRequired)
	var count int64
	require.NoError(t, db.Model(&models.RecoveryReceipt{}).Count(&count).Error)
	require.Zero(t, count)
}

func TestListSourcesIncludesQuietHostsAndBoundsPage(t *testing.T) {
	ctx := context.Background()
	r, db := newSourceRelay(t)

	for i := 0; i <= maxSourcePageLimit; i++ {
		host := &models.Host{Hostname: fmt.Sprintf("quiet-%04d.example.com", i), LastSeq: -1}
		require.NoError(t, db.Create(host))
		require.NoError(t, db.Create(&models.Source{
			HostID:           host.ID,
			State:            models.SourceStateEnabled,
			Revision:         1,
			ValidationStatus: models.SourceValidationPending,
			RecoveryRequired: true,
		}))
	}

	page, err := r.ListSources(ctx, 0, maxSourcePageLimit+1)
	require.NoError(t, err)
	require.Len(t, page.Sources, maxSourcePageLimit)
	require.NotZero(t, page.NextAfterHostID)
	require.Equal(t, int64(-1), page.Sources[0].LastDurableCursor)

	next, err := r.ListSources(ctx, page.NextAfterHostID, maxSourcePageLimit+1)
	require.NoError(t, err)
	require.Len(t, next.Sources, 1)
	require.Zero(t, next.NextAfterHostID)
}

func TestSetSourceStateUsesRevisionAndPreservesHost(t *testing.T) {
	ctx := context.Background()
	r, db := newSourceRelay(t)
	host := &models.Host{Hostname: "state.example.com", Status: models.HostStatusActive, LastSeq: 42}
	require.NoError(t, db.Create(host))
	require.NoError(t, db.Create(&models.Source{
		HostID:           host.ID,
		State:            models.SourceStateEnabled,
		Revision:         1,
		ValidationStatus: models.SourceValidationPassed,
		RecoveryRequired: true,
	}))

	disabled, err := r.SetSourceState(ctx, host.ID, 1, models.SourceStateDisabled)
	require.NoError(t, err)
	require.Equal(t, uint64(2), disabled.Revision)
	require.Equal(t, models.SourceStateDisabled, disabled.DesiredState)

	duplicate, err := r.SetSourceState(ctx, host.ID, 1, models.SourceStateDisabled)
	require.NoError(t, err)
	require.Equal(t, disabled.Revision, duplicate.Revision)

	_, err = r.SetSourceState(ctx, host.ID, 1, models.SourceStateRemoved)
	require.ErrorIs(t, err, ErrSourceRevisionConflict)

	removed, err := r.SetSourceState(ctx, host.ID, 2, models.SourceStateRemoved)
	require.NoError(t, err)
	require.Equal(t, models.SourceStateRemoved, removed.DesiredState)

	var storedHost models.Host
	require.NoError(t, db.Where("id = ?", host.ID).First(&storedHost).Error)
	require.Equal(t, int64(42), storedHost.LastSeq)
	var storedSource models.Source
	require.NoError(t, db.Where("host_id = ?", host.ID).First(&storedSource).Error)
	require.Equal(t, models.SourceStateRemoved, storedSource.State)
}

func TestSourceHandoffEnqueuedAtomicallyForValidatedLifecycle(t *testing.T) {
	ctx := context.Background()
	r, db := newSourceRelay(t)
	r.HostChecker.(*MockHostChecker).Hosts["https://handoff.example.com"] = true
	view, err := r.AddSource(ctx, "https://handoff.example.com")
	require.NoError(t, err)
	var count int64
	require.NoError(t, db.Model(&models.SourceHandoff{}).Count(&count).Error)
	require.Zero(t, count, "unvalidated source must not be handed off")

	view, err = r.ValidateSource(ctx, view.HostID, view.Revision)
	require.NoError(t, err)
	var handoff models.SourceHandoff
	require.NoError(t, db.First(&handoff, "host_id = ?", view.HostID).Error)
	require.Equal(t, view.Revision, handoff.SourceRevision)
	require.Equal(t, string(models.SourceStateEnabled), handoff.State)
	require.Equal(t, "https://handoff.example.com", handoff.PDS)

	view, err = r.SetSourceState(ctx, view.HostID, view.Revision, models.SourceStateDisabled)
	require.NoError(t, err)
	require.NoError(t, db.First(&handoff, "host_id = ?", view.HostID).Error)
	require.Equal(t, view.Revision, handoff.SourceRevision)
	require.Equal(t, string(models.SourceStateDisabled), handoff.State)
	require.Zero(t, handoff.Attempts)
}

func TestAddSourceIsIdempotentWithoutTLSDowngrade(t *testing.T) {
	ctx := context.Background()
	r, db := newSourceRelay(t)

	first, err := r.AddSource(ctx, "https://source.example.com")
	require.NoError(t, err)
	_, err = r.AddSource(ctx, "http://source.example.com")
	require.ErrorIs(t, err, ErrInvalidSourceURL)
	second, err := r.AddSource(ctx, "https://source.example.com")
	require.NoError(t, err)
	require.Equal(t, first.HostID, second.HostID)
	require.Equal(t, uint64(1), second.Revision)
	require.False(t, second.NoSSL)

	var hosts, sources int64
	require.NoError(t, db.Model(&models.Host{}).Count(&hosts).Error)
	require.NoError(t, db.Model(&models.Source{}).Count(&sources).Error)
	require.Equal(t, int64(1), hosts)
	require.Equal(t, int64(1), sources)
}

type canceledSourceHostChecker struct {
	started chan struct{}
}

func (c *canceledSourceHostChecker) CheckHost(ctx context.Context, _ string) error {
	close(c.started)
	<-ctx.Done()
	return ctx.Err()
}

func (*canceledSourceHostChecker) FetchAccountStatus(context.Context, *identity.Identity) (models.AccountStatus, error) {
	return "", nil
}

type delayedCanceledSourceHostChecker struct {
	started chan struct{}
	delay   time.Duration
}

func (c *delayedCanceledSourceHostChecker) CheckHost(ctx context.Context, _ string) error {
	close(c.started)
	time.Sleep(c.delay)
	return ctx.Err()
}

func (*delayedCanceledSourceHostChecker) FetchAccountStatus(context.Context, *identity.Identity) (models.AccountStatus, error) {
	return "", nil
}

func TestValidateSourceDelayedCanceledCheckPersistsFailure(t *testing.T) {
	r, db := newSourceRelay(t)
	host := &models.Host{Hostname: "delayed-cancelled-admin.example.com"}
	require.NoError(t, db.Create(host))
	require.NoError(t, db.Create(&models.Source{HostID: host.ID, State: models.SourceStateEnabled, Revision: 1, ValidationStatus: models.SourceValidationPending, RecoveryRequired: true}))
	checker := &delayedCanceledSourceHostChecker{started: make(chan struct{}), delay: 6 * time.Second}
	r.HostChecker = checker
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { _, err := r.ValidateSource(ctx, host.ID, 1); result <- err }()
	<-checker.started
	cancel()
	require.ErrorIs(t, <-result, ErrSourceValidationFailed)

	var failed models.Source
	require.NoError(t, db.Where("host_id = ?", host.ID).First(&failed).Error)
	require.Equal(t, models.SourceValidationFailed, failed.ValidationStatus)
	require.NotNil(t, failed.ValidationCheckedAt)
	require.Equal(t, uint64(2), failed.Revision)
}

func TestValidateSourceCanceledCheckPersistsFailure(t *testing.T) {
	r, db := newSourceRelay(t)
	host := &models.Host{Hostname: "cancelled-admin.example.com"}
	require.NoError(t, db.Create(host))
	require.NoError(t, db.Create(&models.Source{HostID: host.ID, State: models.SourceStateEnabled, Revision: 1, ValidationStatus: models.SourceValidationPending, RecoveryRequired: true}))
	checker := &canceledSourceHostChecker{started: make(chan struct{})}
	r.HostChecker = checker
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { _, err := r.ValidateSource(ctx, host.ID, 1); result <- err }()
	<-checker.started
	cancel()
	require.ErrorIs(t, <-result, ErrSourceValidationFailed)

	var failed models.Source
	require.NoError(t, db.Where("host_id = ?", host.ID).First(&failed).Error)
	require.Equal(t, models.SourceValidationFailed, failed.ValidationStatus)
	require.NotNil(t, failed.ValidationCheckedAt)
	require.Equal(t, uint64(2), failed.Revision)
}

func TestValidateSourcePersistsSafeFailure(t *testing.T) {
	ctx := context.Background()
	r, db := newSourceRelay(t)
	host := &models.Host{Hostname: "invalid.example.com"}
	require.NoError(t, db.Create(host))
	require.NoError(t, db.Create(&models.Source{
		HostID:           host.ID,
		State:            models.SourceStateEnabled,
		Revision:         1,
		ValidationStatus: models.SourceValidationPending,
		RecoveryRequired: true,
	}))

	view, err := r.ValidateSource(ctx, host.ID, 1)
	require.ErrorIs(t, err, ErrSourceValidationFailed)
	require.Equal(t, models.SourceValidationFailed, view.Validation.Status)
	require.Equal(t, models.SourceValidationReasonHostCheckFailed, view.Validation.Reason)
	require.NotNil(t, view.Validation.CheckedAt)
	require.Equal(t, uint64(2), view.Revision)

	retry, err := r.ValidateSource(ctx, host.ID, 1)
	require.ErrorIs(t, err, ErrSourceValidationFailed)
	require.Equal(t, view.Revision, retry.Revision)
}

func TestObserveAccountSourceKeepsUnadmittedTargetSeparate(t *testing.T) {
	ctx := context.Background()
	r, db := newSourceRelay(t)
	host := &models.Host{Hostname: "former.example.com", AccountLimit: 1, AccountCount: 1}
	require.NoError(t, db.Create(host))
	require.NoError(t, db.Create(&models.Source{
		HostID:           host.ID,
		State:            models.SourceStateEnabled,
		Revision:         1,
		ValidationStatus: models.SourceValidationPassed,
		RecoveryRequired: true,
	}))
	did := "did:plc:abcdefghijklmnopqrstuvwx"
	require.NoError(t, db.Create(&models.Account{
		DID:            did,
		HostID:         host.ID,
		Status:         models.AccountStatusHostThrottled,
		UpstreamStatus: models.AccountStatusActive,
	}))

	require.NoError(t, r.ObserveAccountSource(ctx, did, host.ID, "https://new-pds.example.com"))
	page, err := r.ListSourceAccounts(ctx, host.ID, "", 1)
	require.NoError(t, err)
	require.Len(t, page.Accounts, 1)
	observation := page.Accounts[0]
	require.Equal(t, "new-pds.example.com", observation.ResolvedHostname)
	require.Equal(t, admissionReasonHostAccountLimit, observation.AdmissionReason)
	require.True(t, observation.RecoveryRequired)
	require.Equal(t, host.ID, observation.CurrentHostID)

	var targets int64
	require.NoError(t, db.Model(&models.Host{}).Where("hostname = ?", "new-pds.example.com").Count(&targets).Error)
	require.Zero(t, targets)
}

func TestListSourceAccountsBoundsThrottledAdmissions(t *testing.T) {
	ctx := context.Background()
	r, db := newSourceRelay(t)
	host := &models.Host{Hostname: "admission.example.com"}
	require.NoError(t, db.Create(host))
	require.NoError(t, db.Create(&models.Source{HostID: host.ID, State: models.SourceStateEnabled, Revision: 1, RecoveryRequired: true}))

	for i := 0; i <= maxSourcePageLimit; i++ {
		did := fmt.Sprintf("did:plc:%024d", i)
		require.NoError(t, db.Create(&models.Account{
			DID:            did,
			HostID:         host.ID,
			Status:         models.AccountStatusHostThrottled,
			UpstreamStatus: models.AccountStatusActive,
		}))
		require.NoError(t, db.Create(&models.AccountSourceObservation{
			DID:              did,
			ObservedHostID:   host.ID,
			ResolvedHostname: "unadmitted.example.com",
			ObservedAt:       timeNow(),
			AdmissionReason:  admissionReasonHostAccountLimit,
		}))
	}

	page, err := r.ListSourceAccounts(ctx, host.ID, "", maxSourcePageLimit+1)
	require.NoError(t, err)
	require.Len(t, page.Accounts, maxSourcePageLimit)
	require.NotEmpty(t, page.NextAfterDID)
	require.Equal(t, admissionReasonHostAccountLimit, page.Accounts[0].AdmissionReason)

	var plan []struct{ Detail string }
	require.NoError(t, db.Raw("EXPLAIN QUERY PLAN SELECT * FROM account_source_observation WHERE observed_host_id = ? AND did > ? ORDER BY did ASC LIMIT ?", host.ID, page.NextAfterDID, maxSourcePageLimit+1).Scan(&plan).Error)
	var details []string
	for _, step := range plan {
		details = append(details, step.Detail)
	}
	require.Contains(t, strings.Join(details, "\n"), "idx_observation_host_did (observed_host_id=? AND did>?)")
}

func timeNow() time.Time {
	return time.Now().UTC()
}

func TestValidateSourceMissingCheckerPersistsAndReplaysReason(t *testing.T) {
	r, db := newSourceRelay(t)
	source, err := r.AddSource(context.Background(), "https://missing-admin-checker.example.com")
	require.NoError(t, err)
	r.HostChecker = nil
	view, err := r.ValidateSource(context.Background(), source.HostID, source.Revision)
	require.ErrorIs(t, err, ErrSourceValidationFailed)
	require.Equal(t, models.SourceValidationReasonCheckerMissing, view.Validation.Reason)
	require.Equal(t, source.Revision+1, view.Revision)
	require.NotNil(t, view.Validation.CheckedAt)
	replayed, err := r.ValidateSource(context.Background(), source.HostID, source.Revision)
	require.ErrorIs(t, err, ErrSourceValidationFailed)
	require.Equal(t, view, replayed)
	var stored models.Source
	require.NoError(t, db.Where("host_id = ?", source.HostID).First(&stored).Error)
	require.Equal(t, models.SourceValidationReasonCheckerMissing, stored.ValidationReason)
	require.NotContains(t, r.publicChecks, source.HostID)
}

func TestSourceCheckReservationSharedBetweenAdmissionAndValidation(t *testing.T) {
	r, _ := newSourceRelay(t)
	source, err := r.AddSource(context.Background(), "https://shared-check.example.com")
	require.NoError(t, err)
	checker := &blockingHostChecker{started: make(chan struct{}, 1), release: make(chan struct{})}
	r.HostChecker = checker
	result := make(chan error, 1)
	go func() {
		_, err := r.ValidateSource(context.Background(), source.HostID, source.Revision)
		result <- err
	}()
	<-checker.started
	require.ErrorIs(t, r.AdmitPublicSource(context.Background(), "https://shared-check.example.com"), ErrSourceRevisionConflict)
	_, err = r.ValidateSource(context.Background(), source.HostID, source.Revision)
	require.ErrorIs(t, err, ErrSourceRevisionConflict)
	close(checker.release)
	require.NoError(t, <-result)
	require.NotContains(t, r.publicChecks, source.HostID)
	require.NoError(t, r.AdmitPublicSource(context.Background(), "https://shared-check.example.com"))
	require.EqualValues(t, 1, checker.checks.Load())
}
