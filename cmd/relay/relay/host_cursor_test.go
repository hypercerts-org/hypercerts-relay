package relay

import (
	"context"
	"testing"

	"github.com/bluesky-social/indigo/cmd/relay/relay/models"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func createHostWithSource(t *testing.T, db *gorm.DB, host models.Host, source *models.Source) models.Host {
	t.Helper()
	require.NoError(t, db.Create(&host).Error)
	if source != nil {
		source.HostID = host.ID
		require.NoError(t, db.Create(source).Error)
	}
	return host
}

func TestHostCursorPromotesOfflineEnabledValidatedSource(t *testing.T) {
	ctx := context.Background()
	r, db := testRelayWithHostDB(t)
	host := createHostWithSource(t, db, models.Host{Hostname: "recover.example.com", Status: models.HostStatusOffline, LastSeq: 10}, &models.Source{
		State:            models.SourceStateEnabled,
		Revision:         1,
		ValidationStatus: models.SourceValidationPassed,
		RecoveryRequired: true,
	})

	persist := func(seq int64) {
		require.NoError(t, r.PersistHostCursors(ctx, &[]HostCursor{{HostID: host.ID, LastSeq: seq}}))
	}
	get := func() *models.Host {
		got, err := r.GetHostByID(ctx, host.ID)
		require.NoError(t, err)
		return got
	}

	// A flush without cursor progress, and a lower cursor, do not activate.
	persist(10)
	require.Equal(t, models.HostStatusOffline, get().Status)
	require.Equal(t, int64(10), get().LastSeq)
	persist(5)
	require.Equal(t, models.HostStatusOffline, get().Status)
	require.Equal(t, int64(10), get().LastSeq)

	persist(11)
	got := get()
	require.Equal(t, models.HostStatusActive, got.Status)
	require.Equal(t, int64(11), got.LastSeq)
}

func TestHostCursorPreservesNonOfflineStatusesAndIneligibleSources(t *testing.T) {
	ctx := context.Background()
	r, db := testRelayWithHostDB(t)

	cases := []struct {
		name       string
		status     models.HostStatus
		state      models.SourceState
		validation models.SourceValidationStatus
		hasSource  bool
		want       models.HostStatus
	}{
		{name: "idle", status: models.HostStatusIdle, state: models.SourceStateEnabled, validation: models.SourceValidationPassed, hasSource: true, want: models.HostStatusIdle},
		{name: "banned", status: models.HostStatusBanned, state: models.SourceStateEnabled, validation: models.SourceValidationPassed, hasSource: true, want: models.HostStatusBanned},
		{name: "throttled", status: models.HostStatusThrottled, state: models.SourceStateEnabled, validation: models.SourceValidationPassed, hasSource: true, want: models.HostStatusThrottled},
		{name: "disabled source", status: models.HostStatusOffline, state: models.SourceStateDisabled, validation: models.SourceValidationPassed, hasSource: true, want: models.HostStatusOffline},
		{name: "removed source", status: models.HostStatusOffline, state: models.SourceStateRemoved, validation: models.SourceValidationPassed, hasSource: true, want: models.HostStatusOffline},
		{name: "pending validation", status: models.HostStatusOffline, state: models.SourceStateEnabled, validation: models.SourceValidationPending, hasSource: true, want: models.HostStatusOffline},
		{name: "failed validation", status: models.HostStatusOffline, state: models.SourceStateEnabled, validation: models.SourceValidationFailed, hasSource: true, want: models.HostStatusOffline},
		{name: "no managed source", status: models.HostStatusOffline, hasSource: false, want: models.HostStatusOffline},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var source *models.Source
			if tc.hasSource {
				source = &models.Source{
					State:            tc.state,
					Revision:         1,
					ValidationStatus: tc.validation,
					RecoveryRequired: true,
				}
			}
			host := createHostWithSource(t, db, models.Host{Hostname: tc.name + ".example.com", Status: tc.status, LastSeq: 10}, source)

			require.NoError(t, r.PersistHostCursors(ctx, &[]HostCursor{{HostID: host.ID, LastSeq: 20}}))
			got, err := r.GetHostByID(ctx, host.ID)
			require.NoError(t, err)
			require.Equal(t, tc.want, got.Status)
			require.Equal(t, int64(20), got.LastSeq)
		})
	}
}

func TestHostCursorFailureRollsBackBatch(t *testing.T) {
	r, db := testRelayWithHostDB(t)
	hosts := []models.Host{
		{Hostname: "first.example.com", LastSeq: 10},
		{Hostname: "second.example.com", LastSeq: 10},
	}
	require.NoError(t, db.Create(&hosts).Error)
	require.NoError(t, db.Exec(`CREATE TRIGGER fail_cursor BEFORE UPDATE OF last_seq ON host
		WHEN NEW.hostname = 'second.example.com'
		BEGIN SELECT RAISE(ABORT, 'injected cursor failure'); END`).Error)
	cursors := []HostCursor{{HostID: hosts[0].ID, LastSeq: 20}, {HostID: hosts[1].ID, LastSeq: 20}}
	require.ErrorContains(t, r.PersistHostCursors(context.Background(), &cursors), "injected cursor failure")
	for _, host := range hosts {
		got, err := r.GetHostByID(context.Background(), host.ID)
		require.NoError(t, err)
		require.Equal(t, int64(10), got.LastSeq)
	}
}

func TestHostCursorStatusFailureRollsBackBatch(t *testing.T) {
	ctx := context.Background()
	r, db := testRelayWithHostDB(t)
	hosts := []models.Host{
		{Hostname: "first-status.example.com", Status: models.HostStatusOffline, LastSeq: 10},
		{Hostname: "second-status.example.com", Status: models.HostStatusOffline, LastSeq: 10},
	}
	for i := range hosts {
		host := createHostWithSource(t, db, hosts[i], &models.Source{
			State:            models.SourceStateEnabled,
			Revision:         1,
			ValidationStatus: models.SourceValidationPassed,
			RecoveryRequired: true,
		})
		hosts[i] = host
	}
	require.NoError(t, db.Exec(`CREATE TRIGGER fail_status BEFORE UPDATE OF status ON host
		WHEN NEW.hostname = 'second-status.example.com'
		BEGIN SELECT RAISE(ABORT, 'injected status failure'); END`).Error)
	cursors := []HostCursor{{HostID: hosts[0].ID, LastSeq: 20}, {HostID: hosts[1].ID, LastSeq: 20}}
	require.ErrorContains(t, r.PersistHostCursors(ctx, &cursors), "injected status failure")
	for _, host := range hosts {
		got, err := r.GetHostByID(ctx, host.ID)
		require.NoError(t, err)
		require.Equal(t, models.HostStatusOffline, got.Status)
		require.Equal(t, int64(10), got.LastSeq)
	}
}

func TestUpdateHostStatusPreservesBansAndSourcePolicy(t *testing.T) {
	ctx := context.Background()
	r, db := testRelayWithHostDB(t)

	banned := createHostWithSource(t, db, models.Host{Hostname: "banned-status.example.com", Status: models.HostStatusBanned, LastSeq: 10}, &models.Source{
		State: models.SourceStateDisabled, Revision: 1, ValidationStatus: models.SourceValidationPassed, RecoveryRequired: true,
	})
	for _, status := range []models.HostStatus{models.HostStatusOffline, models.HostStatusIdle} {
		require.NoError(t, r.UpdateHostStatus(ctx, banned.ID, status))
		got, err := r.GetHostByID(ctx, banned.ID)
		require.NoError(t, err)
		require.Equal(t, models.HostStatusBanned, got.Status)
	}

	requireStoredStatus := func(hostID uint64, want models.HostStatus) {
		t.Helper()
		var stored models.Host
		require.NoError(t, db.First(&stored, hostID).Error)
		require.Equal(t, want, stored.Status)
	}

	disabled := createHostWithSource(t, db, models.Host{Hostname: "disabled-status.example.com", Status: models.HostStatusOffline, LastSeq: 10}, &models.Source{
		State: models.SourceStateDisabled, Revision: 1, ValidationStatus: models.SourceValidationPassed, RecoveryRequired: true,
	})
	for _, status := range []models.HostStatus{models.HostStatusIdle, models.HostStatusActive} {
		require.NoError(t, r.UpdateHostStatus(ctx, disabled.ID, status))
		got, err := r.GetHostByID(ctx, disabled.ID)
		require.NoError(t, err)
		require.Equal(t, models.HostStatusOffline, got.Status)
		requireStoredStatus(disabled.ID, models.HostStatusOffline)
	}

	removed := createHostWithSource(t, db, models.Host{Hostname: "removed-status.example.com", Status: models.HostStatusActive, LastSeq: 10}, &models.Source{
		State: models.SourceStateRemoved, Revision: 1, ValidationStatus: models.SourceValidationPassed, RecoveryRequired: true,
	})
	require.NoError(t, r.UpdateHostStatus(ctx, removed.ID, models.HostStatusIdle))
	got, err := r.GetHostByID(ctx, removed.ID)
	require.NoError(t, err)
	require.Equal(t, models.HostStatusOffline, got.Status)
	requireStoredStatus(removed.ID, models.HostStatusOffline)

	pending := createHostWithSource(t, db, models.Host{Hostname: "pending-status.example.com", Status: models.HostStatusActive, LastSeq: 10}, &models.Source{
		State: models.SourceStateEnabled, Revision: 1, ValidationStatus: models.SourceValidationPending, RecoveryRequired: true,
	})
	require.NoError(t, r.UpdateHostStatus(ctx, pending.ID, models.HostStatusIdle))
	got, err = r.GetHostByID(ctx, pending.ID)
	require.NoError(t, err)
	require.Equal(t, models.HostStatusOffline, got.Status)

	enabled := createHostWithSource(t, db, models.Host{Hostname: "enabled-status.example.com", Status: models.HostStatusOffline, LastSeq: 10}, &models.Source{
		State: models.SourceStateEnabled, Revision: 1, ValidationStatus: models.SourceValidationPassed, RecoveryRequired: true,
	})
	require.NoError(t, r.UpdateHostStatus(ctx, enabled.ID, models.HostStatusIdle))
	got, err = r.GetHostByID(ctx, enabled.ID)
	require.NoError(t, err)
	require.Equal(t, models.HostStatusIdle, got.Status)
	require.NoError(t, r.UpdateHostStatus(ctx, enabled.ID, models.HostStatusOffline))
	got, err = r.GetHostByID(ctx, enabled.ID)
	require.NoError(t, err)
	require.Equal(t, models.HostStatusOffline, got.Status)

	banTarget := createHostWithSource(t, db, models.Host{Hostname: "auto-ban.example.com", Status: models.HostStatusActive, LastSeq: 10}, &models.Source{
		State: models.SourceStateEnabled, Revision: 1, ValidationStatus: models.SourceValidationPassed, RecoveryRequired: true,
	})
	require.NoError(t, r.UpdateHostStatus(ctx, banTarget.ID, models.HostStatusBanned))
	var source models.Source
	require.NoError(t, db.Where("host_id = ?", banTarget.ID).First(&source).Error)
	require.Equal(t, models.SourceStateDisabled, source.State)
	require.Equal(t, uint64(2), source.Revision)
	require.Equal(t, "ban", source.LastOperation)
	for _, status := range []models.HostStatus{models.HostStatusOffline, models.HostStatusIdle} {
		require.NoError(t, r.UpdateHostStatus(ctx, banTarget.ID, status))
		got, err := r.GetHostByID(ctx, banTarget.ID)
		require.NoError(t, err)
		require.Equal(t, models.HostStatusBanned, got.Status)
	}
}

func TestSetSourceBlockedBanAndUnbanTransitions(t *testing.T) {
	ctx := context.Background()
	r, db := newSourceRelay(t)
	host := createHostWithSource(t, db.DB, models.Host{Hostname: "blocked-admin.example.com", Status: models.HostStatusActive, LastSeq: 10}, &models.Source{
		State: models.SourceStateEnabled, Revision: 1, ValidationStatus: models.SourceValidationPassed, RecoveryRequired: true,
	})

	require.NoError(t, r.SetSourceBlocked(ctx, host.Hostname, true))
	got, err := r.GetHostByID(ctx, host.ID)
	require.NoError(t, err)
	require.Equal(t, models.HostStatusBanned, got.Status)
	require.Equal(t, int64(10), got.LastSeq)
	var source models.Source
	require.NoError(t, db.Where("host_id = ?", host.ID).First(&source).Error)
	require.Equal(t, models.SourceStateDisabled, source.State)
	require.Equal(t, uint64(2), source.Revision)

	// Stale automatic writes cannot clear the explicit ban.
	require.NoError(t, r.UpdateHostStatus(ctx, host.ID, models.HostStatusOffline))
	require.NoError(t, r.UpdateHostStatus(ctx, host.ID, models.HostStatusIdle))
	got, err = r.GetHostByID(ctx, host.ID)
	require.NoError(t, err)
	require.Equal(t, models.HostStatusBanned, got.Status)

	require.NoError(t, r.SetSourceBlocked(ctx, host.Hostname, false))
	got, err = r.GetHostByID(ctx, host.ID)
	require.NoError(t, err)
	require.Equal(t, models.HostStatusOffline, got.Status)
	require.NoError(t, db.Where("host_id = ?", host.ID).First(&source).Error)
	require.Equal(t, models.SourceStateEnabled, source.State)
	require.Equal(t, uint64(3), source.Revision)

	// Unblocking re-enables acquisition but does not activate before cursor progress.
	require.NoError(t, r.PersistHostCursors(ctx, &[]HostCursor{{HostID: host.ID, LastSeq: 10}}))
	got, err = r.GetHostByID(ctx, host.ID)
	require.NoError(t, err)
	require.Equal(t, models.HostStatusOffline, got.Status)
	require.NoError(t, r.PersistHostCursors(ctx, &[]HostCursor{{HostID: host.ID, LastSeq: 11}}))
	got, err = r.GetHostByID(ctx, host.ID)
	require.NoError(t, err)
	require.Equal(t, models.HostStatusActive, got.Status)
	require.Equal(t, int64(11), got.LastSeq)
}
