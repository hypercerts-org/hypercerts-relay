package relay

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/indigo/cmd/relay/relay/models"

	"gorm.io/gorm"
)

func (r *Relay) GetHost(ctx context.Context, hostname string) (*models.Host, error) {
	ctx, span := tracer.Start(ctx, "getHost")
	defer span.End()

	var host models.Host
	if err := r.db.WithContext(ctx).Model(models.Host{}).Where("hostname = ?", hostname).First(&host).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrHostNotFound
		}
		return nil, err
	}

	// TODO: is this further check needed?
	if host.ID == 0 {
		return nil, ErrHostNotFound
	}

	if err := r.applyEffectiveHostStatuses(ctx, []*models.Host{&host}); err != nil {
		return nil, err
	}
	return &host, nil
}

func (r *Relay) GetHostByID(ctx context.Context, hostID uint64) (*models.Host, error) {
	ctx, span := tracer.Start(ctx, "getHostByID")
	defer span.End()

	var host models.Host
	if err := r.db.WithContext(ctx).First(&host, hostID).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrHostNotFound
		}
		return nil, err
	}

	// TODO: is this further check needed?
	if host.ID == 0 {
		return nil, ErrHostNotFound
	}

	if err := r.applyEffectiveHostStatuses(ctx, []*models.Host{&host}); err != nil {
		return nil, err
	}

	return &host, nil
}

// hypercerts: Keep public reads from reporting active hosts for disabled or
// removed sources, including rows written before this deploy. Bans win.
func (r *Relay) applyEffectiveHostStatuses(ctx context.Context, hosts []*models.Host) error {
	if len(hosts) == 0 {
		return nil
	}
	ids := make([]uint64, len(hosts))
	for i, host := range hosts {
		ids[i] = host.ID
	}
	var rows []models.Source
	query := r.db.WithContext(ctx).Select("host_id", "state").
		Where("state IN ?", []models.SourceState{models.SourceStateDisabled, models.SourceStateRemoved}).
		Where("host_id IN ?", ids)
	if err := query.Find(&rows).Error; err != nil {
		return err
	}
	disabled := make(map[uint64]struct{}, len(rows))
	for _, row := range rows {
		disabled[row.HostID] = struct{}{}
	}
	for _, host := range hosts {
		if _, ok := disabled[host.ID]; ok && host.Status != models.HostStatusBanned {
			host.Status = models.HostStatusOffline
		}
	}
	return nil
}

// If `everActive` flag is true, then only hosts which have ever had a message received (seq > 0) are returned.
func (r *Relay) ListHosts(ctx context.Context, cursor int64, limit int, everActive bool) ([]*models.Host, error) {

	hosts := []*models.Host{}

	// filters for accounts which have seen at least one event
	// TODO: also filter based on status?
	clause := "id > ?"
	if everActive {
		clause = "id > ? AND last_seq > 0"
	}

	if err := r.db.WithContext(ctx).Model(&models.Host{}).Where(clause, cursor).Order("id").Limit(limit).Find(&hosts).Error; err != nil {
		return nil, err
	}
	if err := r.applyEffectiveHostStatuses(ctx, hosts); err != nil {
		return nil, err
	}
	return hosts, nil
}

const hostStatusNotBannedClause = "id = ? AND status <> ?"

func (r *Relay) UpdateHostStatus(ctx context.Context, hostID uint64, status models.HostStatus) error {
	if err := r.sourcesLk.LockContext(ctx); err != nil {
		return err
	}
	defer r.sourcesLk.Unlock()

	// hypercerts: Automatic runtime status writes cannot override bans or source policy.
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		switch status {
		case models.HostStatusBanned:
			if err := tx.Model(&models.Source{}).Where("host_id = ? AND state = ?", hostID, models.SourceStateEnabled).
				Updates(map[string]any{"state": models.SourceStateDisabled, "revision": gorm.Expr("revision + 1"), "last_operation": "ban", "recovery_required": true}).Error; err != nil {
				return err
			}
			// hypercerts: carry open continuity-loss evidence to the ban's new source revision.
			var source models.Source
			if err := tx.Where(sourceHostIDPredicate, hostID).First(&source).Error; err != nil {
				if !errors.Is(err, gorm.ErrRecordNotFound) {
					return err
				}
			} else if err := carryOpenContinuityLoss(tx, hostID, source.Revision, source.RecoveryPolicyRevision); err != nil {
				return err
			}
			return tx.Model(models.Host{}).Where("id = ?", hostID).UpdateColumn("status", status).Error
		case models.HostStatusOffline:
			return tx.Model(models.Host{}).Where(hostStatusNotBannedClause, hostID, models.HostStatusBanned).
				UpdateColumn("status", status).Error
		case models.HostStatusIdle:
			return tx.Model(models.Host{}).Where(hostStatusNotBannedClause, hostID, models.HostStatusBanned).
				UpdateColumn("status", gorm.Expr(`CASE WHEN EXISTS (SELECT 1 FROM source WHERE source.host_id = host.id AND source.state = ? AND source.validation_status = ?) THEN ? ELSE ? END`,
					models.SourceStateEnabled, models.SourceValidationPassed, models.HostStatusIdle, models.HostStatusOffline)).Error
		case models.HostStatusActive, models.HostStatusThrottled:
			return tx.Model(models.Host{}).Where(hostStatusNotBannedClause, hostID, models.HostStatusBanned).
				Where("EXISTS (SELECT 1 FROM source WHERE source.host_id = host.id AND source.state = ? AND source.validation_status = ?)", models.SourceStateEnabled, models.SourceValidationPassed).
				UpdateColumn("status", status).Error
		default:
			return fmt.Errorf("unsupported host status %q", status)
		}
	})
}

func (r *Relay) UpdateHostAccountLimit(ctx context.Context, hostID uint64, accountLimit int64) error {

	if accountLimit < 0 {
		return fmt.Errorf("negative account limit")
	}

	host, err := r.GetHostByID(ctx, hostID)
	if err != nil {
		return err
	}

	delta := accountLimit - host.AccountLimit
	r.Logger.Info("updating host account limit", "host", host.Hostname, "accountLimit", accountLimit, "previousAccountLimit", host.AccountLimit)

	if err := r.db.WithContext(ctx).Model(models.Host{}).Where("id = ?", hostID).Update("account_limit", accountLimit).Error; err != nil {
		return err
	}

	// hypercerts: Reconcile remaining capacity on same-value retries after partial failure.
	if delta >= 0 {
		if err := r.reactivateQuotaAccounts(ctx, host.ID, accountLimit); err != nil {
			return err
		}
	}
	// Lower quotas only restrict future admission; existing accounts remain active.

	// hypercerts: Private management also operates when no slurper is attached.
	if r.Slurper != nil && r.Slurper.CheckIfSubscribed(host.Hostname) {
		return r.Slurper.UpdateLimiters(host.Hostname, accountLimit, host.Trusted)
	}

	return nil
}

// hypercerts: Save cursors atomically without changing source policy or reducing saved progress.
// An advancing cursor promotes an offline host only while its managed source is enabled and validated.
func (r *Relay) PersistHostCursors(ctx context.Context, cursors *[]HostCursor) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		for _, cur := range *cursors {
			if cur.LastSeq <= 0 {
				continue
			}
			result := tx.Model(models.Host{}).
				Where("id = ? AND last_seq < ?", cur.HostID, cur.LastSeq).
				UpdateColumn("last_seq", cur.LastSeq)
			if result.Error != nil {
				return fmt.Errorf("persisting host cursor: %w", result.Error)
			}
			if result.RowsAffected == 0 {
				continue
			}
			// hypercerts: Keep promotion in its own statement inside the transaction so
			// PostgreSQL READ COMMITTED takes a fresh source snapshot after the host row
			// lock. A concurrent disable/remove commits its host offline status after
			// this lock, or is already visible to this statement; it cannot be undone.
			if err := tx.Model(models.Host{}).
				Where("id = ? AND status = ?", cur.HostID, models.HostStatusOffline).
				Where("EXISTS (SELECT 1 FROM source WHERE source.host_id = host.id AND source.state = ? AND source.validation_status = ?)",
					models.SourceStateEnabled, models.SourceValidationPassed).
				UpdateColumn("status", models.HostStatusActive).Error; err != nil {
				return fmt.Errorf("persisting host cursor status: %w", err)
			}
		}
		return nil
	})
}

// parses, normalizes, and validates a raw URL (HTTP or WebSocket) in to a hostname for subscriptions
//
// Hostnames must be DNS names, not IP addresses.
func ParseHostname(raw string) (hostname string, noSSL bool, err error) {

	// hypercerts: Bare names use TLS, including localhost; fixtures must request plaintext explicitly.
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}

	u, err := url.Parse(raw)
	if err != nil {
		return "", false, fmt.Errorf("not a valid host URL: %w", err)
	}
	// hypercerts: Source admission accepts origins without credentials or request parameters.
	if u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return "", false, fmt.Errorf("host URL must contain only an origin")
	}
	noSSL = false

	switch u.Scheme {
	case "https", "wss":
		// pass
	case "http", "ws":
		noSSL = true
	default:
		return "", false, fmt.Errorf("unsupported URL scheme: %s", u.Scheme)
	}

	// 'localhost' (exact string) is allowed *with* a required port number; SSL is optional
	if u.Hostname() == "localhost" {
		if u.Port() == "" || !strings.HasPrefix(u.Host, "localhost:") {
			return "", false, fmt.Errorf("port number is required for localhost")
		}
		return u.Host, noSSL, nil
	}

	// port numbers not allowed otherwise
	if u.Port() != "" {
		return "", false, fmt.Errorf("port number not allowed for non-local names")
	}

	// check it is a real hostname (eg, not IP address or single-word alias)
	// TODO: more SSRF protection here? eg disallow '.local'
	h, err := syntax.ParseHandle(u.Host)
	if err != nil {
		return "", false, fmt.Errorf("not a public hostname")
	}
	// lower-case in response
	return h.Normalize().String(), noSSL, nil
}

func IsTrustedHostname(hostname string, domains []string) bool {
	for _, d := range domains {
		if hostname == d {
			return true
		}
		if strings.HasPrefix(d, "*") && strings.HasSuffix(hostname, d[1:]) {
			return true
		}
	}
	return false
}
