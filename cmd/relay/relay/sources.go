package relay

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/indigo/cmd/relay/relay/models"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var (
	ErrSourceNotFound          = errors.New("unknown managed source")
	ErrSourceRevisionConflict  = errors.New("source revision conflict")
	ErrInvalidSourceState      = errors.New("invalid source state")
	ErrInvalidSourceURL        = errors.New("invalid source URL")
	ErrSourceDomainBanned      = errors.New("source hostname is banned")
	ErrSourceValidationFailed  = errors.New("source validation failed")
	ErrSourceDisabled          = errors.New("source acquisition is disabled")
	ErrInvalidRecoveryReceipt  = errors.New("invalid recovery receipt")
	ErrRecoveryReceiptConflict = errors.New("recovery receipt does not match the current source")
)

const (
	sourceHostIDPredicate   = "host_id = ?"
	sourceHostnamePredicate = "hostname = ?"

	defaultSourcePageLimit = 100
	maxSourcePageLimit     = 1_000

	admissionReasonHostAccountLimit = "host-account-limit"
)

// SourceValidation is the latest explicit admission check. Reason is always a
// fixed code and never an upstream error string.
type SourceValidation struct {
	Status    models.SourceValidationStatus
	CheckedAt *time.Time
	Reason    models.SourceValidationReason
}

// SourceAccountQuota reports admission capacity only. It deliberately does not
// report or derive stream limiter values.
type SourceAccountQuota struct {
	Limit int64
	Count int64
}

// SourceView separates durable desired source state from the legacy Host.Status
// and the current Slurper connection state.
type SourceView struct {
	HostID       uint64
	Hostname     string
	NoSSL        bool
	DesiredState models.SourceState
	Revision     uint64

	Validation       SourceValidation
	RecoveryRequired bool

	HostStatus        models.HostStatus
	RuntimeState      string
	LastDurableCursor int64
	AccountQuota      SourceAccountQuota
	Handoff           *models.SourceHandoff
	ContinuityLoss    *ContinuityLossView
}

// ContinuityLossView reports the latest durable upstream continuity-loss evidence
// for a source. Notice text is bounded and never carries event payloads.
type ContinuityLossView struct {
	ID               uint64
	PDS              string
	SourceRevision   uint64
	PolicyRevision   uint64
	RequestedCursor  int64
	ObservedAt       time.Time
	LastObservedAt   time.Time
	Notice           string
	NoticeCount      uint64
	FollowupRequired bool
	FirstResumedSeq  int64
	ResolvedAt       *time.Time
}

type SourcePage struct {
	Sources         []*SourceView
	NextAfterHostID uint64
}

// RecoveryReceiptInput is the bounded cross-service completion coordinate that
// Jetstream records only after a current-state job reaches its durable boundary.
// Plan 006 owns submitting it after a real job completion.
type RecoveryReceiptInput struct {
	PDS             string
	SourceRevision  uint64
	PolicyRevision  uint64
	JobID           string
	DurableBoundary string
}

// RecoveryPolicyAdvanceInput is the private Jetstream-to-Relay transition
// which arms an admitted source for a newly durable collection policy.
type RecoveryPolicyAdvanceInput struct {
	PDS            string
	SourceRevision uint64
	PolicyRevision uint64
}

// SourceAccountView keeps historical source observation distinct from current
// account placement. A zero CurrentHostID means no current account row exists.
type SourceAccountView struct {
	DID                    string
	ObservedSourceHostID   uint64
	ObservedSourceHostname string
	ResolvedHostname       string
	ObservedAt             time.Time
	ResolvedAt             time.Time
	TargetCoverage         string
	AdmissionReason        string

	CurrentHostID         uint64
	CurrentHostname       string
	CurrentStatus         models.AccountStatus
	CurrentUpstreamStatus models.AccountStatus

	RecoveryRequired bool
}

type SourceAccountsPage struct {
	Accounts     []*SourceAccountView
	NextAfterDID string
}

// AddSource records an administrative source without retaining raw URL material.
// A repeat for the same normalized hostname is a no-op that still reconciles its desired socket state.
func (r *Relay) AddSource(ctx context.Context, rawURL string) (*SourceView, error) {
	return r.addSource(ctx, rawURL, false)
}

// AddPublicSource applies the new-host limiter atomically with source creation.
func (r *Relay) AddPublicSource(ctx context.Context, rawURL string) (*SourceView, error) {
	return r.addSource(ctx, rawURL, true)
}

func (r *Relay) addSource(ctx context.Context, rawURL string, public bool) (*SourceView, error) {
	hostname, noSSL, err := ParseHostname(rawURL)
	if err != nil {
		return nil, ErrInvalidSourceURL
	}

	if _, err := r.sourceURL(hostname, noSSL); err != nil {
		return nil, err
	}

	r.sourcesLk.Lock()
	defer r.sourcesLk.Unlock()

	banned, err := r.sourceDomainIsBanned(ctx, hostname)
	if err != nil {
		return nil, fmt.Errorf("checking source domain: %w", err)
	}
	if banned {
		return nil, ErrSourceDomainBanned
	}

	var host models.Host
	var source models.Source
	err = r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := r.loadOrCreateSource(tx, &host, &source, hostname, noSSL, public); err != nil {
			return err
		}
		_, err := r.sourceURL(host.Hostname, host.NoSSL)
		return err
	})
	if err != nil {
		return nil, err
	}

	view, viewErr := r.sourceViewLocked(ctx, &source, &host)
	if viewErr != nil {
		return nil, viewErr
	}
	if err := r.reconcileSourceLocked(ctx, &source, &host); err != nil {
		return view, err
	}
	return r.sourceViewLocked(ctx, &source, &host)
}

func (r *Relay) loadOrCreateSource(tx *gorm.DB, host *models.Host, source *models.Source, hostname string, noSSL, public bool) error {
	if err := tx.Joins("JOIN host ON host.id = source.host_id").Where("host.hostname = ?", hostname).First(source).Error; err == nil {
		if err := tx.Where("id = ?", source.HostID).First(host).Error; err != nil {
			return fmt.Errorf("loading source host: %w", err)
		}
		return nil
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return fmt.Errorf("loading source: %w", err)
	}
	if public && r.HostPerDayLimiter != nil {
		if !r.HostPerDayLimiter.Allow() {
			return ErrNewHostsDisabled
		}
	}
	if err := r.ensureSourceHost(tx, host, hostname, noSSL); err != nil {
		return err
	}

	return ensureSourceRow(tx, host, source)
}

func ensureSourceRow(tx *gorm.DB, host *models.Host, source *models.Source) error {
	err := tx.Where(sourceHostIDPredicate, host.ID).First(source).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return fmt.Errorf("loading source: %w", err)
	}
	if errors.Is(err, gorm.ErrRecordNotFound) {
		state := models.SourceStateEnabled
		if host.Status == models.HostStatusBanned {
			state = models.SourceStateDisabled
		}
		*source = models.Source{
			HostID:           host.ID,
			State:            state,
			Revision:         1,
			ValidationStatus: models.SourceValidationPending,
			ValidationReason: models.SourceValidationReasonNone,
			RecoveryRequired: true,
			LastOperation:    "add",
		}
		if err := tx.Create(source).Error; err != nil {
			return fmt.Errorf("creating source: %w", err)
		}
	}
	return nil
}

// ensureSourceHost loads or creates the host within the caller's source transaction.
func (r *Relay) ensureSourceHost(tx *gorm.DB, host *models.Host, hostname string, noSSL bool) error {
	err := tx.Where(sourceHostnamePredicate, hostname).First(host).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return fmt.Errorf("loading source host: %w", err)
	}

	if errors.Is(err, gorm.ErrRecordNotFound) {
		*host = models.Host{
			Hostname:     hostname,
			NoSSL:        noSSL,
			Status:       models.HostStatusActive,
			Trusted:      IsTrustedHostname(hostname, r.Config.TrustedDomains),
			AccountLimit: r.Config.DefaultRepoLimit,
		}
		if host.Trusted {
			host.AccountLimit = r.Config.TrustedRepoLimit
		}
		if err := tx.Create(host).Error; err != nil {
			return fmt.Errorf("creating source host: %w", err)
		}
	}
	return nil
}

// ValidateSource performs one explicit host check against the stored scheme and
// hostname. It never retries with an insecure scheme and persists only a stable
// failure code.
func (r *Relay) ValidateSource(ctx context.Context, hostID, expectedRevision uint64) (*SourceView, error) {
	r.sourcesLk.Lock()
	source, host, err := r.sourceAndHostLocked(ctx, hostID)
	if err != nil {
		r.sourcesLk.Unlock()
		return nil, err
	}
	if source.Revision != expectedRevision {
		if source.Revision == expectedRevision+1 && source.LastOperation == "validate" && source.State == models.SourceStateEnabled {
			view, err := r.replaySourceValidationLocked(ctx, source, host)
			r.sourcesLk.Unlock()
			return view, err
		}
		r.sourcesLk.Unlock()
		return nil, ErrSourceRevisionConflict
	}

	if err := r.beginSourceCheck(hostID); err != nil {
		r.sourcesLk.Unlock()
		return nil, err
	}
	revision := source.Revision
	checkHost, transportErr := r.sourceURL(host.Hostname, host.NoSSL)
	r.sourcesLk.Unlock()
	defer r.endSourceCheck(hostID)

	status := models.SourceValidationPassed
	reason := models.SourceValidationReasonNone
	checkCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if r.HostChecker == nil {
		status = models.SourceValidationFailed
		reason = models.SourceValidationReasonCheckerMissing
	} else if transportErr != nil {
		status = models.SourceValidationFailed
		reason = models.SourceValidationReasonHostCheckFailed
	} else if err := r.HostChecker.CheckHost(checkCtx, checkHost); err != nil {
		status = models.SourceValidationFailed
		reason = models.SourceValidationReasonHostCheckFailed
	}

	return r.finalizeSourceValidation(hostID, revision, status, reason)
}

func (r *Relay) replaySourceValidationLocked(ctx context.Context, source *models.Source, host *models.Host) (*SourceView, error) {
	reconcileErr := r.reconcileSourceLocked(ctx, source, host)
	view, viewErr := r.sourceViewLocked(ctx, source, host)
	failed := source.ValidationStatus == models.SourceValidationFailed
	if reconcileErr != nil {
		return nil, reconcileErr
	}
	if viewErr != nil {
		return nil, viewErr
	}
	if failed {
		return view, ErrSourceValidationFailed
	}
	return view, nil
}

func (r *Relay) finalizeSourceValidation(hostID, revision uint64, status models.SourceValidationStatus, reason models.SourceValidationReason) (*SourceView, error) {
	finalizeCtx, finalizeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer finalizeCancel()
	r.sourcesLk.Lock()
	defer r.sourcesLk.Unlock()
	current, host, err := r.sourceAndHostLocked(finalizeCtx, hostID)
	if err != nil || current.Revision != revision || current.State != models.SourceStateEnabled {
		if err == nil && current.State != models.SourceStateEnabled {
			_ = r.db.WithContext(finalizeCtx).Transaction(func(tx *gorm.DB) error {
				return enqueueSourceHandoff(tx, host, current.Revision, current.State)
			})
		}
		return nil, ErrSourceRevisionConflict
	}
	source := current
	now := time.Now().UTC()
	updatedRevision := revision + 1
	err = r.db.WithContext(finalizeCtx).Transaction(func(tx *gorm.DB) error {
		result := tx.Model(&models.Source{}).
			Where("host_id = ? AND revision = ? AND state = ?", source.HostID, revision, models.SourceStateEnabled).
			Updates(map[string]interface{}{
				"validation_status": status, "validation_checked_at": now,
				"validation_reason": reason, "revision": updatedRevision,
				"last_operation": "validate", "recovery_required": true,
			})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return ErrSourceRevisionConflict
		}
		if status == models.SourceValidationPassed {
			if err := carryOpenContinuityLoss(tx, source.HostID, updatedRevision, source.RecoveryPolicyRevision); err != nil {
				return err
			}
			return enqueueSourceHandoff(tx, host, updatedRevision, models.SourceStateEnabled)
		}
		if err := carryOpenContinuityLoss(tx, source.HostID, updatedRevision, source.RecoveryPolicyRevision); err != nil {
			return err
		}
		return enqueueSourceHandoff(tx, host, updatedRevision, models.SourceStateDisabled)
	})
	if err != nil {
		if errors.Is(err, ErrSourceRevisionConflict) {
			return nil, err
		}
		return nil, fmt.Errorf("saving source validation: %w", err)
	}

	source.ValidationStatus = status
	source.ValidationCheckedAt = &now
	source.ValidationReason = reason
	source.Revision = updatedRevision
	source.LastOperation = "validate"
	source.RecoveryRequired = true
	view, err := r.sourceViewLocked(finalizeCtx, source, host)
	if err != nil {
		return nil, err
	}
	if err := r.reconcileSourceLocked(finalizeCtx, source, host); err != nil {
		return view, err
	}
	if status == models.SourceValidationFailed {
		return view, ErrSourceValidationFailed
	}
	return r.sourceViewLocked(finalizeCtx, source, host)
}

func (r *Relay) beginSourceCheck(hostID uint64) error {
	r.publicCheckLk.Lock()
	defer r.publicCheckLk.Unlock()
	if r.publicChecks == nil {
		r.publicChecks = make(map[uint64]struct{})
	}
	if _, pending := r.publicChecks[hostID]; pending {
		return ErrSourceRevisionConflict
	}
	r.publicChecks[hostID] = struct{}{}
	return nil
}

func (r *Relay) endSourceCheck(hostID uint64) {
	r.publicCheckLk.Lock()
	delete(r.publicChecks, hostID)
	r.publicCheckLk.Unlock()
}

// SetSourceState records desired state before starting or stopping a socket. A
// repeat of the already desired state is idempotent and reconciles the socket.
func (r *Relay) SetSourceState(ctx context.Context, hostID, expectedRevision uint64, state models.SourceState) (*SourceView, error) {
	if !validSourceState(state) {
		return nil, ErrInvalidSourceState
	}

	r.sourcesLk.Lock()
	defer r.sourcesLk.Unlock()

	source, host, err := r.sourceAndHostLocked(ctx, hostID)
	if err != nil {
		return nil, err
	}

	operation := "state:" + string(state)
	if source.Revision != expectedRevision && !(source.Revision == expectedRevision+1 && source.LastOperation == operation) {
		return nil, ErrSourceRevisionConflict
	}
	if state == models.SourceStateEnabled {
		if err := r.checkSourceEnablement(ctx, source, host); err != nil {
			return nil, err
		}
		if r.Slurper != nil {
			// hypercerts: Do not commit an enable while an earlier subscription is still draining.
			if err := r.Slurper.WaitForStoppingSubscription(ctx, host.Hostname); err != nil {
				return nil, err
			}
			// The draining subscription may have persisted a newer saved cursor.
			host, err = r.GetHostByID(ctx, host.ID)
			if err != nil {
				return nil, err
			}
		}
	}
	if source.State == state && state == models.SourceStateEnabled && source.ValidationStatus == models.SourceValidationPassed {
		// An explicit enable acknowledges a newer validation revision even when
		// desired state was already enabled. Keep the source revision stable.
		var handoff models.SourceHandoff
		err := r.db.WithContext(ctx).Where("host_id = ?", source.HostID).First(&handoff).Error
		if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && (handoff.SourceRevision != source.Revision || handoff.State != string(state))) {
			if err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
				return enqueueSourceHandoff(tx, host, source.Revision, state)
			}); err != nil {
				return nil, fmt.Errorf("queuing source handoff: %w", err)
			}
		} else if err != nil {
			return nil, fmt.Errorf("loading source handoff: %w", err)
		}
	}
	if source.State != state {
		updates := map[string]interface{}{
			"state":          state,
			"revision":       source.Revision + 1,
			"last_operation": operation,
		}
		// hypercerts: A source revision invalidates every older recovery receipt.
		updates["recovery_required"] = true
		err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			result := tx.Model(&models.Source{}).
				Where("host_id = ? AND revision = ?", source.HostID, source.Revision).
				Updates(updates)
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected != 1 {
				return ErrSourceRevisionConflict
			}
			if err := carryOpenContinuityLoss(tx, source.HostID, source.Revision+1, source.RecoveryPolicyRevision); err != nil {
				return err
			}
			if err := enqueueSourceHandoff(tx, host, source.Revision+1, state); err != nil {
				return err
			}
			// hypercerts: Source lifecycle transitions leave the host offline unless a ban wins.
			return ensureHostOfflineUnlessBanned(tx, host.ID)
		})
		if err != nil {
			if errors.Is(err, ErrSourceRevisionConflict) {
				return nil, err
			}
			return nil, fmt.Errorf("saving source state: %w", err)
		}
		source.State = state
		source.Revision++
		source.LastOperation = operation
		source.RecoveryRequired = true
		if host.Status != models.HostStatusBanned {
			host.Status = models.HostStatusOffline
		}
	} else if state == models.SourceStateDisabled || state == models.SourceStateRemoved {
		// hypercerts: Normalize pre-existing rows or a stale automatic write durably.
		if err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			return ensureHostOfflineUnlessBanned(tx, host.ID)
		}); err != nil {
			return nil, fmt.Errorf("saving source state: %w", err)
		}
		if host.Status != models.HostStatusBanned {
			host.Status = models.HostStatusOffline
		}
	}

	view, viewErr := r.sourceViewLocked(ctx, source, host)
	if viewErr != nil {
		return nil, viewErr
	}
	if err := r.reconcileSourceLocked(ctx, source, host); err != nil {
		return view, err
	}
	host, err = r.GetHostByID(ctx, source.HostID)
	if err != nil {
		return nil, err
	}
	return r.sourceViewLocked(ctx, source, host)
}

// AcknowledgeSourceRecovery persists Jetstream's completed-job coordinate and
// clears RecoveryRequired only while the admitted source still has that exact
// revision. The caller is the private service boundary; it must submit this
// only after the Jetstream job completion itself is durable.
func (r *Relay) AcknowledgeSourceRecovery(ctx context.Context, input RecoveryReceiptInput) (*SourceView, error) {
	if !validRecoveryReceiptInput(input) {
		return nil, ErrInvalidRecoveryReceipt
	}
	hostname, noSSL, err := ParseHostname(input.PDS)
	if err != nil {
		return nil, ErrInvalidRecoveryReceipt
	}

	r.sourcesLk.Lock()
	defer r.sourcesLk.Unlock()
	r.recoveryLk.Lock()
	defer r.recoveryLk.Unlock()

	var host models.Host
	if err := r.db.WithContext(ctx).Where(sourceHostnamePredicate, hostname).First(&host).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrSourceNotFound
		}
		return nil, fmt.Errorf("loading receipt source host: %w", err)
	}
	if host.NoSSL != noSSL {
		return nil, ErrInvalidRecoveryReceipt
	}
	source, sourceHost, err := r.sourceAndHostLocked(ctx, host.ID)
	if err != nil {
		return nil, err
	}
	if source.State != models.SourceStateEnabled || source.Revision != input.SourceRevision || (source.RecoveryPolicyRevision != 0 && source.RecoveryPolicyRevision != input.PolicyRevision) {
		return nil, ErrRecoveryReceiptConflict
	}

	receipt := models.RecoveryReceipt{
		PDS:             sourceHostURL(sourceHost),
		HostID:          sourceHost.ID,
		SourceRevision:  input.SourceRevision,
		PolicyRevision:  input.PolicyRevision,
		JobID:           input.JobID,
		DurableBoundary: input.DurableBoundary,
	}
	updatedRevision := source.Revision
	recoveryRequired := false
	var resolvedLossIDs []uint64
	if err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&receipt).Error; err != nil {
			return fmt.Errorf("saving recovery receipt: %w", err)
		}
		var matching []models.ContinuityLoss
		if err := tx.Where("host_id = ? AND resolved_at IS NULL AND source_revision = ? AND policy_revision = ?",
			source.HostID, source.Revision, source.RecoveryPolicyRevision).
			Order("id ASC").Find(&matching).Error; err != nil {
			return fmt.Errorf("loading matching continuity loss: %w", err)
		}
		followupRequired := false
		for _, loss := range matching {
			if loss.FollowupRequired {
				followupRequired = true
				break
			}
		}
		if followupRequired {
			// A continuity loss observed while this recovery was pending is not
			// proven covered by this receipt. Record the completed receipt and
			// arm exactly one fresh recovery for the newer episode.
			nextRevision := source.Revision + 1
			result := tx.Model(&models.Source{}).
				Where("host_id = ? AND revision = ? AND state = ?", source.HostID, source.Revision, models.SourceStateEnabled).
				Updates(map[string]any{
					"recovery_required": true,
					"revision":          nextRevision,
					"last_operation":    "continuity_loss",
				})
			if result.Error != nil {
				return fmt.Errorf("arming follow-up source recovery: %w", result.Error)
			}
			if result.RowsAffected != 1 {
				return ErrRecoveryReceiptConflict
			}
			if err := tx.Model(&models.ContinuityLoss{}).
				Where("host_id = ? AND resolved_at IS NULL AND source_revision = ? AND policy_revision = ?", source.HostID, source.Revision, source.RecoveryPolicyRevision).
				Updates(map[string]any{
					"source_revision":   nextRevision,
					"policy_revision":   source.RecoveryPolicyRevision,
					"followup_required": false,
				}).Error; err != nil {
				return fmt.Errorf("renewing continuity loss: %w", err)
			}
			if err := enqueueSourceHandoff(tx, sourceHost, nextRevision, source.State); err != nil {
				return fmt.Errorf("queuing follow-up source handoff: %w", err)
			}
			updatedRevision = nextRevision
			recoveryRequired = true
			return nil
		}
		// The source lock protects this process's lifecycle transitions. The
		// revision predicate protects the durable state as well, so a stale
		// completion can never clear a newer requirement.
		result := tx.Model(&models.Source{}).
			Where("host_id = ? AND revision = ? AND state = ?", source.HostID, input.SourceRevision, models.SourceStateEnabled).
			Update("recovery_required", false)
		if result.Error != nil {
			return fmt.Errorf("clearing recovered source: %w", result.Error)
		}
		if result.RowsAffected != 1 {
			return ErrRecoveryReceiptConflict
		}
		// Resolve only evidence attached to this exact source/policy revision.
		// Older or differently-revisioned open evidence remains visible.
		if len(matching) > 0 {
			if err := tx.Model(&models.ContinuityLoss{}).
				Where("host_id = ? AND resolved_at IS NULL AND source_revision = ? AND policy_revision = ?", source.HostID, source.Revision, source.RecoveryPolicyRevision).
				Update("resolved_at", time.Now().UTC()).Error; err != nil {
				return fmt.Errorf("resolving continuity loss: %w", err)
			}
			resolvedLossIDs = make([]uint64, 0, len(matching))
			for _, loss := range matching {
				resolvedLossIDs = append(resolvedLossIDs, loss.ID)
			}
		}
		recoveryRequired = false
		return nil
	}); err != nil {
		return nil, err
	}
	source.Revision = updatedRevision
	source.RecoveryRequired = recoveryRequired
	r.clearContinuityResumeState(source.HostID, resolvedLossIDs)
	return r.sourceViewLocked(ctx, source, sourceHost)
}

// AdvanceSourceRecoveryPolicy durably records the Jetstream policy revision
// which is entitled to complete a source recovery. The advance and re-arm are
// one Relay transaction, so an older receipt either wins before the advance
// (and is re-armed) or loses after it.
func (r *Relay) AdvanceSourceRecoveryPolicy(ctx context.Context, input RecoveryPolicyAdvanceInput) (*SourceView, error) {
	if input.SourceRevision == 0 || input.PolicyRevision == 0 {
		return nil, ErrInvalidRecoveryReceipt
	}
	hostname, noSSL, err := ParseHostname(input.PDS)
	if err != nil {
		return nil, ErrInvalidRecoveryReceipt
	}

	r.sourcesLk.Lock()
	defer r.sourcesLk.Unlock()
	r.recoveryLk.Lock()
	defer r.recoveryLk.Unlock()

	var host models.Host
	if err := r.db.WithContext(ctx).Where(sourceHostnamePredicate, hostname).First(&host).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrSourceNotFound
		}
		return nil, fmt.Errorf("loading policy source host: %w", err)
	}
	if host.NoSSL != noSSL {
		return nil, ErrInvalidRecoveryReceipt
	}
	source, sourceHost, err := r.sourceAndHostLocked(ctx, host.ID)
	if err != nil {
		return nil, err
	}
	if source.State != models.SourceStateEnabled || source.Revision != input.SourceRevision || input.PolicyRevision < source.RecoveryPolicyRevision {
		return nil, ErrRecoveryReceiptConflict
	}
	if input.PolicyRevision > source.RecoveryPolicyRevision {
		if err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			result := tx.Model(&models.Source{}).
				Where("host_id = ? AND revision = ? AND state = ? AND recovery_policy_revision < ?", source.HostID, input.SourceRevision, models.SourceStateEnabled, input.PolicyRevision).
				Updates(map[string]any{"recovery_policy_revision": input.PolicyRevision, "recovery_required": true})
			if result.Error != nil {
				return fmt.Errorf("advancing source recovery policy: %w", result.Error)
			}
			if result.RowsAffected != 1 {
				return ErrRecoveryReceiptConflict
			}
			if err := carryOpenContinuityLoss(tx, source.HostID, source.Revision, input.PolicyRevision); err != nil {
				return err
			}
			return nil
		}); err != nil {
			return nil, err
		}
		source.RecoveryPolicyRevision = input.PolicyRevision
		source.RecoveryRequired = true
	}
	return r.sourceViewLocked(ctx, source, sourceHost)
}

func validRecoveryReceiptInput(input RecoveryReceiptInput) bool {
	if input.SourceRevision == 0 || input.PolicyRevision == 0 || !validRecoveryCoordinate(input.JobID, 128) || !validRecoveryCoordinate(input.DurableBoundary, 256) {
		return false
	}
	return true
}

// validRecoveryCoordinate excludes whitespace and opaque payload text while
// leaving the durable job implementation free to choose a stable identifier.
func validRecoveryCoordinate(value string, maximum int) bool {
	if len(value) == 0 || len(value) > maximum {
		return false
	}
	for _, r := range value {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '-' && r != '_' && r != '.' && r != ':' {
			return false
		}
	}
	return true
}

// checkSourceEnablement enforces validation and bans before acquisition is enabled.
func (r *Relay) checkSourceEnablement(ctx context.Context, source *models.Source, host *models.Host) error {
	if _, err := r.sourceURL(host.Hostname, host.NoSSL); err != nil {
		return err
	}
	if source.ValidationStatus != models.SourceValidationPassed {
		return ErrSourceValidationFailed
	}
	banned, err := r.sourceDomainIsBanned(ctx, host.Hostname)
	if err != nil {
		return err
	}
	if banned || host.Status == models.HostStatusBanned {
		return ErrSourceDomainBanned
	}
	return nil
}

// ListSources returns a deterministic, bounded page including quiet sources.
func (r *Relay) ListSources(ctx context.Context, afterHostID uint64, limit int) (*SourcePage, error) {
	r.sourcesLk.Lock()
	defer r.sourcesLk.Unlock()

	limit = sourcePageLimit(limit)
	sources := make([]*models.Source, 0, limit+1)
	if err := r.db.WithContext(ctx).
		Where("host_id > ?", afterHostID).
		Order("host_id ASC").
		Limit(limit + 1).
		Find(&sources).Error; err != nil {
		return nil, fmt.Errorf("listing sources: %w", err)
	}

	page := &SourcePage{Sources: make([]*SourceView, 0, min(limit, len(sources)))}
	if len(sources) > limit {
		page.NextAfterHostID = sources[limit-1].HostID
		sources = sources[:limit]
	}

	hosts, err := r.hostsByID(ctx, sourceHostIDs(sources))
	if err != nil {
		return nil, err
	}
	for _, source := range sources {
		host, ok := hosts[source.HostID]
		if !ok {
			return nil, fmt.Errorf("managed source %d has no host row", source.HostID)
		}
		view, err := r.sourceViewLocked(ctx, source, host)
		if err != nil {
			return nil, err
		}
		page.Sources = append(page.Sources, view)
	}
	return page, nil
}

// ObserveAccountSource records a DID's observation on a managed source. The
// resolved host is attribution only; it never creates or subscribes a source.
func (r *Relay) ObserveAccountSource(ctx context.Context, didStr string, sourceHostID uint64, resolvedHost string) error {
	did, err := syntax.ParseDID(didStr)
	if err != nil {
		return ErrInvalidSourceURL
	}
	resolvedHostname, _, err := ParseHostname(resolvedHost)
	if err != nil {
		return ErrInvalidSourceURL
	}

	var source models.Source
	if err := r.db.WithContext(ctx).First(&source, sourceHostIDPredicate, sourceHostID).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return ErrSourceNotFound
		}
		return fmt.Errorf("loading observed source: %w", err)
	}

	normalizedDID := NormalizeDID(did).String()
	admissionReason := ""
	var account models.Account
	if err := r.db.WithContext(ctx).Where("did = ?", normalizedDID).First(&account).Error; err != nil {
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return fmt.Errorf("loading observed account: %w", err)
		}
	} else if account.Status == models.AccountStatusHostThrottled {
		admissionReason = admissionReasonHostAccountLimit
	}

	observation := &models.AccountSourceObservation{
		DID:              normalizedDID,
		ObservedHostID:   sourceHostID,
		ResolvedHostname: resolvedHostname,
		ObservedAt:       time.Now().UTC(),
		AdmissionReason:  admissionReason,
	}
	observation.ResolvedAt = observation.ObservedAt
	// Retain each source observation while refreshing the separately resolved placement.
	err = r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(&models.AccountSourceObservation{}).Where("did = ?", normalizedDID).
			Updates(map[string]any{"resolved_hostname": resolvedHostname, "resolved_at": observation.ResolvedAt}).Error; err != nil {
			return err
		}
		return tx.Clauses(clause.OnConflict{
			Columns: []clause.Column{{Name: "did"}, {Name: "observed_host_id"}},
			DoUpdates: clause.Assignments(map[string]interface{}{
				"resolved_hostname": observation.ResolvedHostname,
				"observed_at":       observation.ObservedAt,
				"resolved_at":       observation.ResolvedAt,
				"admission_reason":  observation.AdmissionReason,
			}),
		}).Create(observation).Error
	})
	if err != nil {
		return fmt.Errorf("saving source observation: %w", err)
	}
	return nil
}

// ListSourceAccounts returns bounded, deterministic historical observations for
// a source. Current account placement is included only as a separate snapshot.
func (r *Relay) ListSourceAccounts(ctx context.Context, sourceHostID uint64, afterDID string, limit int) (*SourceAccountsPage, error) {
	r.sourcesLk.Lock()
	defer r.sourcesLk.Unlock()

	var source models.Source
	if err := r.db.WithContext(ctx).First(&source, sourceHostIDPredicate, sourceHostID).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrSourceNotFound
		}
		return nil, fmt.Errorf("loading source accounts: %w", err)
	}

	limit = sourcePageLimit(limit)
	observations := make([]*models.AccountSourceObservation, 0, limit+1)
	if err := r.db.WithContext(ctx).
		Where("observed_host_id = ? AND did > ?", sourceHostID, afterDID).
		Order("did ASC").
		Limit(limit + 1).
		Find(&observations).Error; err != nil {
		return nil, fmt.Errorf("listing source observations: %w", err)
	}

	page := &SourceAccountsPage{Accounts: make([]*SourceAccountView, 0, min(limit, len(observations)))}
	if len(observations) > limit {
		page.NextAfterDID = observations[limit-1].DID
		observations = observations[:limit]
	}

	accounts, err := r.accountsByDID(ctx, observationDIDs(observations))
	if err != nil {
		return nil, err
	}
	hostIDs := make([]uint64, 0, len(accounts)+1)
	hostIDs = append(hostIDs, sourceHostID)
	for _, account := range accounts {
		hostIDs = append(hostIDs, account.HostID)
	}
	hosts, err := r.hostsByID(ctx, hostIDs)
	if err != nil {
		return nil, err
	}
	resolvedNames := make([]string, 0, len(observations))
	for _, observation := range observations {
		resolvedNames = append(resolvedNames, observation.ResolvedHostname)
	}
	var admittedTargets []string
	if len(resolvedNames) > 0 {
		if err := r.db.WithContext(ctx).Table("host").Joins("JOIN source ON source.host_id = host.id").
			Where("host.hostname IN ? AND source.state = ? AND source.validation_status = ? AND host.status <> ?", resolvedNames, models.SourceStateEnabled, models.SourceValidationPassed, models.HostStatusBanned).
			Pluck("host.hostname", &admittedTargets).Error; err != nil {
			return nil, err
		}
	}
	admitted := make(map[string]bool, len(admittedTargets))
	for _, hostname := range admittedTargets {
		admitted[hostname] = true
	}

	for _, observation := range observations {
		view := sourceAccountView(observation, accounts[observation.DID], hosts, admitted[observation.ResolvedHostname], source.RecoveryRequired)
		page.Accounts = append(page.Accounts, view)
	}
	return page, nil
}

// sourceAccountView keeps historical observation and current placement separate.
func sourceAccountView(observation *models.AccountSourceObservation, account *models.Account, hosts map[uint64]*models.Host, targetAdmitted, recoveryRequired bool) *SourceAccountView {
	view := &SourceAccountView{
		DID:                  observation.DID,
		ObservedSourceHostID: observation.ObservedHostID,
		ResolvedHostname:     observation.ResolvedHostname,
		ObservedAt:           observation.ObservedAt,
		ResolvedAt:           observation.ResolvedAt,
		TargetCoverage:       "unknown",
		AdmissionReason:      observation.AdmissionReason,
		RecoveryRequired:     recoveryRequired,
	}
	if targetAdmitted {
		view.TargetCoverage = "incomplete"
	}
	if observedHost := hosts[observation.ObservedHostID]; observedHost != nil {
		view.ObservedSourceHostname = observedHost.Hostname
	}
	if account != nil {
		view.CurrentHostID = account.HostID
		view.CurrentStatus = account.Status
		view.CurrentUpstreamStatus = account.UpstreamStatus
		if currentHost := hosts[account.HostID]; currentHost != nil {
			view.CurrentHostname = currentHost.Hostname
		}
		if account.Status == models.AccountStatusHostThrottled {
			view.AdmissionReason = admissionReasonHostAccountLimit
		}
	}
	return view
}

func (r *Relay) sourceAndHostLocked(ctx context.Context, hostID uint64) (*models.Source, *models.Host, error) {
	var source models.Source
	if err := r.db.WithContext(ctx).First(&source, sourceHostIDPredicate, hostID).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil, ErrSourceNotFound
		}
		return nil, nil, fmt.Errorf("loading source: %w", err)
	}

	var host models.Host
	if err := r.db.WithContext(ctx).First(&host, hostID).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil, fmt.Errorf("managed source %d has no host row", hostID)
		}
		return nil, nil, fmt.Errorf("loading source host: %w", err)
	}
	return &source, &host, nil
}

func (r *Relay) sourceViewLocked(ctx context.Context, source *models.Source, host *models.Host) (*SourceView, error) {
	if source == nil || host == nil || source.HostID != host.ID {
		return nil, errors.New("invalid source view")
	}
	runtimeState := "configured"
	if r.Slurper != nil {
		runtimeState = r.Slurper.SourceState(host.Hostname)
	}
	if source.State != models.SourceStateEnabled {
		runtimeState = "disabled"
	} else if runtimeState == "configured" && (source.ValidationStatus == models.SourceValidationFailed || host.Status == models.HostStatusOffline || host.Status == models.HostStatusBanned) {
		runtimeState = "failing"
	}
	var handoff *models.SourceHandoff
	var row models.SourceHandoff
	if err := r.db.WithContext(ctx).First(&row, "host_id = ?", source.HostID).Error; err == nil {
		handoff = &row
	}
	var continuity *ContinuityLossView
	var loss models.ContinuityLoss
	if err := r.db.WithContext(ctx).Where("host_id = ?", source.HostID).Order("id DESC").First(&loss).Error; err == nil {
		continuity = &ContinuityLossView{
			ID:               loss.ID,
			PDS:              loss.PDS,
			SourceRevision:   loss.SourceRevision,
			PolicyRevision:   loss.PolicyRevision,
			RequestedCursor:  loss.RequestedCursor,
			ObservedAt:       loss.ObservedAt,
			LastObservedAt:   loss.LastObservedAt,
			Notice:           boundContinuityNotice(loss.Notice),
			NoticeCount:      loss.NoticeCount,
			FollowupRequired: loss.FollowupRequired,
			FirstResumedSeq:  loss.FirstResumedSeq,
			ResolvedAt:       loss.ResolvedAt,
		}
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, fmt.Errorf("loading continuity loss: %w", err)
	}
	return &SourceView{
		HostID:       host.ID,
		Hostname:     host.Hostname,
		NoSSL:        host.NoSSL,
		DesiredState: source.State,
		Revision:     source.Revision,
		Validation: SourceValidation{
			Status:    source.ValidationStatus,
			CheckedAt: source.ValidationCheckedAt,
			Reason:    source.ValidationReason,
		},
		RecoveryRequired:  source.RecoveryRequired,
		HostStatus:        host.Status,
		RuntimeState:      runtimeState,
		LastDurableCursor: host.LastSeq,
		AccountQuota: SourceAccountQuota{
			Limit: host.AccountLimit,
			Count: host.AccountCount,
		},
		Handoff:        handoff,
		ContinuityLoss: continuity,
	}, nil
}

func (r *Relay) reconcileSourceLocked(ctx context.Context, source *models.Source, host *models.Host) error {
	if source.State == models.SourceStateEnabled && source.ValidationStatus == models.SourceValidationPassed {
		if _, err := r.sourceURL(host.Hostname, host.NoSSL); err != nil {
			return r.stopInvalidHostSource(ctx, host.Hostname, err)
		}
	}
	if r.Slurper == nil {
		return nil
	}
	switch source.State {
	case models.SourceStateEnabled:
		return r.reconcileEnabledSourceLocked(ctx, source, host)
	case models.SourceStateDisabled, models.SourceStateRemoved:
		if err := r.Slurper.StopSource(ctx, host.Hostname); err != nil {
			return fmt.Errorf("stopping source: %w", err)
		}
		return nil
	default:
		return ErrInvalidSourceState
	}
}

func (r *Relay) stopInvalidHostSource(ctx context.Context, hostname string, cause error) error {
	if r.Slurper != nil {
		if err := r.Slurper.StopSource(ctx, hostname); err != nil {
			return err
		}
	}
	return cause
}

func (r *Relay) reconcileEnabledSourceLocked(ctx context.Context, source *models.Source, host *models.Host) error {
	banned, err := r.sourceDomainIsBanned(ctx, host.Hostname)
	if err != nil {
		return err
	}
	if source.ValidationStatus != models.SourceValidationPassed || banned || host.Status == models.HostStatusBanned {
		return r.Slurper.StopSource(ctx, host.Hostname)
	}
	if err := r.requireRateAdmission(ctx); err != nil {
		return err
	}
	if err := r.Slurper.Subscribe(host); err != nil {
		return fmt.Errorf("starting source: %w", err)
	}
	return nil
}

func (r *Relay) hostsByID(ctx context.Context, ids []uint64) (map[uint64]*models.Host, error) {
	hosts := make([]*models.Host, 0, len(ids))
	if len(ids) == 0 {
		return map[uint64]*models.Host{}, nil
	}
	if err := r.db.WithContext(ctx).Where("id IN ?", ids).Find(&hosts).Error; err != nil {
		return nil, fmt.Errorf("loading source hosts: %w", err)
	}
	byID := make(map[uint64]*models.Host, len(hosts))
	for _, host := range hosts {
		byID[host.ID] = host
	}
	return byID, nil
}

func (r *Relay) accountsByDID(ctx context.Context, dids []string) (map[string]*models.Account, error) {
	accounts := make([]*models.Account, 0, len(dids))
	if len(dids) == 0 {
		return map[string]*models.Account{}, nil
	}
	if err := r.db.WithContext(ctx).Where("did IN ?", dids).Find(&accounts).Error; err != nil {
		return nil, fmt.Errorf("loading source accounts: %w", err)
	}
	byDID := make(map[string]*models.Account, len(accounts))
	for _, account := range accounts {
		byDID[account.DID] = account
	}
	return byDID, nil
}

func (r *Relay) sourceDomainIsBanned(ctx context.Context, hostname string) (bool, error) {
	if strings.HasPrefix(hostname, "localhost:") {
		return false, nil
	}
	return r.DomainIsBanned(ctx, hostname)
}

func sourceHostURL(host *models.Host) string {
	return host.BaseURL()
}

// SetSourceBlocked delegates legacy block actions to the durable source policy.
func (r *Relay) SetSourceBlocked(ctx context.Context, hostname string, blocked bool) error {
	r.sourcesLk.Lock()
	defer r.sourcesLk.Unlock()
	host, err := r.GetHost(ctx, hostname)
	if err != nil {
		return err
	}
	source, host, err := r.sourceAndHostLocked(ctx, host.ID)
	if err != nil {
		return err
	}
	state, status := models.SourceStateEnabled, models.HostStatusOffline
	if blocked {
		state, status = models.SourceStateDisabled, models.HostStatusBanned
	} else if err := r.validateUnblockedSource(ctx, hostname, source); err != nil {
		return err
	}
	if !blocked && source.State == models.SourceStateEnabled && host.Status != models.HostStatusBanned {
		// hypercerts: Unblocking an already enabled source preserves live runtime status and only restores the handoff.
		if err := r.queueSourceHandoff(ctx, host, source.Revision, state); err != nil {
			return err
		}
		return r.reconcileSourceLocked(ctx, source, host)
	}
	if source.State == state && host.Status == status {
		return r.reconcileSourceLocked(ctx, source, host)
	}
	if state == models.SourceStateEnabled && r.Slurper != nil {
		// hypercerts: Do not commit an enable while an earlier subscription is still draining.
		if err := r.Slurper.WaitForStoppingSubscription(ctx, hostname); err != nil {
			return err
		}
		// The draining subscription may have persisted a newer saved cursor.
		host, err = r.GetHostByID(ctx, host.ID)
		if err != nil {
			return err
		}
	}
	if err := r.applySourceBlock(ctx, source, host, state, status); err != nil {
		return err
	}
	source.State, host.Status = state, status
	source.Revision++
	return r.reconcileSourceLocked(ctx, source, host)
}

// hypercerts: Validate that an unblocked source is still domain-allowed and passed validation.
func (r *Relay) validateUnblockedSource(ctx context.Context, hostname string, source *models.Source) error {
	banned, err := r.sourceDomainIsBanned(ctx, hostname)
	if err != nil {
		return err
	}
	if banned {
		return ErrSourceDomainBanned
	}
	if source.ValidationStatus != models.SourceValidationPassed {
		return ErrSourceValidationFailed
	}
	return nil
}

func (r *Relay) queueSourceHandoff(ctx context.Context, host *models.Host, revision uint64, state models.SourceState) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return enqueueSourceHandoff(tx, host, revision, state)
	})
}

func (r *Relay) applySourceBlock(ctx context.Context, source *models.Source, host *models.Host, state models.SourceState, status models.HostStatus) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(&models.Host{}).Where("id = ?", host.ID).UpdateColumn("status", status).Error; err != nil {
			return err
		}
		result := tx.Model(&models.Source{}).Where("host_id = ? AND revision = ?", host.ID, source.Revision).Updates(map[string]any{
			"state": state, "revision": source.Revision + 1, "last_operation": "block", "recovery_required": true,
		})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return ErrSourceRevisionConflict
		}
		if err := carryOpenContinuityLoss(tx, host.ID, source.Revision+1, source.RecoveryPolicyRevision); err != nil {
			return err
		}
		return enqueueSourceHandoff(tx, host, source.Revision+1, state)
	})
}

// hypercerts: Keep a disabled or removed source's host offline while preserving bans.
// ensureHostOfflineUnlessBanned keeps a disabled or removed source's host offline while preserving bans.
func ensureHostOfflineUnlessBanned(tx *gorm.DB, hostID uint64) error {
	return tx.Model(&models.Host{}).Where("id = ? AND status <> ?", hostID, models.HostStatusBanned).
		UpdateColumn("status", models.HostStatusOffline).Error
}

func sourcePageLimit(limit int) int {
	if limit <= 0 {
		return defaultSourcePageLimit
	}
	if limit > maxSourcePageLimit {
		return maxSourcePageLimit
	}
	return limit
}

func validSourceState(state models.SourceState) bool {
	switch state {
	case models.SourceStateEnabled, models.SourceStateDisabled, models.SourceStateRemoved:
		return true
	default:
		return false
	}
}

func sourceHostIDs(sources []*models.Source) []uint64 {
	ids := make([]uint64, 0, len(sources))
	for _, source := range sources {
		ids = append(ids, source.HostID)
	}
	return ids
}

func observationDIDs(observations []*models.AccountSourceObservation) []string {
	dids := make([]string, 0, len(observations))
	for _, observation := range observations {
		dids = append(dids, observation.DID)
	}
	return dids
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// InspectSource returns current durable and runtime state without reconciling it.
func (r *Relay) InspectSource(ctx context.Context, rawURL string) (*SourceView, error) {
	hostname, _, err := ParseHostname(rawURL)
	if err != nil {
		return nil, ErrInvalidSourceURL
	}
	r.sourcesLk.Lock()
	defer r.sourcesLk.Unlock()
	var host models.Host
	if err := r.db.WithContext(ctx).Where(sourceHostnamePredicate, hostname).First(&host).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrSourceNotFound
		}
		return nil, err
	}
	source, storedHost, err := r.sourceAndHostLocked(ctx, host.ID)
	if err != nil {
		return nil, err
	}
	return r.sourceViewLocked(ctx, source, storedHost)
}
