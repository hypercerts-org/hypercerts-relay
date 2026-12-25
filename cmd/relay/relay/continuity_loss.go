package relay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/bluesky-social/indigo/cmd/relay/relay/models"
	"gorm.io/gorm"
)

const (
	outdatedCursorInfoName   = "OutdatedCursor"
	maxContinuityNoticeBytes = 256

	continuityOutcomeRecoveryArmed   = "recovery_armed"
	continuityOutcomeCoalesced       = "coalesced"
	continuityOutcomeDisabledSource  = "disabled_source"
	continuityOutcomeUnmanagedSource = "unmanaged_source"
	continuityOutcomeUnknownHost     = "unknown_host"
	continuityOutcomePersistError    = "persist_error"
)

// boundContinuityNotice truncates an untrusted upstream notice to a bounded,
// rune-aligned string for durable storage, logs, and the private control view.
func boundContinuityNotice(message string) string {
	if len(message) <= maxContinuityNoticeBytes {
		return message
	}
	const ellipsis = "…"
	limit := maxContinuityNoticeBytes - len(ellipsis)
	cut := limit
	for cut > 0 && !utf8.RuneStart(message[cut]) {
		cut--
	}
	return message[:cut] + ellipsis
}

// continuityLossRecord is one bounded upstream continuity-loss observation.
type continuityLossRecord struct {
	host            *models.Host
	pds             string
	requestedCursor int64
	notice          string
	now             time.Time
	logger          *slog.Logger
}

// continuityEvidence is the durable evidence attached to one observation.
type continuityEvidence struct {
	sourceRevision   uint64
	policyRevision   uint64
	requestedCursor  int64
	notice           string
	now              time.Time
	followupRequired bool
}

// recordContinuityLoss durably records an OutdatedCursor notice and arms at
// most one source recovery. It is called by the Slurper before later events on
// the connection are admitted, so a persistence failure stops that connection
// rather than allowing its cursor to advance past an unrecorded gap.
func (r *Relay) recordContinuityLoss(ctx context.Context, hostID uint64, requestedCursor int64, notice string) (err error) {
	notice = boundContinuityNotice(notice)
	logger := r.Logger
	if logger == nil {
		logger = slog.Default().With("system", "relay")
	}
	hostLabel := "unknown"
	defer func() {
		if err == nil {
			return
		}
		continuityLossNotices.WithLabelValues(hostLabel, continuityOutcomePersistError).Inc()
		continuityLossPersistenceFailures.WithLabelValues(hostLabel).Inc()
		logger.Error("failed to persist source continuity loss", "host", hostLabel, "requestedCursor", requestedCursor, "err", err)
	}()

	// hypercerts: Source recovery bookkeeping must not hold sourcesLk across
	// Slurper.StopSource, which waits for the worker executing this callback.
	r.recoveryLk.Lock()
	defer r.recoveryLk.Unlock()

	host, found, err := r.loadContinuityLossHost(ctx, hostID)
	if err != nil {
		return err
	}
	if !found {
		continuityLossNotices.WithLabelValues(hostLabel, continuityOutcomeUnknownHost).Inc()
		logger.Error("source continuity loss for unknown host", "host", hostLabel, "hostID", hostID, "requestedCursor", requestedCursor)
		return nil
	}
	hostLabel = host.Hostname
	record := continuityLossRecord{
		host:            host,
		pds:             sourceHostURL(host),
		requestedCursor: requestedCursor,
		notice:          notice,
		now:             time.Now().UTC(),
		logger:          logger,
	}

	for attempt := 0; attempt < 3; attempt++ {
		retry, err := r.recordContinuityLossAttempt(ctx, record)
		if err != nil {
			return err
		}
		if !retry {
			return nil
		}
	}
	return fmt.Errorf("arming source recovery for continuity loss: %w", ErrSourceRevisionConflict)
}

func (r *Relay) loadContinuityLossHost(ctx context.Context, hostID uint64) (*models.Host, bool, error) {
	var host models.Host
	if err := r.db.WithContext(ctx).First(&host, hostID).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("loading continuity loss host: %w", err)
	}
	return &host, true, nil
}

func (r *Relay) recordContinuityLossAttempt(ctx context.Context, record continuityLossRecord) (bool, error) {
	var source models.Source
	sourceErr := r.db.WithContext(ctx).First(&source, sourceHostIDPredicate, record.host.ID).Error
	if errors.Is(sourceErr, gorm.ErrRecordNotFound) {
		return false, r.recordUnmanagedContinuityLoss(ctx, record)
	}
	if sourceErr != nil {
		return false, fmt.Errorf("loading continuity loss source: %w", sourceErr)
	}
	if source.State != models.SourceStateEnabled || record.host.Status == models.HostStatusBanned {
		return false, r.recordInactiveContinuityLoss(ctx, record, &source)
	}
	if source.RecoveryRequired {
		return false, r.coalesceContinuityLoss(ctx, record, &source)
	}
	return r.armContinuityRecoveryAttempt(ctx, record, &source)
}

func (r *Relay) recordUnmanagedContinuityLoss(ctx context.Context, record continuityLossRecord) error {
	loss, err := r.persistContinuityEvidence(ctx, record.host, continuityEvidence{
		requestedCursor: record.requestedCursor,
		notice:          record.notice,
		now:             record.now,
	})
	if err != nil {
		return fmt.Errorf("recording unmanaged source continuity loss: %w", err)
	}
	r.activateContinuityEpisode(ctx, record.host.ID, &loss)
	continuityLossNotices.WithLabelValues(record.host.Hostname, continuityOutcomeUnmanagedSource).Inc()
	record.logger.Error("source continuity loss for unmanaged source", "host", record.host.Hostname, "pds", record.pds, "requestedCursor", record.requestedCursor, "notice", record.notice)
	return nil
}

func (r *Relay) recordInactiveContinuityLoss(ctx context.Context, record continuityLossRecord, source *models.Source) error {
	loss, err := r.persistContinuityEvidence(ctx, record.host, continuityEvidence{
		sourceRevision:  source.Revision,
		policyRevision:  source.RecoveryPolicyRevision,
		requestedCursor: record.requestedCursor,
		notice:          record.notice,
		now:             record.now,
	})
	if err != nil {
		return fmt.Errorf("recording inactive source continuity loss: %w", err)
	}
	r.activateContinuityEpisode(ctx, record.host.ID, &loss)
	continuityLossNotices.WithLabelValues(record.host.Hostname, continuityOutcomeDisabledSource).Inc()
	record.logger.Error("source continuity loss for inactive source", "host", record.host.Hostname, "pds", record.pds, "requestedCursor", record.requestedCursor, "state", source.State, "hostStatus", record.host.Status, "notice", record.notice)
	return nil
}

func (r *Relay) coalesceContinuityLoss(ctx context.Context, record continuityLossRecord, source *models.Source) error {
	// A notice observed while recovery is pending cannot be assumed to fall
	// before that job's durable boundary. Coalesce evidence without a storm,
	// and remember that the next matching receipt must arm a fresh covering
	// recovery instead of resolving this episode.
	loss, err := r.persistContinuityEvidence(ctx, record.host, continuityEvidence{
		sourceRevision:   source.Revision,
		policyRevision:   source.RecoveryPolicyRevision,
		requestedCursor:  record.requestedCursor,
		notice:           record.notice,
		now:              record.now,
		followupRequired: true,
	})
	if err != nil {
		return fmt.Errorf("coalescing source continuity loss: %w", err)
	}
	r.activateContinuityEpisode(ctx, record.host.ID, &loss)
	continuityLossNotices.WithLabelValues(record.host.Hostname, continuityOutcomeCoalesced).Inc()
	record.logger.Error("upstream source continuity loss", "host", record.host.Hostname, "pds", record.pds, "requestedCursor", record.requestedCursor, "outcome", continuityOutcomeCoalesced, "notice", record.notice)
	return nil
}

func (r *Relay) armContinuityRecoveryAttempt(ctx context.Context, record continuityLossRecord, source *models.Source) (bool, error) {
	loss, err := r.armContinuityRecovery(ctx, record, source)
	if errors.Is(err, ErrSourceRevisionConflict) {
		// A concurrent lifecycle transition changed the source; reload it
		// and either coalesce under its newer requirement or leave it inactive.
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("arming source recovery for continuity loss: %w", err)
	}
	r.activateContinuityEpisode(ctx, record.host.ID, &loss)
	continuityLossNotices.WithLabelValues(record.host.Hostname, continuityOutcomeRecoveryArmed).Inc()
	record.logger.Error("upstream source continuity loss", "host", record.host.Hostname, "pds", record.pds, "requestedCursor", record.requestedCursor, "outcome", continuityOutcomeRecoveryArmed, "notice", record.notice)
	return false, nil
}

func (r *Relay) armContinuityRecovery(ctx context.Context, record continuityLossRecord, source *models.Source) (models.ContinuityLoss, error) {
	nextRevision := source.Revision + 1
	var loss models.ContinuityLoss
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		result := tx.Model(&models.Source{}).
			Where("host_id = ? AND revision = ? AND state = ? AND recovery_required = ?", record.host.ID, source.Revision, models.SourceStateEnabled, false).
			Updates(map[string]any{
				"recovery_required": true,
				"revision":          nextRevision,
				"last_operation":    "continuity_loss",
			})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return ErrSourceRevisionConflict
		}
		loss = models.ContinuityLoss{
			HostID:          record.host.ID,
			PDS:             record.pds,
			SourceRevision:  nextRevision,
			PolicyRevision:  source.RecoveryPolicyRevision,
			RequestedCursor: record.requestedCursor,
			ObservedAt:      record.now,
			LastObservedAt:  record.now,
			Notice:          record.notice,
			NoticeCount:     1,
		}
		if err := tx.Create(&loss).Error; err != nil {
			return err
		}
		return enqueueSourceHandoff(tx, record.host, nextRevision, source.State)
	})
	if err != nil {
		return models.ContinuityLoss{}, err
	}
	return loss, nil
}

func (r *Relay) persistContinuityEvidence(ctx context.Context, host *models.Host, evidence continuityEvidence) (models.ContinuityLoss, error) {
	var loss models.ContinuityLoss
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Lock the source row (a no-op update acquires a row lock on Postgres
		// and a write lock on SQLite) before reading its current revision. A
		// concurrent lifecycle transition carries open evidence forward only
		// after updating this same source row, so either it commits before this
		// read or waits until after this evidence write commits.
		if err := tx.Model(&models.Source{}).
			Where(sourceHostIDPredicate, host.ID).
			UpdateColumn("revision", gorm.Expr("revision")).Error; err != nil {
			return err
		}
		var current models.Source
		if err := tx.Where(sourceHostIDPredicate, host.ID).First(&current).Error; err == nil {
			evidence.sourceRevision = current.Revision
			evidence.policyRevision = current.RecoveryPolicyRevision
		} else if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		var txErr error
		loss, _, txErr = coalesceOrCreateContinuityLoss(tx, host, evidence)
		return txErr
	})
	return loss, err
}

// handleContinuityLoss adapts the Slurper callback to the Relay persistence method.
func (r *Relay) handleContinuityLoss(ctx context.Context, notice ContinuityLossNotice) error {
	return r.recordContinuityLoss(ctx, notice.HostID, notice.RequestedCursor, notice.Notice)
}

func coalesceOrCreateContinuityLoss(tx *gorm.DB, host *models.Host, evidence continuityEvidence) (models.ContinuityLoss, bool, error) {
	var open models.ContinuityLoss
	err := tx.Where("host_id = ? AND resolved_at IS NULL", host.ID).Order("id DESC").First(&open).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		loss := models.ContinuityLoss{
			HostID:           host.ID,
			PDS:              sourceHostURL(host),
			SourceRevision:   evidence.sourceRevision,
			PolicyRevision:   evidence.policyRevision,
			RequestedCursor:  evidence.requestedCursor,
			ObservedAt:       evidence.now,
			LastObservedAt:   evidence.now,
			Notice:           evidence.notice,
			NoticeCount:      1,
			FollowupRequired: evidence.followupRequired,
		}
		if err := tx.Create(&loss).Error; err != nil {
			return models.ContinuityLoss{}, false, err
		}
		return loss, false, nil
	}
	if err != nil {
		return models.ContinuityLoss{}, false, err
	}
	updates := map[string]any{
		"last_observed_at": evidence.now,
		"notice":           evidence.notice,
		"notice_count":     gorm.Expr("notice_count + 1"),
		"source_revision":  gorm.Expr("CASE WHEN source_revision <= ? THEN ? ELSE source_revision END", evidence.sourceRevision, evidence.sourceRevision),
		"policy_revision":  gorm.Expr("CASE WHEN policy_revision <= ? THEN ? ELSE policy_revision END", evidence.policyRevision, evidence.policyRevision),
	}
	if open.SourceRevision < evidence.sourceRevision {
		open.SourceRevision = evidence.sourceRevision
	}
	if open.PolicyRevision < evidence.policyRevision {
		open.PolicyRevision = evidence.policyRevision
	}
	if evidence.followupRequired {
		updates["followup_required"] = true
		open.FollowupRequired = true
	}
	if open.RequestedCursor < 0 && evidence.requestedCursor >= 0 {
		updates["requested_cursor"] = evidence.requestedCursor
		open.RequestedCursor = evidence.requestedCursor
	}
	if err := tx.Model(&models.ContinuityLoss{}).Where("id = ?", open.ID).Updates(updates).Error; err != nil {
		return models.ContinuityLoss{}, false, err
	}
	open.LastObservedAt = evidence.now
	open.Notice = evidence.notice
	open.NoticeCount++
	return open, true, nil
}

// carryOpenContinuityLoss keeps open evidence attached to the current exposed
// source/policy revision when lifecycle operations re-arm recovery.
func carryOpenContinuityLoss(tx *gorm.DB, hostID, sourceRevision, policyRevision uint64) error {
	if err := tx.Model(&models.ContinuityLoss{}).
		Where("host_id = ? AND resolved_at IS NULL", hostID).
		Updates(map[string]any{
			"source_revision": gorm.Expr("CASE WHEN source_revision <= ? THEN ? ELSE source_revision END", sourceRevision, sourceRevision),
			"policy_revision": gorm.Expr("CASE WHEN policy_revision <= ? THEN ? ELSE policy_revision END", policyRevision, policyRevision),
		}).Error; err != nil {
		return fmt.Errorf("updating open continuity loss revision: %w", err)
	}
	return nil
}

type continuityResumeState struct {
	lossID uint64
	lk     sync.Mutex
	lowest atomic.Int64
}

func (s *continuityResumeState) observeStored(seq int64) {
	if seq <= 0 {
		return
	}
	s.lk.Lock()
	defer s.lk.Unlock()
	if current := s.lowest.Load(); current == 0 || seq < current {
		s.lowest.Store(seq)
	}
}

func (r *Relay) activateContinuityEpisode(ctx context.Context, hostID uint64, loss *models.ContinuityLoss) {
	r.markContinuityAwaitingResume(hostID, loss)
	if loss != nil {
		setContinuityEpisodeInContext(ctx, loss.ID)
	}
}

func (r *Relay) markContinuityAwaitingResume(hostID uint64, loss *models.ContinuityLoss) {
	if loss == nil {
		return
	}
	if existing, ok := r.continuityResume.Load(hostID); ok {
		if state, ok := existing.(*continuityResumeState); ok && state.lossID == loss.ID {
			state.observeStored(loss.FirstResumedSeq)
			return
		}
	}
	state := &continuityResumeState{lossID: loss.ID}
	state.lowest.Store(loss.FirstResumedSeq)
	r.continuityResume.Store(hostID, state)
}

func (r *Relay) pendingContinuityEpisode(ctx context.Context, hostID uint64) (uint64, error) {
	if r == nil || r.db == nil {
		return 0, nil
	}
	value, ok := r.continuityResume.Load(hostID)
	if !ok {
		return 0, nil
	}
	state, ok := value.(*continuityResumeState)
	if !ok || state.lossID == 0 {
		return 0, nil
	}
	var loss models.ContinuityLoss
	err := r.db.WithContext(ctx).Where("id = ? AND host_id = ? AND resolved_at IS NULL", state.lossID, hostID).First(&loss).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("loading pending continuity episode: %w", err)
	}
	state.observeStored(loss.FirstResumedSeq)
	return loss.ID, nil
}

func (r *Relay) clearContinuityResumeState(hostID uint64, lossIDs []uint64) {
	if len(lossIDs) == 0 {
		return
	}
	value, ok := r.continuityResume.Load(hostID)
	if !ok {
		return
	}
	r.clearContinuityResumeStateValue(hostID, value, lossIDs)
}

// clearContinuityResumeStateValue removes only the exact state value that was
// inspected, so a stale callback cannot delete a replacement episode.
func (r *Relay) clearContinuityResumeStateValue(hostID uint64, loaded any, lossIDs []uint64) {
	if state, ok := loaded.(*continuityResumeState); ok {
		for _, id := range lossIDs {
			if state.lossID == id {
				r.continuityResume.CompareAndDelete(hostID, loaded)
				return
			}
		}
		return
	}
	r.continuityResume.CompareAndDelete(hostID, loaded)
}

// recordContinuityResumedSeq records the lowest live source sequence observed
// after an open continuity-loss episode on the connection which observed that
// episode. Missing, resolved, or replaced episodes are a no-op.
func (r *Relay) recordContinuityResumedSeq(ctx context.Context, hostID uint64, seq int64) error {
	if seq <= 0 {
		return nil
	}
	episodeID := continuityEpisodeFromContext(ctx)
	if episodeID == 0 {
		return nil
	}
	value, ok := r.continuityResume.Load(hostID)
	if !ok {
		return nil
	}
	state, ok := value.(*continuityResumeState)
	if !ok || state.lossID != episodeID {
		return nil
	}
	state.lk.Lock()
	defer state.lk.Unlock()
	if current := state.lowest.Load(); current != 0 && seq >= current {
		return nil
	}
	result := r.db.WithContext(ctx).Model(&models.ContinuityLoss{}).
		Where("id = ? AND resolved_at IS NULL AND (first_resumed_seq = 0 OR first_resumed_seq > ?)", state.lossID, seq).
		Update("first_resumed_seq", seq)
	if result.Error != nil {
		return fmt.Errorf("recording continuity resumed sequence: %w", result.Error)
	}
	if result.RowsAffected > 0 {
		state.lowest.Store(seq)
		return nil
	}
	// A higher sequence can match no row when the stored minimum is already
	// lower. Confirm whether the episode is still open before dropping it.
	var loss models.ContinuityLoss
	err := r.db.WithContext(ctx).Select("id", "first_resumed_seq", "resolved_at").
		Where("id = ? AND host_id = ?", state.lossID, hostID).First(&loss).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		r.clearContinuityResumeStateValue(hostID, value, []uint64{state.lossID})
		return nil
	}
	if err != nil {
		return fmt.Errorf("verifying continuity resumed episode: %w", err)
	}
	if loss.ResolvedAt != nil {
		r.clearContinuityResumeStateValue(hostID, value, []uint64{state.lossID})
		return nil
	}
	if loss.FirstResumedSeq > 0 {
		if current := state.lowest.Load(); current == 0 || loss.FirstResumedSeq < current {
			state.lowest.Store(loss.FirstResumedSeq)
		}
	}
	return nil
}

func (r *Relay) loadPendingContinuityResumes() error {
	var pending []models.ContinuityLoss
	if err := r.db.Where("resolved_at IS NULL").Order("id ASC").Find(&pending).Error; err != nil {
		return fmt.Errorf("loading pending continuity losses: %w", err)
	}
	for _, loss := range pending {
		state := &continuityResumeState{lossID: loss.ID}
		state.lowest.Store(loss.FirstResumedSeq)
		r.continuityResume.Store(loss.HostID, state)
	}
	return nil
}
