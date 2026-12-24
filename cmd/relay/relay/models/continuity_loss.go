package models

import "time"

// ContinuityLoss is durable evidence of an upstream OutdatedCursor continuity
// loss episode for a Relay source. Repeated notices while recovery is pending
// coalesce into the open row; a notice after recovery clears creates a new row.
type ContinuityLoss struct {
	ID uint64 `gorm:"column:id;primarykey" json:"id"`

	CreatedAt time.Time `json:"createdAt"`

	HostID         uint64 `gorm:"column:host_id;not null;index" json:"hostID"`
	PDS            string `gorm:"column:pds;not null" json:"pds"`
	SourceRevision uint64 `gorm:"column:source_revision;not null;default:0" json:"sourceRevision"`
	PolicyRevision uint64 `gorm:"column:policy_revision;not null;default:0" json:"policyRevision"`

	RequestedCursor int64     `gorm:"column:requested_cursor;not null" json:"requestedCursor"`
	ObservedAt      time.Time `gorm:"column:observed_at;not null" json:"observedAt"`
	LastObservedAt  time.Time `gorm:"column:last_observed_at;not null" json:"lastObservedAt"`
	Notice          string    `gorm:"column:notice;not null;default:''" json:"notice"`
	NoticeCount     uint64    `gorm:"column:notice_count;not null;default:1" json:"noticeCount"`

	// FollowupRequired remembers a notice observed while a recovery was already
	// pending, so its receipt arms a fresh recovery instead of resolving it.
	FollowupRequired bool `gorm:"column:followup_required;not null;default:false" json:"followupRequired"`

	// FirstResumedSeq is zero until the first live source event after the loss is observed.
	FirstResumedSeq int64      `gorm:"column:first_resumed_seq;not null;default:0" json:"firstResumedSeq"`
	ResolvedAt      *time.Time `gorm:"column:resolved_at" json:"resolvedAt,omitempty"`
}

func (ContinuityLoss) TableName() string {
	return "continuity_loss"
}
