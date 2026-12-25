package repair

import (
	"errors"
	"fmt"
	"iter"
	"slices"

	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/cbor"
)

// ResyncOp is the package-neutral shape of one repository operation from a
// resync replacement set. The repair fetcher adapts atmos VerifierOp into it.
type ResyncOp struct {
	Action     atmos.Action
	Collection atmos.NSID
	RKey       atmos.RecordKey
	Repo       atmos.DID
	Rev        atmos.TID
	CID        cbor.CID
	BlockData  []byte
}

// ResyncProjectionConfig describes one replacement set being projected. Seq
// and WitnessedAt are stamped onto emitted rows; MarkerPayload, when non-nil,
// is validated as a scoped sync marker for the emitted paths.
type ResyncProjectionConfig struct {
	DID           string
	Rev           string
	Seq           int64
	WitnessedAt   int64
	Collections   []string
	MarkerPayload []byte
}

// ResyncProjectionStats reports rows dropped while projecting a replacement
// set. Callers apply these counts to their own drop metrics/logging.
type ResyncProjectionStats struct {
	// Dropped counts invalid/unselected rows by drop reason.
	// MissingBlocks and FieldTooLong count selected rows dropped for
	// unrepresentable payloads; SawMaterialization records whether any
	// materialization row appeared in the op stream.
	Dropped            map[ingest.DropReason]int
	MissingBlocks      int
	FieldTooLong       int
	SawMaterialization bool
	ScopedPaths        []string
}

// ProjectResyncRows iterates ops once, enforces the replacement-set
// invariants (DID/rev match, no duplicate paths), drops invalid/unselected/
// missing-block/field-too-long rows, and emits selected materialization rows.
// Repair fetch workers and other replacement-set callers share these rules.
func buildResyncRow(op ResyncOp, kind segment.Kind, cfg ResyncProjectionConfig) segment.Event {
	return segment.Event{
		WitnessedAt:         cfg.WitnessedAt,
		UpstreamRelayCursor: cfg.Seq,
		Kind:                kind,
		DID:                 string(op.Repo),
		Collection:          string(op.Collection),
		Rkey:                string(op.RKey),
		Rev:                 string(op.Rev),
	}
}

func validateResyncRowIdentity(row segment.Event, did, rev string, keys map[string]struct{}) error {
	if row.DID != did || row.Rev != rev {
		return fmt.Errorf("%w: replacement row %s/%s carries did=%s rev=%s",
			ingest.ErrSyncRecordMismatch, row.Collection, row.Rkey, row.DID, row.Rev)
	}
	key := row.Collection + "/" + row.Rkey
	if _, dup := keys[key]; dup {
		return fmt.Errorf("%w: replacement set repeats %s", ingest.ErrSyncRecordMismatch, key)
	}
	keys[key] = struct{}{}
	return nil
}

func projectResyncOp(op ResyncOp, cfg ResyncProjectionConfig, stats *ResyncProjectionStats, keys map[string]struct{}, emit func(segment.Event) error) error {
	kind, err := resyncActionKind(op.Action)
	if err != nil {
		return fmt.Errorf("resync: did=%s: %w", op.Repo, err)
	}
	if reason := validateResyncOp(op); reason != "" {
		stats.Dropped[reason]++
		return nil
	}
	row := buildResyncRow(op, kind, cfg)
	if kind.IsMaterialization() {
		stats.SawMaterialization = true
		if err := validateResyncRowIdentity(row, cfg.DID, cfg.Rev, keys); err != nil {
			return err
		}
	}
	if !kind.IsMaterialization() || !slices.Contains(cfg.Collections, row.Collection) {
		return nil
	}
	if kind != segment.KindDelete {
		if op.BlockData == nil {
			stats.MissingBlocks++
			return nil
		}
		row.Payload = append([]byte(nil), op.BlockData...)
	}
	if err := segment.ValidateEvent(row); err != nil {
		if errors.Is(err, segment.ErrFieldTooLong) {
			stats.FieldTooLong++
			return nil
		}
		return fmt.Errorf("resync: did=%s invalid resync row %s/%s: %w", cfg.DID, row.Collection, row.Rkey, err)
	}
	if err := emit(row); err != nil {
		return err
	}
	if row.Kind.IsMaterialization() {
		stats.ScopedPaths = append(stats.ScopedPaths, row.Collection+"/"+row.Rkey)
	}
	return nil
}

func validateResyncMarker(cfg ResyncProjectionConfig, stats ResyncProjectionStats) error {
	if cfg.MarkerPayload == nil {
		return nil
	}
	_, err := tombstone.EncodeScopedSync(cfg.MarkerPayload, tombstone.SyncScope{
		Collections: cfg.Collections, Paths: stats.ScopedPaths,
	})
	return err
}

// ProjectResyncRows iterates ops once, enforces the replacement-set
// invariants (DID/rev match, no duplicate paths), drops invalid/unselected/
// missing-block/field-too-long rows, and emits selected materialization rows.
// Repair fetch workers and other replacement-set callers share these rules.
func ProjectResyncRows(ops iter.Seq2[ResyncOp, error], cfg ResyncProjectionConfig, emit func(segment.Event) error) (ResyncProjectionStats, error) {
	stats := ResyncProjectionStats{Dropped: map[ingest.DropReason]int{}}
	keys := make(map[string]struct{})
	for op, err := range ops {
		if err != nil {
			return stats, fmt.Errorf("resync: decode resync ops for did=%s: %w", cfg.DID, err)
		}
		if err := projectResyncOp(op, cfg, &stats, keys, emit); err != nil {
			return stats, err
		}
	}
	if err := validateResyncMarker(cfg, stats); err != nil {
		return stats, err
	}
	return stats, nil
}

func resyncActionKind(a atmos.Action) (segment.Kind, error) {
	switch a {
	case atmos.ActionCreate:
		return segment.KindCreate, nil
	case atmos.ActionUpdate:
		return segment.KindUpdate, nil
	case atmos.ActionDelete:
		return segment.KindDelete, nil
	case atmos.ActionResync:
		return segment.KindCreateResync, nil
	default:
		return 0, fmt.Errorf("resync: unknown commit action %q", a)
	}
}

func validateResyncOp(op ResyncOp) ingest.DropReason {
	if op.Rev.Validate() != nil {
		return ingest.DropReasonInvalidRev
	}
	if op.Collection.Validate() != nil {
		return ingest.DropReasonInvalidCollection
	}
	if op.RKey.Validate() != nil {
		return ingest.DropReasonInvalidRkey
	}
	return ""
}
