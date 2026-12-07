// unserved.go repairs full-repo replacements whose serving PDS ships a
// getRepo CAR that omits record blocks its own MST still references. Such a
// CAR fails the completeness check forever, and the retry loop re-downloaded
// the whole repo at every interval without ever converging. The repair
// confirms each missing path against the PDS's own record API
// (com.atproto.repo.getRecord): a definitive RecordNotFound means the
// repository upstream serves is genuinely missing that record, so the
// replacement drops it — the reconciliation deletes any stale archived row,
// and the repo converges to what the PDS can actually serve (TECH-1011,
// porting alluvium c103e90's dropUnservedRecords for the fork-owned retry
// path; the atmos verifier's resync walk keeps its own handling).

package backfill

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/mst"
	atmosrepo "github.com/jcalabro/atmos/repo"
	"github.com/jcalabro/atmos/xrpc"
)

// maxUnservedRecordConfirmations bounds how many missing record paths one
// repair may confirm via the PDS. A repo missing more than this is broken
// well past the point of a targeted repair: failing it keeps the ordinary
// retry classification (and its log line) instead of issuing dozens of
// record lookups per pass against a hostile upstream.
const maxUnservedRecordConfirmations = 32

// missingRecordPaths walks rp's MST and returns the record paths whose
// record block is absent from the served CAR (mst.ErrBlockNotFound on the
// value CID). A missing interior MST node fails the walk itself and is
// returned as an error: without the tree there is nothing to enumerate,
// let alone repair.
func missingRecordPaths(rp *atmosrepo.Repo) ([]string, error) {
	var missing []string
	err := rp.Tree.Walk(func(key string, val cbor.CID) error {
		if _, err := rp.Store.GetBlock(val); err != nil {
			if errors.Is(err, mst.ErrBlockNotFound) {
				missing = append(missing, key)
				return nil
			}
			return fmt.Errorf("backfill: read record block %s for %q: %w", val.String(), key, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return missing, nil
}

// recordExistsFunc reports whether the serving PDS's record API answers for
// one record path. exist=false must be a definitive RecordNotFound, not a
// transport failure.
type recordExistsFunc func(ctx context.Context, did atmos.DID, collection, rkey string) (bool, error)

// pdsRecordExists queries com.atproto.repo.getRecord against c.
func pdsRecordExists(c *xrpc.Client) recordExistsFunc {
	return func(ctx context.Context, did atmos.DID, collection, rkey string) (bool, error) {
		_, err := comatproto.RepoGetRecord(ctx, c, "", collection, string(did), rkey)
		if err == nil {
			return true, nil
		}
		var xErr *xrpc.Error
		if errors.As(err, &xErr) && xErr.Name == comatproto.ErrRepoGetRecord_RecordNotFound {
			return false, nil
		}
		if !xrpc.IsRateLimited(err) && (isRepoNotFoundError(err) || isRepoUnavailableError(err)) {
			// A getRecord confirmation error is not authoritative repo state;
			// strip terminal repo-state XRPC classification so RecordRetryFailure
			// keeps the DID retryable instead of marking an unrepaired repo
			// complete or unavailable.
			return false, errors.New(err.Error())
		}
		return false, err
	}
}

// resolveUnserved classifies missing record paths for one downloaded repo.
// It returns the set of MST keys the replacement may omit because the PDS
// itself confirms the records do not exist, or an error when the repair is
// not safe: too many missing paths, an MST node missing (unrepairable), a
// record the PDS still serves (its block omission is an upstream fault this
// must not paper over), or a failed confirmation (transient — the ordinary
// retry classification applies). Counts one record_unserved drop per
// confirmed path so the repair stays visible to operators.
func (r *retryRunner) resolveUnserved(ctx context.Context, did atmos.DID, missing []string, exists recordExistsFunc) (map[string]struct{}, error) {
	if len(missing) > maxUnservedRecordConfirmations {
		r.cfg.Logger.WarnContext(ctx, "getRepo served too many missing record blocks to repair",
			"did", string(did),
			"missing", len(missing),
			"limit", maxUnservedRecordConfirmations,
		)
		return nil, fmt.Errorf("backfill: retry: getRepo served %d missing record blocks for %s (repair limit %d)", len(missing), string(did), maxUnservedRecordConfirmations)
	}

	unserved := make(map[string]struct{}, len(missing))
	for _, key := range missing {
		collection, rkey, reason := splitRecordPath(key)
		if reason != "" {
			return nil, fmt.Errorf("backfill: retry: missing block for unparseable MST path %q", key)
		}
		found, err := exists(ctx, did, collection, rkey)
		if err != nil {
			return nil, fmt.Errorf("backfill: retry: confirm missing record %s: %w", key, err)
		}
		if found {
			// The PDS serves the record but its CAR omits the block: a
			// sync/record API disagreement that dropping would corrupt.
			return nil, fmt.Errorf("backfill: retry: PDS serves record %s but the getRepo CAR omits its block", key)
		}
		unserved[key] = struct{}{}
	}
	r.cfg.DropMetrics.AddDropped(ingest.DropSourceBackfill, ingest.DropReasonRecordUnserved, len(unserved))
	r.cfg.Logger.InfoContext(ctx, "dropped PDS-confirmed unserved records from repo replacement",
		"did", string(did),
		"count", len(unserved),
	)
	return unserved, nil
}

// incompleteCARError shapes a completeness failure the repair cannot handle
// (missing MST node, or a block-store read error) the way Repo.CheckComplete
// shaped it before: wrapped in io.ErrUnexpectedEOF so the existing transient
// download classification is preserved unchanged.
func incompleteCARError(cause error) error {
	if errors.Is(cause, mst.ErrBlockNotFound) && !errors.Is(cause, io.ErrUnexpectedEOF) {
		return fmt.Errorf("backfill: retry: getRepo CAR incomplete: %w: %w", io.ErrUnexpectedEOF, cause)
	}
	return cause
}
