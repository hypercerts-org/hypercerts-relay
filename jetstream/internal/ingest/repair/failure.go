package repair

import (
	"errors"

	atmossync "github.com/jcalabro/atmos/sync"
)

// VerificationFailureNeed classifies verifier failures that PolicyError routes
// through atmos's handleVerificationFailure and that a repair fetch can
// recover. Ineligible errors (incomplete inversion accepted leniently,
// signature, field mismatch, future/invalid rev, oversized commit, inactive
// account) return ok=false and must not create a durable need.
func VerificationFailureNeed(err error) (did, reason, requiredRev string, ok bool) {
	if err == nil {
		return "", "", "", false
	}
	if e, as := errors.AsType[*atmossync.ChainBreakError](err); as {
		return string(e.DID), "chain_break", e.GotRev, true
	}
	if e, as := errors.AsType[*atmossync.InversionError](err); as {
		return string(e.DID), "inversion_failure", e.Rev, true
	}
	if e, as := errors.AsType[*atmossync.DuplicatePathError](err); as {
		return string(e.DID), "duplicate_path", e.Rev, true
	}
	if e, as := errors.AsType[*atmossync.OpCIDMismatchError](err); as {
		return string(e.DID), "op_cid_mismatch", e.Rev, true
	}
	if e, as := errors.AsType[*atmossync.LegacyCommitError](err); as {
		return string(e.DID), "legacy_commit", e.Rev, true
	}
	return "", "", "", false
}
