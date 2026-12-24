package repair

import (
	"errors"
	"testing"

	"github.com/jcalabro/atmos"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/stretchr/testify/require"
)

func TestVerificationFailureNeedClassification(t *testing.T) {
	t.Parallel()

	eligible := []struct {
		name   string
		err    error
		did    string
		reason string
		rev    string
	}{
		{"chain break", &atmossync.ChainBreakError{DID: "did:plc:a", GotRev: "3mmoojp7vgo2g"}, "did:plc:a", "chain_break", "3mmoojp7vgo2g"},
		{"inversion", &atmossync.InversionError{DID: "did:plc:b", Rev: "3mmoojp7vgo2h"}, "did:plc:b", "inversion_failure", "3mmoojp7vgo2h"},
		{"duplicate path", &atmossync.DuplicatePathError{DID: "did:plc:c", Rev: "3mmoojp7vgo2i"}, "did:plc:c", "duplicate_path", "3mmoojp7vgo2i"},
		{"op cid mismatch", &atmossync.OpCIDMismatchError{DID: "did:plc:d", Rev: "3mmoojp7vgo2j"}, "did:plc:d", "op_cid_mismatch", "3mmoojp7vgo2j"},
		{"legacy commit", &atmossync.LegacyCommitError{DID: "did:plc:e", Rev: "3mmoojp7vgo2k"}, "did:plc:e", "legacy_commit", "3mmoojp7vgo2k"},
	}
	for _, tc := range eligible {
		t.Run(tc.name, func(t *testing.T) {
			did, reason, rev, ok := VerificationFailureNeed(tc.err)
			require.True(t, ok)
			require.Equal(t, tc.did, did)
			require.Equal(t, tc.reason, reason)
			require.Equal(t, tc.rev, rev)
		})
	}

	ineligible := []struct {
		name string
		err  error
	}{
		{"nil", nil},
		{"inversion incomplete", &atmossync.InversionIncompleteError{DID: "did:plc:x", GotRev: "3mmoojp7vgo2g"}},
		{"signature", &atmossync.SignatureError{DID: "did:plc:x", Rev: "3mmoojp7vgo2g"}},
		{"field mismatch", &atmossync.FieldMismatchError{DID: "did:plc:x", Field: "rev"}},
		{"future rev", &atmossync.FutureRevError{DID: atmos.DID("did:plc:x"), Rev: "3mmoojp7vgo2g"}},
		{"invalid rev", &atmossync.InvalidRevError{DID: "did:plc:x", Rev: "bad"}},
		{"too large", &atmossync.CommitTooLargeError{DID: "did:plc:x", Rev: "3mmoojp7vgo2g", Field: "ops", Got: 1, Limit: 0}},
		{"account inactive", &atmossync.AccountInactiveError{DID: "did:plc:x", Status: "deactivated"}},
		{"rate limited", &atmossync.ResyncRateLimitedError{DID: "did:plc:x"}},
		{"other", errors.New("other")},
	}
	for _, tc := range ineligible {
		t.Run(tc.name, func(t *testing.T) {
			did, reason, rev, ok := VerificationFailureNeed(tc.err)
			require.False(t, ok)
			require.Empty(t, did)
			require.Empty(t, reason)
			require.Empty(t, rev)
		})
	}
}
