package relay

import (
	"errors"
	"fmt"
	"testing"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/stretchr/testify/require"
)

// hypercerts: identity lookup failures map to bounded kinds, defaulting to transient.
func TestIdentityFailureKind(t *testing.T) {
	cases := []struct {
		name               string
		cause              error
		endpointParseError bool
		want               string
	}{
		{
			name:  "did not found",
			cause: fmt.Errorf("resolve: %w", identity.ErrDIDNotFound),
			want:  identityKindNotFound,
		},
		{
			name:  "did resolution failed",
			cause: fmt.Errorf("resolve: %w", identity.ErrDIDResolutionFailed),
			want:  identityKindTransient,
		},
		{
			name:  "nil cause with nil identity",
			cause: nil,
			want:  identityKindTransient,
		},
		{
			name:  "unknown error",
			cause: errors.New("unexpected failure"),
			want:  identityKindTransient,
		},
		{
			name:               "endpoint parse failed",
			endpointParseError: true,
			want:               identityKindNoEndpoint,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, identityFailureKind(tc.cause, tc.endpointParseError))
		})
	}
}
