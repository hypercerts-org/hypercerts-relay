package relay

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/cmd/relay/stream/schedulers/parallel"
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

// hypercerts: processing failures map to bounded metric reasons.
func TestProcessingFailureReason(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "classified identity failure",
			err:  &identityUnavailableError{kind: identityKindNotFound, cause: identity.ErrDIDNotFound},
			want: "identity_not_found",
		},
		{
			name: "wrapped identity unavailable",
			err:  fmt.Errorf("verify commit: %w", ErrIdentityUnavailable),
			want: "identity_unavailable",
		},
		{
			name: "identity refresh",
			err:  ErrIdentityRefresh,
			want: "identity_refresh",
		},
		{
			name: "commit verification",
			err:  fmt.Errorf("verify commit: %w", ErrCommitSignature),
			want: "commit_verification",
		},
		{
			name: "handler panic",
			err:  fmt.Errorf("%w: boom", parallel.ErrHandlerPanic),
			want: "handler_panic",
		},
		{
			name: "context canceled",
			err:  context.Canceled,
			want: "canceled",
		},
		{
			name: "unknown error",
			err:  errors.New("unexpected failure"),
			want: "other",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, processingFailureReason(tc.err))
		})
	}
}
