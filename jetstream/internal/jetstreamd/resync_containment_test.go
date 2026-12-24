package jetstreamd

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestResyncContainmentDefaultsAndValidation(t *testing.T) {
	t.Parallel()
	require.Equal(t, 4, DefaultResyncWorkers)
	require.Equal(t, 2*time.Minute, DefaultResyncTimeout)
	require.Equal(t, DefaultResyncWorkers, (Options{}).effectiveResyncWorkers())
	require.Equal(t, DefaultResyncTimeout, (Options{}).effectiveResyncTimeout())
	require.Equal(t, 4, (Options{ResyncWorkers: 4}).effectiveResyncWorkers())
	require.Equal(t, 30*time.Second, (Options{ResyncTimeout: 30 * time.Second}).effectiveResyncTimeout())

	for _, tc := range []struct {
		name string
		opts Options
		want string
	}{
		{"negative workers", Options{ResyncWorkers: -1}, "--resync-workers"},
		{"too many workers", Options{ResyncWorkers: MaxResyncWorkers + 1}, "--resync-workers"},
		{"negative timeout", Options{ResyncTimeout: -time.Second}, "--resync-timeout"},
		{"timeout below min", Options{ResyncTimeout: MinResyncTimeout - time.Millisecond}, "--resync-timeout"},
		{"timeout above max", Options{ResyncTimeout: MaxResyncTimeout + time.Second}, "--resync-timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := Build(context.Background(), tc.opts)
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.want)
		})
	}
}
