package main

import (
	"context"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/jetstreamd"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"
)

// nolint:paralleltest
func TestServeOptionsResyncContainmentDefaultsAndEnv(t *testing.T) {
	withClearedEnv(t)
	parse := func(args []string) jetstreamd.Options {
		app := newTestApp()
		var opts jetstreamd.Options
		for _, cmd := range app.Commands {
			if cmd.Name != "serve" {
				continue
			}
			cmd.Action = func(_ context.Context, cmd *cli.Command) error {
				var err error
				opts, err = serveOptionsFromCommand(cmd)
				return err
			}
			break
		}
		require.NoError(t, app.Run(t.Context(), append([]string{"jetstream", "serve"}, args...)))
		return opts
	}

	opts := parse(nil)
	require.Equal(t, jetstreamd.DefaultResyncWorkers, opts.ResyncWorkers)
	require.Equal(t, jetstreamd.DefaultResyncTimeout, opts.ResyncTimeout)

	t.Setenv("JETSTREAM_RESYNC_WORKERS", "4")
	t.Setenv("JETSTREAM_RESYNC_TIMEOUT", "45s")
	opts = parse(nil)
	require.Equal(t, 4, opts.ResyncWorkers)
	require.Equal(t, 45*time.Second, opts.ResyncTimeout)
}
