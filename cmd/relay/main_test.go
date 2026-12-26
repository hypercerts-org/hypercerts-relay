package main

import (
	"context"
	"errors"
	"github.com/urfave/cli/v3"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bluesky-social/indigo/cmd/relay/relay"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSafeDatabaseURLForLog(t *testing.T) {
	assert.Equal(t, "sqlite://data/relay/relay.sqlite", safeDatabaseURLForLog("sqlite://data/relay/relay.sqlite"))
	assert.Equal(t, "postgres=<redacted>", safeDatabaseURLForLog("postgres=host=localhost user=relay password=secret dbname=relay"))
	assert.Equal(t, "postgres://relay:xxxxx@localhost:5432/relay?sslmode=disable", safeDatabaseURLForLog("postgres://relay:secret@localhost:5432/relay?sslmode=disable"))
	assert.Equal(t, "postgres://localhost:5432/relay?password=xxxxx&sslmode=disable", safeDatabaseURLForLog("postgres://localhost:5432/relay?sslmode=disable&password=secret"))
}

func TestAdminRoutesRequireAdminAuth(t *testing.T) {
	svc, err := NewService(&relay.Relay{
		Config: relay.RelayConfig{
			UserAgent: "indigo-relay-test",
		},
	}, &ServiceConfig{
		AdminPasswords:      []string{"correct-password"},
		ListenerBootTimeout: time.Second,
	})
	require.NoError(t, err)

	li, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer li.Close()

	errCh := make(chan error, 1)
	go func() {
		errCh <- svc.startWithListener(li)
	}()

	client := &http.Client{Timeout: time.Second}
	routes := []struct {
		method string
		path   string
		body   string
	}{
		{method: http.MethodGet, path: "/admin/pds/list"},
		{method: http.MethodPost, path: "/admin/pds/changeLimits", body: `{}`},
		{method: http.MethodPost, path: "/admin/alerts/accountLimitSent", body: `{}`},
	}

	for _, route := range routes {
		t.Run(route.method+" "+route.path+" without auth", func(t *testing.T) {
			req, err := http.NewRequest(route.method, "http://"+li.Addr().String()+route.path, strings.NewReader(route.body))
			require.NoError(t, err)
			if route.body != "" {
				req.Header.Set("Content-Type", "application/json")
			}

			resp, err := client.Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			_, _ = io.Copy(io.Discard, resp.Body)

			assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
			assert.Equal(t, "Basic", resp.Header.Get("WWW-Authenticate"))
		})

		t.Run(route.method+" "+route.path+" with wrong auth", func(t *testing.T) {
			req, err := http.NewRequest(route.method, "http://"+li.Addr().String()+route.path, strings.NewReader(route.body))
			require.NoError(t, err)
			if route.body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			req.SetBasicAuth("admin", "wrong-password")

			resp, err := client.Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			_, _ = io.Copy(io.Discard, resp.Body)

			assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
			assert.Equal(t, "Basic", resp.Header.Get("WWW-Authenticate"))
		})
	}

	require.NoError(t, li.Close())
	select {
	case err := <-errCh:
		require.Error(t, err)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for test relay server to stop")
	}
}

func TestRelayRejectsAllowInsecureHostsBeforeStartup(t *testing.T) {
	command := &cli.Command{Action: runRelay, Flags: []cli.Flag{&cli.BoolFlag{Name: "allow-insecure-hosts"}}}
	err := command.Run(context.Background(), []string{"relay", "--allow-insecure-hosts"})
	require.ErrorContains(t, err, "allow-insecure-hosts is disabled: PDS sources require HTTPS")
}

func TestAwaitRelayStopFailsOnlyOnFailures(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("admission loss", func(t *testing.T) {
		admissionErr := make(chan error, 1)
		admissionErr <- relay.ErrRateAdmissionHeld
		err := awaitRelayStop(nil, nil, admissionErr, logger)
		require.ErrorIs(t, err, relay.ErrRateAdmissionHeld)
		require.ErrorContains(t, err, "lost single-process rate admission")
	})

	t.Run("API server error", func(t *testing.T) {
		cause := errors.New("address already in use")
		svcErr := make(chan error, 1)
		svcErr <- cause
		require.ErrorIs(t, awaitRelayStop(nil, svcErr, nil, logger), cause)
	})

	t.Run("signal", func(t *testing.T) {
		signals := make(chan os.Signal, 1)
		signals <- syscall.SIGTERM
		require.NoError(t, awaitRelayStop(signals, nil, nil, logger))
	})
}

func TestMonitorRateAdmissionWithHungRenewal(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	const ttl = 30 * time.Second

	// The first `successes` renewals take 5s and succeed; the next one hangs and
	// ignores ctx, like a stuck driver call. Must run inside synctest.
	start := func(t *testing.T, successes int) (context.CancelFunc, <-chan struct{}, <-chan error) {
		ctx, cancel := context.WithCancel(context.Background())
		entered, unblock, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		admissionErr := make(chan error, 1)
		renew := func(context.Context) error {
			if successes > 0 {
				successes--
				time.Sleep(5 * time.Second)
				return nil
			}
			close(entered)
			<-unblock
			return nil
		}
		lost := func(err error) {
			select {
			case admissionErr <- err:
			default:
			}
		}
		go func() {
			defer close(done)
			monitorRateAdmission(ctx, renew, ttl, lost, logger)
		}()
		t.Cleanup(func() {
			cancel()
			close(unblock)
			<-done
		})
		return cancel, entered, admissionErr
	}

	requireLossAt := func(t *testing.T, admissionErr <-chan error, at time.Duration) {
		time.Sleep(at - time.Nanosecond)
		synctest.Wait()
		require.Empty(t, admissionErr)
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		require.Len(t, admissionErr, 1)
		err := <-admissionErr
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "no successful rate admission renewal")
	}

	t.Run("reports loss while blocked", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			_, _, admissionErr := start(t, 0)
			requireLossAt(t, admissionErr, ttl)
		})
	})

	t.Run("deadline counts from renewal start", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			_, _, admissionErr := start(t, 1)
			// The successful renewal starts at ttl/3 and returns 5s later.
			requireLossAt(t, admissionErr, ttl/3+ttl)
		})
	})

	t.Run("silent after cancel", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cancel, entered, admissionErr := start(t, 0)
			<-entered
			cancel()
			time.Sleep(3 * ttl)
			synctest.Wait()
			require.Empty(t, admissionErr)
		})
	})
}
