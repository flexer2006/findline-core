package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"

	"go.uber.org/fx"
	"go.uber.org/goleak"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/tests/testutil"
)

const (
	testEnvPort           = "FINDLINE_PORT"
	testEnvCursorHMACKey  = "FINDLINE_CURSOR_HMAC_SECRET"
	testEnvStartupTimeout = "FINDLINE_STARTUP_TIMEOUT"
	testInvalidPort       = "99999999"
	testStartTimeout      = 5 * time.Second
	testReturnTimeout     = 10 * time.Second
	testKeyBytes          = 32
)

func TestMain(m *testing.M) { testutil.VerifyTestMain(m) }

func newEphemeralTestKey(t *testing.T) string {
	t.Helper()
	var buf [testKeyBytes]byte
	if _, err := rand.Read(buf[:]); err != nil {
		t.Fatalf("rand.Read failed: %v", err)
	}
	return base64.RawURLEncoding.EncodeToString(buf[:])
}

func ephemeralPortDecorate() fx.Option {
	return fx.Decorate(func(cfg *config.Config) *config.Config {
		c := new(*cfg)
		c.Server.Port = 0
		return c
	})
}

func cancelAfterStart(t *testing.T, cancel context.CancelFunc, started chan struct{}) {
	t.Helper()
	select {
	case <-started:
		cancel()
	case <-time.After(testStartTimeout):
		cancel()
		t.Fatal("timed out waiting for application to start")
	}
}

func TestRunContext(t *testing.T) {
	tests := [...]struct {
		extraOpts    func(started chan struct{}) []fx.Option
		action       func(t *testing.T, cancel context.CancelFunc, started chan struct{})
		envVars      map[string]string
		name         string
		errSubstring string
		preCancel    bool
		wantErr      bool
		checkGoleak  bool
	}{
		{
			name:        "GracefulShutdown_OnSignalContextCancel",
			checkGoleak: true,
			extraOpts: func(started chan struct{}) []fx.Option {
				return []fx.Option{
					ephemeralPortDecorate(),
					fx.Invoke(func(lc fx.Lifecycle) {
						lc.Append(fx.StartHook(func() {
							close(started)
						}))
					}),
				}
			},
			action:  cancelAfterStart,
			wantErr: false,
		},
		{
			name:         "ContextAlreadyCanceled_ReturnsContextCanceled",
			preCancel:    true,
			wantErr:      true,
			errSubstring: "context canceled",
		},
		{
			name: "InvalidConfig_FailsStart",
			envVars: map[string]string{
				testEnvPort: testInvalidPort,
			},
			wantErr:      true,
			errSubstring: "application failed to start",
		},
		{
			name: "StartHookFailure_ReturnsAppStartError",
			extraOpts: func(_ chan struct{}) []fx.Option {
				return []fx.Option{
					ephemeralPortDecorate(),
					fx.Invoke(func() error {
						return errors.New("simulated lifecycle start error")
					}),
				}
			},
			wantErr:      true,
			errSubstring: "application failed to start",
		},
		{
			name: "StopHookFailure_ReturnsAppStopError",
			extraOpts: func(started chan struct{}) []fx.Option {
				return []fx.Option{
					ephemeralPortDecorate(),
					fx.Invoke(func(lc fx.Lifecycle) {
						lc.Append(fx.StartStopHook(
							func() { close(started) },
							func() error { return errors.New("simulated lifecycle stop error") },
						))
					}),
				}
			},
			action:       cancelAfterStart,
			wantErr:      true,
			errSubstring: "application graceful shutdown failed",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.checkGoleak {
				defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
			}
			t.Setenv(testEnvCursorHMACKey, newEphemeralTestKey(t))
			for k, v := range tc.envVars {
				t.Setenv(k, v)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.preCancel {
				cancel()
			}
			started := make(chan struct{})
			var opts []fx.Option
			if tc.extraOpts != nil {
				opts = tc.extraOpts(started)
			}
			runDone := make(chan error, 1)
			go func() {
				runDone <- runContext(ctx, opts...)
			}()
			if tc.action != nil {
				tc.action(t, cancel, started)
			}
			select {
			case err := <-runDone:
				if tc.wantErr && err == nil {
					t.Fatalf("expected error, got nil")
				}
				if !tc.wantErr && err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if tc.errSubstring != "" && (err == nil || !strings.Contains(err.Error(), tc.errSubstring)) {
					t.Errorf("error %v does not contain %q", err, tc.errSubstring)
				}
			case <-time.After(testReturnTimeout):
				cancel()
				t.Fatal("timed out waiting for runContext to return")
			}
		})
	}
}

func TestRun(t *testing.T) {
	tests := [...]struct {
		envVars      map[string]string
		name         string
		errSubstring string
		wantErr      bool
	}{
		{
			name:         "InvalidPort_FailsStart",
			errSubstring: "application failed to start",
			envVars: map[string]string{
				testEnvPort: testInvalidPort,
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(testEnvCursorHMACKey, newEphemeralTestKey(t))
			for k, v := range tc.envVars {
				t.Setenv(k, v)
			}
			err := run()
			if tc.wantErr && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.errSubstring != "" && (err == nil || !strings.Contains(err.Error(), tc.errSubstring)) {
				t.Errorf("error %v does not contain %q", err, tc.errSubstring)
			}
		})
	}
}

func TestRunContext_StartupTimeoutHonored(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	const startupBudget = 250 * time.Millisecond
	t.Setenv(testEnvCursorHMACKey, newEphemeralTestKey(t))
	t.Setenv(testEnvStartupTimeout, startupBudget.String())

	var remaining time.Duration
	var hasDeadline bool
	started := make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	runDone := make(chan error, 1)
	go func() {
		runDone <- runContext(
			ctx,
			ephemeralPortDecorate(),
			fx.Invoke(func(lc fx.Lifecycle) {
				lc.Append(fx.StartHook(func(startCtx context.Context) error {
					var deadline time.Time
					deadline, hasDeadline = startCtx.Deadline()
					if hasDeadline {
						remaining = time.Until(deadline)
					}
					close(started)
					return nil
				}))
			}),
		)
	}()

	cancelAfterStart(t, cancel, started)

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	case <-time.After(testReturnTimeout):
		t.Fatal("timed out waiting for runContext to return")
	}

	if !hasDeadline {
		t.Fatal("expected startCtx to have a deadline")
	}
	if remaining <= 0 || remaining > 500*time.Millisecond {
		t.Errorf("startCtx remaining budget = %v, want in (0, 500ms] for %v env override (default is 15s)", remaining, startupBudget)
	}
}
