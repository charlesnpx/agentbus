package agentbusserve

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/charlesnpx/agentbus/internal/daemonlaunch"
	"github.com/charlesnpx/agentbus/internal/service"
)

func TestStartupFailureCodeRetainsLostRaceSignal(t *testing.T) {
	if got := startupFailureCode(service.DaemonAlreadyListeningError{}); got != daemonlaunch.CodeAlreadyListening {
		t.Fatalf("already-listening code = %q, want %q", got, daemonlaunch.CodeAlreadyListening)
	}
	if got := startupFailureCode(errors.New("store open failed")); got != "error" {
		t.Fatalf("ordinary failure code = %q, want error", got)
	}
}

func TestCancellationDoesNotMaskTypedBootstrapFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := errors.Join(service.DaemonAlreadyListeningError{}, context.Canceled)
	if cleanServeTerminationAfterCancel(ctx, err) {
		t.Fatal("typed startup failure was treated as clean cancellation")
	}
}

func TestServeUnsetsCallerHarnessEnv(t *testing.T) {
	stateRoot := t.TempDir()
	stripped := map[string]string{
		"CLAUDE_CODE_SESSION_ID":           "claude-leak",
		"CODEX_THREAD_ID":                  "codex-leak",
		"ANTIGRAVITY_CONVERSATION_ID":      "agy-leak",
		"ANTIGRAVITY_ROOT_CONVERSATION_ID": "agy-root-leak",
		"ANTIGRAVITY_TRAJECTORY_ID":        "agy-traj-leak",
		"AGENTBUS_JOB_ID":                  "job_leak",
		"AGENTBUS_PARENT_JOB_ID":           "job_parent_leak",
		"AGENTBUS_ORIGIN_HARNESS":          "agy",
		"AGENTBUS_ORIGIN_SESSION_ID":       "conv-leak",
	}
	preserved := map[string]string{
		"ANTIGRAVITY_AGENTAPI_EXE":     "/bin/keep",
		"ANTIGRAVITY_LS_ADDRESS":       "127.0.0.1:41234",
		"CODEX_HOME":                   "/tmp/codex-home",
		"AGENTBUS_STATE_ROOT":          stateRoot,
		"AGENTBUS_CODEX_DEFAULT_MODEL": "gpt-5",
	}
	for key, val := range stripped {
		t.Setenv(key, val)
	}
	for key, val := range preserved {
		t.Setenv(key, val)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := Serve(ctx, Config{StateRoot: stateRoot}); err != nil {
		t.Fatalf("Serve() error = %v", err)
	}
	for key := range stripped {
		if got, present := os.LookupEnv(key); present {
			t.Fatalf("Serve left %s=%q set", key, got)
		}
	}
	for key, want := range preserved {
		if got := os.Getenv(key); got != want {
			t.Fatalf("%s = %q, want %q", key, got, want)
		}
	}
}
