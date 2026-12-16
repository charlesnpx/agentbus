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
	t.Setenv("CLAUDE_CODE_SESSION_ID", "claude-leak")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "agy-leak")
	t.Setenv("AGENTBUS_JOB_ID", "job_leak")
	t.Setenv("ANTIGRAVITY_AGENTAPI_EXE", "/bin/keep")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := Serve(ctx, Config{StateRoot: t.TempDir()}); err != nil {
		t.Fatalf("Serve() error = %v", err)
	}
	for _, key := range []string{"CLAUDE_CODE_SESSION_ID", "ANTIGRAVITY_CONVERSATION_ID", "AGENTBUS_JOB_ID"} {
		if got, present := os.LookupEnv(key); present {
			t.Fatalf("Serve left %s=%q set", key, got)
		}
	}
	if got := os.Getenv("ANTIGRAVITY_AGENTAPI_EXE"); got != "/bin/keep" {
		t.Fatalf("ANTIGRAVITY_AGENTAPI_EXE = %q, want /bin/keep", got)
	}
}
