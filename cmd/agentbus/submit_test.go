package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	agentclient "github.com/charlesnpx/agentbus/client"
	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/internal/agentbusserve"
	"github.com/charlesnpx/agentbus/internal/daemonlaunch"
	"github.com/charlesnpx/agentbus/internal/protocol"
	"github.com/charlesnpx/agentbus/internal/service"
)

type fakeSubmitProtocolClient struct {
	fakeProtocolClient
	hello        agentclient.HelloResult
	submitResult agentclient.JobSubmitResult
	submitErr    error
	submitParams []agentclient.JobSubmitParams
	closed       bool
}

func (c *fakeSubmitProtocolClient) HelloResult() agentclient.HelloResult {
	return c.hello
}

func (c *fakeSubmitProtocolClient) JobSubmit(_ context.Context, params agentclient.JobSubmitParams) (agentclient.JobSubmitResult, error) {
	c.submitParams = append(c.submitParams, params)
	if c.submitErr != nil {
		return agentclient.JobSubmitResult{}, c.submitErr
	}
	if c.err != nil {
		return agentclient.JobSubmitResult{}, c.err
	}
	return c.submitResult, nil
}

func (c *fakeSubmitProtocolClient) Close() error {
	c.closed = true
	return nil
}

func newFakeSubmitClient() *fakeSubmitProtocolClient {
	return &fakeSubmitProtocolClient{
		hello: agentclient.HelloResult{
			ProtocolVersion: protocol.Version,
			DaemonRelease:   "test",
			BackendMetadata: []agentclient.BackendInfo{
				{Name: "codex"},
				{Name: "claude"},
			},
		},
		submitResult: agentclient.JobSubmitResult{
			JobID:        "job_1234",
			Intent:       engine.IntentInspect,
			State:        protocol.PublicStateQueued,
			Deduplicated: false,
			Timeout: &engine.TimeoutResolution{
				Effective: 7200000,
				Source:    engine.TimeoutSourceDaemonDefault,
			},
		},
	}
}

func writeTempSubmitFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestSubmitAndTaskHelp(t *testing.T) {
	for _, tc := range []struct {
		name          string
		args          []string
		wantAliasNote bool
	}{
		{name: "help submit", args: []string{"help", "submit"}},
		{name: "submit --help", args: []string{"submit", "--help"}},
		{name: "help task", args: []string{"help", "task"}, wantAliasNote: true},
		{name: "task --help", args: []string{"task", "--help"}, wantAliasNote: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := testApp(t)
			a.clientConnect = func(context.Context, agentclient.Options) (protocolClient, error) {
				t.Fatal("help attempted to connect to daemon")
				return nil, nil
			}
			code, stdout, stderr := runTestCLI(t, a, tc.args)
			if code != 0 || stderr != "" {
				t.Fatalf("args=%v got=(%d, stdout=%q, stderr=%q), want exit 0 and empty stderr", tc.args, code, stdout, stderr)
			}
			for _, want := range []string{
				"Usage: agentbus submit",
				"--backend",
				"--prompt-file",
				"--workspace-key",
				"--no-steer",
				"--schema-file",
				"--request-id",
				"--retain-session",
				"--parent-job",
				"--origin-harness",
				"--origin-session",
				"host access",
				"work instruction",
				"90%",
			} {
				if !strings.Contains(stdout, want) {
					t.Fatalf("help output missing %q:\n%s", want, stdout)
				}
			}
			hasAliasNote := strings.Contains(stdout, `deprecated alias for "agentbus submit"`)
			if hasAliasNote != tc.wantAliasNote {
				t.Fatalf("alias note present=%t, want %t:\n%s", hasAliasNote, tc.wantAliasNote, stdout)
			}
		})
	}

	t.Run("root help lists submit and omits task from primary usage", func(t *testing.T) {
		a := testApp(t)
		code, stdout, stderr := runTestCLI(t, a, []string{"--help"})
		if code != 0 || stderr != "" {
			t.Fatalf("root help=(%d,%q,%q)", code, stdout, stderr)
		}
		if !strings.Contains(stdout, "  agentbus submit ") {
			t.Fatalf("root help missing primary submit usage:\n%s", stdout)
		}
		if strings.Contains(stdout, "  agentbus task ") {
			t.Fatalf("root help must omit task from primary usage list:\n%s", stdout)
		}
	})
}

func TestSubmitAndDeprecatedTaskAliasReceipt(t *testing.T) {
	promptPath := writeTempSubmitFile(t, "prompt.txt", "inspect this repository\n")
	schemaPath := writeTempSubmitFile(t, "schema.json", `{"type":"object"}`)
	cwd := t.TempDir()

	t.Run("full options with queue notice and deprecated task alias parity", func(t *testing.T) {
		makeClient := func() *fakeSubmitProtocolClient {
			c := newFakeSubmitClient()
			c.submitResult = agentclient.JobSubmitResult{
				JobID:        "job_full_1",
				Intent:       engine.IntentEdit,
				State:        protocol.PublicStateQueued,
				Deduplicated: true,
				Timeout: &engine.TimeoutResolution{
					Effective: 1800000,
					Source:    engine.TimeoutSourceClient,
				},
				Queue: &protocol.QueueProjection{
					Position:       2,
					BackendRunning: 4,
					BackendLimit:   4,
					Running:        8,
					Limit:          12,
				},
			}
			return c
		}

		args := []string{
			"--backend", "codex",
			"--prompt-file", promptPath,
			"--cwd", cwd,
			"--workspace-key", "ws-explicit-1",
			"--intent", "edit",
			"--no-steer",
			"--model", "gpt-5",
			"--effort", "high",
			"--timeout", "30m",
			"--schema-file", schemaPath,
			"--request-id", "req-explicit-1",
			"--resume", "job_prev",
			"--retain-session",
			"--tag", "run=ab21",
			"--tag", "unit=u1",
			"--json",
		}

		submitClient := makeClient()
		a := testApp(t)
		a.clientConnect = fakeConnector(submitClient)
		code, submitStdout, submitStderr := runTestCLI(t, a, append([]string{"submit"}, args...))
		if code != 0 {
			t.Fatalf("submit exit=%d stderr=%q", code, submitStderr)
		}
		if !strings.Contains(submitStderr, "notice: job is queued at position 2 for backend codex (4 of 4 backend slots in use, 8 of 12 daemon slots); it starts when a slot frees.") {
			t.Fatalf("missing queue notice on stderr: %q", submitStderr)
		}
		if strings.Contains(submitStderr, "deprecated alias") {
			t.Fatalf("submit unexpectedly printed deprecation notice: %q", submitStderr)
		}

		if len(submitClient.submitParams) != 1 {
			t.Fatalf("submit calls=%d, want 1", len(submitClient.submitParams))
		}
		gotParams := submitClient.submitParams[0]
		if gotParams.WorkspaceKey != "ws-explicit-1" || gotParams.RequestID != "req-explicit-1" {
			t.Fatalf("identity params=%+v", gotParams)
		}
		spec := gotParams.TaskSpec
		if spec.Backend != "codex" || spec.CWD != filepath.Clean(cwd) || spec.Intent != engine.IntentEdit ||
			spec.InputMode != protocol.InputModeFixed || spec.ResumeJobID != "job_prev" || !spec.RetainSession ||
			spec.Model == nil || *spec.Model != "gpt-5" || spec.Effort == nil || *spec.Effort != "high" ||
			spec.TimeoutMS == nil || *spec.TimeoutMS != 1800000 || spec.Prompt != "inspect this repository\n" ||
			string(spec.OutputSchema) != `{"type":"object"}` || spec.Tags == nil ||
			(*spec.Tags)["run"] != "ab21" || (*spec.Tags)["unit"] != "u1" {
			t.Fatalf("unexpected taskSpec: %+v", spec)
		}

		var rawMap map[string]any
		decodeJSON(t, submitStdout, &rawMap)
		if _, hasReview := rawMap["review"]; hasReview {
			t.Fatalf("receipt must not contain review field: %s", submitStdout)
		}
		var receipt submitReceipt
		decodeJSON(t, submitStdout, &receipt)
		if receipt.RequestID != "req-explicit-1" || receipt.WorkspaceKey != "ws-explicit-1" ||
			receipt.JobID != "job_full_1" || receipt.State != protocol.PublicStateQueued ||
			receipt.Backend != "codex" || receipt.Intent != engine.IntentEdit ||
			!receipt.Deduplicated || receipt.InputMode != protocol.InputModeFixed ||
			receipt.ModelRequested != "gpt-5" || receipt.EffortRequested != "high" ||
			receipt.Timeout == nil || receipt.Timeout.EffectiveMS != 1800000 || receipt.Timeout.Source != engine.TimeoutSourceClient ||
			receipt.Queue == nil || receipt.Queue.Position != 2 || receipt.Queue.BackendLimit != 4 || receipt.Queue.Limit != 12 {
			t.Fatalf("unexpected receipt: %+v", receipt)
		}

		taskClient := makeClient()
		a.clientConnect = fakeConnector(taskClient)
		taskCode, taskStdout, taskStderr := runTestCLI(t, a, append([]string{"task"}, args...))
		if taskCode != 0 {
			t.Fatalf("task exit=%d stderr=%q", taskCode, taskStderr)
		}
		if taskStdout != submitStdout {
			t.Fatalf("task stdout differs from submit stdout:\ntask:   %s\nsubmit: %s", taskStdout, submitStdout)
		}
		wantNotice := `notice: "agentbus task" is a deprecated alias for "agentbus submit"`
		if !strings.Contains(taskStderr, wantNotice) {
			t.Fatalf("task stderr missing deprecation notice %q: %q", wantNotice, taskStderr)
		}
	})

	t.Run("minimal defaults omit optional receipt fields and generate request id", func(t *testing.T) {
		client := newFakeSubmitClient()
		a := testApp(t)
		a.clientConnect = fakeConnector(client)
		var stdoutBuf, stderrBuf bytes.Buffer
		stdinPrompt := "  exact stdin prompt\n\n"
		code := a.run(context.Background(), []string{"submit", "--backend", "codex", "--prompt-file", "-"}, strings.NewReader(stdinPrompt), &stdoutBuf, &stderrBuf)
		stdout, stderr := stdoutBuf.String(), stderrBuf.String()
		if code != 0 || stderr != "" {
			t.Fatalf("minimal submit=(%d,%q,%q)", code, stdout, stderr)
		}
		if client.submitParams[0].TaskSpec.Prompt != stdinPrompt {
			t.Fatalf("stdin prompt=%q, want exact %q", client.submitParams[0].TaskSpec.Prompt, stdinPrompt)
		}
		var rawMap map[string]any
		decodeJSON(t, stdout, &rawMap)
		for _, omitted := range []string{"modelRequested", "effortRequested", "queue", "review"} {
			if _, exists := rawMap[omitted]; exists {
				t.Fatalf("minimal receipt unexpectedly included %q: %s", omitted, stdout)
			}
		}
		var receipt submitReceipt
		decodeJSON(t, stdout, &receipt)
		if !regexp.MustCompile(`^agentbus-[0-9a-f]{32}$`).MatchString(receipt.RequestID) {
			t.Fatalf("generated requestId=%q, want agentbus-<32-lowercase-hex>", receipt.RequestID)
		}
		if !strings.HasPrefix(receipt.WorkspaceKey, "agentbus-v1-") {
			t.Fatalf("derived workspaceKey=%q, want agentbus-v1- prefix", receipt.WorkspaceKey)
		}
		if receipt.Intent != engine.IntentInspect || receipt.InputMode != protocol.InputModeSteerable {
			t.Fatalf("defaults=%+v", receipt)
		}
		if client.submitParams[0].TaskSpec.TimeoutMS != nil {
			t.Fatalf("default timeoutMs=%v, want nil", *client.submitParams[0].TaskSpec.TimeoutMS)
		}
	})
}

func TestSubmitFlagValidationPreConnect(t *testing.T) {
	promptPath := writeTempSubmitFile(t, "prompt.txt", "hello")
	base := func(extra ...string) []string {
		return append([]string{"submit", "--backend", "codex", "--prompt-file", promptPath}, extra...)
	}

	cases := []struct {
		name        string
		args        []string
		wantSubstrs []string
	}{
		{name: "missing backend", args: []string{"submit", "--prompt-file", promptPath}, wantSubstrs: []string{"--backend"}},
		{name: "missing prompt-file", args: []string{"submit", "--backend", "codex"}, wantSubstrs: []string{"--prompt-file"}},
		{name: "positional arg", args: base("extra"), wantSubstrs: []string{"positional"}},
		{name: "duplicate singleton backend", args: base("--backend", "claude"), wantSubstrs: []string{"--backend", "more than once"}},
		{name: "empty intent", args: base("--intent", ""), wantSubstrs: []string{"--intent"}},
		{name: "empty request-id", args: base("--request-id", ""), wantSubstrs: []string{"--request-id"}},
		{name: "relative cwd", args: base("--cwd", "relative/dir"), wantSubstrs: []string{"--cwd", "absolute"}},
		{name: "invalid intent", args: base("--intent", "deploy"), wantSubstrs: []string{"--intent"}},
		{name: "tag missing equals", args: base("--tag", "novalue"), wantSubstrs: []string{"--tag"}},
		{name: "tag empty key", args: base("--tag", "=val"), wantSubstrs: []string{"--tag"}},
		{name: "bare timeout divisible by 60", args: base("--timeout", "2400"), wantSubstrs: []string{"2400s", "40m"}},
		{name: "bare timeout not divisible by 60", args: base("--timeout", "90"), wantSubstrs: []string{"90s"}},
		{name: "negative timeout", args: base("--timeout", "-5s"), wantSubstrs: []string{"non-negative"}},
		{name: "sub-nanosecond timeout", args: base("--timeout", "0.0000000001ns"), wantSubstrs: []string{"whole number of milliseconds"}},
		{name: "timeout above 4h", args: base("--timeout", "4h1ms"), wantSubstrs: []string{"at most"}},
		{name: "malformed timeout", args: base("--timeout", "soon"), wantSubstrs: []string{"invalid --timeout"}},
		{name: "workspace-key unicode NBSP", args: base("--workspace-key", "ws\u00a0key"), wantSubstrs: []string{"workspaceKey"}},
		{name: "workspace-key over 256 bytes", args: base("--workspace-key", strings.Repeat("a", 257)), wantSubstrs: []string{"workspaceKey"}},
		{name: "request-id C1 control char", args: base("--request-id", "req\u0085id"), wantSubstrs: []string{"requestId"}},
		{name: "request-id invalid utf8", args: base("--request-id", "req\xffid"), wantSubstrs: []string{"requestId"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := testApp(t)
			a.clientConnect = func(context.Context, agentclient.Options) (protocolClient, error) {
				t.Fatalf("case %q attempted to connect to daemon", tc.name)
				return nil, nil
			}
			code, stdout, stderr := runTestCLI(t, a, tc.args)
			if code != 2 || stdout != "" {
				t.Fatalf("case %q got=(%d, stdout=%q, stderr=%q), want exit 2 and empty stdout", tc.name, code, stdout, stderr)
			}
			for _, want := range tc.wantSubstrs {
				if !strings.Contains(stderr, want) {
					t.Fatalf("case %q stderr=%q, want substring %q", tc.name, stderr, want)
				}
			}
		})
	}

	t.Run("valid timeout values including unlimited 0 and 0s", func(t *testing.T) {
		for _, tc := range []struct {
			raw    string
			wantMS int64
		}{
			{raw: "0", wantMS: 0},
			{raw: "0s", wantMS: 0},
			{raw: "500us500us", wantMS: 1},
			{raw: "4h", wantMS: (4 * time.Hour).Milliseconds()},
		} {
			client := newFakeSubmitClient()
			a := testApp(t)
			a.clientConnect = fakeConnector(client)
			code, _, stderr := runTestCLI(t, a, base("--timeout", tc.raw))
			if code != 0 || stderr != "" {
				t.Fatalf("timeout %q got=(%d,%q)", tc.raw, code, stderr)
			}
			got := client.submitParams[0].TaskSpec.TimeoutMS
			if got == nil || *got != tc.wantMS {
				t.Fatalf("timeout %q sent %v, want %d", tc.raw, got, tc.wantMS)
			}
		}
	})
}

func TestSubmitWorkspaceKeyDerivation(t *testing.T) {
	baseDir := t.TempDir()
	realDir := filepath.Join(baseDir, "real-workspace")
	if err := os.MkdirAll(realDir, 0o700); err != nil {
		t.Fatal(err)
	}
	linkDir := filepath.Join(baseDir, "link-workspace")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatal(err)
	}
	canonicalReal, err := filepath.EvalSymlinks(realDir)
	if err != nil {
		t.Fatal(err)
	}

	expectedKey := func(path string) string {
		sum := sha256.Sum256([]byte(filepath.Clean(path)))
		return "agentbus-v1-" + hex.EncodeToString(sum[:])
	}

	promptPath := writeTempSubmitFile(t, "prompt.txt", "hello")
	for _, tc := range []struct {
		name    string
		cwd     string
		wantKey string
	}{
		{name: "symlink existing dir", cwd: linkDir, wantKey: expectedKey(canonicalReal)},
		{name: "symlink with nonexistent leaf", cwd: filepath.Join(linkDir, "missing", "leaf"), wantKey: expectedKey(filepath.Join(canonicalReal, "missing", "leaf"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newFakeSubmitClient()
			a := testApp(t)
			a.clientConnect = fakeConnector(client)
			code, stdout, stderr := runTestCLI(t, a, []string{"submit", "--backend", "codex", "--prompt-file", promptPath, "--cwd", tc.cwd})
			if code != 0 || stderr != "" {
				t.Fatalf("got=(%d,%q,%q)", code, stdout, stderr)
			}
			var receipt submitReceipt
			decodeJSON(t, stdout, &receipt)
			if receipt.WorkspaceKey != tc.wantKey || client.submitParams[0].WorkspaceKey != tc.wantKey {
				t.Fatalf("workspaceKey receipt=%q params=%q, want %q", receipt.WorkspaceKey, client.submitParams[0].WorkspaceKey, tc.wantKey)
			}
		})
	}
}

func TestSubmitPreConnectInputRejection(t *testing.T) {
	validPrompt := writeTempSubmitFile(t, "prompt.txt", "hello")
	emptyPrompt := writeTempSubmitFile(t, "empty.txt", "")
	whitespaceSchema := writeTempSubmitFile(t, "ws-schema.json", "   \n\t ")
	malformedSchema := writeTempSubmitFile(t, "bad-schema.json", `{"type":`)
	oversizedPrompt := writeTempSubmitFile(t, "huge.txt", strings.Repeat("a", submitMaxFrameBytes))

	cases := []struct {
		name       string
		args       []string
		stdin      io.Reader
		wantSubstr string
	}{
		{
			name:       "missing prompt file",
			args:       []string{"submit", "--backend", "codex", "--prompt-file", filepath.Join(t.TempDir(), "missing.txt")},
			wantSubstr: "--prompt-file",
		},
		{
			name:       "empty prompt file",
			args:       []string{"submit", "--backend", "codex", "--prompt-file", emptyPrompt},
			wantSubstr: "empty",
		},
		{
			name:       "empty stdin prompt",
			args:       []string{"submit", "--backend", "codex", "--prompt-file", "-"},
			stdin:      strings.NewReader(""),
			wantSubstr: "empty",
		},
		{
			name:       "missing schema file",
			args:       []string{"submit", "--backend", "codex", "--prompt-file", validPrompt, "--schema-file", filepath.Join(t.TempDir(), "missing.json")},
			wantSubstr: "--schema-file",
		},
		{
			name:       "whitespace-only schema file",
			args:       []string{"submit", "--backend", "codex", "--prompt-file", validPrompt, "--schema-file", whitespaceSchema},
			wantSubstr: "empty",
		},
		{
			name:       "malformed json schema file",
			args:       []string{"submit", "--backend", "codex", "--prompt-file", validPrompt, "--schema-file", malformedSchema},
			wantSubstr: "valid JSON",
		},
		{
			name:       "frame exceeds 4 MiB limit",
			args:       []string{"submit", "--backend", "codex", "--prompt-file", oversizedPrompt},
			wantSubstr: "exceeds daemon limit",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := testApp(t)
			a.clientConnect = func(context.Context, agentclient.Options) (protocolClient, error) {
				t.Fatalf("case %q attempted to connect to daemon", tc.name)
				return nil, nil
			}
			stdin := tc.stdin
			if stdin == nil {
				stdin = strings.NewReader("")
			}
			var stdout, stderr bytes.Buffer
			code := a.run(context.Background(), tc.args, stdin, &stdout, &stderr)
			if code != 1 || stdout.Len() != 0 || !strings.Contains(stderr.String(), tc.wantSubstr) {
				t.Fatalf("case %q got=(%d, stdout=%q, stderr=%q), want exit 1 containing %q", tc.name, code, stdout.String(), stderr.String(), tc.wantSubstr)
			}
		})
	}

	t.Run("canceled context interrupts blocking stdin read", func(t *testing.T) {
		pr, pw := io.Pipe()
		defer pw.Close()
		defer pr.Close()

		a := testApp(t)
		a.clientConnect = func(context.Context, agentclient.Options) (protocolClient, error) {
			t.Fatal("canceled stdin read attempted to connect to daemon")
			return nil, nil
		}

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan int, 1)
		var stdout, stderr bytes.Buffer
		go func() {
			done <- a.run(ctx, []string{"submit", "--backend", "codex", "--prompt-file", "-", "--request-id", "req-cancel"}, pr, &stdout, &stderr)
		}()

		time.Sleep(20 * time.Millisecond)
		cancel()

		select {
		case code := <-done:
			if code != 1 || stdout.Len() != 0 || !strings.Contains(stderr.String(), "requestId=req-cancel") {
				t.Fatalf("canceled stdin=(%d, stdout=%q, stderr=%q), want exit 1 with requestId", code, stdout.String(), stderr.String())
			}
		case <-time.After(2 * time.Second):
			t.Fatal("blocking stdin read did not return after context cancellation")
		}
	})
}

func TestSubmitBackendAndClientCapabilityErrors(t *testing.T) {
	promptPath := writeTempSubmitFile(t, "prompt.txt", "hello")

	t.Run("unknown backend rejected with sorted backend list and requestId", func(t *testing.T) {
		client := newFakeSubmitClient()
		client.hello.BackendMetadata = []agentclient.BackendInfo{
			{Name: "cursor"},
			{Name: "agy"},
			{Name: "codex"},
		}
		a := testApp(t)
		a.clientConnect = fakeConnector(client)
		code, stdout, stderr := runTestCLI(t, a, []string{"submit", "--backend", "unknown", "--prompt-file", promptPath, "--request-id", "req-bad-backend"})
		if code != 1 || stdout != "" || !client.closed || len(client.submitParams) != 0 {
			t.Fatalf("unknown backend=(%d,%q,%q) closed=%t submits=%d", code, stdout, stderr, client.closed, len(client.submitParams))
		}
		for _, want := range []string{"requestId=req-bad-backend", `unknown backend "unknown"`, "available backends: agy, codex, cursor"} {
			if !strings.Contains(stderr, want) {
				t.Fatalf("stderr=%q missing %q", stderr, want)
			}
		}
	})

	t.Run("client without HelloResult fails cleanly with requestId", func(t *testing.T) {
		a := testApp(t)
		a.clientConnect = fakeConnector(&fakeProtocolClient{})
		code, stdout, stderr := runTestCLI(t, a, []string{"submit", "--backend", "codex", "--prompt-file", promptPath, "--request-id", "req-no-hello"})
		if code != 1 || stdout != "" || !strings.Contains(stderr, "requestId=req-no-hello") {
			t.Fatalf("missing HelloResult=(%d,%q,%q)", code, stdout, stderr)
		}
	})
}

func TestSubmitErrorExitCodesAndDiagnostics(t *testing.T) {
	promptPath := writeTempSubmitFile(t, "prompt.txt", "hello")

	t.Run("startup error exits 11 with requestId", func(t *testing.T) {
		a := testApp(t)
		a.clientConnect = func(context.Context, agentclient.Options) (protocolClient, error) {
			return nil, &daemonlaunch.StartupError{Kind: daemonlaunch.ErrReadinessEOF}
		}
		code, stdout, stderr := runTestCLI(t, a, []string{"submit", "--backend", "codex", "--prompt-file", promptPath, "--request-id", "req-startup"})
		if code != cliExitDaemonStartupFailure || stdout != "" || !strings.Contains(stderr, "requestId=req-startup") {
			t.Fatalf("startup error=(%d,%q,%q), want exit 11 with requestId", code, stdout, stderr)
		}
	})

	t.Run("queue_full exits 19 with requestId", func(t *testing.T) {
		client := newFakeSubmitClient()
		client.submitErr = &protocol.RPCError{Object: *protocol.NewError(protocol.ErrorQueueFull, "queue is full", protocol.ErrorData{})}
		a := testApp(t)
		a.clientConnect = fakeConnector(client)
		code, stdout, stderr := runTestCLI(t, a, []string{"submit", "--backend", "codex", "--prompt-file", promptPath, "--request-id", "req-qfull"})
		if code != cliExitQueueFull || stdout != "" || !strings.Contains(stderr, "requestId=req-qfull") || !strings.Contains(stderr, "code=queue_full") {
			t.Fatalf("queue_full=(%d,%q,%q), want exit 19 with requestId", code, stdout, stderr)
		}
	})

	t.Run("protocol version mismatch preserves wrapper diagnostics with requestId and exits 1", func(t *testing.T) {
		a := testApp(t)
		a.clientConnect = func(context.Context, agentclient.Options) (protocolClient, error) {
			return nil, &agentclient.ProtocolVersionMismatchError{
				Expected: protocol.Version,
				Received: protocol.Version + 1,
				Cause: &protocol.RPCError{
					Object: *protocol.NewError(protocol.ErrorVersionMismatch, "protocol version mismatch", protocol.ErrorData{
						ServerProtocolVersion: protocol.Version + 1,
						ClientRelease:         "v1.0.0",
						DaemonRelease:         "v2.0.0",
						DaemonExecutable:      "/usr/local/bin/agentbus",
					}),
				},
			}
		}
		code, stdout, stderr := runTestCLI(t, a, []string{"submit", "--backend", "codex", "--prompt-file", promptPath, "--request-id", "req-ver"})
		if code != 1 || stdout != "" {
			t.Fatalf("version mismatch=(%d,%q,%q), want exit 1 and empty stdout", code, stdout, stderr)
		}
		for _, want := range []string{
			"requestId=req-ver",
			fmt.Sprintf("expected %d received %d", protocol.Version, protocol.Version+1),
			"client release v1.0.0",
			"daemon release v2.0.0",
			"daemon executable /usr/local/bin/agentbus",
		} {
			if !strings.Contains(stderr, want) {
				t.Fatalf("version mismatch stderr=%q, want substring %q", stderr, want)
			}
		}
	})

	t.Run("RPC error with JobID labels relatedJobId and exits 1", func(t *testing.T) {
		client := newFakeSubmitClient()
		client.submitErr = &protocol.RPCError{Object: *protocol.NewError(protocol.ErrorInvalidTaskSpec, "request conflict", protocol.ErrorData{JobID: "job_existing"})}
		a := testApp(t)
		a.clientConnect = fakeConnector(client)
		code, stdout, stderr := runTestCLI(t, a, []string{"submit", "--backend", "codex", "--prompt-file", promptPath, "--request-id", "req-conflict"})
		if code != 1 || stdout != "" || !strings.Contains(stderr, "requestId=req-conflict") || !strings.Contains(stderr, "relatedJobId=job_existing") {
			t.Fatalf("conflict=(%d,%q,%q), want exit 1 with requestId and relatedJobId", code, stdout, stderr)
		}
	})

	t.Run("transport error exits 1 with requestId and never retries", func(t *testing.T) {
		client := newFakeSubmitClient()
		client.submitErr = errors.New("connection reset by peer")
		a := testApp(t)
		a.clientConnect = fakeConnector(client)
		code, stdout, stderr := runTestCLI(t, a, []string{"submit", "--backend", "codex", "--prompt-file", promptPath, "--request-id", "req-transport"})
		if code != 1 || stdout != "" || len(client.submitParams) != 1 || !strings.Contains(stderr, "requestId=req-transport") || !strings.Contains(stderr, "connection reset by peer") {
			t.Fatalf("transport=(%d,%q,%q) calls=%d", code, stdout, stderr, len(client.submitParams))
		}
	})

	t.Run("receipt write failure reports both requestId and jobId", func(t *testing.T) {
		client := newFakeSubmitClient()
		client.submitResult.JobID = "job_admitted_99"
		a := testApp(t)
		a.clientConnect = fakeConnector(client)
		var stderr bytes.Buffer
		code := a.run(context.Background(), []string{"submit", "--backend", "codex", "--prompt-file", promptPath, "--request-id", "req-write-fail"}, strings.NewReader(""), failingWriter{}, &stderr)
		if code != 1 || !strings.Contains(stderr.String(), "requestId=req-write-fail") || !strings.Contains(stderr.String(), "jobId=job_admitted_99") {
			t.Fatalf("receipt write fail=(%d,%q), want exit 1 with requestId and jobId", code, stderr.String())
		}
	})
}

type daemonTestBackend struct {
	name   string
	result string
}

func (b daemonTestBackend) Name() string { return b.name }

func (b daemonTestBackend) Preflight(context.Context) (engine.Health, error) {
	return engine.Health{Backend: b.name}, nil
}

func (b daemonTestBackend) Start(context.Context, engine.SessionOpts) (engine.Session, error) {
	return daemonTestSession{result: b.result}, nil
}

func (b daemonTestBackend) Resume(context.Context, string, engine.SessionOpts) (engine.Session, error) {
	return daemonTestSession{result: b.result}, nil
}

type daemonTestSession struct {
	result string
}

func (daemonTestSession) ID() string { return "daemon-test-session" }

func (s daemonTestSession) Turn(_ context.Context, _ engine.TurnInput) (<-chan engine.Event, error) {
	ch := make(chan engine.Event, 2)
	ch <- engine.Event{Type: engine.EventResultMessage, Text: s.result}
	ch <- engine.Event{Type: engine.EventTurnFinal, TurnFinal: &engine.TurnFinalObservation{ReturnCodeKnown: true, ReturnCode: 0}}
	close(ch)
	return ch, nil
}

func (daemonTestSession) Interrupt(context.Context) error { return nil }

func TestSubmitIntegrationRealDaemon(t *testing.T) {
	stateRoot, err := os.MkdirTemp(os.TempDir(), "ab-submit-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(stateRoot) })

	serveCtx, stopDaemon := context.WithCancel(context.Background())
	readyCh := make(chan struct{})
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- agentbusserve.Serve(serveCtx, agentbusserve.Config{
			Release:   "test",
			StateRoot: stateRoot,
			Backends:  []engine.Backend{daemonTestBackend{name: "codex", result: "real daemon ok"}},
			ReadyHook: func(service.ServeReadyInfo) error {
				close(readyCh)
				return nil
			},
		})
	}()

	select {
	case <-readyCh:
	case err := <-serveErrCh:
		t.Fatalf("daemon exited before ready: %v", err)
	case <-time.After(5 * time.Second):
		stopDaemon()
		t.Fatal("timed out waiting for test daemon readiness")
	}

	t.Cleanup(func() {
		stopDaemon()
		select {
		case err := <-serveErrCh:
			if err != nil {
				t.Errorf("daemon shutdown error: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("timed out waiting for test daemon shutdown")
		}
	})

	t.Setenv("AGENTBUS_NO_AUTOSTART", "1")
	a := &app{version: "test", stateRoot: stateRoot, lineageEnv: emptySubmitLineageEnv()}
	promptPath := writeTempSubmitFile(t, "prompt.txt", "run real daemon check")
	cwd := t.TempDir()

	t.Run("submit replay deduplication status and result", func(t *testing.T) {
		args := []string{
			"submit",
			"--backend", "codex",
			"--prompt-file", promptPath,
			"--cwd", cwd,
			"--request-id", "req-daemon-1",
			"--tag", "run=integration",
		}
		code, stdout, stderr := runTestCLI(t, a, args)
		if code != 0 || stderr != "" {
			t.Fatalf("first submit=(%d,%q,%q)", code, stdout, stderr)
		}
		var first submitReceipt
		decodeJSON(t, stdout, &first)
		if first.JobID == "" || first.Deduplicated || first.RequestID != "req-daemon-1" || !strings.HasPrefix(first.WorkspaceKey, "agentbus-v1-") || first.Timeout == nil {
			t.Fatalf("first receipt=%+v", first)
		}

		replayCode, replayStdout, replayStderr := runTestCLI(t, a, args)
		if replayCode != 0 || replayStderr != "" {
			t.Fatalf("replay submit=(%d,%q,%q)", replayCode, replayStdout, replayStderr)
		}
		var replay submitReceipt
		decodeJSON(t, replayStdout, &replay)
		if !replay.Deduplicated || replay.JobID != first.JobID || replay.WorkspaceKey != first.WorkspaceKey {
			t.Fatalf("replay receipt=%+v, want deduplicated match for %s", replay, first.JobID)
		}

		resCode, resStdout, resStderr := runTestCLI(t, a, []string{"result", first.JobID, "--wait", "--wait-timeout", "5s"})
		if resCode != 0 || resStderr != "" || resStdout != "real daemon ok" {
			t.Fatalf("result=(%d,%q,%q), want completed result", resCode, resStdout, resStderr)
		}

		statusCode, statusStdout, statusStderr := runTestCLI(t, a, []string{"status", first.JobID, "--json"})
		if statusCode != 0 || statusStderr != "" {
			t.Fatalf("status=(%d,%q,%q)", statusCode, statusStdout, statusStderr)
		}
		var record agentclient.JobGetResult
		decodeJSON(t, statusStdout, &record)
		if record.JobID != first.JobID || record.State != protocol.PublicStateCompleted || record.Tags["run"] != "integration" {
			t.Fatalf("status record=%+v", record)
		}
	})

	t.Run("missing resume target returns exit 1 against real daemon", func(t *testing.T) {
		code, stdout, stderr := runTestCLI(t, a, []string{
			"submit",
			"--backend", "codex",
			"--prompt-file", promptPath,
			"--cwd", cwd,
			"--request-id", "req-missing-resume",
			"--resume", "job_doesnotexist",
		})
		if code != 1 || stdout != "" {
			t.Fatalf("missing resume=(%d,%q,%q), want exit 1 (not 10)", code, stdout, stderr)
		}
		if !strings.Contains(stderr, "requestId=req-missing-resume") || !strings.Contains(stderr, "relatedJobId=job_doesnotexist") || !strings.Contains(stderr, "invalid_task_spec") {
			t.Fatalf("missing resume stderr=%q, want requestId, relatedJobId, and invalid_task_spec", stderr)
		}
	})

	t.Run("nested lineage via env, status filters and tree, and lineage.jsonl", func(t *testing.T) {
		t.Setenv("HOME", t.TempDir())
		for _, key := range []string{
			"AGENTBUS_JOB_ID",
			"AGENTBUS_PARENT_JOB_ID",
			"AGENTBUS_ORIGIN_HARNESS",
			"AGENTBUS_ORIGIN_SESSION_ID",
			"CLAUDE_CODE_SESSION_ID",
			"CODEX_THREAD_ID",
			"ANTIGRAVITY_ROOT_CONVERSATION_ID",
			"ANTIGRAVITY_CONVERSATION_ID",
		} {
			t.Setenv(key, "")
		}

		// Use default lineage detection against the real daemon.
		liveApp := &app{version: "test", stateRoot: stateRoot}
		t.Setenv("CLAUDE_CODE_SESSION_ID", "sess-live-1")

		topCode, topOut, topErr := runTestCLI(t, liveApp, []string{
			"submit",
			"--backend", "codex",
			"--prompt-file", promptPath,
			"--cwd", cwd,
			"--request-id", "req-lineage-top",
		})
		if topCode != 0 || topErr != "" {
			t.Fatalf("top submit=(%d,%q,%q)", topCode, topOut, topErr)
		}
		var topReceipt submitReceipt
		decodeJSON(t, topOut, &topReceipt)
		if topReceipt.JobID == "" || topReceipt.ParentJobID != "" || topReceipt.RootJobID != topReceipt.JobID ||
			topReceipt.Origin == nil || topReceipt.Origin.Harness != "claude-code" || topReceipt.Origin.SessionID != "sess-live-1" {
			t.Fatalf("top receipt=%+v", topReceipt)
		}

		resCode, _, resErr := runTestCLI(t, liveApp, []string{"result", topReceipt.JobID, "--wait", "--wait-timeout", "5s"})
		if resCode != 0 || resErr != "" {
			t.Fatalf("top result=(%d,%q)", resCode, resErr)
		}

		// Nested child inherits parentJobId and origin from AGENTBUS_* env vars.
		t.Setenv("CLAUDE_CODE_SESSION_ID", "")
		t.Setenv("AGENTBUS_JOB_ID", topReceipt.JobID)
		t.Setenv("AGENTBUS_ORIGIN_HARNESS", "claude-code")
		t.Setenv("AGENTBUS_ORIGIN_SESSION_ID", "sess-live-1")

		childCode, childOut, childErr := runTestCLI(t, liveApp, []string{
			"submit",
			"--backend", "codex",
			"--prompt-file", promptPath,
			"--cwd", cwd,
			"--request-id", "req-lineage-child",
		})
		if childCode != 0 || childErr != "" {
			t.Fatalf("child submit=(%d,%q,%q)", childCode, childOut, childErr)
		}
		var childReceipt submitReceipt
		decodeJSON(t, childOut, &childReceipt)
		if childReceipt.JobID == "" || childReceipt.ParentJobID != topReceipt.JobID || childReceipt.RootJobID != topReceipt.JobID ||
			childReceipt.Origin == nil || childReceipt.Origin.Harness != "claude-code" || childReceipt.Origin.SessionID != "sess-live-1" {
			t.Fatalf("child receipt=%+v", childReceipt)
		}

		resCode, _, resErr = runTestCLI(t, liveApp, []string{"result", childReceipt.JobID, "--wait", "--wait-timeout", "5s"})
		if resCode != 0 || resErr != "" {
			t.Fatalf("child result=(%d,%q)", resCode, resErr)
		}

		// Query by --root-job and --origin-session.
		rootCode, rootOut, rootErr := runTestCLI(t, liveApp, []string{"status", "--root-job", topReceipt.JobID, "--json"})
		if rootCode != 0 || rootErr != "" {
			t.Fatalf("status --root-job=(%d,%q,%q)", rootCode, rootOut, rootErr)
		}
		var byRoot agentclient.JobListResult
		decodeJSON(t, rootOut, &byRoot)
		if len(byRoot.Jobs) != 2 {
			t.Fatalf("status --root-job returned %d jobs, want 2: %+v", len(byRoot.Jobs), byRoot.Jobs)
		}

		origCode, origOut, origErr := runTestCLI(t, liveApp, []string{"status", "--origin-session", "sess-live-1", "--json"})
		if origCode != 0 || origErr != "" {
			t.Fatalf("status --origin-session=(%d,%q,%q)", origCode, origOut, origErr)
		}
		var byOrigin agentclient.JobListResult
		decodeJSON(t, origOut, &byOrigin)
		if len(byOrigin.Jobs) != 2 {
			t.Fatalf("status --origin-session returned %d jobs, want 2: %+v", len(byOrigin.Jobs), byOrigin.Jobs)
		}

		// Render tree from child job ID.
		treeCode, treeOut, treeErr := runTestCLI(t, liveApp, []string{"status", childReceipt.JobID, "--tree"})
		if treeCode != 0 || treeErr != "" {
			t.Fatalf("status <child> --tree=(%d,%q,%q)", treeCode, treeOut, treeErr)
		}
		wantTree := fmt.Sprintf("%s backend=codex state=completed origin=claude-code:sess-live-1\n`-- %s backend=codex state=completed\n", topReceipt.JobID, childReceipt.JobID)
		if treeOut != wantTree {
			t.Fatalf("tree output:\n%s\nwant:\n%s", treeOut, wantTree)
		}

		// Verify <stateRoot>/lineage.jsonl entries for both jobs.
		lineagePath := filepath.Join(stateRoot, "lineage.jsonl")
		info, err := os.Stat(lineagePath)
		if err != nil {
			t.Fatalf("stat lineage.jsonl: %v", err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("lineage.jsonl mode=%o, want 0600", info.Mode().Perm())
		}
		rawLineage, err := os.ReadFile(lineagePath)
		if err != nil {
			t.Fatalf("read lineage.jsonl: %v", err)
		}
		type lineageEntry struct {
			Event             string              `json:"event"`
			JobID             string              `json:"jobId"`
			ParentJobID       string              `json:"parentJobId"`
			RootJobID         string              `json:"rootJobId"`
			Origin            *protocol.JobOrigin `json:"origin"`
			ProviderSessionID string              `json:"providerSessionId"`
		}
		seen := make(map[string]map[string]lineageEntry)
		for _, line := range strings.Split(strings.TrimSpace(string(rawLineage)), "\n") {
			if line == "" {
				continue
			}
			var entry lineageEntry
			if err := json.Unmarshal([]byte(line), &entry); err != nil {
				t.Fatalf("decode lineage.jsonl line %q: %v", line, err)
			}
			if seen[entry.JobID] == nil {
				seen[entry.JobID] = make(map[string]lineageEntry)
			}
			seen[entry.JobID][entry.Event] = entry
		}
		for _, jobID := range []string{topReceipt.JobID, childReceipt.JobID} {
			events := seen[jobID]
			if _, ok := events["started"]; !ok {
				t.Fatalf("lineage.jsonl missing started event for %s:\n%s", jobID, string(rawLineage))
			}
			term, ok := events["terminal"]
			if !ok {
				t.Fatalf("lineage.jsonl missing terminal event for %s:\n%s", jobID, string(rawLineage))
			}
			if term.RootJobID != topReceipt.JobID || term.Origin == nil || term.Origin.Harness != "claude-code" || term.Origin.SessionID != "sess-live-1" {
				t.Fatalf("terminal lineage entry for %s = %+v", jobID, term)
			}
		}
		if seen[childReceipt.JobID]["terminal"].ParentJobID != topReceipt.JobID {
			t.Fatalf("child terminal lineage parentJobId=%q, want %q", seen[childReceipt.JobID]["terminal"].ParentJobID, topReceipt.JobID)
		}
	})
}

func TestSubmitLineageDetectionAndOverrides(t *testing.T) {
	promptPath := writeTempSubmitFile(t, "prompt.txt", "lineage test prompt")

	mapEnv := func(vars map[string]string) *submitLineageEnv {
		return &submitLineageEnv{
			getenv: func(key string) string { return vars[key] },
			getppid: func() int {
				return 0
			},
			readFile:  func(string) ([]byte, error) { return nil, os.ErrNotExist },
			parentPID: func(int) (int, error) { return 0, os.ErrNotExist },
		}
	}

	t.Run("precedence from explicit flags down to harness env vars", func(t *testing.T) {
		cases := []struct {
			name       string
			extraArgs  []string
			env        map[string]string
			wantParent string
			wantOrigin *protocol.JobOrigin
		}{
			{
				name:      "explicit flags override AGENTBUS_* and harness env",
				extraArgs: []string{"--parent-job", "job_flag", "--origin-harness", "custom", "--origin-session", "flag-sess"},
				env: map[string]string{
					"AGENTBUS_JOB_ID":            "job_env",
					"AGENTBUS_ORIGIN_HARNESS":    "codex",
					"AGENTBUS_ORIGIN_SESSION_ID": "env-sess",
					"CLAUDE_CODE_SESSION_ID":     "claude-sess",
				},
				wantParent: "job_flag",
				wantOrigin: &protocol.JobOrigin{Harness: "custom", SessionID: "flag-sess"},
			},
			{
				name: "AGENTBUS_JOB_ID and AGENTBUS_ORIGIN_* override harness env",
				env: map[string]string{
					"AGENTBUS_JOB_ID":                  "  job_env_parent  ",
					"AGENTBUS_ORIGIN_HARNESS":          "agy",
					"AGENTBUS_ORIGIN_SESSION_ID":       "agy-inherited",
					"CLAUDE_CODE_SESSION_ID":           "claude-sess",
					"CODEX_THREAD_ID":                  "codex-thr",
					"ANTIGRAVITY_ROOT_CONVERSATION_ID": "agy-root",
				},
				wantParent: "job_env_parent",
				wantOrigin: &protocol.JobOrigin{Harness: "agy", SessionID: "agy-inherited"},
			},
			{
				name: "CLAUDE_CODE_SESSION_ID beats CODEX and ANTIGRAVITY",
				env: map[string]string{
					"CLAUDE_CODE_SESSION_ID":           "claude-1",
					"CODEX_THREAD_ID":                  "codex-1",
					"ANTIGRAVITY_ROOT_CONVERSATION_ID": "agy-root-1",
				},
				wantOrigin: &protocol.JobOrigin{Harness: "claude-code", SessionID: "claude-1"},
			},
			{
				name: "CODEX_THREAD_ID beats ANTIGRAVITY",
				env: map[string]string{
					"CODEX_THREAD_ID":                  "codex-1",
					"ANTIGRAVITY_ROOT_CONVERSATION_ID": "agy-root-1",
					"ANTIGRAVITY_CONVERSATION_ID":      "agy-conv-1",
				},
				wantOrigin: &protocol.JobOrigin{Harness: "codex", SessionID: "codex-1"},
			},
			{
				name: "ANTIGRAVITY_ROOT_CONVERSATION_ID beats ANTIGRAVITY_CONVERSATION_ID",
				env: map[string]string{
					"ANTIGRAVITY_ROOT_CONVERSATION_ID": "agy-root-1",
					"ANTIGRAVITY_CONVERSATION_ID":      "agy-conv-1",
				},
				wantOrigin: &protocol.JobOrigin{Harness: "agy", SessionID: "agy-root-1"},
			},
			{
				name: "ANTIGRAVITY_CONVERSATION_ID fallback",
				env: map[string]string{
					"ANTIGRAVITY_CONVERSATION_ID": "agy-conv-1",
				},
				wantOrigin: &protocol.JobOrigin{Harness: "agy", SessionID: "agy-conv-1"},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				client := newFakeSubmitClient()
				client.submitResult.ParentJobID = tc.wantParent
				client.submitResult.RootJobID = "job_root_echo"
				client.submitResult.Origin = tc.wantOrigin

				a := testApp(t)
				a.lineageEnv = mapEnv(tc.env)
				a.clientConnect = fakeConnector(client)

				args := append([]string{"submit", "--backend", "codex", "--prompt-file", promptPath}, tc.extraArgs...)
				code, stdout, stderr := runTestCLI(t, a, args)
				if code != 0 || stderr != "" {
					t.Fatalf("submit=(%d,%q,%q)", code, stdout, stderr)
				}
				spec := client.submitParams[0].TaskSpec
				if spec.ParentJobID != tc.wantParent {
					t.Fatalf("TaskSpec.ParentJobID=%q, want %q", spec.ParentJobID, tc.wantParent)
				}
				if tc.wantOrigin == nil {
					if spec.Origin != nil {
						t.Fatalf("TaskSpec.Origin=%+v, want nil", spec.Origin)
					}
				} else if spec.Origin == nil || *spec.Origin != *tc.wantOrigin {
					t.Fatalf("TaskSpec.Origin=%+v, want %+v", spec.Origin, tc.wantOrigin)
				}

				var receipt submitReceipt
				decodeJSON(t, stdout, &receipt)
				if receipt.ParentJobID != tc.wantParent || receipt.RootJobID != "job_root_echo" ||
					(tc.wantOrigin != nil && (receipt.Origin == nil || *receipt.Origin != *tc.wantOrigin)) {
					t.Fatalf("receipt=%+v", receipt)
				}
			})
		}
	})

	t.Run("claude ancestor session file fallback respects malformed files and depth 8 bound", func(t *testing.T) {
		parents := map[int]int{
			100: 99,
			99:  98,
			98:  97,
			97:  96,
			96:  95,
			95:  94,
			94:  93,
			93:  92, // depth 8 (9th node), beyond max depth 8
		}
		files := map[string][]byte{
			"/fakehome/.claude/sessions/100.json": []byte(`not-json`),
			"/fakehome/.claude/sessions/99.json":  []byte(`["array"]`),
			"/fakehome/.claude/sessions/98.json":  []byte(`{"sessionId": 123}`),
			"/fakehome/.claude/sessions/97.json":  []byte(`{"sessionId": "   "}`),
			"/fakehome/.claude/sessions/96.json":  []byte(`{"sessionId": "claude-ancestor-5"}`),
		}
		env := &submitLineageEnv{
			getenv: func(k string) string {
				if k == "HOME" {
					return "/fakehome"
				}
				return ""
			},
			getppid: func() int { return 100 },
			readFile: func(path string) ([]byte, error) {
				if data, ok := files[path]; ok {
					return data, nil
				}
				return nil, os.ErrNotExist
			},
			parentPID: func(pid int) (int, error) {
				if next, ok := parents[pid]; ok {
					return next, nil
				}
				return 1, nil
			},
		}

		client := newFakeSubmitClient()
		a := testApp(t)
		a.lineageEnv = env
		a.clientConnect = fakeConnector(client)
		code, _, stderr := runTestCLI(t, a, []string{"submit", "--backend", "codex", "--prompt-file", promptPath})
		if code != 0 || stderr != "" {
			t.Fatalf("claude ancestor submit=(%d,%q)", code, stderr)
		}
		got := client.submitParams[0].TaskSpec.Origin
		if got == nil || got.Harness != "claude-code" || got.SessionID != "claude-ancestor-5" {
			t.Fatalf("ancestor origin=%+v, want claude-code:claude-ancestor-5", got)
		}

		// Move valid session beyond depth 8 (at pid 92, which is depth 8 / 9th PID) -> must not be detected.
		delete(files, "/fakehome/.claude/sessions/96.json")
		files["/fakehome/.claude/sessions/92.json"] = []byte(`{"sessionId": "too-deep"}`)
		client2 := newFakeSubmitClient()
		a.clientConnect = fakeConnector(client2)
		code, _, stderr = runTestCLI(t, a, []string{"submit", "--backend", "codex", "--prompt-file", promptPath})
		if code != 0 || stderr != "" {
			t.Fatalf("deep ancestor submit=(%d,%q)", code, stderr)
		}
		if client2.submitParams[0].TaskSpec.Origin != nil {
			t.Fatalf("expected nil origin beyond depth 8, got %+v", client2.submitParams[0].TaskSpec.Origin)
		}
	})

	t.Run("partial origin flags, empty values, and duplicate flags exit 2 pre-connect", func(t *testing.T) {
		base := func(extra ...string) []string {
			return append([]string{"submit", "--backend", "codex", "--prompt-file", promptPath}, extra...)
		}
		for _, args := range [][]string{
			base("--origin-harness", "claude-code"),
			base("--origin-session", "sess-1"),
			base("--parent-job", ""),
			base("--origin-harness", "", "--origin-session", "sess-1"),
			base("--origin-harness", "claude-code", "--origin-session", ""),
			base("--parent-job", "a", "--parent-job", "b"),
		} {
			a := testApp(t)
			a.clientConnect = func(context.Context, agentclient.Options) (protocolClient, error) {
				t.Fatalf("args=%v attempted to connect to daemon", args)
				return nil, nil
			}
			code, stdout, stderr := runTestCLI(t, a, args)
			if code != 2 || stdout != "" || stderr == "" {
				t.Fatalf("args=%v got=(%d,%q,%q), want exit 2", args, code, stdout, stderr)
			}
		}
	})
}
