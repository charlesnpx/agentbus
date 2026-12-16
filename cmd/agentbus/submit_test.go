package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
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
		{name: "submit -h", args: []string{"submit", "-h"}},
		{name: "help task", args: []string{"help", "task"}, wantAliasNote: true},
		{name: "task --help", args: []string{"task", "--help"}, wantAliasNote: true},
		{name: "task -h", args: []string{"task", "-h"}, wantAliasNote: true},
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
		if strings.Contains(stdout, "Submit tasks through Delegate") {
			t.Fatalf("root help still mentions Delegate submission:\n%s", stdout)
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
		{name: "duplicate singleton timeout", args: base("--timeout", "1m", "--timeout", "2m"), wantSubstrs: []string{"--timeout", "more than once"}},
		{name: "empty backend", args: []string{"submit", "--backend", "", "--prompt-file", promptPath}, wantSubstrs: []string{"--backend"}},
		{name: "empty prompt-file", args: []string{"submit", "--backend", "codex", "--prompt-file", ""}, wantSubstrs: []string{"--prompt-file"}},
		{name: "empty cwd", args: base("--cwd", ""), wantSubstrs: []string{"--cwd"}},
		{name: "empty workspace-key", args: base("--workspace-key", ""), wantSubstrs: []string{"--workspace-key"}},
		{name: "empty intent", args: base("--intent", ""), wantSubstrs: []string{"--intent"}},
		{name: "empty model", args: base("--model", ""), wantSubstrs: []string{"--model"}},
		{name: "empty effort", args: base("--effort", ""), wantSubstrs: []string{"--effort"}},
		{name: "empty timeout", args: base("--timeout", ""), wantSubstrs: []string{"--timeout"}},
		{name: "empty schema-file", args: base("--schema-file", ""), wantSubstrs: []string{"--schema-file"}},
		{name: "empty request-id", args: base("--request-id", ""), wantSubstrs: []string{"--request-id"}},
		{name: "empty resume", args: base("--resume", ""), wantSubstrs: []string{"--resume"}},
		{name: "empty tag", args: base("--tag", ""), wantSubstrs: []string{"--tag"}},
		{name: "relative cwd", args: base("--cwd", "relative/dir"), wantSubstrs: []string{"--cwd", "absolute"}},
		{name: "invalid intent", args: base("--intent", "deploy"), wantSubstrs: []string{"--intent"}},
		{name: "tag missing equals", args: base("--tag", "novalue"), wantSubstrs: []string{"--tag"}},
		{name: "tag empty key", args: base("--tag", "=val"), wantSubstrs: []string{"--tag"}},
		{name: "bare timeout divisible by 60", args: base("--timeout", "2400"), wantSubstrs: []string{"2400s", "40m"}},
		{name: "bare timeout not divisible by 60", args: base("--timeout", "90"), wantSubstrs: []string{"90s"}},
		{name: "negative timeout", args: base("--timeout", "-5s"), wantSubstrs: []string{"non-negative"}},
		{name: "sub-millisecond timeout", args: base("--timeout", "0.5ms"), wantSubstrs: []string{"whole number of milliseconds"}},
		{name: "sub-nanosecond timeout", args: base("--timeout", "0.0000000001ns"), wantSubstrs: []string{"whole number of milliseconds"}},
		{name: "timeout above 4h", args: base("--timeout", "4h1ms"), wantSubstrs: []string{"at most"}},
		{name: "malformed timeout", args: base("--timeout", "soon"), wantSubstrs: []string{"invalid --timeout"}},
		{name: "workspace-key unicode NBSP", args: base("--workspace-key", "ws\u00a0key"), wantSubstrs: []string{"--workspace-key"}},
		{name: "workspace-key control char", args: base("--workspace-key", "ws\x00key"), wantSubstrs: []string{"--workspace-key"}},
		{name: "workspace-key over 256 bytes", args: base("--workspace-key", strings.Repeat("a", 257)), wantSubstrs: []string{"--workspace-key"}},
		{name: "request-id unicode NBSP", args: base("--request-id", "req\u00a0id"), wantSubstrs: []string{"--request-id"}},
		{name: "request-id C1 control char", args: base("--request-id", "req\u0085id"), wantSubstrs: []string{"--request-id"}},
		{name: "request-id invalid utf8", args: base("--request-id", "req\xffid"), wantSubstrs: []string{"--request-id"}},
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
	emptySchema := writeTempSubmitFile(t, "empty-schema.json", "")
	whitespaceSchema := writeTempSubmitFile(t, "ws-schema.json", "   \n\t ")
	malformedSchema := writeTempSubmitFile(t, "bad-schema.json", `{"type":`)
	bomSchema := writeTempSubmitFile(t, "bom-schema.json", "\u00a0{}")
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
			name:       "empty schema file",
			args:       []string{"submit", "--backend", "codex", "--prompt-file", validPrompt, "--schema-file", emptySchema},
			wantSubstr: "empty",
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
			name:       "non-json-whitespace schema file",
			args:       []string{"submit", "--backend", "codex", "--prompt-file", validPrompt, "--schema-file", bomSchema},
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
	a := &app{version: "test", stateRoot: stateRoot}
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
}
