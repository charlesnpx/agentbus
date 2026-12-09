//go:build darwin || linux

package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/internal/jobstore"
	"github.com/charlesnpx/agentbus/internal/protocol"
	"golang.org/x/sys/unix"
)

func runtimeHygieneRecord(t *testing.T, server *Server, cwd, requestID string, write bool) jobstore.Record {
	t.Helper()
	spec := protocol.TaskSpec{
		Backend: "codex",
		CWD:     cwd,
		Prompt:  "runtime hygiene test",
		Intent:  intentFromWriteForTest(write),
	}
	return runtimeHygieneRecordForSpec(t, server, cwd, requestID, spec)
}

func runtimeHygieneRecordForSpec(t *testing.T, server *Server, cwd, requestID string, spec protocol.TaskSpec) jobstore.Record {
	t.Helper()
	canonicalCWD, err := engine.CanonicalWorkspace(cwd)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	record, deduplicated, err := store.SubmitTx(
		jobstore.RequestKey{WorkspaceKey: "runtime-hygiene-" + requestID, RequestID: requestID},
		raw,
		func(id string) (jobstore.Record, error) {
			return jobstore.Record{JobID: id, Backend: spec.Backend, CWD: canonicalCWD, Intent: spec.Intent}, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if deduplicated {
		t.Fatal("new runtime-hygiene job was unexpectedly deduplicated")
	}
	return record
}

func TestCompletedSessionRetentionIsSharedByStoreAndService(t *testing.T) {
	store, err := jobstore.Open(filepath.Join(t.TempDir(), "jobs.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	for _, tc := range []struct {
		name   string
		retain bool
	}{
		{name: "without-retention"},
		{name: "with-retention", retain: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			record, _, err := store.SubmitTx(
				jobstore.RequestKey{WorkspaceKey: "retention-agreement-" + tc.name, RequestID: tc.name},
				[]byte(`{}`),
				func(id string) (jobstore.Record, error) {
					return jobstore.Record{JobID: id, Backend: "codex", RetainSession: tc.retain}, nil
				},
			)
			if err != nil {
				t.Fatal(err)
			}
			terminal, err := store.MarkTerminal(record.JobID, jobstore.TerminalUpdate{
				State:            protocol.PublicStateCompleted,
				Cleanup:          protocol.CleanupClean,
				BackendSessionID: "retention-agreement-session",
			})
			if err != nil {
				t.Fatal(err)
			}

			retained := terminal.SessionHomeRetained()
			if retained != (terminal.BackendSessionID != "") {
				t.Fatalf("store retention=%t, backend session ID=%q", retained, terminal.BackendSessionID)
			}
			resumeErr := validateResumeTarget(protocol.TaskSpec{Intent: engine.IntentInspect, Backend: terminal.Backend, ResumeJobID: terminal.JobID}, terminal)
			if (resumeErr == nil) != retained {
				t.Fatalf("service resume validation error=%v, shared retention=%t", resumeErr, retained)
			}
		})
	}
}

func TestCodexJobGetsPrivateHomeWithLinkedAuthAndSanitizedConfig(t *testing.T) {
	authHome := t.TempDir()
	if err := os.WriteFile(filepath.Join(authHome, "auth.json"), []byte(`{"token":"secret"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	operatorConfig := strings.Join([]string{
		"# Operator Codex config",
		`model = "anthropic/claude-opus-5-5"`,
		`model_provider = "custom" # inline comment`,
		`model_reasoning_effort = "high"`,
		`approval_policy = "never"`,
		`model_context_window = 200000`,
		`developer_instructions = """`,
		`[not_a_table]`,
		`model = "keep-inside-multiline"`,
		`"""`,
		`"model" = "quoted-strip"`,
		`model_providers.custom.name = "custom"`,
		"",
		"[model_providers.custom]",
		`base_url = "https://example.invalid/v1"`,
		`model = "keep-inside-table"`,
		`model_provider = "keep-inside-table"`,
		`model_reasoning_effort = "low"`,
		"",
		"[features]",
		"unified_exec = true",
		"",
	}, "\n")
	if err := os.WriteFile(filepath.Join(authHome, "config.toml"), []byte(operatorConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	backend := &executionFakeBackend{name: "codex"}
	backend.start = func(_ context.Context, opts engine.SessionOpts) (engine.Session, error) {
		home := opts.EnvOverlay["CODEX_HOME"]
		if home == "" || !filepath.IsAbs(home) {
			t.Fatalf("CODEX_HOME = %q, want private absolute home", home)
		}
		info, err := os.Stat(home)
		if err != nil {
			t.Fatal(err)
		}
		if !info.IsDir() || info.Mode().Perm() != 0o700 {
			t.Fatalf("private Codex home mode/type = %s, want directory 0700", info.Mode())
		}

		authPath := filepath.Join(home, "auth.json")
		authInfo, err := os.Lstat(authPath)
		if err != nil {
			t.Fatal(err)
		}
		if authInfo.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("%s mode = %s, want symlink", authPath, authInfo.Mode())
		}
		target, err := os.Readlink(authPath)
		if err != nil {
			t.Fatal(err)
		}
		if want := filepath.Join(authHome, "auth.json"); target != want {
			t.Fatalf("%s target = %q, want %q", authPath, target, want)
		}

		configPath := filepath.Join(home, "config.toml")
		configInfo, err := os.Lstat(configPath)
		if err != nil {
			t.Fatal(err)
		}
		if configInfo.Mode()&os.ModeSymlink != 0 || !configInfo.Mode().IsRegular() || configInfo.Mode().Perm() != 0o600 {
			t.Fatalf("%s mode = %s, want regular file 0600", configPath, configInfo.Mode())
		}
		gotBytes, err := os.ReadFile(configPath)
		if err != nil {
			t.Fatal(err)
		}
		got := string(gotBytes)
		for _, forbidden := range []string{
			`model = "anthropic/claude-opus-5-5"`,
			`model_provider = "custom"`,
			`model_reasoning_effort = "high"`,
			`"model" = "quoted-strip"`,
		} {
			if strings.Contains(got, forbidden) {
				t.Errorf("sanitized config.toml still contains %q:\n%s", forbidden, got)
			}
		}
		for _, preserved := range []string{
			"# Operator Codex config",
			`approval_policy = "never"`,
			`model_context_window = 200000`,
			`model = "keep-inside-multiline"`,
			`model_providers.custom.name = "custom"`,
			"[model_providers.custom]",
			`base_url = "https://example.invalid/v1"`,
			`model = "keep-inside-table"`,
			`model_provider = "keep-inside-table"`,
			`model_reasoning_effort = "low"`,
			"[features]",
			"unified_exec = true",
		} {
			if !strings.Contains(got, preserved) {
				t.Errorf("sanitized config.toml dropped %q:\n%s", preserved, got)
			}
		}
		return claimedResultSession("private home result"), nil
	}
	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{backend}, CodexAuthHome: authHome})
	record := runtimeHygieneRecord(t, server, t.TempDir(), "private-home", false)
	runExecution(t, server, record)
}

func TestCodexJobWithoutOperatorConfigOmitsConfigFile(t *testing.T) {
	authHome := t.TempDir()
	if err := os.WriteFile(filepath.Join(authHome, "auth.json"), []byte(`{"token":"secret"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	backend := &executionFakeBackend{name: "codex"}
	backend.start = func(_ context.Context, opts engine.SessionOpts) (engine.Session, error) {
		home := opts.EnvOverlay["CODEX_HOME"]
		if _, err := os.Lstat(filepath.Join(home, "auth.json")); err != nil {
			t.Fatalf("auth.json missing: %v", err)
		}
		if _, err := os.Lstat(filepath.Join(home, "config.toml")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("config.toml stat = %v, want absent", err)
		}
		return claimedResultSession("no config result"), nil
	}
	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{backend}, CodexAuthHome: authHome})
	record := runtimeHygieneRecord(t, server, t.TempDir(), "no-config", false)
	runExecution(t, server, record)
}

func TestCodexFinalizeCleansTransientBloatOnRetainedHome(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{})
	layout := codexLayout(server.stateRoot)
	home, err := createManagedCodexHome(layout, "job_retained_bloat")
	if err != nil {
		t.Fatal(err)
	}
	writeFile := func(rel, content string) {
		t.Helper()
		full := filepath.Join(home.path, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// Essential resume files to preserve.
	writeFile("config.toml", `approval_policy = "never"`+"\n")
	writeFile("sessions/2026/rollout.jsonl", `{"event":"turn"}`)
	writeFile("state_5.sqlite", "sqlite-state")
	writeFile("thread_history_1.sqlite", "sqlite-history")
	// Transient bloat entries to remove.
	writeFile("plugins/github/index.js", "plugin-bytes")
	writeFile("cache/models.json", "cache-bytes")
	writeFile("tmp/scratch.txt", "tmp-bytes")
	writeFile("logs_2.sqlite", "log-db")
	writeFile("logs_2.sqlite-wal", "log-wal")
	writeFile("logs_2.sqlite-shm", "log-shm")

	record := jobstore.Record{
		State:            protocol.PublicStateCompleted,
		RetainSession:    true,
		BackendSessionID: "thread-retained-bloat",
	}
	cleanup, diagnostics := finalizeManagedCodexHome(home, record, protocol.CleanupClean, nil)
	if cleanup != protocol.CleanupClean || len(diagnostics) != 0 {
		t.Fatalf("finalize retained home = cleanup:%q diagnostics:%v", cleanup, diagnostics)
	}
	for _, removed := range codexTransientBloatEntries {
		if _, err := os.Lstat(filepath.Join(home.path, removed)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("transient entry %s still present: %v", removed, err)
		}
	}
	for _, preserved := range []string{"config.toml", "sessions/2026/rollout.jsonl", "state_5.sqlite", "thread_history_1.sqlite"} {
		if _, err := os.Stat(filepath.Join(home.path, preserved)); err != nil {
			t.Errorf("essential resume file %s missing: %v", preserved, err)
		}
	}
}

func TestCodexFinalizeBloatDiagnosticIsNonFatal(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{})
	layout := codexLayout(server.stateRoot)
	home, err := createManagedCodexHome(layout, "job_retained_symlink_bloat")
	if err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	outsideFile := filepath.Join(outside, "keep")
	if err := os.WriteFile(outsideFile, []byte("do-not-delete"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(home.path, "plugins")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home.path, "logs_2.sqlite"), []byte("log-db"), 0o600); err != nil {
		t.Fatal(err)
	}

	record := jobstore.Record{
		State:            protocol.PublicStateCompleted,
		RetainSession:    true,
		BackendSessionID: "thread-retained-symlink",
	}
	cleanup, diagnostics := finalizeManagedCodexHome(home, record, protocol.CleanupClean, nil)
	if cleanup != protocol.CleanupClean || len(diagnostics) == 0 {
		t.Fatalf("finalize with symlink bloat = cleanup:%q diagnostics:%v, want clean with diagnostic", cleanup, diagnostics)
	}
	if _, err := os.Stat(outsideFile); err != nil {
		t.Fatalf("symlink target was touched: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(home.path, "logs_2.sqlite")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("other transient entry logs_2.sqlite was not cleaned: %v", err)
	}
}

func TestCodexResumedJobFinalizesTransientBloatAndPreservesRootHome(t *testing.T) {
	var rootHome, resumedHome string
	backend := &executionFakeBackend{name: "codex"}
	backend.start = func(_ context.Context, opts engine.SessionOpts) (engine.Session, error) {
		rootHome = opts.EnvOverlay["CODEX_HOME"]
		if err := os.MkdirAll(filepath.Join(rootHome, "sessions"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(rootHome, "sessions", "turn1.jsonl"), []byte("turn1"), 0o600); err != nil {
			t.Fatal(err)
		}
		return &executionFakeSession{
			turn: func(_ context.Context, input engine.TurnInput) (<-chan engine.Event, error) {
				input.OnProcessStart(engine.ProcessRef{PID: 4201, PGID: 4201, StartTime: "root-token"}, 0)
				return executionEvents(
					engine.Event{Type: engine.EventResultMessage, Text: "root result"},
					engine.Event{Type: engine.EventTurnFinal, TurnFinal: &engine.TurnFinalObservation{BackendSessionID: "thread-shared"}},
				), nil
			},
		}, nil
	}
	backend.resume = func(_ context.Context, sessionID string, opts engine.SessionOpts) (engine.Session, error) {
		resumedHome = opts.EnvOverlay["CODEX_HOME"]
		if sessionID != "thread-shared" {
			t.Fatalf("resume sessionID = %q, want thread-shared", sessionID)
		}
		for _, rel := range []string{
			"plugins/github/index.js",
			"cache/models.json",
			"tmp/scratch.txt",
			"logs_2.sqlite",
			"logs_2.sqlite-wal",
			"logs_2.sqlite-shm",
		} {
			full := filepath.Join(resumedHome, rel)
			if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(full, []byte("bloat"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(resumedHome, "sessions", "turn2.jsonl"), []byte("turn2"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(resumedHome, "state_5.sqlite"), []byte("state"), 0o600); err != nil {
			t.Fatal(err)
		}
		return &executionFakeSession{
			turn: func(_ context.Context, input engine.TurnInput) (<-chan engine.Event, error) {
				input.OnProcessStart(engine.ProcessRef{PID: 4202, PGID: 4202, StartTime: "resume-token"}, 0)
				return executionEvents(
					engine.Event{Type: engine.EventResultMessage, Text: "resumed result"},
					engine.Event{Type: engine.EventTurnFinal, TurnFinal: &engine.TurnFinalObservation{BackendSessionID: "thread-shared"}},
				), nil
			},
		}, nil
	}

	server := newTestServer(t, t.TempDir(), Config{
		Backends:      []engine.Backend{backend},
		CodexAuthHome: filepath.Join(t.TempDir(), "missing-auth-home"),
	})
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}

	rootParams := submissionParams("resume-finalize", "root", "codex", t.TempDir(), "first turn")
	rootParams.TaskSpec.RetainSession = true
	rootSubmitted := submitResultForTest(t, submitForTest(t, server, rootParams))
	rootRecord, err := store.Get(rootSubmitted.JobID)
	if err != nil {
		t.Fatal(err)
	}
	runExecution(t, server, rootRecord)

	// Resume without RetainSession: child finalization must clean transient bloat
	// without deleting the shared root conversation home.
	childParams := submissionParams("resume-finalize", "child", "codex", t.TempDir(), "second turn")
	childParams.TaskSpec.ResumeJobID = rootRecord.JobID
	childParams.TaskSpec.RetainSession = false
	childSubmitted := submitResultForTest(t, submitForTest(t, server, childParams))
	childRecord, err := store.Get(childSubmitted.JobID)
	if err != nil {
		t.Fatal(err)
	}
	runExecution(t, server, childRecord)

	if resumedHome != rootHome {
		t.Fatalf("resumedHome = %q, want rootHome %q", resumedHome, rootHome)
	}
	for _, removed := range codexTransientBloatEntries {
		if _, err := os.Lstat(filepath.Join(rootHome, removed)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("resumed finalization left transient entry %s: %v", removed, err)
		}
	}
	for _, preserved := range []string{"sessions/turn1.jsonl", "sessions/turn2.jsonl", "state_5.sqlite"} {
		if _, err := os.Stat(filepath.Join(rootHome, preserved)); err != nil {
			t.Errorf("resumed finalization removed essential file %s: %v", preserved, err)
		}
	}

	// Verify another continuation from the root is still accepted.
	nextParams := submissionParams("resume-finalize", "grandchild", "codex", t.TempDir(), "third turn")
	nextParams.TaskSpec.ResumeJobID = rootRecord.JobID
	nextSubmitted := submitResultForTest(t, submitForTest(t, server, nextParams))
	if nextSubmitted.State != protocol.PublicStateQueued {
		t.Fatalf("follow-up resume after child finalization = %+v, want queued", nextSubmitted)
	}
}

func TestCodexRemoveContentsToleratesConcurrentENOENT(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{})
	layout := codexLayout(server.stateRoot)
	home, err := createManagedCodexHome(layout, "job_concurrent_enoent")
	if err != nil {
		t.Fatal(err)
	}
	defer home.close()

	for i := range 20 {
		sub := filepath.Join(home.path, fmt.Sprintf("dir-%02d", i))
		if err := os.MkdirAll(sub, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sub, "file.txt"), []byte("data"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(home.path, fmt.Sprintf("top-%02d.txt", i)), []byte("data"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- removeManagedCodexHomeContents(home.directoryFD)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent removeManagedCodexHomeContents failed: %v", err)
		}
	}
	entries, err := os.ReadDir(home.path)
	if err != nil || len(entries) != 0 {
		t.Fatalf("remaining entries after concurrent removal = %d, err=%v", len(entries), err)
	}
}

func TestLowDiskSpaceRejectsNewSubmitAndAllowsReplay(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "codex"}}})

	// Start with sufficient free space so job A is admitted.
	var availableBytes uint64 = minAdmissionFreeSpaceBytes
	server.stateRootFreeSpaceFn = func(string) (uint64, error) {
		return availableBytes, nil
	}

	cwd := t.TempDir()
	firstParams := submissionParams("low-space", "req-existing", "codex", cwd, "first task")
	firstOutcome := submitForTest(t, server, firstParams)
	first := submitResultForTest(t, firstOutcome)
	if first.Deduplicated || first.JobID == "" {
		t.Fatalf("initial admission at floor boundary = %+v, want admitted new job", first)
	}

	// Verify warning diagnostic still fires between 64 MiB and 256 MiB while admission remains allowed.
	if diag := server.stateRootSpaceDiagnostic(); !strings.Contains(diag, "low state-root free space") {
		t.Fatalf("stateRootSpaceDiagnostic at 64 MiB = %q, want warning diagnostic", diag)
	}

	// Drop free space below the 64 MiB hard floor.
	availableBytes = 32 * 1024 * 1024
	newParams := submissionParams("low-space", "req-new", "codex", cwd, "rejected task")
	rejected := submitForTest(t, server, newParams)
	if rejected.err == nil {
		t.Fatalf("new submission below 64 MiB floor succeeded: %+v", rejected.result)
	}
	if rejected.err.Data.Code != protocol.ErrorBackendUnavailable {
		t.Fatalf("low-space error code = %q, want %q", rejected.err.Data.Code, protocol.ErrorBackendUnavailable)
	}
	if !strings.Contains(rejected.err.Message, "33554432") || !strings.Contains(rejected.err.Message, "67108864") {
		t.Fatalf("low-space error message = %q, want available and required bytes", rejected.err.Message)
	}

	// Exact idempotent replay of the already-admitted request must still succeed.
	replay := submitResultForTest(t, submitForTest(t, server, firstParams))
	if !replay.Deduplicated || replay.JobID != first.JobID {
		t.Fatalf("deduplicated replay below 64 MiB floor = %+v, want deduplicated %q", replay, first.JobID)
	}
}

func TestManagedCodexHomeIsRemovedAfterCleanCompletion(t *testing.T) {
	var home string
	backend := &executionFakeBackend{name: "codex"}
	backend.start = func(_ context.Context, opts engine.SessionOpts) (engine.Session, error) {
		home = opts.EnvOverlay["CODEX_HOME"]
		marker := filepath.Join(home, "provider-state")
		if err := os.WriteFile(marker, []byte("cached"), 0o600); err != nil {
			t.Fatal(err)
		}
		return claimedResultSession("clean completion"), nil
	}
	server := newTestServer(t, t.TempDir(), Config{
		Backends:      []engine.Backend{backend},
		CodexAuthHome: filepath.Join(t.TempDir(), "missing-auth-home"),
	})
	record := runtimeHygieneRecord(t, server, t.TempDir(), "clean-completion", true)
	runExecution(t, server, record)

	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(record.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != protocol.PublicStateCompleted || got.Cleanup != protocol.CleanupClean {
		t.Fatalf("terminal record = %+v, want completed with clean cleanup", got)
	}
	if _, err := os.Stat(home); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("clean terminal managed home stat = %v, want removed", err)
	}
	resumeSpec := protocol.TaskSpec{Intent: engine.IntentInspect, Backend: "codex", ResumeJobID: record.JobID}
	const wantResumeReason = "completed jobs are not resumable unless submitted with session retention; submit a new job"
	if err := validateResumeTarget(resumeSpec, got); err == nil || err.Error() != wantResumeReason {
		t.Fatalf("resume completed job error = %v, want %q", err, wantResumeReason)
	}
}

func TestManagedCodexHomeRetainedForSessionContinuation(t *testing.T) {
	var home string
	backend := &executionFakeBackend{name: "codex"}
	backend.start = func(_ context.Context, opts engine.SessionOpts) (engine.Session, error) {
		home = opts.EnvOverlay["CODEX_HOME"]
		return &executionFakeSession{
			turn: func(_ context.Context, input engine.TurnInput) (<-chan engine.Event, error) {
				input.OnProcessStart(engine.ProcessRef{PID: 4102, PGID: 4102, StartTime: "retained-process-token"}, 0)
				return executionEvents(
					engine.Event{Type: engine.EventResultMessage, Text: "retained result"},
					engine.Event{Type: engine.EventTurnFinal, TurnFinal: &engine.TurnFinalObservation{BackendSessionID: "retained-thread"}},
				), nil
			},
		}, nil
	}
	server := newTestServer(t, t.TempDir(), Config{
		Backends:      []engine.Backend{backend},
		CodexAuthHome: filepath.Join(t.TempDir(), "missing-auth-home"),
	})
	params := submissionParams("retained-completion", "source", "codex", t.TempDir(), "runtime hygiene test")
	params.TaskSpec.RetainSession = true
	source := submitResultForTest(t, submitForTest(t, server, params))
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	record, err := store.Get(source.JobID)
	if err != nil {
		t.Fatal(err)
	}
	runExecution(t, server, record)

	got, err := store.Get(record.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != protocol.PublicStateCompleted || got.Cleanup != protocol.CleanupClean || !got.RetainSession || got.BackendSessionID != "retained-thread" {
		t.Fatalf("terminal record = %+v, want completed retained session", got)
	}
	if _, err := os.Stat(home); err != nil {
		t.Fatalf("retained managed home stat = %v, want home to exist", err)
	}

	resumeParams := submissionParams("retained-resume", "continue", "codex", t.TempDir(), "continue the conversation")
	resumeParams.TaskSpec.ResumeJobID = record.JobID
	resumed := submitResultForTest(t, submitForTest(t, server, resumeParams))
	if resumed.Deduplicated || resumed.State != protocol.PublicStateQueued || resumed.JobID == record.JobID {
		t.Fatalf("retained resume result = %+v, want a new queued job", resumed)
	}
}

func TestManagedCodexHomeRetainedWhenCleanupUncertainAndResultSurvives(t *testing.T) {
	var home string
	backend := &executionFakeBackend{name: "codex"}
	backend.start = func(_ context.Context, opts engine.SessionOpts) (engine.Session, error) {
		home = opts.EnvOverlay["CODEX_HOME"]
		return &executionFakeSession{
			turn: func(_ context.Context, input engine.TurnInput) (<-chan engine.Event, error) {
				input.OnProcessStart(engine.ProcessRef{PID: 5191, PGID: 5191, StartTime: "uncertain-cleanup-token"}, 0)
				return executionEvents(
					engine.Event{Type: engine.EventResultMessage, Text: "authoritative result survives"},
					engine.Event{Type: engine.EventTurnFinal, TurnFinal: &engine.TurnFinalObservation{CleanupFailed: true}},
				), nil
			},
		}, nil
	}
	server := newTestServer(t, t.TempDir(), Config{
		Backends:      []engine.Backend{backend},
		CodexAuthHome: filepath.Join(t.TempDir(), "missing-auth-home"),
	})
	record := runtimeHygieneRecord(t, server, t.TempDir(), "uncertain-cleanup", false)
	runExecution(t, server, record)

	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(record.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != protocol.PublicStateCompleted || got.Cleanup != protocol.CleanupUncertain || got.ResultText != "authoritative result survives" {
		t.Fatalf("terminal record = %+v, want completed result with uncertain cleanup", got)
	}
	if _, err := os.Stat(home); err != nil {
		t.Fatalf("uncertain-cleanup managed home stat = %v, want retained", err)
	}
}

func TestManagedCodexHomeIdentityMismatchIsRetained(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{})
	layout := engine.WorkspaceLayout{Root: server.stateRoot, Namespace: filepath.Join(server.stateRoot, "sessions"), Codex: filepath.Join(server.stateRoot, "sessions", "codex")}
	home, err := createManagedCodexHome(layout, "job_identity")
	if err != nil {
		t.Fatal(err)
	}
	originalName := home.name + "-original"
	if err := unix.Renameat(home.parentFD, home.name, home.parentFD, originalName); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkdirat(home.parentFD, home.name, 0o700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(home.path, "replacement-marker")
	if err := os.WriteFile(marker, []byte("replacement"), 0o600); err != nil {
		t.Fatal(err)
	}

	cleanup, diagnostics := finalizeManagedCodexHome(home, jobstore.Record{State: protocol.PublicStateCompleted}, protocol.CleanupClean, nil)
	if cleanup != protocol.CleanupClean || len(diagnostics) == 0 {
		t.Fatalf("cleanup = %q diagnostics=%v, want clean with deletion diagnostic", cleanup, diagnostics)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("replacement managed home marker stat = %v, want retained", err)
	}
}

func TestContentPolicyFailurePrecedesModelUnavailable(t *testing.T) {
	err := errors.New("unknown model: requested content was flagged for possible policy violation")
	if got := classifyExecutionFailure(err); got != protocol.FailureClassContentPolicy {
		t.Fatalf("failure class = %q, want %q", got, protocol.FailureClassContentPolicy)
	}
}

func TestUnrecognizedClaudeModelIsModelUnavailable(t *testing.T) {
	err := errors.New(`[claude-code:unrecognized_model] {"model":"orch-no-such-model-1","query_source":"sdk"}`)
	if got := classifyExecutionFailure(err); got != protocol.FailureClassModelUnavailable {
		t.Fatalf("failure class = %q, want %q", got, protocol.FailureClassModelUnavailable)
	}
}

func TestAccountFlaggedForAbuseStaysBackendError(t *testing.T) {
	err := errors.New("This account was flagged for possible abuse")
	if got := classifyExecutionFailure(err); got != protocol.FailureClassBackendError {
		t.Fatalf("failure class = %q, want %q", got, protocol.FailureClassBackendError)
	}
}

func TestPreSpawnFilesystemFailureStaysBackendError(t *testing.T) {
	err := &os.PathError{Op: "open", Path: "/missing/job.stderr", Err: os.ErrNotExist}
	if got := classifyExecutionFailure(err); got != protocol.FailureClassBackendError {
		t.Fatalf("failure class = %q, want %q", got, protocol.FailureClassBackendError)
	}
}

func intentFromWriteForTest(write bool) engine.Intent {
	if write {
		return engine.IntentEdit
	}
	return engine.IntentInspect
}

func TestCursorModelRejectionClassification(t *testing.T) {
	tests := []struct {
		message string
		want    protocol.FailureClass
	}{
		{"Invalid model value: missing", protocol.FailureClassModelUnavailable},
		{"Invalid params: Invalid model value: missing", protocol.FailureClassModelUnavailable},
		{"Invalid params", protocol.FailureClassBackendError},
		{"Invalid model value: missing; content policy violation", protocol.FailureClassContentPolicy},
	}
	for _, test := range tests {
		err := &engine.ProviderFailureError{Evidence: engine.ProviderFailureEvidence{Code: "-32602", Message: test.message}, Cause: errors.New(test.message)}
		if got := classifyExecutionFailure(err); got != test.want {
			t.Errorf("%q: got %q, want %q", test.message, got, test.want)
		}
	}
}
