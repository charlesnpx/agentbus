//go:build darwin || linux

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/internal/jobstore"
	"github.com/charlesnpx/agentbus/internal/protocol"
)

func TestAdmissionLineageInheritanceAndValidation(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "fake"}}})
	cwd := t.TempDir()

	rootOrigin := &protocol.JobOrigin{Harness: "agy", SessionID: "conv-root-1"}
	rootParams := submissionParams("lineage-ws", "req-root", "fake", cwd, "root task")
	rootParams.TaskSpec.Origin = rootOrigin
	rootRes := submitResultForTest(t, submitForTest(t, server, rootParams))
	if rootRes.ParentJobID != "" || rootRes.RootJobID != rootRes.JobID {
		t.Fatalf("root submit lineage = parent:%q root:%q job:%q", rootRes.ParentJobID, rootRes.RootJobID, rootRes.JobID)
	}
	if rootRes.Origin == nil || *rootRes.Origin != *rootOrigin {
		t.Fatalf("root submit origin = %#v, want %#v", rootRes.Origin, rootOrigin)
	}

	replayRes := submitResultForTest(t, submitForTest(t, server, rootParams))
	if !replayRes.Deduplicated || replayRes.JobID != rootRes.JobID || replayRes.RootJobID != rootRes.JobID || replayRes.Origin == nil || *replayRes.Origin != *rootOrigin {
		t.Fatalf("replay submit = %#v, want deduplicated with lineage/origin", replayRes)
	}

	childParams := submissionParams("lineage-ws", "req-child", "fake", cwd, "child task")
	childParams.TaskSpec.ParentJobID = rootRes.JobID
	childRes := submitResultForTest(t, submitForTest(t, server, childParams))
	if childRes.ParentJobID != rootRes.JobID || childRes.RootJobID != rootRes.JobID {
		t.Fatalf("child submit lineage = parent:%q root:%q, want %q", childRes.ParentJobID, childRes.RootJobID, rootRes.JobID)
	}
	if childRes.Origin == nil || *childRes.Origin != *rootOrigin {
		t.Fatalf("child inherited origin = %#v, want %#v", childRes.Origin, rootOrigin)
	}

	overrideOrigin := &protocol.JobOrigin{Harness: "claude", SessionID: "sess-override-2"}
	grandParams := submissionParams("lineage-ws", "req-grand", "fake", cwd, "grandchild task")
	grandParams.TaskSpec.ParentJobID = childRes.JobID
	grandParams.TaskSpec.Origin = overrideOrigin
	grandRes := submitResultForTest(t, submitForTest(t, server, grandParams))
	if grandRes.ParentJobID != childRes.JobID || grandRes.RootJobID != rootRes.JobID {
		t.Fatalf("grandchild lineage = parent:%q root:%q, want parent:%q root:%q", grandRes.ParentJobID, grandRes.RootJobID, childRes.JobID, rootRes.JobID)
	}
	if grandRes.Origin == nil || *grandRes.Origin != *overrideOrigin {
		t.Fatalf("grandchild explicit origin = %#v, want %#v", grandRes.Origin, overrideOrigin)
	}

	// Legacy parent without RootJobID falls back to parent.JobID.
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	legacySpec := mustJSON(t, protocol.TaskSpec{Backend: "fake", CWD: cwd, Prompt: "legacy", Intent: engine.IntentInspect})
	legacyParent, _, err := store.SubmitTx(jobstore.RequestKey{WorkspaceKey: "lineage-ws", RequestID: "req-legacy"}, legacySpec, func(id string) (jobstore.Record, error) {
		return jobstore.Record{JobID: id, Backend: "fake", CWD: cwd, Intent: engine.IntentInspect}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	legacyChildParams := submissionParams("lineage-ws", "req-legacy-child", "fake", cwd, "legacy child")
	legacyChildParams.TaskSpec.ParentJobID = legacyParent.JobID
	legacyChildRes := submitResultForTest(t, submitForTest(t, server, legacyChildParams))
	if legacyChildRes.ParentJobID != legacyParent.JobID || legacyChildRes.RootJobID != legacyParent.JobID {
		t.Fatalf("legacy child lineage = parent:%q root:%q, want %q", legacyChildRes.ParentJobID, legacyChildRes.RootJobID, legacyParent.JobID)
	}

	// Invalid parentJobId and origin values are rejected with invalid_task_spec.
	tooLong := strings.Repeat("a", 257)
	invalidCases := []struct {
		name   string
		fields string
	}{
		{"missing parent", `"parentJobId":"job_does_not_exist"`},
		{"null parent", `"parentJobId":null`},
		{"empty parent", `"parentJobId":""`},
		{"whitespace parent", `"parentJobId":"job with space"`},
		{"control parent", `"parentJobId":"job\n1"`},
		{"too long parent", fmt.Sprintf(`"parentJobId":%q`, tooLong)},
		{"null origin", `"origin":null`},
		{"empty origin", `"origin":{}`},
		{"missing sessionId", `"origin":{"harness":"agy"}`},
		{"missing harness", `"origin":{"sessionId":"s1"}`},
		{"whitespace harness", `"origin":{"harness":"agy cli","sessionId":"s1"}`},
		{"control sessionId", `"origin":{"harness":"agy","sessionId":"s\n1"}`},
		{"too long sessionId", fmt.Sprintf(`"origin":{"harness":"agy","sessionId":%q}`, tooLong)},
	}
	beforeRecords, err := store.List()
	if err != nil {
		t.Fatal(err)
	}
	for i, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			raw := json.RawMessage(fmt.Sprintf(`{"workspaceKey":"lineage-ws","requestId":"bad-%d","taskSpec":{"backend":"fake","cwd":%q,"intent":"inspect","prompt":"p",%s}}`, i, cwd, tc.fields))
			outcome := server.handleJobSubmit(raw)
			if outcome.err == nil || outcome.err.Data.Code != protocol.ErrorInvalidTaskSpec {
				t.Fatalf("outcome = %#v, want invalid_task_spec", outcome)
			}
		})
	}
	afterRecords, err := store.List()
	if err != nil || len(afterRecords) != len(beforeRecords) {
		t.Fatalf("invalid submissions mutated store: before=%d after=%d err=%v", len(beforeRecords), len(afterRecords), err)
	}
}

func TestProviderSessionLocatorsPreservedOnUnretainedCompletion(t *testing.T) {
	authHome := t.TempDir()
	if err := os.WriteFile(filepath.Join(authHome, "auth.json"), []byte(`{"token":"test"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	var capturedHome string
	backend := &executionFakeBackend{name: "codex"}
	backend.start = func(_ context.Context, opts engine.SessionOpts) (engine.Session, error) {
		capturedHome = opts.EnvOverlay["CODEX_HOME"]
		return &executionFakeSession{
			turn: func(_ context.Context, input engine.TurnInput) (<-chan engine.Event, error) {
				input.OnProcessStart(engine.ProcessRef{PID: 6101, PGID: 6101, StartTime: "codex-unretained-token"}, 0)
				return executionEvents(
					engine.Event{Type: engine.EventResultMessage, Text: "done"},
					engine.Event{Type: engine.EventTurnFinal, TurnFinal: &engine.TurnFinalObservation{BackendSessionID: "thread-codex-unretained"}},
				), nil
			},
		}, nil
	}
	var resumedHome string
	backend.resume = func(_ context.Context, _ string, opts engine.SessionOpts) (engine.Session, error) {
		resumedHome = opts.EnvOverlay["CODEX_HOME"]
		return &executionFakeSession{
			turn: func(_ context.Context, input engine.TurnInput) (<-chan engine.Event, error) {
				input.OnProcessStart(engine.ProcessRef{PID: 6102, PGID: 6102, StartTime: "codex-resumed-token"}, 0)
				return executionEvents(
					engine.Event{Type: engine.EventResultMessage, Text: "resumed done"},
					engine.Event{Type: engine.EventTurnFinal, TurnFinal: &engine.TurnFinalObservation{BackendSessionID: "thread-codex-retained"}},
				), nil
			},
		}, nil
	}

	stateRoot := t.TempDir()
	server := newTestServer(t, stateRoot, Config{
		Backends:      []engine.Backend{backend},
		CodexAuthHome: authHome,
	})
	cwd := t.TempDir()
	params := submissionParams("codex-ws", "unretained-1", "codex", cwd, "inspect repo")
	params.TaskSpec.RetainSession = false
	submitted := submitResultForTest(t, submitForTest(t, server, params))

	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	queued, err := store.Get(submitted.JobID)
	if err != nil {
		t.Fatal(err)
	}
	runExecution(t, server, queued)

	stored, err := store.Get(submitted.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.State != protocol.PublicStateCompleted {
		t.Fatalf("state = %s, want completed", stored.State)
	}
	if stored.BackendSessionID != "" {
		t.Fatalf("BackendSessionID = %q, want cleared on unretained completion", stored.BackendSessionID)
	}
	if stored.ProviderSessionID != "thread-codex-unretained" {
		t.Fatalf("ProviderSessionID = %q, want thread-codex-unretained", stored.ProviderSessionID)
	}
	if capturedHome == "" || stored.ProviderSessionDir != capturedHome {
		t.Fatalf("ProviderSessionDir = %q, want %q", stored.ProviderSessionDir, capturedHome)
	}

	getOut := server.handleJobGet(mustJSON(t, protocol.JobGetParams{JobID: submitted.JobID}))
	if getOut.err != nil {
		t.Fatalf("job.get error = %#v", getOut.err)
	}
	wire := getOut.result.(protocol.JobRecordWire)
	if wire.Resumable == nil || wire.Resumable.Eligible {
		t.Fatalf("resumable = %#v, want ineligible on unretained job", wire.Resumable)
	}
	if wire.ProviderSessionID != "thread-codex-unretained" || wire.ProviderSessionDir != capturedHome {
		t.Fatalf("job.get locators = id:%q dir:%q, want id:%q dir:%q", wire.ProviderSessionID, wire.ProviderSessionDir, "thread-codex-unretained", capturedHome)
	}

	listOut := server.handleJobList(mustJSON(t, protocol.JobListParams{}))
	if listOut.err != nil {
		t.Fatalf("job.list error = %#v", listOut.err)
	}
	summaries := listOut.result.(protocol.JobListResult).Jobs
	if len(summaries) != 1 || summaries[0].ProviderSessionID != "thread-codex-unretained" || summaries[0].ProviderSessionDir != capturedHome {
		t.Fatalf("job.list summaries = %#v", summaries)
	}

	events := readLineageEvents(t, filepath.Join(stateRoot, lineageFilename))
	if len(events) != 2 {
		t.Fatalf("lineage events = %d, want 2: %#v", len(events), events)
	}
	if events[0].Event != lineageEventStarted || events[0].ProviderSessionDir != capturedHome {
		t.Fatalf("started lineage event = %#v, want providerSessionDir %q", events[0], capturedHome)
	}
	if events[1].Event != lineageEventTerminal || events[1].ProviderSessionID != "thread-codex-unretained" || events[1].ProviderSessionDir != capturedHome {
		t.Fatalf("terminal lineage event = %#v, want providerSessionId and providerSessionDir", events[1])
	}

	// Resumed Codex job persists the conversation root's Codex home as ProviderSessionDir.
	retainedParams := submissionParams("codex-ws", "retained-root", "codex", cwd, "root turn")
	retainedParams.TaskSpec.RetainSession = true
	retainedRes := submitResultForTest(t, submitForTest(t, server, retainedParams))
	retainedQueued, err := store.Get(retainedRes.JobID)
	if err != nil {
		t.Fatal(err)
	}
	runExecution(t, server, retainedQueued)
	rootCodexHome := capturedHome

	resumeParams := submissionParams("codex-ws", "resumed-turn", "codex", cwd, "follow-up turn")
	resumeParams.TaskSpec.ResumeJobID = retainedRes.JobID
	resumeRes := submitResultForTest(t, submitForTest(t, server, resumeParams))
	resumeQueued, err := store.Get(resumeRes.JobID)
	if err != nil {
		t.Fatal(err)
	}
	runExecution(t, server, resumeQueued)
	resumedStored, err := store.Get(resumeRes.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if resumedHome != rootCodexHome || resumedStored.ProviderSessionDir != rootCodexHome {
		t.Fatalf("resumed ProviderSessionDir = %q (overlay %q), want conversation root %q", resumedStored.ProviderSessionDir, resumedHome, rootCodexHome)
	}
	if resumedStored.BackendSessionID != "" || resumedStored.ProviderSessionID != "thread-codex-retained" {
		t.Fatalf("resumed session ids = backend:%q provider:%q", resumedStored.BackendSessionID, resumedStored.ProviderSessionID)
	}

	// Legacy record fallback: when ProviderSessionID is empty, projection falls back to BackendSessionID.
	if projectedProviderSessionID(jobstore.Record{BackendSessionID: "legacy-thread"}) != "legacy-thread" {
		t.Fatal("legacy ProviderSessionID fallback failed")
	}
}

func TestWorkerEnvOverlayPropagatesLineageWithCodexHome(t *testing.T) {
	authHome := t.TempDir()
	if err := os.WriteFile(filepath.Join(authHome, "auth.json"), []byte(`{"token":"test"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	overlays := make(map[string]map[string]string)
	backend := &executionFakeBackend{name: "codex"}
	backend.start = func(_ context.Context, opts engine.SessionOpts) (engine.Session, error) {
		copied := make(map[string]string, len(opts.EnvOverlay))
		for k, v := range opts.EnvOverlay {
			copied[k] = v
		}
		overlays[opts.EnvOverlay["AGENTBUS_JOB_ID"]] = copied
		return &executionFakeSession{
			turn: func(_ context.Context, input engine.TurnInput) (<-chan engine.Event, error) {
				input.OnProcessStart(engine.ProcessRef{PID: 6201, PGID: 6201, StartTime: "env-overlay-token"}, 0)
				return executionEvents(engine.Event{Type: engine.EventResultMessage, Text: "ok"}), nil
			},
		}, nil
	}

	server := newTestServer(t, t.TempDir(), Config{
		Backends:      []engine.Backend{backend},
		CodexAuthHome: authHome,
	})
	cwd := t.TempDir()
	origin := &protocol.JobOrigin{Harness: "agy", SessionID: "conv-env-1"}

	parentParams := submissionParams("env-ws", "parent", "codex", cwd, "parent work")
	parentParams.TaskSpec.Origin = origin
	parentRes := submitResultForTest(t, submitForTest(t, server, parentParams))

	childParams := submissionParams("env-ws", "child", "codex", cwd, "child work")
	childParams.TaskSpec.ParentJobID = parentRes.JobID
	childRes := submitResultForTest(t, submitForTest(t, server, childParams))

	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{parentRes.JobID, childRes.JobID} {
		rec, err := store.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		runExecution(t, server, rec)
	}

	parentEnv := overlays[parentRes.JobID]
	if parentEnv["AGENTBUS_JOB_ID"] != parentRes.JobID ||
		parentEnv["AGENTBUS_ORIGIN_HARNESS"] != "agy" ||
		parentEnv["AGENTBUS_ORIGIN_SESSION_ID"] != "conv-env-1" ||
		parentEnv["CODEX_HOME"] == "" {
		t.Fatalf("parent EnvOverlay = %#v", parentEnv)
	}
	if _, hasParent := parentEnv["AGENTBUS_PARENT_JOB_ID"]; hasParent {
		t.Fatalf("top-level job unexpectedly set AGENTBUS_PARENT_JOB_ID: %#v", parentEnv)
	}

	childEnv := overlays[childRes.JobID]
	if childEnv["AGENTBUS_JOB_ID"] != childRes.JobID ||
		childEnv["AGENTBUS_PARENT_JOB_ID"] != parentRes.JobID ||
		childEnv["AGENTBUS_ORIGIN_HARNESS"] != "agy" ||
		childEnv["AGENTBUS_ORIGIN_SESSION_ID"] != "conv-env-1" ||
		childEnv["CODEX_HOME"] == "" {
		t.Fatalf("child EnvOverlay = %#v", childEnv)
	}
}

func TestJobListLineageFiltersAndComposition(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "fake"}}})
	cwd := t.TempDir()

	submitWith := func(reqID, parentID string, origin *protocol.JobOrigin, tags map[string]string) protocol.JobSubmitResult {
		params := submissionParams("filter-ws", reqID, "fake", cwd, "task "+reqID)
		params.TaskSpec.ParentJobID = parentID
		params.TaskSpec.Origin = origin
		if tags != nil {
			params.TaskSpec.Tags = &tags
		}
		return submitResultForTest(t, submitForTest(t, server, params))
	}

	originA := &protocol.JobOrigin{Harness: "agy", SessionID: "sess-A"}
	originB := &protocol.JobOrigin{Harness: "claude", SessionID: "sess-B"}

	rootA := submitWith("root-a", "", originA, map[string]string{"role": "root"})
	childA := submitWith("child-a", rootA.JobID, nil, map[string]string{"role": "worker"})
	grandA := submitWith("grand-a", childA.JobID, nil, map[string]string{"role": "worker"})
	rootB := submitWith("root-b", "", originB, map[string]string{"role": "root"})

	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.MarkTerminal(childA.JobID, jobstore.TerminalUpdate{
		State: protocol.PublicStateCompleted, Cleanup: protocol.CleanupClean, FinishedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	legacySpec := mustJSON(t, protocol.TaskSpec{Backend: "fake", CWD: cwd, Prompt: "legacy", Intent: engine.IntentInspect})
	legacyRec, _, err := store.SubmitTx(jobstore.RequestKey{WorkspaceKey: "filter-ws", RequestID: "legacy-root"}, legacySpec, func(id string) (jobstore.Record, error) {
		return jobstore.Record{JobID: id, Backend: "fake", CWD: cwd, Intent: engine.IntentInspect}, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	listIDs := func(params protocol.JobListParams) []string {
		out := server.handleJobList(mustJSON(t, params))
		if out.err != nil {
			t.Fatalf("job.list(%+v) error = %#v", params, out.err)
		}
		jobs := out.result.(protocol.JobListResult).Jobs
		ids := make([]string, 0, len(jobs))
		for _, job := range jobs {
			ids = append(ids, job.JobID)
		}
		slices.Sort(ids)
		return ids
	}

	wantParent := []string{childA.JobID}
	if got := listIDs(protocol.JobListParams{ParentJobID: rootA.JobID}); !slices.Equal(got, wantParent) {
		t.Fatalf("filter parentJobId = %v, want %v", got, wantParent)
	}

	wantRootA := []string{rootA.JobID, childA.JobID, grandA.JobID}
	slices.Sort(wantRootA)
	if got := listIDs(protocol.JobListParams{RootJobID: rootA.JobID}); !slices.Equal(got, wantRootA) {
		t.Fatalf("filter rootJobId(A) = %v, want %v", got, wantRootA)
	}

	if got := listIDs(protocol.JobListParams{RootJobID: legacyRec.JobID}); !slices.Equal(got, []string{legacyRec.JobID}) {
		t.Fatalf("filter rootJobId(legacy) = %v, want [%s]", got, legacyRec.JobID)
	}

	if got := listIDs(protocol.JobListParams{OriginSessionID: "sess-B"}); !slices.Equal(got, []string{rootB.JobID}) {
		t.Fatalf("filter originSessionId(B) = %v, want [%s]", got, rootB.JobID)
	}

	// AND composition across rootJobId + originSessionId + states + tags.
	gotComposed := listIDs(protocol.JobListParams{
		RootJobID:       rootA.JobID,
		OriginSessionID: "sess-A",
		States:          []protocol.PublicState{protocol.PublicStateCompleted},
		Tags:            map[string]string{"role": "worker"},
	})
	if !slices.Equal(gotComposed, []string{childA.JobID}) {
		t.Fatalf("composed filter = %v, want [%s]", gotComposed, childA.JobID)
	}
	if gotEmpty := listIDs(protocol.JobListParams{
		RootJobID:       rootA.JobID,
		OriginSessionID: "sess-B",
		States:          []protocol.PublicState{protocol.PublicStateQueued, protocol.PublicStateCompleted},
	}); len(gotEmpty) != 0 {
		t.Fatalf("contradictory composed filter = %v, want empty", gotEmpty)
	}
}

func TestLineageLogEmitsStartedAndTerminalWithoutPayloadsAndSurvivesPrune(t *testing.T) {
	const (
		secretPrompt = "SECRET_PROMPT_DO_NOT_LEAK_IN_LINEAGE"
		secretResult = "SECRET_RESULT_DO_NOT_LEAK_IN_LINEAGE"
		secretTagVal = "SECRET_TAG_DO_NOT_LEAK_IN_LINEAGE"
	)

	backend := &executionFakeBackend{name: "fake"}
	backend.start = func(context.Context, engine.SessionOpts) (engine.Session, error) {
		return &executionFakeSession{
			turn: func(_ context.Context, input engine.TurnInput) (<-chan engine.Event, error) {
				input.OnProcessStart(engine.ProcessRef{PID: 6301, PGID: 6301, StartTime: "lineage-log-token"}, 0)
				return executionEvents(
					engine.Event{Type: engine.EventResultMessage, Text: secretResult},
					engine.Event{Type: engine.EventTurnFinal, TurnFinal: &engine.TurnFinalObservation{BackendSessionID: "provider-sess-77"}},
				), nil
			},
		}, nil
	}

	stateRoot := t.TempDir()
	server := newTestServer(t, stateRoot, Config{Backends: []engine.Backend{backend}})
	cwd := t.TempDir()
	tags := map[string]string{"secret": secretTagVal}
	params := submissionParams("log-ws", "run-1", "fake", cwd, secretPrompt)
	params.TaskSpec.Origin = &protocol.JobOrigin{Harness: "agy", SessionID: "conv-log-1"}
	params.TaskSpec.Tags = &tags
	submitted := submitResultForTest(t, submitForTest(t, server, params))

	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	queued, err := store.Get(submitted.JobID)
	if err != nil {
		t.Fatal(err)
	}
	runExecution(t, server, queued)

	// Also exercise queued cancellation and restart reconciliation terminal emissions.
	queuedParams := submissionParams("log-ws", "cancel-1", "fake", cwd, secretPrompt)
	queuedParams.TaskSpec.ParentJobID = submitted.JobID
	queuedCancel := submitResultForTest(t, submitForTest(t, server, queuedParams))
	cancelOut := server.handleJobCancel(mustJSON(t, protocol.JobCancelParams{JobID: queuedCancel.JobID}))
	if cancelOut.err != nil {
		t.Fatalf("cancel queued error = %#v", cancelOut.err)
	}

	recoveredParams := submissionParams("log-ws", "recover-1", "fake", cwd, secretPrompt)
	recoveredParams.TaskSpec.ParentJobID = submitted.JobID
	recovered := submitResultForTest(t, submitForTest(t, server, recoveredParams))
	if err := server.reconcileRecoveredJobs(store); err != nil {
		t.Fatalf("reconcileRecoveredJobs: %v", err)
	}

	lineagePath := filepath.Join(stateRoot, lineageFilename)
	info, err := os.Stat(lineagePath)
	if err != nil {
		t.Fatalf("stat lineage.jsonl: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("lineage.jsonl mode = %o, want 0600", info.Mode().Perm())
	}

	raw, err := os.ReadFile(lineagePath)
	if err != nil {
		t.Fatalf("read lineage.jsonl: %v", err)
	}
	for _, forbidden := range []string{secretPrompt, secretResult, secretTagVal} {
		if bytes.Contains(raw, []byte(forbidden)) {
			t.Fatalf("lineage.jsonl leaked forbidden text %q:\n%s", forbidden, raw)
		}
	}

	events := readLineageEvents(t, lineagePath)
	if len(events) != 4 {
		t.Fatalf("lineage events count = %d, want 4 (started, terminal, canceled, recovered): %#v", len(events), events)
	}
	if events[0].Event != lineageEventStarted || events[0].JobID != submitted.JobID || events[0].State != protocol.PublicStateRunning || events[0].StartedAt == nil || events[0].FinishedAt != nil || events[0].RootJobID != submitted.JobID || events[0].Origin == nil || events[0].Origin.SessionID != "conv-log-1" {
		t.Fatalf("event[0] = %#v", events[0])
	}
	if events[1].Event != lineageEventTerminal || events[1].JobID != submitted.JobID || events[1].State != protocol.PublicStateCompleted || events[1].StartedAt == nil || events[1].FinishedAt == nil || events[1].ProviderSessionID != "provider-sess-77" {
		t.Fatalf("event[1] = %#v", events[1])
	}
	if events[2].Event != lineageEventTerminal || events[2].JobID != queuedCancel.JobID || events[2].State != protocol.PublicStateCanceled || events[2].ParentJobID != submitted.JobID || events[2].RootJobID != submitted.JobID || events[2].StartedAt != nil || events[2].FinishedAt == nil {
		t.Fatalf("event[2] = %#v", events[2])
	}
	if events[3].Event != lineageEventTerminal || events[3].JobID != recovered.JobID || events[3].State != protocol.PublicStateFailed || events[3].ParentJobID != submitted.JobID || events[3].RootJobID != submitted.JobID || events[3].FinishedAt == nil {
		t.Fatalf("event[3] = %#v", events[3])
	}

	// Verify artifacts.prune does not remove lineage.jsonl.
	dryRun := false
	pruneOut := server.handleArtifactsPrune(mustJSON(t, protocol.ArtifactsPruneParams{
		DryRun:              &dryRun,
		SuccessfulOlderThan: "1ns",
		FailedOlderThan:     "1ns",
	}))
	if pruneOut.err != nil {
		t.Fatalf("artifacts.prune error = %#v", pruneOut.err)
	}
	afterPrune, err := os.ReadFile(lineagePath)
	if err != nil || !bytes.Equal(afterPrune, raw) {
		t.Fatalf("lineage.jsonl altered or removed by prune: err=%v", err)
	}
}

func readLineageEvents(t *testing.T, path string) []lineageEvent {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if len(raw) == 0 || raw[len(raw)-1] != '\n' {
		t.Fatalf("%s must end with newline: %q", path, raw)
	}
	lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	events := make([]lineageEvent, 0, len(lines))
	for _, line := range lines {
		var ev lineageEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("unmarshal lineage line %q: %v", line, err)
		}
		events = append(events, ev)
	}
	return events
}
