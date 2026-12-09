package protocol

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/charlesnpx/agentbus/engine"
)

func TestWireGoldenJSONRoundTrip(t *testing.T) {
	requested := int64(1234)
	remainingMs := int64(5000)
	model := "gpt-5"
	effort := "high"
	empty := ""
	tags := map[string]string{"team": "core"}
	emptyTags := map[string]string{}
	createdAt := time.Date(2025, time.January, 2, 3, 4, 5, 0, time.UTC)
	startedAt := time.Date(2025, time.January, 2, 3, 5, 5, 0, time.UTC)
	finishedAt := time.Date(2025, time.January, 2, 3, 6, 5, 0, time.UTC)
	updatedAt := time.Date(2025, time.January, 2, 3, 7, 5, 0, time.UTC)
	lastItemAt := time.Date(2025, time.January, 2, 3, 7, 6, 0, time.UTC)
	lastActivityAt := time.Date(2025, time.January, 2, 3, 7, 7, 0, time.UTC)
	sessionDiscardedAt := time.Date(2025, time.January, 2, 3, 8, 5, 0, time.UTC)
	itemCount := 2
	timeout := &engine.TimeoutResolution{
		Requested: &requested,
		Effective: 2345,
		Source:    engine.TimeoutSourceClient,
	}
	contract := &ContractResult{
		SchemaSHA256: "schema-sha",
		Evaluated:    true,
		Compliant:    true,
		Attempts:     2,
		Violations:   []string{"/answer"},
	}
	result := &ResultInfoWire{
		Text:       "answer",
		ResultPath: "/results/job-1",
		SHA256:     "result-sha",
		Bytes:      42,
	}
	stdoutTruncated := false
	stderrTruncated := false
	logPaths := &LogPathsWire{
		Stdout:          "/logs/job-1.out",
		StdoutTruncated: &stdoutTruncated,
		Stderr:          "/logs/job-1.err",
		StderrTruncated: &stderrTruncated,
	}
	summaryContract := &ContractVerdict{Evaluated: true, Compliant: false}
	record := JobRecordWire{
		JobID:           "job-1",
		WorkspaceKey:    "workspace-1",
		RequestID:       "request-1",
		Backend:         "codex",
		InputMode:       InputModeFixed,
		State:           PublicStateCompleted,
		Tags:            map[string]string{"team": "core"},
		CreatedAt:       createdAt,
		QueuedAt:        createdAt,
		StartedAt:       &startedAt,
		FinishedAt:      &finishedAt,
		Timeout:         timeout,
		Deadline:        &finishedAt,
		RemainingMs:     &remainingMs,
		Resumable:       &ResumableProjection{Eligible: true, Reason: "retained backend session is available"},
		ModelRequested:  &model,
		EffortRequested: &effort,
		Result:          result,
		Contract:        contract,
		Failure:         &JobFailureWire{Class: FailureClassBackendError, Reason: "backend stopped", ProviderCode: "rate_limit_error", ProviderMessage: "weekly limit", Stage: "turn", RetryAfter: &finishedAt},
		Diagnostics:     []string{"capture warning: raw stdout log stopped after 128 bytes: no space left on device"},
		Cleanup:         CleanupUncertain,
		LogsPruned:      true,
		LogPaths:        logPaths,
		ModelReported:   "gpt-5",
		EffortReported:  "high",
		Intent:          engine.IntentEdit, Selection: &InvocationSelection{Model: "gpt-5", Effort: "high"},
		SessionDiscardedAt: &sessionDiscardedAt,
		Steers:             []SteerSummaryWire{},
		CancellationReason: CancellationReasonOperator,
		Queue:              &QueueProjection{Position: 2, BackendRunning: 1, BackendLimit: 3, Running: 4, Limit: 5},
	}
	summary := JobSummaryWire{
		JobID:          "job-1",
		Backend:        "codex",
		State:          PublicStateFailed,
		Tags:           map[string]string{"team": "core"},
		Cleanup:        CleanupUncertain,
		CreatedAt:      createdAt,
		QueuedAt:       createdAt,
		UpdatedAt:      updatedAt,
		ModelReported:  "gpt-5",
		EffortReported: "high",
		FailureClass:   FailureClassBackendError,
		Contract:       summaryContract,
		ItemCount:      &itemCount,
		LastItemAt:     &lastItemAt,
		LastActivityAt: &lastActivityAt,
		Liveness:       LivenessAlive,
	}
	taskSpec := TaskSpec{
		Backend:      "codex",
		CWD:          "/workspace",
		Prompt:       "do work",
		Intent:       engine.IntentEdit,
		ResumeJobID:  "job_previous",
		Model:        &model,
		Effort:       &effort,
		TimeoutMS:    &requested,
		OutputSchema: json.RawMessage(`{"type":"object"}`),
		Tags:         &tags,
	}
	since := time.Date(2025, time.January, 2, 3, 7, 0, 0, time.UTC)
	sinceOrdinal := 4
	last := 3
	limit := 2
	transcriptParams := JobTranscriptParams{
		JobID:        "job-1",
		Kinds:        []string{"message", "error"},
		Since:        &since,
		SinceOrdinal: &sinceOrdinal,
		Last:         &last,
		Limit:        &limit,
	}
	transcript := JobTranscriptResult{
		State:     PublicStateRunning,
		Liveness:  LivenessAlive,
		ItemCount: 2,
		Counts: map[string]int{
			"message": 1, "tool": 1, "fileChange": 0, "warning": 0, "error": 0,
		},
		FirstAt: &createdAt,
		LastAt:  &lastItemAt,
		Items: []TranscriptItem{{
			Ordinal: 7, At: lastItemAt, Kind: "message", Text: "answer", Truncated: false,
		}},
		Gap: false,
	}

	const recordJSON = `{"jobId":"job-1","workspaceKey":"workspace-1","requestId":"request-1","backend":"codex","inputMode":"fixed","state":"completed","tags":{"team":"core"},"createdAt":"2025-01-02T03:04:05Z","queuedAt":"2025-01-02T03:04:05Z","startedAt":"2025-01-02T03:05:05Z","finishedAt":"2025-01-02T03:06:05Z","timeout":{"requested":1234,"effective":2345,"source":"client"},"deadline":"2025-01-02T03:06:05Z","remainingMs":5000,"resumable":{"eligible":true,"reason":"retained backend session is available"},"modelRequested":"gpt-5","effortRequested":"high","result":{"text":"answer","resultPath":"/results/job-1","sha256":"result-sha","bytes":42},"contract":{"schemaSha256":"schema-sha","evaluated":true,"compliant":true,"attempts":2,"violations":["/answer"]},"failure":{"class":"backend_error","reason":"backend stopped","providerCode":"rate_limit_error","providerMessage":"weekly limit","stage":"turn","retryAfter":"2025-01-02T03:06:05Z"},"diagnostics":["capture warning: raw stdout log stopped after 128 bytes: no space left on device"],"cleanup":"uncertain","logsPruned":true,"logPaths":{"stdout":"/logs/job-1.out","stdoutTruncated":false,"stderr":"/logs/job-1.err","stderrTruncated":false},"modelReported":"gpt-5","effortReported":"high","intent":"edit","selection":{"model":"gpt-5","effort":"high"},"sessionDiscardedAt":"2025-01-02T03:08:05Z","steers":[],"cancellationReason":"operator","queue":{"position":2,"backendRunning":1,"backendLimit":3,"running":4,"limit":5}}`
	const summaryJSON = `{"jobId":"job-1","backend":"codex","state":"failed","tags":{"team":"core"},"cleanup":"uncertain","createdAt":"2025-01-02T03:04:05Z","queuedAt":"2025-01-02T03:04:05Z","updatedAt":"2025-01-02T03:07:05Z","modelReported":"gpt-5","effortReported":"high","failureClass":"backend_error","contract":{"evaluated":true,"compliant":false},"itemCount":2,"lastItemAt":"2025-01-02T03:07:06Z","lastActivityAt":"2025-01-02T03:07:07Z","liveness":"alive"}`

	tests := []struct {
		name  string
		value any
		new   func() any
		want  string
	}{
		{
			name:  "PublicState",
			value: PublicStateCompleted,
			new:   func() any { return new(PublicState) },
			want:  `"completed"`,
		},
		{
			name:  "FailureClass",
			value: FailureClassBackendUnavailable,
			new:   func() any { return new(FailureClass) },
			want:  `"backend_unavailable"`,
		},
		{
			name:  "Cleanup",
			value: CleanupUncertain,
			new:   func() any { return new(Cleanup) },
			want:  `"uncertain"`,
		},
		{
			name:  "ContractResult",
			value: *contract,
			new:   func() any { return new(ContractResult) },
			want:  `{"schemaSha256":"schema-sha","evaluated":true,"compliant":true,"attempts":2,"violations":["/answer"]}`,
		},
		{
			name: "TaskSpec supplied-empty optional fields",
			value: TaskSpec{
				Backend: "codex",
				CWD:     "/workspace",
				Prompt:  "do work",
				Intent:  engine.IntentEdit,
				Model:   &empty,
				Effort:  &empty,
				Tags:    &emptyTags,
			},
			new:  func() any { return new(TaskSpec) },
			want: `{"backend":"codex","cwd":"/workspace","prompt":"do work","intent":"edit","model":"","effort":"","tags":{}}`,
		},
		{
			name: "TaskSpec absent optional fields",
			value: TaskSpec{
				Backend: "codex",
				CWD:     "/workspace",
				Prompt:  "do work",
				Intent:  engine.IntentEdit,
			},
			new:  func() any { return new(TaskSpec) },
			want: `{"backend":"codex","cwd":"/workspace","prompt":"do work","intent":"edit"}`,
		},
		{
			name:  "TaskSpec explicit input mode",
			value: TaskSpec{Backend: "codex", CWD: "/workspace", Prompt: "do work", Intent: engine.IntentEdit, InputMode: InputModeSteerable},
			new:   func() any { return new(TaskSpec) },
			want:  `{"backend":"codex","cwd":"/workspace","prompt":"do work","intent":"edit","inputMode":"steerable"}`,
		},
		{
			name:  "JobSubmitParams",
			value: JobSubmitParams{WorkspaceKey: "workspace-1", RequestID: "request-1", TaskSpec: taskSpec},
			new:   func() any { return new(JobSubmitParams) },
			want:  `{"workspaceKey":"workspace-1","requestId":"request-1","taskSpec":{"backend":"codex","cwd":"/workspace","prompt":"do work","intent":"edit","resumeJobId":"job_previous","model":"gpt-5","effort":"high","timeoutMs":1234,"outputSchema":{"type":"object"},"tags":{"team":"core"}}}`,
		},
		{
			name:  "JobSubmitResult",
			value: JobSubmitResult{JobID: "job-1", Intent: engine.IntentEdit, State: PublicStateQueued, Deduplicated: true, Timeout: timeout},
			new:   func() any { return new(JobSubmitResult) },
			want:  `{"jobId":"job-1","intent":"edit","state":"queued","deduplicated":true,"timeout":{"requested":1234,"effective":2345,"source":"client"}}`,
		},
		{
			name:  "JobGetParams",
			value: JobGetParams{JobID: "job-1"},
			new:   func() any { return new(JobGetParams) },
			want:  `{"jobId":"job-1"}`,
		},
		{
			name:  "JobSteerParams",
			value: JobSteerParams{JobID: "job-1", MessageID: "message-1", Text: "continue"},
			new:   func() any { return new(JobSteerParams) },
			want:  `{"jobId":"job-1","messageId":"message-1","text":"continue"}`,
		},
		{
			name:  "JobSteerResult",
			value: JobSteerResult{JobID: "job-1", MessageID: "message-1", Status: SteerStatusAdmitted, Mechanism: "", Reason: "", Deduplicated: false},
			new:   func() any { return new(JobSteerResult) },
			want:  `{"jobId":"job-1","messageId":"message-1","status":"admitted","mechanism":"","reason":"","deduplicated":false}`,
		},
		{
			name:  "JobGet single response",
			value: record,
			new:   func() any { return new(JobRecordWire) },
			want:  recordJSON,
		},
		{
			name:  "JobListParams",
			value: JobListParams{WorkspaceKey: "workspace-1", Tags: tags, States: []PublicState{PublicStateQueued, PublicStateRunning}},
			new:   func() any { return new(JobListParams) },
			want:  `{"workspaceKey":"workspace-1","tags":{"team":"core"},"states":["queued","running"]}`,
		},
		{
			name:  "JobList response",
			value: JobListResult{Jobs: []JobSummaryWire{summary}},
			new:   func() any { return new(JobListResult) },
			want:  `{"jobs":[` + summaryJSON + `]}`,
		},
		{
			name: "JobWaitParams",
			value: JobWaitParams{
				JobIDs:            []string{"job-1", "job-2"},
				WorkspaceKey:      "workspace-1",
				Tags:              tags,
				Cursor:            "cursor-1",
				IgnoreFinished:    true,
				TimeoutMS:         180000,
				QuietAfterMS:      60000,
				QueuedAfterMS:     300000,
				FirstCheckAfterMS: 30000,
			},
			new:  func() any { return new(JobWaitParams) },
			want: `{"jobIds":["job-1","job-2"],"workspaceKey":"workspace-1","tags":{"team":"core"},"cursor":"cursor-1","ignoreFinished":true,"timeoutMs":180000,"quietAfterMs":60000,"queuedAfterMs":300000,"firstCheckAfterMs":30000}`,
		},
		{
			name: "WaitEventWire",
			value: WaitEventWire{
				Event:          WaitEventQuiet,
				JobID:          "job-1",
				Backend:        "codex",
				State:          PublicStateRunning,
				Liveness:       LivenessAlive,
				Tags:           tags,
				QueuedAt:       createdAt,
				StartedAt:      &startedAt,
				LastActivityAt: &lastActivityAt,
				FinishedAt:     &finishedAt,
			},
			new:  func() any { return new(WaitEventWire) },
			want: `{"event":"quiet","jobId":"job-1","backend":"codex","state":"running","liveness":"alive","tags":{"team":"core"},"queuedAt":"2025-01-02T03:04:05Z","startedAt":"2025-01-02T03:05:05Z","lastActivityAt":"2025-01-02T03:07:07Z","finishedAt":"2025-01-02T03:06:05Z"}`,
		},
		{
			name: "JobWaitResult",
			value: JobWaitResult{
				Events: []WaitEventWire{{
					Event:      WaitEventFinished,
					JobID:      "job-1",
					Backend:    "codex",
					State:      PublicStateCompleted,
					QueuedAt:   createdAt,
					FinishedAt: &finishedAt,
				}},
				Cursor:   "e30",
				TimedOut: false,
			},
			new:  func() any { return new(JobWaitResult) },
			want: `{"events":[{"event":"finished","jobId":"job-1","backend":"codex","state":"completed","queuedAt":"2025-01-02T03:04:05Z","finishedAt":"2025-01-02T03:06:05Z"}],"cursor":"e30","timedOut":false}`,
		},
		{
			name:  "JobWaitResult timed out",
			value: JobWaitResult{Events: []WaitEventWire{}, Cursor: "e30", TimedOut: true},
			new:   func() any { return new(JobWaitResult) },
			want:  `{"events":[],"cursor":"e30","timedOut":true}`,
		},
		{
			name:  "JobTranscriptParams",
			value: transcriptParams,
			new:   func() any { return new(JobTranscriptParams) },
			want:  `{"jobId":"job-1","kinds":["message","error"],"since":"2025-01-02T03:07:00Z","sinceOrdinal":4,"last":3,"limit":2}`,
		},
		{
			name:  "JobTranscriptResult",
			value: transcript,
			new:   func() any { return new(JobTranscriptResult) },
			want:  `{"state":"running","liveness":"alive","itemCount":2,"counts":{"message":1,"tool":1,"fileChange":0,"warning":0,"error":0},"firstAt":"2025-01-02T03:04:05Z","lastAt":"2025-01-02T03:07:06Z","items":[{"ordinal":7,"at":"2025-01-02T03:07:06Z","kind":"message","text":"answer","truncated":false}],"gap":false}`,
		},
		{
			name:  "JobCancelParams",
			value: JobCancelParams{JobID: "job-1"},
			new:   func() any { return new(JobCancelParams) },
			want:  `{"jobId":"job-1"}`,
		},
		{
			name:  "JobCancelResult",
			value: JobCancelResult{JobID: "job-1", State: PublicStateCanceled},
			new:   func() any { return new(JobCancelResult) },
			want:  `{"jobId":"job-1","state":"canceled"}`,
		},
		{
			name: "HelloResult",
			value: HelloResult{
				ProtocolVersion: Version,
				BackendMetadata: []BackendInfo{{Name: "codex", Models: []string{"gpt-5"}, Efforts: []string{"high"}}},
			},
			new:  func() any { return new(HelloResult) },
			want: `{"protocolVersion":4,"daemonRelease":"","backends":[{"backend":"codex","models":["gpt-5"],"efforts":["high"]}]}`,
		},
		{
			name:  "JobFailureWire",
			value: JobFailureWire{Class: FailureClassBackendError, Reason: "backend stopped"},
			new:   func() any { return new(JobFailureWire) },
			want:  `{"class":"backend_error","reason":"backend stopped"}`,
		},
		{
			name:  "ResultInfoWire",
			value: *result,
			new:   func() any { return new(ResultInfoWire) },
			want:  `{"text":"answer","resultPath":"/results/job-1","sha256":"result-sha","bytes":42}`,
		},
		{
			name:  "LogPathsWire",
			value: *logPaths,
			new:   func() any { return new(LogPathsWire) },
			want:  `{"stdout":"/logs/job-1.out","stdoutTruncated":false,"stderr":"/logs/job-1.err","stderrTruncated":false}`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := json.Marshal(test.value)
			if err != nil {
				t.Fatal(err)
			}
			assertJSONEquivalent(t, got, []byte(test.want))

			decoded := test.new()
			if err := json.Unmarshal(got, decoded); err != nil {
				t.Fatal(err)
			}
			if got := reflect.ValueOf(decoded).Elem().Interface(); !reflect.DeepEqual(got, test.value) {
				t.Fatalf("round trip = %#v, want %#v", got, test.value)
			}

			valueType := reflect.TypeOf(test.value)
			if valueType.Kind() == reflect.Struct {
				assertZeroValueOmitsOmitEmpty(t, reflect.New(valueType).Elem().Interface())
			}
		})
	}
}

func TestWireEnumMethods(t *testing.T) {
	t.Run("PublicState.IsTerminal", func(t *testing.T) {
		tests := []struct {
			state PublicState
			want  bool
		}{
			{PublicStateQueued, false},
			{PublicStateRunning, false},
			{PublicStateCompleted, true},
			{PublicStateFailed, true},
			{PublicStateCanceled, true},
			{PublicStateUnknown, true},
			{PublicState("invalid"), false},
		}
		for _, test := range tests {
			if got := test.state.IsTerminal(); got != test.want {
				t.Errorf("%q IsTerminal() = %t, want %t", test.state, got, test.want)
			}
		}
	})

	t.Run("PublicState.Valid", func(t *testing.T) {
		for _, state := range []PublicState{
			PublicStateQueued,
			PublicStateRunning,
			PublicStateCompleted,
			PublicStateFailed,
			PublicStateCanceled,
			PublicStateUnknown,
		} {
			if !state.Valid() {
				t.Errorf("%q Valid() = false, want true", state)
			}
		}
		if PublicState("invalid").Valid() {
			t.Error("invalid PublicState Valid() = true, want false")
		}
	})

	t.Run("FailureClass.Valid", func(t *testing.T) {
		tests := []struct {
			class FailureClass
			want  bool
		}{
			{FailureClassBackendUnavailable, true},
			{FailureClassProviderOverloaded, true},
			{FailureClassModelUnavailable, true},
			{FailureClassContentPolicy, true},
			{FailureClassAuthentication, true},
			{FailureClassBackendError, true},
			{FailureClassTimeout, true},
			{FailureClassInterrupted, true},
			{FailureClassInternal, true},
			{FailureClassStorage, true},
			{FailureClass("invalid"), false},
		}
		for _, test := range tests {
			if got := test.class.Valid(); got != test.want {
				t.Errorf("%q Valid() = %t, want %t", test.class, got, test.want)
			}
		}
	})

	t.Run("Cleanup.Valid", func(t *testing.T) {
		tests := []struct {
			cleanup Cleanup
			want    bool
		}{
			{CleanupClean, true},
			{CleanupUncertain, true},
			{Cleanup("invalid"), false},
		}
		for _, test := range tests {
			if got := test.cleanup.Valid(); got != test.want {
				t.Errorf("%q Valid() = %t, want %t", test.cleanup, got, test.want)
			}
		}
	})

	t.Run("WaitEventKind.Valid", func(t *testing.T) {
		tests := []struct {
			kind WaitEventKind
			want bool
		}{
			{WaitEventFinished, true},
			{WaitEventProcessGone, true},
			{WaitEventQuiet, true},
			{WaitEventQueuedTooLong, true},
			{WaitEventFirstCheck, true},
			{WaitEventKind("invalid"), false},
		}
		for _, test := range tests {
			if got := test.kind.Valid(); got != test.want {
				t.Errorf("%q Valid() = %t, want %t", test.kind, got, test.want)
			}
		}
	})
}

func assertJSONEquivalent(t *testing.T, got, want []byte) {
	t.Helper()
	var gotValue any
	if err := json.Unmarshal(got, &gotValue); err != nil {
		t.Fatalf("decode actual JSON: %v", err)
	}
	var wantValue any
	if err := json.Unmarshal(want, &wantValue); err != nil {
		t.Fatalf("decode expected JSON: %v", err)
	}
	if !reflect.DeepEqual(gotValue, wantValue) {
		t.Fatalf("JSON value = %#v, want %#v", gotValue, wantValue)
	}
}

func assertZeroValueOmitsOmitEmpty(t *testing.T, value any) {
	t.Helper()

	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &fields); err != nil {
		t.Fatal(err)
	}

	valueType := reflect.TypeOf(value)
	for i := 0; i < valueType.NumField(); i++ {
		field := valueType.Field(i)
		name, options, _ := strings.Cut(field.Tag.Get("json"), ",")
		// ResultInfoWire has a custom marshaler: an inline empty result is
		// represented as an empty string rather than omitted.
		if valueType == reflect.TypeOf(ResultInfoWire{}) && name == "text" {
			continue
		}
		if name == "-" || !strings.Contains(","+options+",", ",omitempty,") {
			continue
		}
		if _, ok := fields[name]; ok {
			t.Errorf("zero %s includes omitempty field %q in %s", valueType, name, encoded)
		}
	}
}

func TestResultInfoWireInlineAndElidedText(t *testing.T) {
	for _, test := range []struct {
		name string
		info ResultInfoWire
		want bool
	}{
		{name: "empty inline", info: ResultInfoWire{Bytes: 0}, want: true},
		{name: "below cap", info: ResultInfoWire{Text: "answer", Bytes: engine.DefaultInlineResultCap - 1}, want: true},
		{name: "at cap", info: ResultInfoWire{Bytes: engine.DefaultInlineResultCap}, want: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			encoded, err := json.Marshal(test.info)
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(encoded, &fields); err != nil {
				t.Fatal(err)
			}
			text, present := fields["text"]
			if present != test.want {
				t.Fatalf("text presence = %v, want %v: %s", present, test.want, encoded)
			}
			if present {
				var got string
				if err := json.Unmarshal(text, &got); err != nil || got != test.info.Text {
					t.Fatalf("text = %s, want %q: %v", text, test.info.Text, err)
				}
			}
		})
	}
}
