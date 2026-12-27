package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	agentclient "github.com/charlesnpx/agentbus/client"
	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/internal/daemonlaunch"
	"github.com/charlesnpx/agentbus/internal/protocol"
)

func TestVersionReportsBothVersions(t *testing.T) {
	a := testApp(t)
	code, stdout, stderr := runTestCLI(t, a, []string{"version"})
	if code != 0 || stderr != "" {
		t.Fatalf("version exit=%d stderr=%q", code, stderr)
	}
	if stdout != "agentbus test protocol 4\n" {
		t.Fatalf("human version output = %q", stdout)
	}

	code, stdout, stderr = runTestCLI(t, a, []string{"version", "--json"})
	if code != 0 || stderr != "" {
		t.Fatalf("JSON version exit=%d stderr=%q", code, stderr)
	}
	var got versionOutput
	decodeJSON(t, stdout, &got)
	if got.Version != "test" || got.Schema != cliJSONSchema || got.ProtocolVersion != protocol.Version {
		t.Fatalf("version output = %+v", got)
	}
}

func TestReleaseNoticeAndEmptyConfiguredDefault(t *testing.T) {
	var out bytes.Buffer
	printReleaseNotice(&out, "0.18.0", agentclient.HelloResult{ProtocolVersion: 4, DaemonRelease: "0.18.0", DaemonExecutable: "/agentbus"})
	if out.Len() != 0 {
		t.Fatalf("matching release notice: %q", out.String())
	}
	printReleaseNotice(&out, "0.18.0", agentclient.HelloResult{ProtocolVersion: 4, DaemonRelease: "0.18.1", DaemonExecutable: "/agentbus"})
	if !strings.Contains(out.String(), "0.18.0") || !strings.Contains(out.String(), "0.18.1") || !strings.Contains(out.String(), "/agentbus") {
		t.Fatalf("release notice: %q", out.String())
	}
	out.Reset()
	printReleaseNotice(&out, "dev", agentclient.HelloResult{ProtocolVersion: 4, DaemonRelease: "unknown"})
	if !strings.Contains(out.String(), "unknown") {
		t.Fatalf("unknown release notice: %q", out.String())
	}
	t.Setenv("AGENTBUS_CODEX_DEFAULT_MODEL", "")
	if _, err := configuredBackendDefaults(); err == nil {
		t.Fatal("empty configured model was accepted")
	}
}

func TestBackendsCommandUsesBackendInspectionResult(t *testing.T) {
	a := testApp(t)
	client := &fakeProtocolClient{backends: agentclient.BackendInspectResult{Backends: []agentclient.BackendInspection{
		{Backend: "codex", ExecutablePath: "/opt/codex", Version: "codex 1.2.3", DefaultModel: "gpt-5", DefaultEffort: "high"},
		{Backend: "claude", Error: "--version failed: exit status 1"},
	}}}
	a.clientConnect = fakeConnector(client)
	code, stdout, stderr := runTestCLI(t, a, []string{"backends"})
	if code != 0 || stderr != "" || !strings.Contains(stdout, `backend=codex executablePath="/opt/codex" version="codex 1.2.3"`) || !strings.Contains(stdout, `backend=claude error="--version failed: exit status 1"`) {
		t.Fatalf("backends text=(%d,%q,%q)", code, stdout, stderr)
	}
	code, stdout, stderr = runTestCLI(t, a, []string{"backends", "--json"})
	if code != 0 || stderr != "" {
		t.Fatalf("backends JSON=(%d,%q,%q)", code, stdout, stderr)
	}
	var decoded agentclient.BackendInspectResult
	if err := json.Unmarshal([]byte(stdout), &decoded); err != nil || len(decoded.Backends) != 2 || decoded.Backends[0].DefaultModel != "gpt-5" {
		t.Fatalf("backends JSON response=%q decoded=%#v err=%v", stdout, decoded, err)
	}
}

func TestHelpExitsSuccessfullyWithoutConnecting(t *testing.T) {
	for _, args := range [][]string{
		{"--help"}, {"-h"}, {"help"}, {"status", "--help"}, {"result", "-h"},
	} {
		t.Run(strings.Join(args, "_"), func(t *testing.T) {
			a := testApp(t)
			a.clientConnect = func(context.Context, agentclient.Options) (protocolClient, error) {
				t.Fatal("help attempted to connect to the daemon")
				return nil, nil
			}
			code, stdout, stderr := runTestCLI(t, a, args)
			if code != 0 || stderr != "" || !strings.Contains(stdout, "Usage:") {
				t.Fatalf("help=(%d,%q,%q), want usage on stdout and exit 0", code, stdout, stderr)
			}
		})
	}
}

func TestBareWaitDurationRejectedWithUnitSuggestions(t *testing.T) {
	a := testApp(t)
	a.clientConnect = func(context.Context, agentclient.Options) (protocolClient, error) {
		t.Fatal("invalid duration attempted to connect to the daemon")
		return nil, nil
	}
	code, stdout, stderr := runTestCLI(t, a, []string{"result", "job-1", "--wait", "--wait-timeout=2400"})
	if code != 2 || stdout != "" || !strings.Contains(stderr, "2400 is ambiguous") || !strings.Contains(stderr, "2400s") || !strings.Contains(stderr, "40m") {
		t.Fatalf("bare duration=(%d,%q,%q), want actionable usage error", code, stdout, stderr)
	}
}

func TestResultWaitExpiryReportsRecordWithoutCanceling(t *testing.T) {
	client := &fakeProtocolClient{records: map[string]agentclient.JobGetResult{"job-1": detailedRecord(protocol.PublicStateRunning)}}
	a := testApp(t)
	a.clientConnect = fakeConnector(client)
	code, stdout, stderr := runTestCLI(t, a, []string{"result", "job-1", "--wait", "--wait-timeout", "1ns", "--json"})
	if code != cliExitObservationTimeout || stderr != "" {
		t.Fatalf("wait expiry=(%d,%q,%q), want observation timeout and record", code, stdout, stderr)
	}
	var record agentclient.JobGetResult
	decodeJSON(t, stdout, &record)
	if record.JobID != "job-1" || record.State != protocol.PublicStateRunning || len(client.cancelParams) != 0 {
		t.Fatalf("wait result=%#v cancel calls=%d, want running record and no cancellation", record, len(client.cancelParams))
	}
}

func TestResultWaitExpiryDuringFirstLookupReturnsObservationTimeout(t *testing.T) {
	started := make(chan struct{})
	client := &fakeProtocolClient{jobGetFunc: func(ctx context.Context, params agentclient.JobGetParams) (agentclient.JobGetResult, error) {
		close(started)
		<-ctx.Done()
		return agentclient.JobGetResult{}, ctx.Err()
	}}
	a := testApp(t)
	a.clientConnect = fakeConnector(client)
	callerCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type result struct {
		code   int
		stdout string
		stderr string
	}
	resultCh := make(chan result, 1)
	go func() {
		var stdout, stderr bytes.Buffer
		code := a.run(callerCtx, []string{"result", "job-1", "--wait", "--wait-timeout", "1ms", "--json"}, strings.NewReader(""), &stdout, &stderr)
		resultCh <- result{code: code, stdout: stdout.String(), stderr: stderr.String()}
	}()
	startGuard := time.NewTimer(5 * time.Second)
	select {
	case <-started:
	case <-startGuard.C:
		t.Fatal("timed out waiting for the first JobGet call")
	}
	startGuard.Stop()
	resultGuard := time.NewTimer(5 * time.Second)
	var got result
	select {
	case got = <-resultCh:
	case <-resultGuard.C:
		cancel()
		<-resultCh
		t.Fatal("timed out waiting for the result command")
	}
	resultGuard.Stop()
	if got.code != cliExitObservationTimeout || got.stdout != "" || !strings.Contains(got.stderr, "observation timed out before the job could be read") {
		t.Fatalf("wait expiry=(%d,%q,%q), want observation timeout without a record and a clear stderr message", got.code, got.stdout, got.stderr)
	}
}

func TestTranscriptFollowDrainsFullPageToTerminalAndReportsGap(t *testing.T) {
	items := make([]agentclient.TranscriptItem, cliTranscriptFollowPageSize+1)
	for i := range items {
		items[i] = agentclient.TranscriptItem{Ordinal: i + 1, Kind: "message", Text: "item"}
	}
	client := &fakeProtocolClient{
		records: map[string]agentclient.JobGetResult{"job-1": detailedRecord(protocol.PublicStateCompleted)},
		transcriptFunc: func(params agentclient.JobTranscriptParams, call int) (agentclient.JobTranscriptResult, error) {
			if call == 1 {
				return agentclient.JobTranscriptResult{State: protocol.PublicStateCompleted, ItemCount: len(items), Items: items[:cliTranscriptFollowPageSize]}, nil
			}
			return agentclient.JobTranscriptResult{State: protocol.PublicStateCompleted, ItemCount: len(items), Items: items[cliTranscriptFollowPageSize:], Gap: true}, nil
		},
	}
	a := testApp(t)
	a.clientConnect = fakeConnector(client)
	code, stdout, stderr := runTestCLI(t, a, []string{"transcript", "job-1", "--follow", "--kind", "message", "--json"})
	if code != 0 || stderr != "" {
		t.Fatalf("follow=(%d,%q), want completed with no error", code, stderr)
	}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != len(items)+1 {
		t.Fatalf("follow emitted %d JSON lines, want %d items plus summary", len(lines), len(items)+1)
	}
	var summary transcriptFollowSummary
	decodeJSON(t, lines[len(lines)-1], &summary)
	if summary.Type != "summary" || summary.State != protocol.PublicStateCompleted || !summary.Gap {
		t.Fatalf("follow summary=%#v, want terminal gap report", summary)
	}
	if len(client.transcriptParams) != 2 || client.transcriptParams[0].Limit == nil || *client.transcriptParams[0].Limit != cliTranscriptFollowPageSize ||
		client.transcriptParams[1].SinceOrdinal == nil || *client.transcriptParams[1].SinceOrdinal != cliTranscriptFollowPageSize {
		t.Fatalf("follow page requests=%#v, want a drained second ordinal page", client.transcriptParams)
	}
}

func TestTranscriptFollowSummaryWriteErrorExitsNonzero(t *testing.T) {
	client := &fakeProtocolClient{
		records:     map[string]agentclient.JobGetResult{"job-1": detailedRecord(protocol.PublicStateCompleted)},
		transcripts: map[string]agentclient.JobTranscriptResult{"job-1": {State: protocol.PublicStateCompleted}},
	}
	a := testApp(t)
	a.clientConnect = fakeConnector(client)
	var stderr bytes.Buffer
	code := a.run(context.Background(), []string{"transcript", "job-1", "--follow"}, strings.NewReader(""), failingWriter{}, &stderr)
	if code != 1 || !strings.Contains(stderr.String(), "write failed") {
		t.Fatalf("follow summary write=(%d,%q), want output error", code, stderr.String())
	}
}

func TestStatusListTruncationAndContinuation(t *testing.T) {
	client := &fakeProtocolClient{list: agentclient.JobListResult{
		Jobs:      []agentclient.JobSummaryWire{{JobID: "newest", State: protocol.PublicStateCompleted}, {JobID: "older", State: protocol.PublicStateFailed}},
		Truncated: true, NextCursor: "cursor-2",
	}}
	a := testApp(t)
	a.clientConnect = fakeConnector(client)
	code, stdout, stderr := runTestCLI(t, a, []string{"status", "--limit", "2", "--json"})
	if code != 0 || stderr != "" {
		t.Fatalf("JSON list=(%d,%q), want success without a text notice", code, stderr)
	}
	var page agentclient.JobListResult
	decodeJSON(t, stdout, &page)
	if !page.Truncated || page.NextCursor != "cursor-2" || len(page.Jobs) != 2 || client.listParams[0].Limit != 2 {
		t.Fatalf("first page=%#v params=%#v, want truncated limit-2 page", page, client.listParams)
	}
	code, _, stderr = runTestCLI(t, a, []string{"status", "--limit", "2", "--before", page.NextCursor})
	if code != 0 || !strings.Contains(stderr, "status list truncated") || !strings.Contains(stderr, "nextCursor=cursor-2") {
		t.Fatalf("text list=(%d,%q), want visible truncation notice", code, stderr)
	}
	if len(client.listParams) != 2 || client.listParams[1].Cursor != page.NextCursor || client.listParams[1].Limit != 2 {
		t.Fatalf("continuation params=%#v, want before cursor and limit 2", client.listParams)
	}
}

func TestDuplicateSingletonFlagIsUsageError(t *testing.T) {
	a := testApp(t)
	a.clientConnect = func(context.Context, agentclient.Options) (protocolClient, error) {
		t.Fatal("duplicate flag attempted to connect to the daemon")
		return nil, nil
	}
	code, stdout, stderr := runTestCLI(t, a, []string{"status", "job-a", "job-b"})
	if code != 2 || stdout != "" || !strings.Contains(stderr, "provide exactly one job ID") {
		t.Fatalf("duplicate singleton=(%d,%q,%q), want usage error", code, stdout, stderr)
	}
}

func TestVersionAliasesSupportTextAndJSON(t *testing.T) {
	a := testApp(t)
	for _, alias := range []string{"--version", "-V"} {
		t.Run(alias, func(t *testing.T) {
			code, stdout, stderr := runTestCLI(t, a, []string{alias})
			if code != 0 || stderr != "" || stdout != "agentbus test protocol 4\n" {
				t.Fatalf("%s text = (%d, %q, %q)", alias, code, stdout, stderr)
			}
			code, stdout, stderr = runTestCLI(t, a, []string{alias, "--json"})
			if code != 0 || stderr != "" {
				t.Fatalf("%s json = (%d, %q, %q)", alias, code, stdout, stderr)
			}
			var got versionOutput
			decodeJSON(t, stdout, &got)
			if got.Version != "test" || got.Schema != cliJSONSchema || got.ProtocolVersion != protocol.Version {
				t.Fatalf("%s json output = %+v", alias, got)
			}
		})
	}
}

func TestDeletedCommandIsUnknown(t *testing.T) {
	for _, command := range []string{"setup", "-version"} {
		t.Run(command, func(t *testing.T) {
			a := testApp(t)
			code, stdout, stderr := runTestCLI(t, a, []string{command})
			if code != 2 || stdout != "" || !strings.Contains(stderr, "unknown command") {
				t.Fatalf("exit=%d stdout=%q stderr=%q, want unknown-command usage error", code, stdout, stderr)
			}
		})
	}
}

func TestStatusAndResultJSONAreByteIdentical(t *testing.T) {
	record := detailedRecord(protocol.PublicStateCompleted)
	record.Result = verifiedResultForTest(t, "the result")
	digest := record.Result.SHA256
	a := testApp(t)
	a.clientConnect = func(context.Context, agentclient.Options) (protocolClient, error) {
		return &fakeProtocolClient{records: map[string]agentclient.JobGetResult{"job-1": record}}, nil
	}

	statusCode, statusJSON, statusErr := runTestCLI(t, a, []string{"status", "job-1", "--json"})
	resultCode, resultJSON, resultErr := runTestCLI(t, a, []string{"result", "job-1", "--json"})
	if statusCode != 0 || resultCode != 0 || statusErr != "" || resultErr != "" {
		t.Fatalf("status=(%d,%q) result=(%d,%q)", statusCode, statusErr, resultCode, resultErr)
	}
	if statusJSON != resultJSON {
		t.Fatalf("status JSON = %q\nresult JSON = %q\nwant byte-identical job.get records", statusJSON, resultJSON)
	}
	var decoded struct {
		Result struct {
			SHA256 string `json:"sha256"`
			Bytes  int64  `json:"bytes"`
		} `json:"result"`
	}
	decodeJSON(t, statusJSON, &decoded)
	if decoded.Result.SHA256 != digest || decoded.Result.Bytes != 10 {
		t.Fatalf("result JSON shape = %q, want bare lowercase SHA-256 value and length 10", statusJSON)
	}
}

func TestStatusHumanProjectionIncludesOperatorFieldsAndNeverResultText(t *testing.T) {
	record := detailedRecord(protocol.PublicStateFailed)
	started := record.CreatedAt.Add(time.Minute)
	finished := started.Add(time.Minute)
	deadline := started.Add(30 * time.Minute)
	remainingMs := int64(1_799_999)
	requestedModel := "requested-model"
	requestedEffort := "medium"
	record.StartedAt = &started
	record.FinishedAt = &finished
	record.Deadline = &deadline
	record.RemainingMs = &remainingMs
	record.ModelRequested = &requestedModel
	record.EffortRequested = &requestedEffort
	record.Tags = map[string]string{"z": "last", "a": "first"}
	record.ModelReported = "gpt-5"
	record.EffortReported = "high"
	record.Resumable = &protocol.ResumableProjection{Eligible: false, Reason: "session is not retained"}
	discarded := finished.Add(2 * time.Minute)
	record.SessionDiscardedAt = &discarded
	record.CancellationReason = protocol.CancellationReasonOperator
	record.Result = &protocol.ResultInfoWire{
		Text:       "secret result text",
		ResultPath: "/state/results/job-1",
		SHA256:     strings.Repeat("a", sha256.Size*2),
		Bytes:      18,
	}
	record.Failure = &protocol.JobFailureWire{Class: protocol.FailureClassBackendError, Reason: "provider stopped"}
	record.Contract = &protocol.ContractResult{Evaluated: true, Compliant: false}
	record.LogPaths = &protocol.LogPathsWire{Stdout: "/logs/out", Stderr: "/logs/err"}
	record.Intent = engine.IntentInspect
	record.Selection = &protocol.InvocationSelection{Model: "gpt-5", Effort: "high"}
	record.Steers = []protocol.SteerSummaryWire{{
		MessageID: "message-1", Status: protocol.SteerStatusDelivered,
		Mechanism: "native", Time: finished.Add(time.Minute),
	}}
	a := testApp(t)
	a.clientConnect = fakeConnector(&fakeProtocolClient{records: map[string]agentclient.JobGetResult{"job-1": record}})

	code, stdout, stderr := runTestCLI(t, a, []string{"status", "job-1"})
	if code != 0 || stderr != "" {
		t.Fatalf("status exit=%d stderr=%q", code, stderr)
	}
	for _, want := range []string{
		"jobId=job-1 state=failed backend=codex cleanup=clean queuedAt=",
		"createdAt=2026-01-02T03:04:05Z",
		"startedAt=2026-01-02T03:05:05Z",
		"finishedAt=2026-01-02T03:06:05Z",
		"timeout.effective=1800000 timeout.source=client",
		"inputMode=fixed deadline=2026-01-02T03:35:05Z remainingMs=1799999 model.requested=\"requested-model\" effort.requested=\"medium\" model.reported=\"gpt-5\" effort.reported=\"high\" tags=a=first,z=last resumable.eligible=false resumable.reason=\"session is not retained\" sessionDiscardedAt=2026-01-02T03:08:05Z cancellationReason=operator",
		"result.bytes=18 result.sha256=sha256:aaaaaaaaaaaa",
		"failure.class=backend_error failure.reason=provider stopped",
		"contract.evaluated=true contract.compliant=false",
		"logPaths.stdout=/logs/out logPaths.stderr=/logs/err",
		`intent=inspect`,
		"steer.messageId=message-1 status=delivered mechanism=native time=2026-01-02T03:07:05Z",
	} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("status output missing %q:\n%s", want, stdout)
		}
	}
	if strings.Contains(stdout, "secret result text") || strings.Contains(stdout, "/state/results/job-1") {
		t.Fatalf("status exposed result text or path: %q", stdout)
	}
}

func TestStatusHumanProjectionIncludesQueuedPositionAndLimits(t *testing.T) {
	record := detailedRecord(protocol.PublicStateQueued)
	record.Queue = &protocol.QueueProjection{
		Position:       3,
		BackendRunning: 12,
		BackendLimit:   12,
		Running:        12,
		Limit:          12,
	}
	a := testApp(t)
	a.clientConnect = fakeConnector(&fakeProtocolClient{records: map[string]agentclient.JobGetResult{"job-1": record}})

	code, stdout, stderr := runTestCLI(t, a, []string{"status", "job-1"})
	if code != 0 || stderr != "" {
		t.Fatalf("status=(%d,%q), want queued status without error", code, stderr)
	}
	want := "queue: position 3 for backend codex (12/12 running for codex; 12/12 total)"
	if strings.Count(stdout, "queue: position ") != 1 || !strings.Contains(stdout, want) {
		t.Fatalf("status output = %q, want one queue line %q", stdout, want)
	}
}

func TestSteerCommandReceiptAndExitCodes(t *testing.T) {
	for _, test := range []struct {
		name   string
		status protocol.SteerStatus
		want   int
	}{
		{name: "admitted", status: protocol.SteerStatusAdmitted, want: 0},
		{name: "delivered", status: protocol.SteerStatusDelivered, want: 0},
		{name: "rejected", status: protocol.SteerStatusRejected, want: 17},
		{name: "unknown", status: protocol.SteerStatusUnknown, want: 18},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := &fakeProtocolClient{steer: agentclient.JobSteerResult{
				JobID: "job-1", MessageID: "message-1", Status: test.status,
				Reason: protocol.SteerReasonDeliveryUnconfirmed,
			}}
			a := testApp(t)
			a.clientConnect = fakeConnector(client)
			var stdout, stderr bytes.Buffer
			code := a.run(context.Background(), []string{
				"steer", "job-1", "--request-id", "message-1", "--message-file", "-", "--json",
			}, strings.NewReader("follow-up"), &stdout, &stderr)
			if code != test.want || stderr.Len() != 0 {
				t.Fatalf("steer exit=%d stderr=%q, want exit=%d", code, stderr.String(), test.want)
			}
			var receipt agentclient.JobSteerResult
			decodeJSON(t, stdout.String(), &receipt)
			if receipt.Status != test.status || client.steerParams.JobID != "job-1" || client.steerParams.MessageID != "message-1" || client.steerParams.Text != "follow-up" {
				t.Fatalf("steer receipt=%#v params=%#v", receipt, client.steerParams)
			}
		})
	}
}

func TestSessionDiscardCommandAndExitCodes(t *testing.T) {
	for _, test := range []struct {
		removal string
		want    int
	}{
		{removal: protocol.HomeRemovalRemoved, want: 0},
		{removal: protocol.HomeRemovalAlreadyAbsent, want: 0},
		{removal: protocol.HomeRemovalFailed, want: 1},
	} {
		t.Run(test.removal, func(t *testing.T) {
			client := &fakeProtocolClient{discard: agentclient.SessionDiscardResult{
				RootJobID: "root", SessionDiscardedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), HomeRemoval: test.removal,
			}}
			a := testApp(t)
			a.clientConnect = fakeConnector(client)
			code, stdout, stderr := runTestCLI(t, a, []string{"session", "discard", "descendant", "--json"})
			var result agentclient.SessionDiscardResult
			decodeJSON(t, stdout, &result)
			if code != test.want || stderr != "" || result.HomeRemoval != test.removal || client.discardParams.JobID != "descendant" {
				t.Fatalf("discard=(%d,%q,%q), params=%+v", code, stdout, stderr, client.discardParams)
			}
		})
	}
}

func TestStatusListHumanProjectionIncludesFailureClassAndContractVerdict(t *testing.T) {
	created := time.Now().UTC().Add(-2 * time.Minute)
	lastItemAt := created.Add(time.Minute)
	lastActivityAt := lastItemAt.Add(time.Second)
	itemCount := 3
	a := testApp(t)
	a.clientConnect = fakeConnector(&fakeProtocolClient{list: agentclient.JobListResult{Jobs: []agentclient.JobSummaryWire{{
		JobID:          "job-1",
		Backend:        "codex",
		State:          protocol.PublicStateRunning,
		Tags:           map[string]string{"team": "core"},
		Cleanup:        protocol.CleanupUncertain,
		CreatedAt:      created,
		FailureClass:   protocol.FailureClassBackendError,
		Contract:       &protocol.ContractVerdict{Evaluated: true, Compliant: false},
		ItemCount:      &itemCount,
		LastItemAt:     &lastItemAt,
		LastActivityAt: &lastActivityAt,
		Liveness:       protocol.LivenessAlive,
	}}}})
	code, stdout, stderr := runTestCLI(t, a, []string{"status"})
	if code != 0 || stderr != "" {
		t.Fatalf("status list exit=%d stderr=%q", code, stderr)
	}
	if !strings.Contains(stdout, "jobId=job-1 state=running backend=codex cleanup=uncertain queuedAt=") ||
		!strings.Contains(stdout, "failure.class=backend_error") ||
		!strings.Contains(stdout, "contract.evaluated=true contract.compliant=false") ||
		!strings.Contains(stdout, "tags=team=core itemCount=3") ||
		!strings.Contains(stdout, "lastItemAt="+lastItemAt.Format(time.RFC3339Nano)) ||
		!strings.Contains(stdout, "lastActivityAt="+lastActivityAt.Format(time.RFC3339Nano)) ||
		!strings.Contains(stdout, "liveness=alive") {
		t.Fatalf("status list = %q", stdout)
	}

	noActivity := testApp(t)
	noActivity.clientConnect = fakeConnector(&fakeProtocolClient{list: agentclient.JobListResult{Jobs: []agentclient.JobSummaryWire{{
		JobID: "job-2", Backend: "codex", State: protocol.PublicStateRunning, Cleanup: protocol.CleanupClean, CreatedAt: created,
	}}}})
	code, stdout, stderr = runTestCLI(t, noActivity, []string{"status"})
	if code != 0 || stderr != "" || strings.Contains(stdout, "lastActivityAt=") {
		t.Fatalf("status without activity = (%d,%q,%q), want unchanged human projection", code, stdout, stderr)
	}
}

func TestStatusListDefaultsAllWorkspacesAndFiltersExplicitWorkspace(t *testing.T) {
	tests := []struct {
		name          string
		args          []string
		wantCode      int
		wantWorkspace string
		wantTags      map[string]string
		wantStates    []protocol.PublicState
	}{
		{
			name:     "default lists every workspace",
			args:     []string{"status"},
			wantCode: 0,
		},
		{
			name:          "explicit workspace key filters the list",
			args:          []string{"status", "--workspace-key", "delegate-v1-workspace", "--tag", "team=core", "--state", "running"},
			wantCode:      0,
			wantWorkspace: "delegate-v1-workspace",
			wantTags:      map[string]string{"team": "core"},
			wantStates:    []protocol.PublicState{protocol.PublicStateRunning},
		},
		{
			name:     "all workspaces flag is removed",
			args:     []string{"status", "--all-workspaces"},
			wantCode: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &fakeProtocolClient{list: agentclient.JobListResult{}}
			a := testApp(t)
			a.clientConnect = fakeConnector(client)

			code, _, stderr := runTestCLI(t, a, tt.args)
			if code != tt.wantCode {
				t.Fatalf("status = (%d,%q), want %d", code, stderr, tt.wantCode)
			}
			if tt.wantCode != 0 {
				if len(client.listParams) != 0 {
					t.Fatalf("removed flag made %d job.list calls, want 0", len(client.listParams))
				}
				return
			}
			if len(client.listParams) != 1 {
				t.Fatalf("job.list calls = %d, want 1", len(client.listParams))
			}
			if got := client.listParams[0]; got.WorkspaceKey != tt.wantWorkspace ||
				!slices.Equal(got.States, tt.wantStates) ||
				len(got.Tags) != len(tt.wantTags) {
				t.Fatalf("job.list params = %#v", got)
			} else {
				for key, want := range tt.wantTags {
					if got.Tags[key] != want {
						t.Fatalf("job.list tags = %#v, want %s=%s", got.Tags, key, want)
					}
				}
			}
		})
	}
}

func TestTranscriptForwardsSelectorsAndPrintsDigest(t *testing.T) {
	since := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	transcript := agentclient.JobTranscriptResult{
		State:     protocol.PublicStateRunning,
		Liveness:  protocol.LivenessAlive,
		ItemCount: 5,
		Counts: map[string]int{
			"message": 1, "reasoning": 1, "tool": 1, "toolResult": 1, "fileChange": 0, "warning": 0, "error": 1,
		},
		Items: []agentclient.TranscriptItem{
			{Ordinal: 7, At: since.Add(time.Second), Kind: "message", Name: "tool\nname", Text: "hello\nworld"},
		},
	}
	client := &fakeProtocolClient{
		records:     map[string]agentclient.JobGetResult{"job-1": detailedRecord(protocol.PublicStateRunning)},
		transcripts: map[string]agentclient.JobTranscriptResult{"job-1": transcript},
	}
	a := testApp(t)
	a.clientConnect = fakeConnector(client)

	code, stdout, stderr := runTestCLI(t, a, []string{
		"transcript", "job-1", "--kind", "message", "--kind", "error",
		"--since", since.Format(time.RFC3339Nano), "--since-ordinal", "6", "--last", "3", "--limit", "2",
	})
	if code != 0 || stderr != "" {
		t.Fatalf("selected transcript = (%d,%q)", code, stderr)
	}
	if len(client.transcriptParams) != 1 {
		t.Fatalf("job.transcript calls = %d, want 1", len(client.transcriptParams))
	}
	params := client.transcriptParams[0]
	if params.JobID != "job-1" || !slices.Equal(params.Kinds, []string{"message", "error"}) || params.Since == nil || !params.Since.Equal(since) || params.SinceOrdinal == nil || *params.SinceOrdinal != 6 || params.Last == nil || *params.Last != 3 || params.Limit == nil || *params.Limit != 2 {
		t.Fatalf("transcript params = %#v", params)
	}
	if !strings.Contains(stdout, "state=running itemCount=5 liveness=alive gap=false") || !strings.Contains(stdout, "7 kind=message") || !strings.Contains(stdout, `name="tool\nname"`) || !strings.Contains(stdout, `text="hello\nworld"`) {
		t.Fatalf("selected transcript output = %q", stdout)
	}
	lines := strings.Split(strings.TrimSuffix(stdout, "\n"), "\n")
	if len(lines) != 2 || !strings.HasPrefix(lines[1], "7 ") {
		t.Fatalf("selected transcript item must remain on one ordinal-prefixed line: %q", stdout)
	}
	if strings.Contains(stdout, "counts message=") {
		t.Fatalf("selected transcript unexpectedly printed digest counts: %q", stdout)
	}

	code, stdout, stderr = runTestCLI(t, a, []string{"transcript", "job-1"})
	if code != 0 || stderr != "" || !strings.Contains(stdout, "counts message=1 reasoning=1 tool=1 toolResult=1 fileChange=0 warning=0 error=1") {
		t.Fatalf("digest transcript = (%d,%q,%q)", code, stdout, stderr)
	}

	code, stdout, stderr = runTestCLI(t, a, []string{"transcript", "job-1", "--json"})
	if code != 0 || stderr != "" {
		t.Fatalf("JSON transcript = (%d,%q)", code, stderr)
	}
	var decoded agentclient.JobTranscriptResult
	decodeJSON(t, stdout, &decoded)
	if decoded.ItemCount != transcript.ItemCount || len(decoded.Items) != 1 || decoded.Items[0].Ordinal != 7 {
		t.Fatalf("JSON transcript = %#v", decoded)
	}
}

func TestTranscriptShowsPrunedIndication(t *testing.T) {
	record := detailedRecord(protocol.PublicStateCompleted)
	client := &fakeProtocolClient{
		records:     map[string]agentclient.JobGetResult{"job-1": record},
		transcripts: map[string]agentclient.JobTranscriptResult{"job-1": {State: protocol.PublicStateCompleted, Gap: true, Pruned: true}},
	}
	a := testApp(t)
	a.clientConnect = fakeConnector(client)
	code, stdout, stderr := runTestCLI(t, a, []string{"transcript", "job-1"})
	if code != 0 || stderr != "" || !strings.Contains(stdout, "pruned=true") {
		t.Fatalf("pruned transcript=(%d,%q,%q)", code, stdout, stderr)
	}
}

func TestResultHumanProjection(t *testing.T) {
	pipeResult := verifiedResultForTest(t, "pipe me")
	tests := []struct {
		name       string
		record     agentclient.JobGetResult
		wantCode   int
		wantStdout string
		wantStderr string
	}{
		{
			name:     "text is pipeable without an added newline",
			record:   withResult(detailedRecord(protocol.PublicStateCompleted), pipeResult),
			wantCode: 0, wantStdout: "pipe me",
		},
		{
			name:       "completed without result is unavailable",
			record:     detailedRecord(protocol.PublicStateCompleted),
			wantCode:   cliExitResultUnavailable,
			wantStderr: "no authoritative result",
		},
		{
			name:     "failed writes diagnostics only",
			record:   withFailure(detailedRecord(protocol.PublicStateFailed), protocol.FailureClassTimeout, "deadline exceeded"),
			wantCode: 5, wantStderr: "failure.class=timeout failure.reason=deadline exceeded",
		},
		{
			name:       "nonterminal writes state only to stderr",
			record:     detailedRecord(protocol.PublicStateRunning),
			wantCode:   2,
			wantStderr: "jobId=job-1 state=running",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := testApp(t)
			a.clientConnect = fakeConnector(&fakeProtocolClient{records: map[string]agentclient.JobGetResult{"job-1": tt.record}})
			code, stdout, stderr := runTestCLI(t, a, []string{"result", "job-1"})
			if code != tt.wantCode || stdout != tt.wantStdout || !strings.Contains(stderr, tt.wantStderr) {
				t.Fatalf("result=(code=%d stdout=%q stderr=%q), want code=%d stdout=%q stderr containing %q", code, stdout, stderr, tt.wantCode, tt.wantStdout, tt.wantStderr)
			}
		})
	}
}

func TestResultStreamsVerifiedArtifact(t *testing.T) {
	artifactBytes := []byte(strings.Repeat("a", engine.DefaultInlineResultCap+1))
	artifactPath := filepath.Join(t.TempDir(), "result.txt")
	if err := os.WriteFile(artifactPath, artifactBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(artifactBytes)
	record := withResult(detailedRecord(protocol.PublicStateCompleted), &protocol.ResultInfoWire{
		ResultPath: artifactPath,
		SHA256:     hex.EncodeToString(sum[:]),
		Bytes:      int64(len(artifactBytes)),
	})
	a := testApp(t)
	a.clientConnect = fakeConnector(&fakeProtocolClient{records: map[string]agentclient.JobGetResult{"job-1": record}})

	code, stdout, stderr := runTestCLI(t, a, []string{"result", "job-1"})
	if code != 0 || stdout != string(artifactBytes) || stderr != "" {
		t.Fatalf("result=(code=%d stdout=%d bytes stderr=%q), want verified artifact bytes and success", code, len(stdout), stderr)
	}
}

func TestResultPreservesEmptyAndTrailingNewlineBytes(t *testing.T) {
	for _, content := range []string{"", "line\n\n"} {
		t.Run(fmt.Sprintf("bytes=%d", len(content)), func(t *testing.T) {
			record := withResult(detailedRecord(protocol.PublicStateCompleted), verifiedResultForTest(t, content))
			a := testApp(t)
			a.clientConnect = fakeConnector(&fakeProtocolClient{records: map[string]agentclient.JobGetResult{"job-1": record}})
			code, stdout, stderr := runTestCLI(t, a, []string{"result", "job-1"})
			if code != 0 || stdout != content || stderr != "" {
				t.Fatalf("result=(%d,%q,%q), want exact bytes %q", code, stdout, stderr, content)
			}
			code, stdout, stderr = runTestCLI(t, a, []string{"result", "job-1", "--json"})
			var envelope struct {
				Result map[string]json.RawMessage `json:"result"`
			}
			decodeJSON(t, stdout, &envelope)
			var text string
			if err := json.Unmarshal(envelope.Result["text"], &text); code != 0 || stderr != "" || err != nil || text != content {
				t.Fatalf("JSON result=(%d,%q,%q), text=%q err=%v", code, stdout, stderr, text, err)
			}
		})
	}
}

func TestResultRejectsPrefixedDigest(t *testing.T) {
	artifactBytes := []byte("authoritative result")
	artifactPath := filepath.Join(t.TempDir(), "result.txt")
	if err := os.WriteFile(artifactPath, artifactBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(artifactBytes)
	record := withResult(detailedRecord(protocol.PublicStateCompleted), &protocol.ResultInfoWire{
		ResultPath: artifactPath,
		SHA256:     "sha256:" + hex.EncodeToString(sum[:]),
		Bytes:      int64(len(artifactBytes)),
	})
	a := testApp(t)
	a.clientConnect = fakeConnector(&fakeProtocolClient{records: map[string]agentclient.JobGetResult{"job-1": record}})

	code, stdout, stderr := runTestCLI(t, a, []string{"result", "job-1"})
	if code != cliExitResultUnavailable || stdout != "" || !strings.Contains(stderr, "SHA-256 check failed") {
		t.Fatalf("result=(code=%d stdout=%q stderr=%q), want prefixed digest rejection", code, stdout, stderr)
	}
}

func TestResultMissingArtifactReturnsExit15WithoutStdout(t *testing.T) {
	artifactPath := filepath.Join(t.TempDir(), "missing-result.txt")
	record := withResult(detailedRecord(protocol.PublicStateCompleted), &protocol.ResultInfoWire{
		ResultPath: artifactPath,
		SHA256:     strings.Repeat("0", sha256.Size*2),
		Bytes:      1,
	})
	a := testApp(t)
	a.clientConnect = fakeConnector(&fakeProtocolClient{records: map[string]agentclient.JobGetResult{"job-1": record}})

	code, stdout, stderr := runTestCLI(t, a, []string{"result", "job-1"})
	if code != 15 || stdout != "" || !strings.Contains(stderr, artifactPath) || !strings.Contains(stderr, "missing") {
		t.Fatalf("result=(code=%d stdout=%q stderr=%q), want exit 15, empty stdout, and missing artifact diagnostic", code, stdout, stderr)
	}
}

func TestResultJSONRetainsRecordButUsesExit15ForUnusableArtifact(t *testing.T) {
	artifactPath := filepath.Join(t.TempDir(), "result.txt")
	artifactBytes := []byte("authoritative result")
	if err := os.WriteFile(artifactPath, artifactBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(artifactBytes)

	tests := []struct {
		name   string
		result protocol.ResultInfoWire
	}{
		{
			name: "missing",
			result: protocol.ResultInfoWire{
				ResultPath: filepath.Join(t.TempDir(), "missing-result.txt"),
				SHA256:     hex.EncodeToString(sum[:]),
				Bytes:      int64(len(artifactBytes)),
			},
		},
		{
			name: "unreadable directory",
			result: protocol.ResultInfoWire{
				ResultPath: t.TempDir(),
				SHA256:     hex.EncodeToString(sum[:]),
				Bytes:      int64(len(artifactBytes)),
			},
		},
		{
			name: "byte mismatch",
			result: protocol.ResultInfoWire{
				ResultPath: artifactPath,
				SHA256:     hex.EncodeToString(sum[:]),
				Bytes:      int64(len(artifactBytes) - 1),
			},
		},
		{
			name: "digest mismatch",
			result: protocol.ResultInfoWire{
				ResultPath: artifactPath,
				SHA256:     strings.Repeat("0", sha256.Size*2),
				Bytes:      int64(len(artifactBytes)),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			record := withResult(detailedRecord(protocol.PublicStateCompleted), &tt.result)
			a := testApp(t)
			a.clientConnect = fakeConnector(&fakeProtocolClient{records: map[string]agentclient.JobGetResult{"job-1": record}})

			statusCode, statusJSON, statusErr := runTestCLI(t, a, []string{"status", "job-1", "--json"})
			resultCode, resultJSON, resultErr := runTestCLI(t, a, []string{"result", "job-1", "--json"})
			if statusCode != 0 || statusErr != "" || resultCode != cliExitResultUnavailable || resultErr != "" {
				t.Fatalf("status=(%d,%q) result=(%d,%q), want status success and result exit %d", statusCode, statusErr, resultCode, resultErr, cliExitResultUnavailable)
			}
			if resultJSON != statusJSON {
				t.Fatalf("status JSON = %q\nresult JSON = %q\nwant byte-identical records", statusJSON, resultJSON)
			}
		})
	}
}

func TestExitCodesUseStateFailureAndContract(t *testing.T) {
	completed := withResult(detailedRecord(protocol.PublicStateCompleted), verifiedResultForTest(t, "complete"))
	completedNoncompliant := completed
	completedNoncompliant.Contract = &protocol.ContractResult{Evaluated: true, Compliant: false}
	tests := []struct {
		name   string
		record agentclient.JobGetResult
		want   int
	}{
		{"queued", detailedRecord(protocol.PublicStateQueued), 2},
		{"running", detailedRecord(protocol.PublicStateRunning), 2},
		{"completed", completed, 0},
		{"completed noncompliant", completedNoncompliant, 3},
		{"failed default", detailedRecord(protocol.PublicStateFailed), 4},
		{"failed timeout", withFailure(detailedRecord(protocol.PublicStateFailed), protocol.FailureClassTimeout, "timeout"), 5},
		{"failed interrupted", withFailure(detailedRecord(protocol.PublicStateFailed), protocol.FailureClassInterrupted, "interrupted"), 6},
		{"canceled", detailedRecord(protocol.PublicStateCanceled), 7},
		{"unknown", detailedRecord(protocol.PublicStateUnknown), 14},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &fakeProtocolClient{
				records:     map[string]agentclient.JobGetResult{"job-1": tt.record},
				transcripts: map[string]agentclient.JobTranscriptResult{"job-1": {State: tt.record.State}},
				cancels:     map[string]agentclient.JobCancelResult{"job-1": {JobID: "job-1", State: tt.record.State}},
			}
			a := testApp(t)
			a.clientConnect = fakeConnector(client)
			statusCode, _, _ := runTestCLI(t, a, []string{"status", "job-1", "--json"})
			resultCode, _, _ := runTestCLI(t, a, []string{"result", "job-1", "--json"})
			transcriptCode, _, _ := runTestCLI(t, a, []string{"transcript", "job-1", "--json"})
			cancelCode, _, _ := runTestCLI(t, a, []string{"cancel", "job-1", "--json"})
			if statusCode != 0 || resultCode != tt.want || transcriptCode != 0 || cancelCode != tt.want {
				t.Fatalf("selected-job exits: status=%d result=%d transcript=%d cancel=%d, want %d", statusCode, resultCode, transcriptCode, cancelCode, tt.want)
			}
		})
	}
}

func TestCancelFetchesRecordForContractExitCode(t *testing.T) {
	record := detailedRecord(protocol.PublicStateCompleted)
	record.Contract = &protocol.ContractResult{Evaluated: true, Compliant: false}
	a := testApp(t)
	a.clientConnect = fakeConnector(&fakeProtocolClient{
		records: map[string]agentclient.JobGetResult{"job-1": record},
		cancels: map[string]agentclient.JobCancelResult{"job-1": {JobID: "job-1", State: protocol.PublicStateCompleted}},
	})
	code, stdout, stderr := runTestCLI(t, a, []string{"cancel", "job-1", "--json"})
	if code != 3 || stderr != "" {
		t.Fatalf("cancel exit=%d stderr=%q", code, stderr)
	}
	if stdout != "{\"jobId\":\"job-1\",\"state\":\"completed\"}\n" {
		t.Fatalf("cancel JSON = %q", stdout)
	}
}

func TestProtocolErrorsAndStartupFailuresKeepTypedExitCodes(t *testing.T) {
	unknown := &protocol.RPCError{Object: *protocol.NewError(protocol.ErrorUnknownJob, "not found", protocol.ErrorData{JobID: "missing"})}
	queueFull := &protocol.RPCError{Object: *protocol.NewError(protocol.ErrorQueueFull, "queue full", protocol.ErrorData{})}
	startup := &daemonlaunch.StartupError{Kind: daemonlaunch.ErrReadinessEOF}
	for _, tt := range []struct {
		name string
		err  error
		want int
	}{
		{"unknown job", unknown, cliExitUnknownJob},
		{"queue full", queueFull, 19},
		{"startup", startup, cliExitDaemonStartupFailure},
	} {
		t.Run(tt.name, func(t *testing.T) {
			a := testApp(t)
			a.clientConnect = func(context.Context, agentclient.Options) (protocolClient, error) { return nil, tt.err }
			code, stdout, stderr := runTestCLI(t, a, []string{"status", "missing"})
			if code != tt.want || stdout != "" || stderr == "" {
				t.Fatalf("status=(%d,%q,%q), want code %d and diagnostics", code, stdout, stderr, tt.want)
			}
		})
	}
}

func TestServeBackgroundStartupFailureUsesExit11(t *testing.T) {
	a := testApp(t)
	a.daemonLauncher = func(context.Context, daemonlaunch.Options) (daemonlaunch.Result, error) {
		return daemonlaunch.Result{}, &daemonlaunch.StartupError{Kind: daemonlaunch.ErrReadinessEOF}
	}

	code, stdout, stderr := runTestCLI(t, a, []string{"serve"})
	if code != cliExitDaemonStartupFailure || stdout != "" || !strings.Contains(stderr, "serve:") {
		t.Fatalf("serve=(code=%d stdout=%q stderr=%q), want startup exit %d", code, stdout, stderr, cliExitDaemonStartupFailure)
	}
}

func TestServeForegroundStartupFailureUsesExit11(t *testing.T) {
	a := testApp(t)
	rootFile := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(rootFile, []byte("not a state root"), 0o600); err != nil {
		t.Fatal(err)
	}
	a.stateRoot = rootFile

	code, stdout, stderr := runTestCLI(t, a, []string{"serve", "--foreground"})
	if code != cliExitDaemonStartupFailure || stdout != "" || !strings.Contains(stderr, "agentbus:") {
		t.Fatalf("serve foreground=(code=%d stdout=%q stderr=%q), want startup exit %d", code, stdout, stderr, cliExitDaemonStartupFailure)
	}
}

func TestStartBackgroundDaemonWritesPIDAfterReady(t *testing.T) {
	a := testApp(t)
	a.daemonLauncher = func(_ context.Context, opts daemonlaunch.Options) (daemonlaunch.Result, error) {
		if got, want := opts.Args, []string{"serve", "--foreground", "--max-jobs", "4", "--max-jobs-per-backend", "2", "--max-queued", "64", "--prune-interval", "24h0m0s"}; !slices.Equal(got, want) {
			t.Fatalf("launch args=%v want=%v", got, want)
		}
		return daemonlaunch.Result{PID: 4242, CanonicalStateRoot: a.stateRoot}, nil
	}
	if err := a.startBackgroundDaemon(context.Background(), 4, 2, 64, 24*time.Hour); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(a.stateRoot, "agentbus.pid"))
	if err != nil || string(raw) != "4242\n" {
		t.Fatalf("pid file=(%q,%v)", raw, err)
	}
}

func TestPruneDefaultsToDryRunAndSupportsApply(t *testing.T) {
	for _, test := range []struct {
		name  string
		args  []string
		apply bool
	}{
		{name: "default dry-run", args: []string{"prune", "--json"}},
		{name: "apply", args: []string{"prune", "--apply"}, apply: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			dryRun := !test.apply
			client := &fakeProtocolClient{prune: agentclient.ArtifactsPruneResult{
				DryRun:              dryRun,
				SuccessfulOlderThan: "168h",
				FailedOlderThan:     "720h",
				WouldRemove:         []agentclient.PruneItem{{JobID: "job-1", Kind: "log", Path: "/state/artifacts/logs/job-1.stdout.log", Bytes: 3}},
				Removed:             []agentclient.PruneItem{},
				Skipped:             []agentclient.PruneSkip{{JobID: "job-2", Reason: "session is retained"}},
				WouldRemoveBytes:    3,
			}}
			a := testApp(t)
			a.clientConnect = fakeConnector(client)
			code, stdout, stderr := runTestCLI(t, a, test.args)
			if code != 0 || stderr != "" {
				t.Fatalf("prune=(%d,%q,%q)", code, stdout, stderr)
			}
			if len(client.pruneParams) != 1 {
				t.Fatalf("prune params = %+v", client.pruneParams)
			}
			params := client.pruneParams[0]
			if params.DryRun == nil || *params.DryRun != !test.apply || params.SuccessfulOlderThan != "168h0m0s" || params.FailedOlderThan != "720h0m0s" {
				t.Fatalf("prune params = %+v", params)
			}
			if test.apply {
				if !strings.Contains(stdout, "mode=apply") || !strings.Contains(stdout, "skipped jobId=job-2") {
					t.Fatalf("apply output = %q", stdout)
				}
			} else if !strings.Contains(stdout, `"wouldRemoveBytes":3`) || !strings.Contains(stdout, `"dryRun":true`) {
				t.Fatalf("dry-run JSON = %q", stdout)
			}
		})
	}
}

func TestServeConcurrencyFlagsReachBackgroundDaemon(t *testing.T) {
	a := testApp(t)
	a.daemonLauncher = func(_ context.Context, opts daemonlaunch.Options) (daemonlaunch.Result, error) {
		want := []string{"serve", "--foreground", "--max-jobs", "3", "--max-jobs-per-backend", "1", "--max-queued", "9", "--prune-interval", "24h0m0s"}
		if !slices.Equal(opts.Args, want) {
			t.Fatalf("launch args = %v, want %v", opts.Args, want)
		}
		return daemonlaunch.Result{PID: 4242, CanonicalStateRoot: a.stateRoot}, nil
	}
	code, stdout, stderr := runTestCLI(t, a, []string{"serve", "--max-jobs", "3", "--max-jobs-per-backend", "1", "--max-queued", "9"})
	if code != 0 || stdout != "" || stderr != "" {
		t.Fatalf("serve = (%d, %q, %q), want successful background start", code, stdout, stderr)
	}
}

func TestServePerBackendLimitFollowsMaxJobs(t *testing.T) {
	a := testApp(t)
	a.daemonLauncher = func(_ context.Context, opts daemonlaunch.Options) (daemonlaunch.Result, error) {
		want := []string{"serve", "--foreground", "--max-jobs", "100", "--max-jobs-per-backend", "100"}
		if got := opts.Args[:len(want)]; !slices.Equal(got, want) {
			t.Fatalf("launch args = %v, want prefix %v", opts.Args, want)
		}
		return daemonlaunch.Result{PID: 4242, CanonicalStateRoot: a.stateRoot}, nil
	}
	code, stdout, stderr := runTestCLI(t, a, []string{"serve", "--max-jobs", "100"})
	if code != 0 || stdout != "" || stderr != "" {
		t.Fatalf("serve = (%d, %q, %q), want successful background start", code, stdout, stderr)
	}
}

func TestServeForwardsZeroPruneInterval(t *testing.T) {
	a := testApp(t)
	a.daemonLauncher = func(_ context.Context, opts daemonlaunch.Options) (daemonlaunch.Result, error) {
		if got := opts.Args[len(opts.Args)-2:]; !slices.Equal(got, []string{"--prune-interval", "0s"}) {
			t.Fatalf("launch prune interval = %v, want zero", got)
		}
		return daemonlaunch.Result{PID: 4242, CanonicalStateRoot: a.stateRoot}, nil
	}
	code, stdout, stderr := runTestCLI(t, a, []string{"serve", "--prune-interval", "0"})
	if code != 0 || stdout != "" || stderr != "" {
		t.Fatalf("serve = (%d, %q, %q)", code, stdout, stderr)
	}
}

func TestNoAutostartConfiguration(t *testing.T) {
	for _, test := range []struct {
		value   string
		disable bool
		valid   bool
	}{
		{value: "", valid: true},
		{value: "0", valid: true},
		{value: "1", disable: true, valid: true},
		{value: "yes"},
	} {
		t.Run("value="+test.value, func(t *testing.T) {
			t.Setenv("AGENTBUS_NO_AUTOSTART", test.value)
			a := testApp(t)
			called := false
			a.clientConnect = func(_ context.Context, opts agentclient.Options) (protocolClient, error) {
				called = true
				if opts.DisableAutoStart != test.disable || opts.StateRoot != a.stateRoot || opts.CommandPath == "" {
					t.Fatalf("client options = %+v", opts)
				}
				return &fakeProtocolClient{}, nil
			}
			code, _, stderr := runTestCLI(t, a, []string{"backends"})
			if test.valid && (code != 0 || !called) {
				t.Fatalf("valid configuration: exit=%d called=%t stderr=%q", code, called, stderr)
			}
			if !test.valid && (code == 0 || called || !strings.Contains(stderr, "AGENTBUS_NO_AUTOSTART")) {
				t.Fatalf("invalid configuration: exit=%d called=%t stderr=%q", code, called, stderr)
			}
		})
	}
}

func detailedRecord(state protocol.PublicState) agentclient.JobGetResult {
	created := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	return agentclient.JobGetResult{
		JobID:        "job-1",
		WorkspaceKey: "workspace-1",
		RequestID:    "request-1",
		Backend:      "codex",
		State:        state,
		CreatedAt:    created,
		Cleanup:      protocol.CleanupClean,
		Timeout: &engine.TimeoutResolution{
			Effective: 1800000,
			Source:    engine.TimeoutSourceClient,
		},
	}
}

func withResult(record agentclient.JobGetResult, result *protocol.ResultInfoWire) agentclient.JobGetResult {
	record.Result = result
	return record
}

func withFailure(record agentclient.JobGetResult, class protocol.FailureClass, reason string) agentclient.JobGetResult {
	record.Failure = &protocol.JobFailureWire{Class: class, Reason: reason}
	return record
}

func testApp(t *testing.T) *app {
	t.Helper()
	return &app{
		version:    "test",
		stateRoot:  filepath.Join(t.TempDir(), "state"),
		lineageEnv: &submitLineageEnv{},
	}
}

func fakeConnector(client protocolClient) func(context.Context, agentclient.Options) (protocolClient, error) {
	return func(context.Context, agentclient.Options) (protocolClient, error) { return client, nil }
}

func runTestCLI(t *testing.T, a *app, args []string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := a.run(context.Background(), args, strings.NewReader(""), &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

type fakeProtocolClient struct {
	backends         agentclient.BackendInspectResult
	submitResult     agentclient.JobSubmitResult
	submitErr        error
	submitParams     []agentclient.JobSubmitParams
	records          map[string]agentclient.JobGetResult
	jobGetFunc       func(context.Context, agentclient.JobGetParams) (agentclient.JobGetResult, error)
	list             agentclient.JobListResult
	listParams       []agentclient.JobListParams
	waitResult       agentclient.JobWaitResult
	waitParams       []agentclient.JobWaitParams
	transcripts      map[string]agentclient.JobTranscriptResult
	transcriptParams []agentclient.JobTranscriptParams
	transcriptFunc   func(agentclient.JobTranscriptParams, int) (agentclient.JobTranscriptResult, error)
	cancels          map[string]agentclient.JobCancelResult
	prune            agentclient.ArtifactsPruneResult
	pruneParams      []agentclient.ArtifactsPruneParams
	steer            agentclient.JobSteerResult
	steerParams      agentclient.JobSteerParams
	discard          agentclient.SessionDiscardResult
	discardParams    agentclient.SessionDiscardParams
	cancelParams     []agentclient.JobCancelParams
	err              error
}

func (c *fakeProtocolClient) BackendInspect(_ context.Context, _ agentclient.BackendInspectParams) (agentclient.BackendInspectResult, error) {
	if c.err != nil {
		return agentclient.BackendInspectResult{}, c.err
	}
	return c.backends, nil
}

func (c *fakeProtocolClient) JobSubmit(_ context.Context, params agentclient.JobSubmitParams) (agentclient.JobSubmitResult, error) {
	c.submitParams = append(c.submitParams, params)
	if c.submitErr != nil {
		return agentclient.JobSubmitResult{}, c.submitErr
	}
	if c.err != nil {
		return agentclient.JobSubmitResult{}, c.err
	}
	return c.submitResult, nil
}

func (c *fakeProtocolClient) JobGet(ctx context.Context, params agentclient.JobGetParams) (agentclient.JobGetResult, error) {
	if c.err != nil {
		return agentclient.JobGetResult{}, c.err
	}
	if c.jobGetFunc != nil {
		return c.jobGetFunc(ctx, params)
	}
	record, ok := c.records[params.JobID]
	if !ok {
		return agentclient.JobGetResult{}, &protocol.RPCError{Object: *protocol.NewError(protocol.ErrorUnknownJob, "not found", protocol.ErrorData{JobID: params.JobID})}
	}
	return record, nil
}

func (c *fakeProtocolClient) JobList(_ context.Context, params agentclient.JobListParams) (agentclient.JobListResult, error) {
	if c.err != nil {
		return agentclient.JobListResult{}, c.err
	}
	c.listParams = append(c.listParams, params)
	return c.list, nil
}

func (c *fakeProtocolClient) JobWait(_ context.Context, params agentclient.JobWaitParams) (agentclient.JobWaitResult, error) {
	if c.err != nil {
		return agentclient.JobWaitResult{}, c.err
	}
	c.waitParams = append(c.waitParams, params)
	return c.waitResult, nil
}

func (c *fakeProtocolClient) JobTranscript(_ context.Context, params agentclient.JobTranscriptParams) (agentclient.JobTranscriptResult, error) {
	if c.err != nil {
		return agentclient.JobTranscriptResult{}, c.err
	}
	c.transcriptParams = append(c.transcriptParams, params)
	if c.transcriptFunc != nil {
		return c.transcriptFunc(params, len(c.transcriptParams))
	}
	result, ok := c.transcripts[params.JobID]
	if !ok {
		return agentclient.JobTranscriptResult{}, &protocol.RPCError{Object: *protocol.NewError(protocol.ErrorUnknownJob, "not found", protocol.ErrorData{JobID: params.JobID})}
	}
	return result, nil
}

func (c *fakeProtocolClient) JobCancel(_ context.Context, params agentclient.JobCancelParams) (agentclient.JobCancelResult, error) {
	if c.err != nil {
		return agentclient.JobCancelResult{}, c.err
	}
	c.cancelParams = append(c.cancelParams, params)
	result, ok := c.cancels[params.JobID]
	if !ok {
		return agentclient.JobCancelResult{}, &protocol.RPCError{Object: *protocol.NewError(protocol.ErrorUnknownJob, "not found", protocol.ErrorData{JobID: params.JobID})}
	}
	return result, nil
}

func (c *fakeProtocolClient) ArtifactsPrune(_ context.Context, params agentclient.ArtifactsPruneParams) (agentclient.ArtifactsPruneResult, error) {
	if c.err != nil {
		return agentclient.ArtifactsPruneResult{}, c.err
	}
	c.pruneParams = append(c.pruneParams, params)
	return c.prune, nil
}

func (c *fakeProtocolClient) Steer(_ context.Context, params agentclient.JobSteerParams) (agentclient.JobSteerResult, error) {
	if c.err != nil {
		return agentclient.JobSteerResult{}, c.err
	}
	c.steerParams = params
	return c.steer, nil
}

func (c *fakeProtocolClient) SessionDiscard(_ context.Context, params agentclient.SessionDiscardParams) (agentclient.SessionDiscardResult, error) {
	if c.err != nil {
		return agentclient.SessionDiscardResult{}, c.err
	}
	c.discardParams = params
	return c.discard, nil
}

func (c *fakeProtocolClient) Close() error { return nil }

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("write failed") }

func decodeJSON(t *testing.T, raw string, target any) {
	t.Helper()
	if err := json.Unmarshal([]byte(raw), target); err != nil {
		t.Fatalf("decode JSON %q: %v", raw, err)
	}
}

// verifiedResultForTest constructs the same artifact metadata returned by the daemon.
func verifiedResultForTest(t *testing.T, value string) *protocol.ResultInfoWire {
	t.Helper()
	path := filepath.Join(t.TempDir(), "result.txt")
	if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(value))
	return &protocol.ResultInfoWire{Text: value, ResultPath: path, SHA256: hex.EncodeToString(sum[:]), Bytes: int64(len(value))}
}

func TestWaitCommandTextJSONAndTimeout(t *testing.T) {
	t.Run("events text output and default thresholds", func(t *testing.T) {
		now := time.Date(2026, time.December, 9, 12, 0, 0, 0, time.UTC)
		client := &fakeProtocolClient{
			waitResult: agentclient.JobWaitResult{
				Events: []agentclient.WaitEventWire{
					{
						Event:    agentclient.WaitEventFinished,
						JobID:    "job-1",
						Backend:  "codex",
						State:    protocol.PublicStateCompleted,
						Tags:     map[string]string{"unit": "AB-1", "run": "ab20"},
						QueuedAt: now,
					},
					{
						Event:    agentclient.WaitEventProcessGone,
						JobID:    "job-2",
						Backend:  "codex",
						State:    protocol.PublicStateRunning,
						Liveness: protocol.LivenessGone,
						QueuedAt: now,
					},
				},
				Cursor:   "tok-1",
				TimedOut: false,
			},
		}
		a := testApp(t)
		a.clientConnect = fakeConnector(client)

		code, stdout, stderr := runTestCLI(t, a, []string{"wait", "job-1", "job-2"})
		if code != 0 || stderr != "" {
			t.Fatalf("wait text = (%d, %q, %q)", code, stdout, stderr)
		}
		want := "finished job-1 state=completed tags=run=ab20,unit=AB-1\n" +
			"process_gone job-2 state=running liveness=gone\n" +
			"cursor=tok-1\n"
		if stdout != want {
			t.Fatalf("wait stdout =\n%q\nwant:\n%q", stdout, want)
		}
		if len(client.waitParams) != 1 {
			t.Fatalf("waitParams = %+v", client.waitParams)
		}
		got := client.waitParams[0]
		if !slices.Equal(got.JobIDs, []string{"job-1", "job-2"}) ||
			got.TimeoutMS != 180000 ||
			got.QuietAfterMS != 180000 ||
			got.QueuedAfterMS != 300000 ||
			got.FirstCheckAfterMS != 0 {
			t.Fatalf("wait defaults = %+v", got)
		}
	})

	t.Run("timeout text output exits 0", func(t *testing.T) {
		client := &fakeProtocolClient{
			waitResult: agentclient.JobWaitResult{
				Events:   []agentclient.WaitEventWire{},
				Cursor:   "tok-empty",
				TimedOut: true,
			},
		}
		a := testApp(t)
		a.clientConnect = fakeConnector(client)

		code, stdout, stderr := runTestCLI(t, a, []string{
			"wait", "--tag", "run=ab20", "--ignore-finished",
			"--timeout", "10s", "--quiet-after", "0s", "--queued-after", "0s", "--first-check-after", "30s",
		})
		if code != 0 || stderr != "" {
			t.Fatalf("wait timeout = (%d, %q, %q)", code, stdout, stderr)
		}
		if stdout != "no event\ncursor=tok-empty\n" {
			t.Fatalf("wait timeout stdout = %q", stdout)
		}
		got := client.waitParams[0]
		if got.Tags["run"] != "ab20" || !got.IgnoreFinished || got.TimeoutMS != 10000 || got.QuietAfterMS != 0 || got.QueuedAfterMS != 0 || got.FirstCheckAfterMS != 30000 {
			t.Fatalf("wait params = %+v", got)
		}
	})

	t.Run("json output emits JobWaitResult directly", func(t *testing.T) {
		client := &fakeProtocolClient{
			waitResult: agentclient.JobWaitResult{
				Events:   []agentclient.WaitEventWire{},
				Cursor:   "tok-json",
				TimedOut: true,
			},
		}
		a := testApp(t)
		a.clientConnect = fakeConnector(client)

		code, stdout, stderr := runTestCLI(t, a, []string{"wait", "--workspace-key", "ws-1", "--cursor", "prev", "--json"})
		if code != 0 || stderr != "" {
			t.Fatalf("wait json = (%d, %q, %q)", code, stdout, stderr)
		}
		var decoded agentclient.JobWaitResult
		decodeJSON(t, stdout, &decoded)
		if !decoded.TimedOut || decoded.Cursor != "tok-json" || decoded.Events == nil || len(decoded.Events) != 0 {
			t.Fatalf("wait json decoded = %+v", decoded)
		}
		if client.waitParams[0].WorkspaceKey != "ws-1" || client.waitParams[0].Cursor != "prev" {
			t.Fatalf("wait params = %+v", client.waitParams[0])
		}
	})
}

func TestWaitCommandUsageAndTransportErrors(t *testing.T) {
	badCases := [][]string{
		{"wait"},
		{"wait", "job-1", "--workspace-key", "ws-1"},
		{"wait", "job-1", "--tag", "run=ab20"},
		{"wait", "--workspace-key", "ws-1", "--ignore-finished", "--cursor", "tok"},
		{"wait", "job-1", "--timeout", "180"},
		{"wait", "job-1", "--timeout", "0s"},
		{"wait", "job-1", "--timeout", "5h"},
		{"wait", "job-1", "--quiet-after", "-1s"},
		{"wait", "--tag", "invalid"},
	}
	for _, args := range badCases {
		t.Run(strings.Join(args, "_"), func(t *testing.T) {
			a := testApp(t)
			a.clientConnect = func(context.Context, agentclient.Options) (protocolClient, error) {
				t.Fatal("invalid wait args attempted to connect to daemon")
				return nil, nil
			}
			code, stdout, stderr := runTestCLI(t, a, args)
			if code != 2 || stdout != "" || stderr == "" {
				t.Fatalf("args=%v got=(%d, %q, %q), want exit 2", args, code, stdout, stderr)
			}
		})
	}

	t.Run("daemon startup failure exits 11", func(t *testing.T) {
		a := testApp(t)
		a.clientConnect = func(context.Context, agentclient.Options) (protocolClient, error) {
			return nil, &daemonlaunch.StartupError{Kind: daemonlaunch.ErrReadinessEOF}
		}
		code, _, stderr := runTestCLI(t, a, []string{"wait", "job-1"})
		if code != cliExitDaemonStartupFailure || !strings.Contains(stderr, "wait:") {
			t.Fatalf("startup failure = (%d, %q), want exit 11", code, stderr)
		}
	})

	t.Run("transport error exits 1", func(t *testing.T) {
		client := &fakeProtocolClient{err: errors.New("connection closed")}
		a := testApp(t)
		a.clientConnect = fakeConnector(client)
		code, _, stderr := runTestCLI(t, a, []string{"wait", "job-1"})
		if code != 1 || !strings.Contains(stderr, "connection closed") {
			t.Fatalf("transport error = (%d, %q), want exit 1", code, stderr)
		}
	})

	t.Run("root help mentions wait and --version", func(t *testing.T) {
		a := testApp(t)
		code, stdout, stderr := runTestCLI(t, a, []string{"--help"})
		if code != 0 || stderr != "" || !strings.Contains(stdout, "agentbus wait") || !strings.Contains(stdout, "--version") {
			t.Fatalf("root help = (%d, %q, %q)", code, stdout, stderr)
		}
	})
}

func TestStatusLineageFiltersAndHumanOutput(t *testing.T) {
	t.Run("lineage list filters forward to JobList", func(t *testing.T) {
		client := &fakeProtocolClient{list: agentclient.JobListResult{}}
		a := testApp(t)
		a.clientConnect = fakeConnector(client)

		code, _, stderr := runTestCLI(t, a, []string{
			"status",
			"--parent-job", "job_parent",
			"--root-job", "job_root",
			"--origin-session", "sess-42",
		})
		if code != 0 || stderr != "" {
			t.Fatalf("status lineage filters=(%d,%q)", code, stderr)
		}
		if len(client.listParams) != 1 {
			t.Fatalf("JobList calls=%d, want 1", len(client.listParams))
		}
		got := client.listParams[0]
		if got.ParentJobID != "job_parent" || got.RootJobID != "job_root" || got.OriginSessionID != "sess-42" || got.Limit != cliStatusDefaultLimit {
			t.Fatalf("JobList params=%+v", got)
		}
	})

	t.Run("lineage filters rejected with positional job id", func(t *testing.T) {
		for _, args := range [][]string{
			{"status", "job-1", "--parent-job", "job_p"},
			{"status", "job-1", "--root-job", "job_r"},
			{"status", "job-1", "--origin-session", "sess-1"},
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

	t.Run("single-job human output prints lineage and provider session locators when present", func(t *testing.T) {
		record := detailedRecord(protocol.PublicStateCompleted)
		record.ParentJobID = "job_parent_1"
		record.RootJobID = "job_root_1"
		record.Origin = &protocol.JobOrigin{Harness: "claude-code", SessionID: "sess-99"}
		record.ProviderSessionID = "prov-sess-77"
		record.ProviderSessionDir = "/state/sessions/codex/job_root_1"

		a := testApp(t)
		a.clientConnect = fakeConnector(&fakeProtocolClient{records: map[string]agentclient.JobGetResult{"job-1": record}})
		code, stdout, stderr := runTestCLI(t, a, []string{"status", "job-1"})
		if code != 0 || stderr != "" {
			t.Fatalf("status=(%d,%q)", code, stderr)
		}
		for _, want := range []string{
			"parentJobId=job_parent_1",
			"rootJobId=job_root_1",
			"origin=claude-code:sess-99",
			"providerSessionId=prov-sess-77",
			"providerSessionDir=/state/sessions/codex/job_root_1",
		} {
			if !strings.Contains(stdout, want) {
				t.Fatalf("single-job output missing %q:\n%s", want, stdout)
			}
		}

		bare := detailedRecord(protocol.PublicStateCompleted)
		a.clientConnect = fakeConnector(&fakeProtocolClient{records: map[string]agentclient.JobGetResult{"job-1": bare}})
		code, stdout, stderr = runTestCLI(t, a, []string{"status", "job-1"})
		if code != 0 || stderr != "" {
			t.Fatalf("bare status=(%d,%q)", code, stderr)
		}
		for _, absent := range []string{"parentJobId=", "rootJobId=", "origin=", "providerSessionId=", "providerSessionDir="} {
			if strings.Contains(stdout, absent) {
				t.Fatalf("bare single-job output unexpectedly contained %q:\n%s", absent, stdout)
			}
		}
	})
}

func TestStatusTreeListAndSingleJob(t *testing.T) {
	t0 := time.Date(2026, time.December, 16, 10, 0, 0, 0, time.UTC)
	originA := &protocol.JobOrigin{Harness: "claude-code", SessionID: "sess-a"}
	originB := &protocol.JobOrigin{Harness: "codex", SessionID: "thr-b"}
	originC := &protocol.JobOrigin{Harness: "agy", SessionID: "conv-c"}

	forest := []agentclient.JobSummaryWire{
		// Deliberately unsorted input to verify CreatedAt asc then JobID asc sorting.
		{JobID: "job_child_b", Backend: "codex", State: protocol.PublicStateFailed, ParentJobID: "job_root_1", RootJobID: "job_root_1", Origin: originB, CreatedAt: t0.Add(2 * time.Minute)},
		{JobID: "job_grandchild", Backend: "codex", State: protocol.PublicStateRunning, ParentJobID: "job_child_a", RootJobID: "job_root_1", Origin: originA, CreatedAt: t0.Add(3 * time.Minute)},
		{JobID: "job_orphan", Backend: "claude", State: protocol.PublicStateCompleted, ParentJobID: "job_missing_parent", RootJobID: "job_missing_parent", Origin: originC, CreatedAt: t0.Add(4 * time.Minute)},
		{JobID: "job_child_a", Backend: "claude", State: protocol.PublicStateCompleted, ParentJobID: "job_root_1", RootJobID: "job_root_1", Origin: originA, CreatedAt: t0.Add(2 * time.Minute)},
		{JobID: "job_root_1", Backend: "codex", State: protocol.PublicStateCompleted, RootJobID: "job_root_1", Origin: originA, CreatedAt: t0},
	}

	t.Run("list mode renders ASCII forest and omits default limit unless --limit is explicit", func(t *testing.T) {
		client := &fakeProtocolClient{list: agentclient.JobListResult{Jobs: forest}}
		a := testApp(t)
		a.clientConnect = fakeConnector(client)

		code, stdout, stderr := runTestCLI(t, a, []string{"status", "--tree"})
		if code != 0 || stderr != "" {
			t.Fatalf("status --tree=(%d,%q)", code, stderr)
		}
		if len(client.listParams) != 1 || client.listParams[0].Limit != 0 {
			t.Fatalf("listParams=%+v, want Limit=0 (unbounded)", client.listParams)
		}
		want := strings.Join([]string{
			"job_root_1 backend=codex state=completed origin=claude-code:sess-a",
			"|-- job_child_a backend=claude state=completed",
			"|   `-- job_grandchild backend=codex state=running",
			"`-- job_child_b backend=codex state=failed origin=codex:thr-b",
			"job_orphan backend=claude state=completed origin=agy:conv-c",
		}, "\n") + "\n"
		if stdout != want {
			t.Fatalf("tree stdout:\n%s\nwant:\n%s", stdout, want)
		}

		// Explicit --limit is honored and --json emits JobListResult.
		code, jsonOut, stderr := runTestCLI(t, a, []string{"status", "--tree", "--limit", "5", "--json"})
		if code != 0 || stderr != "" {
			t.Fatalf("status --tree --limit 5 --json=(%d,%q)", code, stderr)
		}
		if len(client.listParams) != 2 || client.listParams[1].Limit != 5 {
			t.Fatalf("explicit limit params=%+v, want Limit=5", client.listParams[1])
		}
		var decoded agentclient.JobListResult
		decodeJSON(t, jsonOut, &decoded)
		if len(decoded.Jobs) != len(forest) {
			t.Fatalf("decoded tree json len=%d, want %d", len(decoded.Jobs), len(forest))
		}
	})

	t.Run("positional job id --tree resolves rootJobId (with jobId fallback) and queries unbounded", func(t *testing.T) {
		childRec := detailedRecord(protocol.PublicStateRunning)
		childRec.JobID = "job_child_a"
		childRec.ParentJobID = "job_root_1"
		childRec.RootJobID = "job_root_1"

		legacyRootRec := detailedRecord(protocol.PublicStateCompleted)
		legacyRootRec.JobID = "job_legacy"
		legacyRootRec.RootJobID = ""

		treeJobs := []agentclient.JobSummaryWire{
			{JobID: "job_root_1", Backend: "codex", State: protocol.PublicStateCompleted, RootJobID: "job_root_1", Origin: originA, CreatedAt: t0},
			{JobID: "job_child_a", Backend: "claude", State: protocol.PublicStateRunning, ParentJobID: "job_root_1", RootJobID: "job_root_1", Origin: originA, CreatedAt: t0.Add(time.Minute)},
		}

		client := &fakeProtocolClient{
			records: map[string]agentclient.JobGetResult{
				"job_child_a": childRec,
				"job_legacy":  legacyRootRec,
			},
			list: agentclient.JobListResult{Jobs: treeJobs},
		}
		a := testApp(t)
		a.clientConnect = fakeConnector(client)

		code, stdout, stderr := runTestCLI(t, a, []string{"status", "job_child_a", "--tree"})
		if code != 0 || stderr != "" {
			t.Fatalf("status <id> --tree=(%d,%q)", code, stderr)
		}
		if len(client.listParams) != 1 || client.listParams[0].RootJobID != "job_root_1" || client.listParams[0].Limit != 0 {
			t.Fatalf("single-job tree listParams=%+v, want RootJobID=job_root_1 Limit=0", client.listParams)
		}
		want := "job_root_1 backend=codex state=completed origin=claude-code:sess-a\n" +
			"`-- job_child_a backend=claude state=running\n"
		if stdout != want {
			t.Fatalf("single-job tree stdout:\n%s\nwant:\n%s", stdout, want)
		}

		// Fallback to record.JobID when record.RootJobID is empty, plus --json output.
		code, jsonOut, stderr := runTestCLI(t, a, []string{"status", "job_legacy", "--tree", "--json"})
		if code != 0 || stderr != "" {
			t.Fatalf("status legacy --tree --json=(%d,%q)", code, stderr)
		}
		if len(client.listParams) != 2 || client.listParams[1].RootJobID != "job_legacy" || client.listParams[1].Limit != 0 {
			t.Fatalf("legacy fallback listParams=%+v, want RootJobID=job_legacy Limit=0", client.listParams[1])
		}
		var decoded agentclient.JobListResult
		decodeJSON(t, jsonOut, &decoded)
		if len(decoded.Jobs) != 2 {
			t.Fatalf("single-job tree json len=%d, want 2", len(decoded.Jobs))
		}
	})
}
