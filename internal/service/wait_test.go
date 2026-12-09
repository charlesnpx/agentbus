//go:build darwin || linux

package service

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/internal/jobstore"
	"github.com/charlesnpx/agentbus/internal/protocol"
)

func waitForTest(t *testing.T, ctx context.Context, server *Server, params protocol.JobWaitParams) requestOutcome {
	t.Helper()
	return server.handleJobWait(ctx, mustJSON(t, params))
}

func waitResultForTest(t *testing.T, outcome requestOutcome) protocol.JobWaitResult {
	t.Helper()
	if outcome.err != nil {
		t.Fatalf("job.wait error = %+v", outcome.err)
	}
	result, ok := outcome.result.(protocol.JobWaitResult)
	if !ok {
		t.Fatalf("job.wait result type = %T", outcome.result)
	}
	return result
}

func submitTaggedJobForWaitTest(t *testing.T, server *Server, workspace, reqID, backend string, tags map[string]string) string {
	t.Helper()
	params := submissionParams(workspace, reqID, backend, t.TempDir(), "wait task")
	if tags != nil {
		copied := make(map[string]string, len(tags))
		for k, v := range tags {
			copied[k] = v
		}
		params.TaskSpec.Tags = &copied
	}
	return submitResultForTest(t, submitForTest(t, server, params)).JobID
}

func TestJobWaitValidation(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{Release: "0.20.0", Backends: []engine.Backend{helloBackend{name: "fake"}}})

	cases := []struct {
		name string
		raw  string
		code string
		want string
	}{
		{
			name: "missing selector",
			raw:  `{"timeoutMs":1000}`,
			code: protocol.ErrorInvalidTaskSpec,
			want: "requires jobIds, workspaceKey, or tags",
		},
		{
			name: "jobIds combined with workspaceKey",
			raw:  `{"jobIds":["job-1"],"workspaceKey":"ws","timeoutMs":1000}`,
			code: protocol.ErrorInvalidTaskSpec,
			want: "cannot be combined",
		},
		{
			name: "jobIds combined with tags",
			raw:  `{"jobIds":["job-1"],"tags":{"a":"b"},"timeoutMs":1000}`,
			code: protocol.ErrorInvalidTaskSpec,
			want: "cannot be combined",
		},
		{
			name: "empty jobId element",
			raw:  `{"jobIds":[" "],"timeoutMs":1000}`,
			code: protocol.ErrorInvalidTaskSpec,
			want: "empty job IDs",
		},
		{
			name: "zero timeout",
			raw:  `{"workspaceKey":"ws","timeoutMs":0}`,
			code: protocol.ErrorInvalidTaskSpec,
			want: "timeoutMs",
		},
		{
			name: "timeout above 4h",
			raw:  `{"workspaceKey":"ws","timeoutMs":14400001}`,
			code: protocol.ErrorInvalidTaskSpec,
			want: "timeoutMs",
		},
		{
			name: "negative quietAfterMs",
			raw:  `{"workspaceKey":"ws","timeoutMs":1000,"quietAfterMs":-1}`,
			code: protocol.ErrorInvalidTaskSpec,
			want: "quietAfterMs",
		},
		{
			name: "negative queuedAfterMs",
			raw:  `{"workspaceKey":"ws","timeoutMs":1000,"queuedAfterMs":-1}`,
			code: protocol.ErrorInvalidTaskSpec,
			want: "queuedAfterMs",
		},
		{
			name: "negative firstCheckAfterMs",
			raw:  `{"workspaceKey":"ws","timeoutMs":1000,"firstCheckAfterMs":-1}`,
			code: protocol.ErrorInvalidTaskSpec,
			want: "firstCheckAfterMs",
		},
		{
			name: "ignoreFinished with cursor",
			raw:  `{"workspaceKey":"ws","timeoutMs":1000,"ignoreFinished":true,"cursor":"e30"}`,
			code: protocol.ErrorInvalidTaskSpec,
			want: "ignoreFinished",
		},
		{
			name: "malformed cursor",
			raw:  `{"workspaceKey":"ws","timeoutMs":1000,"cursor":"!!!"}`,
			code: protocol.ErrorInvalidTaskSpec,
			want: "cursor is invalid",
		},
		{
			name: "unknown jobId",
			raw:  `{"jobIds":["job-missing"],"timeoutMs":1000}`,
			code: protocol.ErrorUnknownJob,
			want: "unknown job",
		},
		{
			name: "unknown field version skew diagnostic",
			raw:  `{"workspaceKey":"ws","timeoutMs":1000,"futureField":true}`,
			code: protocol.ErrorInvalidTaskSpec,
			want: "daemon release 0.20.0, protocol 4; client/daemon version skew",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			outcome := server.handleJobWait(context.Background(), json.RawMessage(tc.raw))
			if outcome.err == nil || outcome.err.Data.Code != tc.code || !strings.Contains(outcome.err.Message, tc.want) {
				t.Fatalf("outcome = %+v, want code=%q containing %q", outcome.err, tc.code, tc.want)
			}
		})
	}
}

func TestUnknownFieldErrorIncludesVersionSkewDiagnostic(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{Release: "0.20.0", Backends: []engine.Backend{helloBackend{name: "codex"}}})
	conn := &connection{server: server, hello: true}

	for _, req := range []protocol.Request{
		{JSONRPC: "2.0", Method: protocol.MethodJobGet, Params: json.RawMessage(`{"jobId":"j1","newFlag":true}`)},
		{JSONRPC: "2.0", Method: protocol.MethodJobList, Params: json.RawMessage(`{"newFilter":"x"}`)},
		{JSONRPC: "2.0", Method: protocol.MethodJobSubmit, Params: json.RawMessage(`{"workspaceKey":"w","requestId":"r","taskSpec":{"backend":"codex","cwd":"/tmp","intent":"inspect","prompt":"hi","futureOpt":1}}`)},
		{JSONRPC: "2.0", Method: protocol.MethodJobWait, Params: json.RawMessage(`{"workspaceKey":"w","timeoutMs":1000,"futureOpt":1}`)},
	} {
		t.Run(req.Method, func(t *testing.T) {
			outcome := server.handle(conn, req)
			if outcome.err == nil || outcome.err.Data.Code != protocol.ErrorInvalidTaskSpec {
				t.Fatalf("outcome = %+v, want invalid_task_spec", outcome.err)
			}
			msg := outcome.err.Message
			if !strings.Contains(msg, "unknown field") ||
				!strings.Contains(msg, "daemon release 0.20.0") ||
				!strings.Contains(msg, "protocol 4") ||
				!strings.Contains(msg, "client/daemon version skew") {
				t.Fatalf("error message = %q, want version skew diagnostic", msg)
			}
		})
	}
}

func TestJobWaitImmediateFinishedAndCursorDedup(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "fake"}}})
	jobID := submitTaggedJobForWaitTest(t, server, "ws-1", "req-1", "fake", map[string]string{"run": "ab20"})
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	finishedAt := time.Now().UTC().Truncate(time.Second)
	if _, err := store.MarkTerminal(jobID, jobstore.TerminalUpdate{
		State:      protocol.PublicStateCompleted,
		Cleanup:    protocol.CleanupClean,
		FinishedAt: finishedAt,
	}); err != nil {
		t.Fatal(err)
	}

	first := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
		JobIDs:    []string{jobID},
		TimeoutMS: 5000,
	}))
	if first.TimedOut || len(first.Events) != 1 || first.Cursor == "" {
		t.Fatalf("first wait = %+v", first)
	}
	ev := first.Events[0]
	if ev.Event != protocol.WaitEventFinished || ev.JobID != jobID || ev.Backend != "fake" || ev.State != protocol.PublicStateCompleted || ev.Tags["run"] != "ab20" || ev.FinishedAt == nil {
		t.Fatalf("event = %+v", ev)
	}

	// Repeating with the cursor must not re-emit the finished job and should time out cleanly.
	second := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
		JobIDs:    []string{jobID},
		Cursor:    first.Cursor,
		TimeoutMS: 40,
	}))
	if !second.TimedOut || second.Events == nil || len(second.Events) != 0 || second.Cursor == "" {
		t.Fatalf("second wait = %+v, want timed out with non-nil empty events", second)
	}
}

func TestJobWaitBlockingWakeupOnTerminalTransition(t *testing.T) {
	startedCh := make(chan struct{})
	releaseCh := make(chan struct{})
	backend := &executionFakeBackend{
		name: "blocking",
		start: func(context.Context, engine.SessionOpts) (engine.Session, error) {
			return &executionFakeSession{
				turn: func(_ context.Context, _ engine.TurnInput) (<-chan engine.Event, error) {
					stream := make(chan engine.Event, 2)
					go func() {
						close(startedCh)
						<-releaseCh
						stream <- engine.Event{Type: engine.EventResultMessage, Text: "all done"}
						close(stream)
					}()
					return stream, nil
				},
			}, nil
		},
	}
	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{backend}})
	server.beginExecutions(context.Background())
	t.Cleanup(server.stopExecutions)

	jobID := submitTaggedJobForWaitTest(t, server, "ws-block", "req-block", backend.Name(), map[string]string{"unit": "AB-1"})
	select {
	case <-startedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("job did not start")
	}

	waitDone := make(chan requestOutcome, 1)
	start := time.Now()
	go func() {
		waitDone <- server.handleJobWait(context.Background(), mustJSON(t, protocol.JobWaitParams{
			Tags:      map[string]string{"unit": "AB-1"},
			TimeoutMS: 10000,
		}))
	}()

	time.Sleep(40 * time.Millisecond)
	close(releaseCh)

	select {
	case outcome := <-waitDone:
		elapsed := time.Since(start)
		result := waitResultForTest(t, outcome)
		if result.TimedOut || len(result.Events) != 1 || result.Events[0].Event != protocol.WaitEventFinished || result.Events[0].JobID != jobID || result.Events[0].State != protocol.PublicStateCompleted {
			t.Fatalf("wait result = %+v", result)
		}
		if elapsed > 3*time.Second {
			t.Fatalf("wait took %v after terminal transition, want prompt wakeup", elapsed)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("job.wait did not wake on terminal transition")
	}
}

func TestJobWaitIgnoreFinished(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "fake"}}})
	oldJob := submitTaggedJobForWaitTest(t, server, "ws-ig", "req-old", "fake", map[string]string{"group": "g1"})
	liveJob := submitTaggedJobForWaitTest(t, server, "ws-ig", "req-live", "fake", map[string]string{"group": "g1"})

	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.MarkTerminal(oldJob, jobstore.TerminalUpdate{
		State:      protocol.PublicStateCompleted,
		Cleanup:    protocol.CleanupClean,
		FinishedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	waitDone := make(chan requestOutcome, 1)
	go func() {
		waitDone <- server.handleJobWait(context.Background(), mustJSON(t, protocol.JobWaitParams{
			Tags:           map[string]string{"group": "g1"},
			IgnoreFinished: true,
			TimeoutMS:      5000,
		}))
	}()

	// Must not return immediately for oldJob.
	select {
	case outcome := <-waitDone:
		t.Fatalf("wait returned early for pre-existing finished job: %+v", outcome)
	case <-time.After(60 * time.Millisecond):
	}

	// Cancel liveJob via handleJobCancel so notifyWaiters fires.
	cancelOut := server.handleJobCancel(mustJSON(t, protocol.JobCancelParams{JobID: liveJob}))
	if cancelOut.err != nil {
		t.Fatalf("cancel error = %+v", cancelOut.err)
	}

	select {
	case outcome := <-waitDone:
		result := waitResultForTest(t, outcome)
		if result.TimedOut || len(result.Events) != 1 || result.Events[0].JobID != liveJob || result.Events[0].Event != protocol.WaitEventFinished || result.Events[0].State != protocol.PublicStateCanceled {
			t.Fatalf("wait result = %+v, want only liveJob finished", result)
		}
		// Follow-up wait with cursor must suppress both oldJob and liveJob.
		again := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
			Tags:      map[string]string{"group": "g1"},
			Cursor:    result.Cursor,
			TimeoutMS: 30,
		}))
		if !again.TimedOut || len(again.Events) != 0 {
			t.Fatalf("follow-up wait = %+v, want timed out with no events", again)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("wait did not wake when liveJob was canceled")
	}
}

func TestJobWaitQuietAndCursorResetAndPruning(t *testing.T) {
	var clockMu sync.Mutex
	baseTime := time.Date(2026, time.December, 9, 12, 0, 0, 0, time.UTC)
	now := baseTime

	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "fake"}}})
	server.waitNowFn = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	setNow := func(ts time.Time) {
		clockMu.Lock()
		now = ts
		clockMu.Unlock()
	}

	jobID := submitTaggedJobForWaitTest(t, server, "ws-q", "req-q", "fake", nil)
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	record, err := store.MarkStarting(jobID)
	if err != nil {
		t.Fatal(err)
	}
	run := newActiveExecution(record.JobID, server.backends[record.Backend])
	run.noteTranscriptItem(baseTime)
	server.executionMu.Lock()
	server.executions = map[string]*activeExecution{record.JobID: run}
	server.executionMu.Unlock()

	// Advance 3 minutes -> quiet triggers.
	setNow(baseTime.Add(3 * time.Minute))
	res1 := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
		JobIDs:       []string{jobID},
		TimeoutMS:    1000,
		QuietAfterMS: int64((3 * time.Minute) / time.Millisecond),
	}))
	if res1.TimedOut || len(res1.Events) != 1 || res1.Events[0].Event != protocol.WaitEventQuiet || res1.Events[0].JobID != jobID {
		t.Fatalf("first quiet wait = %+v", res1)
	}

	// Verify cursor recorded qs[record.Seq] == baseTime+3m unix milliseconds.
	decodedCursor, err := decodeJobWaitCursor(res1.Cursor)
	if err != nil || decodedCursor.QuietCheckedAt[record.Seq] != baseTime.Add(3*time.Minute).UnixMilli() {
		t.Fatalf("decoded cursor = %+v err=%v", decodedCursor, err)
	}

	// Advance only 1 minute -> cursor.QuietCheckedAt suppresses quiet; wait should time out when clock advances past timeout.
	setNow(baseTime.Add(4 * time.Minute))
	waitDone := make(chan requestOutcome, 1)
	go func() {
		waitDone <- server.handleJobWait(context.Background(), mustJSON(t, protocol.JobWaitParams{
			JobIDs:       []string{jobID},
			Cursor:       res1.Cursor,
			TimeoutMS:    1000,
			QuietAfterMS: int64((3 * time.Minute) / time.Millisecond),
		}))
	}()
	time.Sleep(30 * time.Millisecond)
	setNow(baseTime.Add(4*time.Minute + 2*time.Second))
	server.notifyWaiters()
	res2 := waitResultForTest(t, <-waitDone)
	if !res2.TimedOut || len(res2.Events) != 0 {
		t.Fatalf("suppressed quiet wait = %+v, want timed out", res2)
	}

	// Record fresh activity at baseTime+5m, then check at baseTime+6m -> should NOT fire quiet because activity reset it.
	run.noteTranscriptProgress(baseTime.Add(5 * time.Minute))
	setNow(baseTime.Add(6 * time.Minute))
	waitDone3 := make(chan requestOutcome, 1)
	go func() {
		waitDone3 <- server.handleJobWait(context.Background(), mustJSON(t, protocol.JobWaitParams{
			JobIDs:       []string{jobID},
			Cursor:       res2.Cursor,
			TimeoutMS:    1000,
			QuietAfterMS: int64((3 * time.Minute) / time.Millisecond),
		}))
	}()
	time.Sleep(30 * time.Millisecond)
	setNow(baseTime.Add(6*time.Minute + 2*time.Second))
	server.notifyWaiters()
	res3 := waitResultForTest(t, <-waitDone3)
	if !res3.TimedOut {
		t.Fatalf("post-activity wait = %+v, want timed out because activity was 1m ago", res3)
	}

	// Advance to baseTime+8m (3m after last activity at +5m) -> quiet fires again.
	setNow(baseTime.Add(8 * time.Minute))
	res4 := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
		JobIDs:       []string{jobID},
		Cursor:       res3.Cursor,
		TimeoutMS:    1000,
		QuietAfterMS: int64((3 * time.Minute) / time.Millisecond),
	}))
	if res4.TimedOut || len(res4.Events) != 1 || res4.Events[0].Event != protocol.WaitEventQuiet {
		t.Fatalf("second quiet wait = %+v", res4)
	}

	// Verify sub-second QuietCheckedAt precision does not truncate down to whole seconds.
	subBase := baseTime.Add(8*time.Minute + 750*time.Millisecond)
	setNow(subBase)
	subRes1 := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
		JobIDs:       []string{jobID},
		Cursor:       res4.Cursor,
		TimeoutMS:    1000,
		QuietAfterMS: 200,
	}))
	if subRes1.TimedOut || len(subRes1.Events) != 1 || subRes1.Events[0].Event != protocol.WaitEventQuiet {
		t.Fatalf("sub-second quiet 1 = %+v", subRes1)
	}
	setNow(subBase.Add(100 * time.Millisecond))
	subDone := make(chan requestOutcome, 1)
	go func() {
		subDone <- server.handleJobWait(context.Background(), mustJSON(t, protocol.JobWaitParams{
			JobIDs:       []string{jobID},
			Cursor:       subRes1.Cursor,
			TimeoutMS:    50,
			QuietAfterMS: 200,
		}))
	}()
	time.Sleep(20 * time.Millisecond)
	setNow(subBase.Add(160 * time.Millisecond))
	server.notifyWaiters()
	subRes2 := waitResultForTest(t, <-subDone)
	if !subRes2.TimedOut || len(subRes2.Events) != 0 {
		t.Fatalf("sub-second quiet before 200ms = %+v, want timed out", subRes2)
	}

	// Terminalize job -> wait emits finished AND prunes jobID from cursor.QuietCheckedAt.
	if _, err := store.MarkTerminal(jobID, jobstore.TerminalUpdate{
		State:      protocol.PublicStateCompleted,
		Cleanup:    protocol.CleanupClean,
		FinishedAt: baseTime.Add(9 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	res5 := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
		JobIDs:       []string{jobID},
		Cursor:       subRes2.Cursor,
		TimeoutMS:    1000,
		QuietAfterMS: int64((3 * time.Minute) / time.Millisecond),
	}))
	if res5.TimedOut || len(res5.Events) != 1 || res5.Events[0].Event != protocol.WaitEventFinished {
		t.Fatalf("terminal wait = %+v", res5)
	}
	finalCursor, err := decodeJobWaitCursor(res5.Cursor)
	if err != nil {
		t.Fatal(err)
	}
	if len(finalCursor.QuietCheckedAt) != 0 || len(finalCursor.FirstChecked) != 0 {
		t.Fatalf("cursor = %+v, want QuietCheckedAt and FirstChecked pruned for terminal job", finalCursor)
	}
	rawJSON, err := base64.RawURLEncoding.DecodeString(res5.Cursor)
	if err != nil || !strings.Contains(string(rawJSON), `"fs"`) || strings.Contains(string(rawJSON), `"qs"`) || strings.Contains(string(rawJSON), `"cs"`) || strings.Contains(string(rawJSON), `"f":`) || strings.Contains(string(rawJSON), `"q":`) {
		t.Fatalf("raw cursor JSON = %s (err=%v)", rawJSON, err)
	}
}

func TestJobWaitFirstCheckOnceOnly(t *testing.T) {
	var clockMu sync.Mutex
	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "fake"}}})
	jobID := submitTaggedJobForWaitTest(t, server, "ws-fc", "req-fc", "fake", nil)
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	record, err := store.MarkStarting(jobID)
	if err != nil {
		t.Fatal(err)
	}
	if record.StartedAt == nil {
		t.Fatal("MarkStarting did not set StartedAt")
	}
	now := record.StartedAt.Add(2 * time.Minute)
	server.waitNowFn = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}

	first := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
		JobIDs:            []string{jobID},
		TimeoutMS:         1000,
		FirstCheckAfterMS: int64((1 * time.Minute) / time.Millisecond),
	}))
	if first.TimedOut || len(first.Events) != 1 || first.Events[0].Event != protocol.WaitEventFirstCheck {
		t.Fatalf("first_check wait = %+v", first)
	}

	// Second wait with returned cursor must NOT re-emit first_check.
	waitDone := make(chan requestOutcome, 1)
	go func() {
		waitDone <- server.handleJobWait(context.Background(), mustJSON(t, protocol.JobWaitParams{
			JobIDs:            []string{jobID},
			Cursor:            first.Cursor,
			TimeoutMS:         1000,
			FirstCheckAfterMS: int64((1 * time.Minute) / time.Millisecond),
		}))
	}()
	time.Sleep(30 * time.Millisecond)
	clockMu.Lock()
	now = now.Add(2 * time.Second)
	clockMu.Unlock()
	server.notifyWaiters()

	second := waitResultForTest(t, <-waitDone)
	if !second.TimedOut || len(second.Events) != 0 {
		t.Fatalf("second first_check wait = %+v, want timed out (once-only)", second)
	}
}

func TestJobWaitQueuedTooLong(t *testing.T) {
	var clockMu sync.Mutex
	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "fake"}}})
	jobID := submitTaggedJobForWaitTest(t, server, "ws-qtl", "req-qtl", "fake", nil)
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	record, err := store.Get(jobID)
	if err != nil {
		t.Fatal(err)
	}
	now := record.CreatedAt.Add(6 * time.Minute)
	server.waitNowFn = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}

	first := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
		JobIDs:        []string{jobID},
		TimeoutMS:     1000,
		QueuedAfterMS: int64((5 * time.Minute) / time.Millisecond),
	}))
	if first.TimedOut || len(first.Events) != 1 || first.Events[0].Event != protocol.WaitEventQueuedTooLong || first.Events[0].State != protocol.PublicStateQueued {
		t.Fatalf("queued_too_long wait = %+v", first)
	}

	// Second wait with returned cursor must not immediately re-emit queued_too_long.
	waitDone := make(chan requestOutcome, 1)
	go func() {
		waitDone <- server.handleJobWait(context.Background(), mustJSON(t, protocol.JobWaitParams{
			JobIDs:        []string{jobID},
			Cursor:        first.Cursor,
			TimeoutMS:     1000,
			QueuedAfterMS: int64((5 * time.Minute) / time.Millisecond),
		}))
	}()
	time.Sleep(25 * time.Millisecond)
	clockMu.Lock()
	now = now.Add(2 * time.Second)
	clockMu.Unlock()
	server.notifyWaiters()
	second := waitResultForTest(t, <-waitDone)
	if !second.TimedOut || len(second.Events) != 0 {
		t.Fatalf("second queued_too_long wait = %+v, want timed out (suppressed by cursor)", second)
	}
	decodedSecond, err := decodeJobWaitCursor(second.Cursor)
	if err != nil || len(decodedSecond.QueuedNotified) != 1 || decodedSecond.QueuedNotified[0] != record.Seq {
		t.Fatalf("second cursor = %+v err=%v, want seq %d retained while still queued", decodedSecond, err, record.Seq)
	}

	// Leaving the queue prunes the job from cursor.QueuedNotified so re-entering the queue emits again.
	if _, err := store.MarkStarting(jobID); err != nil {
		t.Fatal(err)
	}
	waitDone3 := make(chan requestOutcome, 1)
	go func() {
		waitDone3 <- server.handleJobWait(context.Background(), mustJSON(t, protocol.JobWaitParams{
			JobIDs:        []string{jobID},
			Cursor:        second.Cursor,
			TimeoutMS:     1000,
			QueuedAfterMS: int64((5 * time.Minute) / time.Millisecond),
		}))
	}()
	time.Sleep(25 * time.Millisecond)
	clockMu.Lock()
	now = now.Add(2 * time.Second)
	clockMu.Unlock()
	server.notifyWaiters()
	third := waitResultForTest(t, <-waitDone3)
	if !third.TimedOut {
		t.Fatalf("running wait = %+v, want timed out", third)
	}
	decodedThird, err := decodeJobWaitCursor(third.Cursor)
	if err != nil || len(decodedThird.QueuedNotified) != 0 {
		t.Fatalf("third cursor = %+v err=%v, want queued marker pruned after leaving queue", decodedThird, err)
	}

	// If the job re-enters the queue later, evaluation with third cursor emits queued_too_long again.
	requeuedEvents, _ := server.evaluateWaitCandidates(
		[]waitCandidate{{record: record}},
		protocol.JobWaitParams{QueuedAfterMS: int64((5 * time.Minute) / time.Millisecond)},
		decodedThird,
		record.CreatedAt.Add(10*time.Minute),
	)
	if len(requeuedEvents) != 1 || requeuedEvents[0].Event != protocol.WaitEventQueuedTooLong {
		t.Fatalf("requeued events = %+v, want queued_too_long after re-entering queue", requeuedEvents)
	}
}

func TestJobWaitProcessGoneRunningAndUnknown(t *testing.T) {
	t.Run("running process disappears during poll", func(t *testing.T) {
		server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "fake"}}})
		server.waitPollInterval = 15 * time.Millisecond
		jobID := submitTaggedJobForWaitTest(t, server, "ws-pg", "req-pg-1", "fake", nil)
		store, err := server.ensureJobStore()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.MarkStarting(jobID); err != nil {
			t.Fatal(err)
		}
		claim := jobstore.ProcessClaim{PID: 8181, PGID: 8181, StartToken: "live-tok", Scope: testProcessScope()}
		if _, err := store.RecordProcessClaim(jobID, claim); err != nil {
			t.Fatal(err)
		}

		var aliveMu sync.Mutex
		alive := true
		server.processTable = funcProcessTable(func(pid int) (engine.ProcessInfo, bool, error) {
			aliveMu.Lock()
			isAlive := alive
			aliveMu.Unlock()
			if !isAlive {
				return engine.ProcessInfo{}, false, nil
			}
			return engine.ProcessInfo{PID: claim.PID, PGID: claim.PGID, StartTime: claim.StartToken}, true, nil
		})

		waitDone := make(chan requestOutcome, 1)
		go func() {
			waitDone <- server.handleJobWait(context.Background(), mustJSON(t, protocol.JobWaitParams{
				JobIDs:    []string{jobID},
				TimeoutMS: 5000,
			}))
		}()

		time.Sleep(40 * time.Millisecond)
		aliveMu.Lock()
		alive = false
		aliveMu.Unlock()

		select {
		case outcome := <-waitDone:
			res := waitResultForTest(t, outcome)
			if res.TimedOut || len(res.Events) != 1 || res.Events[0].Event != protocol.WaitEventProcessGone || res.Events[0].Liveness != protocol.LivenessGone {
				t.Fatalf("process_gone wait = %+v", res)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("job.wait did not wake when running process disappeared")
		}
	})

	t.Run("running with unknown liveness does not emit process_gone", func(t *testing.T) {
		server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "fake"}}})
		server.waitPollInterval = 15 * time.Millisecond
		jobID := submitTaggedJobForWaitTest(t, server, "ws-pg", "req-pg-unk", "fake", nil)
		store, err := server.ensureJobStore()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.MarkStarting(jobID); err != nil {
			t.Fatal(err)
		}
		claim := jobstore.ProcessClaim{PID: 8282, PGID: 8282, StartToken: "unk-tok", Scope: testProcessScope()}
		if _, err := store.RecordProcessClaim(jobID, claim); err != nil {
			t.Fatal(err)
		}

		server.processTable = funcProcessTable(func(int) (engine.ProcessInfo, bool, error) {
			return engine.ProcessInfo{}, false, errors.New("permission denied")
		})
		res := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
			JobIDs:    []string{jobID},
			TimeoutMS: 60,
		}))
		if !res.TimedOut || len(res.Events) != 0 {
			t.Fatalf("unknown liveness wait = %+v, want timed out without process_gone", res)
		}
	})

	t.Run("unknown state emits process_gone once", func(t *testing.T) {
		server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "fake"}}})
		jobID := submitTaggedJobForWaitTest(t, server, "ws-pg", "req-pg-2", "fake", nil)
		store, err := server.ensureJobStore()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.MarkTerminal(jobID, jobstore.TerminalUpdate{
			State:      protocol.PublicStateUnknown,
			Cleanup:    protocol.CleanupUncertain,
			FinishedAt: time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}

		first := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
			JobIDs:    []string{jobID},
			TimeoutMS: 1000,
		}))
		if first.TimedOut || len(first.Events) != 1 || first.Events[0].Event != protocol.WaitEventProcessGone || first.Events[0].State != protocol.PublicStateUnknown {
			t.Fatalf("unknown state wait = %+v", first)
		}

		second := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
			JobIDs:    []string{jobID},
			Cursor:    first.Cursor,
			TimeoutMS: 30,
		}))
		if !second.TimedOut || len(second.Events) != 0 {
			t.Fatalf("second unknown state wait = %+v, want cursor suppression", second)
		}
	})
}

type funcProcessTable func(int) (engine.ProcessInfo, bool, error)

func (fn funcProcessTable) Lookup(pid int) (engine.ProcessInfo, bool, error) {
	return fn(pid)
}

func TestJobWaitDaemonDrainWakesPromptly(t *testing.T) {
	root := shortTestDir(t)
	server := newTestServer(t, root, Config{
		Backends: []engine.Backend{helloBackend{name: "fake"}},
	})

	ready := make(chan ServeReadyInfo, 1)
	server.readyHook = func(info ServeReadyInfo) error {
		ready <- info
		return nil
	}
	serveCtx, cancelServe := context.WithCancel(context.Background())
	defer cancelServe()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- server.Serve(serveCtx)
	}()

	var info ServeReadyInfo
	select {
	case info = <-ready:
	case err := <-serveDone:
		t.Fatalf("Serve exited before ready: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not become ready")
	}

	conn, err := net.Dial("unix", info.SocketPath)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	reader := bufio.NewReader(conn)

	// Hello
	if err := writeFrame(conn, protocol.Request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`"1"`),
		Method:  protocol.MethodHello,
		Params:  mustJSON(t, protocol.HelloParams{ClientProtocolVersion: ProtocolVersion, Token: "test-token"}),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.ReadBytes('\n'); err != nil {
		t.Fatal(err)
	}

	// Send long-running job.wait (3 minutes) waiting on a tag with no terminal jobs yet.
	if err := writeFrame(conn, protocol.Request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`"2"`),
		Method:  protocol.MethodJobWait,
		Params:  mustJSON(t, protocol.JobWaitParams{Tags: map[string]string{"drain": "test"}, TimeoutMS: 180000}),
	}); err != nil {
		t.Fatal(err)
	}

	// Wait until wait handler is admitted before initiating shutdown.
	deadline := time.Now().Add(2 * time.Second)
	for {
		server.admissionMu.Lock()
		waitHandlers := server.waitHandlers
		server.admissionMu.Unlock()
		if waitHandlers > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("job.wait handler was not admitted in time")
		}
		time.Sleep(5 * time.Millisecond)
	}

	respCh := make(chan protocol.Response, 1)
	readErrCh := make(chan error, 1)
	go func() {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			readErrCh <- err
			return
		}
		var resp protocol.Response
		if err := json.Unmarshal(bytes.TrimSpace(line), &resp); err != nil {
			readErrCh <- err
			return
		}
		respCh <- resp
	}()

	shutdownStart := time.Now()
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancelShutdown()
	if err := server.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown error = %v", err)
	}
	if elapsed := time.Since(shutdownStart); elapsed > 2*time.Second {
		t.Fatalf("Shutdown stalled for %v while job.wait was blocked", elapsed)
	}

	select {
	case resp := <-respCh:
		if resp.Error == nil || resp.Error.Data.Code != protocol.ErrorDaemonDraining {
			t.Fatalf("response = %+v, want daemon_draining error", resp)
		}
	case err := <-readErrCh:
		t.Fatalf("read response error = %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("did not receive daemon_draining response")
	}

	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("Serve returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not return after Shutdown")
	}
}

func TestJobWaitClientDisconnectCancelsHandler(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "fake"}}})
	jobID := submitTaggedJobForWaitTest(t, server, "ws-disc", "req-disc", "fake", nil)

	clientConn, serverConn := net.Pipe()
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		(&connection{server: server, conn: serverConn}).serve()
	}()

	reader := bufio.NewReader(clientConn)
	if err := writeFrame(clientConn, protocol.Request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`"1"`),
		Method:  protocol.MethodHello,
		Params:  mustJSON(t, protocol.HelloParams{ClientProtocolVersion: ProtocolVersion, Token: "test-token"}),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.ReadBytes('\n'); err != nil {
		t.Fatal(err)
	}

	if err := writeFrame(clientConn, protocol.Request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`"2"`),
		Method:  protocol.MethodJobWait,
		Params:  mustJSON(t, protocol.JobWaitParams{JobIDs: []string{jobID}, TimeoutMS: 180000}),
	}); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		server.admissionMu.Lock()
		waitHandlers := server.waitHandlers
		server.admissionMu.Unlock()
		if waitHandlers > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("job.wait handler was not admitted")
		}
		time.Sleep(5 * time.Millisecond)
	}

	if err := clientConn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}

	select {
	case <-serveDone:
	case <-time.After(2 * time.Second):
		t.Fatal("connection.serve did not exit promptly after client disconnect")
	}
}

func TestJobWaitDoesNotBlockStaleBinaryDrain(t *testing.T) {
	root := shortTestDir(t)
	server := newTestServer(t, root, Config{
		Backends:          []engine.Backend{helloBackend{name: "fake"}},
		IdleTimeout:       time.Hour,
		IdleCheckInterval: 10 * time.Millisecond,
	})

	ready := make(chan ServeReadyInfo, 1)
	server.readyHook = func(info ServeReadyInfo) error {
		ready <- info
		return nil
	}
	serveCtx, cancelServe := context.WithCancel(context.Background())
	defer cancelServe()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- server.Serve(serveCtx)
	}()

	var info ServeReadyInfo
	select {
	case info = <-ready:
	case err := <-serveDone:
		t.Fatalf("Serve exited before ready: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not become ready")
	}

	conn, err := net.Dial("unix", info.SocketPath)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	reader := bufio.NewReader(conn)

	if err := writeFrame(conn, protocol.Request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`"1"`),
		Method:  protocol.MethodHello,
		Params:  mustJSON(t, protocol.HelloParams{ClientProtocolVersion: ProtocolVersion, Token: "test-token"}),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.ReadBytes('\n'); err != nil {
		t.Fatal(err)
	}

	if err := writeFrame(conn, protocol.Request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`"2"`),
		Method:  protocol.MethodJobWait,
		Params:  mustJSON(t, protocol.JobWaitParams{Tags: map[string]string{"stale": "drain"}, TimeoutMS: 180000}),
	}); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		server.admissionMu.Lock()
		waitHandlers := server.waitHandlers
		handlers := server.handlers
		server.admissionMu.Unlock()
		if waitHandlers > 0 {
			if handlers != 0 {
				t.Fatalf("s.handlers = %d while only job.wait is running, want 0", handlers)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("job.wait handler was not admitted in time")
		}
		time.Sleep(5 * time.Millisecond)
	}

	respCh := make(chan protocol.Response, 1)
	readErrCh := make(chan error, 1)
	go func() {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			readErrCh <- err
			return
		}
		var resp protocol.Response
		if err := json.Unmarshal(bytes.TrimSpace(line), &resp); err != nil {
			readErrCh <- err
			return
		}
		respCh <- resp
	}()

	// Trigger stale binary detection with zero active jobs while job.wait is blocked.
	server.mu.Lock()
	server.executableIdentity.Size++
	server.mu.Unlock()

	select {
	case resp := <-respCh:
		if resp.Error == nil || resp.Error.Data.Code != protocol.ErrorDaemonDraining {
			t.Fatalf("stale-drain wait response = %+v, want daemon_draining", resp)
		}
	case err := <-readErrCh:
		t.Fatalf("read response error = %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("stale-binary drain did not wake blocked job.wait promptly")
	}

	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("Serve returned error after stale drain: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not exit promptly after stale-binary drain")
	}
}

func TestJobWaitPipelinedFrameStillDetectsClientDisconnect(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "fake"}}})
	jobID := submitTaggedJobForWaitTest(t, server, "ws-pipe", "req-pipe", "fake", nil)

	clientConn, serverConn := net.Pipe()
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		(&connection{server: server, conn: serverConn}).serve()
	}()

	reader := bufio.NewReader(clientConn)
	if err := writeFrame(clientConn, protocol.Request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`"1"`),
		Method:  protocol.MethodHello,
		Params:  mustJSON(t, protocol.HelloParams{ClientProtocolVersion: ProtocolVersion, Token: "test-token"}),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.ReadBytes('\n'); err != nil {
		t.Fatal(err)
	}

	// Send a long job.wait followed immediately by a pipelined job.get.
	if err := writeFrame(clientConn, protocol.Request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`"2"`),
		Method:  protocol.MethodJobWait,
		Params:  mustJSON(t, protocol.JobWaitParams{JobIDs: []string{jobID}, TimeoutMS: 180000}),
	}); err != nil {
		t.Fatal(err)
	}
	if err := writeFrame(clientConn, protocol.Request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`"3"`),
		Method:  protocol.MethodJobGet,
		Params:  mustJSON(t, protocol.JobGetParams{JobID: jobID}),
	}); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		server.admissionMu.Lock()
		waitHandlers := server.waitHandlers
		server.admissionMu.Unlock()
		if waitHandlers > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("job.wait handler was not admitted")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Closing the client must still cancel job.wait even with the pipelined frame queued.
	if err := clientConn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
	select {
	case <-serveDone:
	case <-time.After(2 * time.Second):
		t.Fatal("connection.serve did not exit promptly after disconnect with pipelined frame")
	}
}

func TestJobWaitCompactCursorWithManyFinishedJobs(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "fake"}}})
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	const finishedCount = 200
	tags := map[string]string{"batch": "compact"}
	for i := range finishedCount {
		jobID := submitTaggedJobForWaitTest(t, server, "ws-compact", fmt.Sprintf("req-%03d", i), "fake", tags)
		if _, err := store.MarkTerminal(jobID, jobstore.TerminalUpdate{
			State:      protocol.PublicStateCompleted,
			Cleanup:    protocol.CleanupClean,
			FinishedAt: time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
	}

	ignored := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
		Tags:           tags,
		IgnoreFinished: true,
		TimeoutMS:      20,
	}))
	if !ignored.TimedOut || len(ignored.Events) != 0 {
		t.Fatalf("ignoreFinished wait = %+v, want timed out with no events", ignored)
	}
	if len(ignored.Cursor) > 32 {
		t.Fatalf("ignoreFinished cursor len = %d (%q), want <= 32 bytes", len(ignored.Cursor), ignored.Cursor)
	}
	t.Logf("idle cursor after %d finished jobs: %q (%d bytes)", finishedCount, ignored.Cursor, len(ignored.Cursor))

	// A newly finished job is caught using the compact cursor, and the cursor stays small.
	nextJob := submitTaggedJobForWaitTest(t, server, "ws-compact", "req-next", "fake", tags)
	if _, err := store.MarkTerminal(nextJob, jobstore.TerminalUpdate{
		State:      protocol.PublicStateCompleted,
		Cleanup:    protocol.CleanupClean,
		FinishedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	caught := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
		Tags:      tags,
		Cursor:    ignored.Cursor,
		TimeoutMS: 1000,
	}))
	if caught.TimedOut || len(caught.Events) != 1 || caught.Events[0].JobID != nextJob {
		t.Fatalf("incremental wait = %+v, want only %s", caught, nextJob)
	}
	if len(caught.Cursor) > 32 {
		t.Fatalf("incremental cursor len = %d (%q), want <= 32 bytes", len(caught.Cursor), caught.Cursor)
	}

	// Repeating with the updated cursor suppresses all 201 finished jobs.
	quiet := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
		Tags:      tags,
		Cursor:    caught.Cursor,
		TimeoutMS: 20,
	}))
	if !quiet.TimedOut || len(quiet.Events) != 0 {
		t.Fatalf("repeat wait = %+v, want timed out with no events", quiet)
	}
}

func TestJobWaitFirstCheckPrunedWhenTerminal(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "fake"}}})
	jobID := submitTaggedJobForWaitTest(t, server, "ws-fc-prune", "req-fc-prune", "fake", nil)
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	started, err := store.MarkStarting(jobID)
	if err != nil {
		t.Fatal(err)
	}
	now := started.StartedAt.Add(2 * time.Minute)
	server.waitNowFn = func() time.Time { return now }

	first := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
		JobIDs:            []string{jobID},
		TimeoutMS:         1000,
		FirstCheckAfterMS: int64(time.Minute / time.Millisecond),
	}))
	if first.TimedOut || len(first.Events) != 1 || first.Events[0].Event != protocol.WaitEventFirstCheck {
		t.Fatalf("first_check wait = %+v", first)
	}
	decodedFirst, err := decodeJobWaitCursor(first.Cursor)
	if err != nil || len(decodedFirst.FirstChecked) != 1 || decodedFirst.FirstChecked[0] != started.Seq {
		t.Fatalf("first cursor = %+v err=%v, want FirstChecked=[%d]", decodedFirst, err, started.Seq)
	}

	if _, err := store.MarkTerminal(jobID, jobstore.TerminalUpdate{
		State:      protocol.PublicStateCompleted,
		Cleanup:    protocol.CleanupClean,
		FinishedAt: now.Add(time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	finished := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
		JobIDs:            []string{jobID},
		Cursor:            first.Cursor,
		TimeoutMS:         1000,
		FirstCheckAfterMS: int64(time.Minute / time.Millisecond),
	}))
	if finished.TimedOut || len(finished.Events) != 1 || finished.Events[0].Event != protocol.WaitEventFinished {
		t.Fatalf("terminal wait = %+v", finished)
	}
	decodedFinished, err := decodeJobWaitCursor(finished.Cursor)
	if err != nil || len(decodedFinished.FirstChecked) != 0 {
		t.Fatalf("terminal cursor = %+v err=%v, want FirstChecked pruned", decodedFinished, err)
	}
}

func TestJobWaitOutOfOrderAndIdenticalFinishedAt(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "fake"}}})
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	tags := map[string]string{"order": "skew"}
	const totalJobs = 12
	jobIDs := make([]string, totalJobs)
	for i := range totalJobs {
		jobIDs[i] = submitTaggedJobForWaitTest(t, server, "ws-skew", fmt.Sprintf("req-%02d", i), "fake", tags)
	}

	ts := time.Date(2026, time.December, 9, 14, 0, 0, 0, time.UTC)
	if _, err := store.MarkTerminal(jobIDs[0], jobstore.TerminalUpdate{
		State:      protocol.PublicStateCompleted,
		Cleanup:    protocol.CleanupClean,
		FinishedAt: ts,
	}); err != nil {
		t.Fatal(err)
	}
	res1 := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
		Tags:      tags,
		TimeoutMS: 1000,
	}))
	if len(res1.Events) != 1 || res1.Events[0].JobID != jobIDs[0] {
		t.Fatalf("res1 = %+v, want %s", res1, jobIDs[0])
	}

	// Complete remaining jobs concurrently with earlier or identical FinishedAt timestamps.
	errCh := make(chan error, totalJobs-1)
	var wg sync.WaitGroup
	for i := 1; i < totalJobs; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			finishedAt := ts
			if idx%2 == 1 {
				finishedAt = ts.Add(-time.Duration(idx) * time.Second)
			}
			if _, err := store.MarkTerminal(jobIDs[idx], jobstore.TerminalUpdate{
				State:      protocol.PublicStateCompleted,
				Cleanup:    protocol.CleanupClean,
				FinishedAt: finishedAt,
			}); err != nil {
				errCh <- err
				return
			}
			server.notifyWaiters()
		}(i)
	}

	seen := map[string]bool{jobIDs[0]: true}
	cursor := res1.Cursor
	deadline := time.Now().Add(5 * time.Second)
	for len(seen) < totalJobs {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after seeing %d/%d finished jobs", len(seen), totalJobs)
		}
		res := waitResultForTest(t, waitForTest(t, context.Background(), server, protocol.JobWaitParams{
			Tags:      tags,
			Cursor:    cursor,
			TimeoutMS: 1000,
		}))
		cursor = res.Cursor
		for _, ev := range res.Events {
			if ev.Event != protocol.WaitEventFinished {
				t.Fatalf("unexpected event = %+v", ev)
			}
			if seen[ev.JobID] {
				t.Fatalf("duplicate finished event for %s", ev.JobID)
			}
			seen[ev.JobID] = true
		}
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent MarkTerminal error: %v", err)
	}
}

func TestJobWaitLegacyCursorMigration(t *testing.T) {
	var clockMu sync.Mutex
	baseTime := time.Date(2026, time.December, 9, 15, 0, 0, 0, time.UTC)
	now := baseTime.Add(6 * time.Minute)
	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "fake"}}})
	server.waitNowFn = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	tags := map[string]string{"mig": "v020"}
	finishedID := submitTaggedJobForWaitTest(t, server, "ws-mig", "req-fin", "fake", tags)
	runningID := submitTaggedJobForWaitTest(t, server, "ws-mig", "req-run", "fake", tags)
	queuedID := submitTaggedJobForWaitTest(t, server, "ws-mig", "req-q", "fake", tags)

	if _, err := store.MarkTerminal(finishedID, jobstore.TerminalUpdate{
		State:      protocol.PublicStateCompleted,
		Cleanup:    protocol.CleanupClean,
		FinishedAt: baseTime,
	}); err != nil {
		t.Fatal(err)
	}
	runningRec, err := store.MarkStarting(runningID)
	if err != nil {
		t.Fatal(err)
	}
	queuedRec, err := store.Get(queuedID)
	if err != nil {
		t.Fatal(err)
	}
	now = runningRec.StartedAt.Add(6 * time.Minute)

	legacyPayload, err := json.Marshal(map[string]any{
		"f": []string{finishedID},
		"c": []string{runningID, finishedID},
		"l": []string{queuedID},
		"q": map[string]int64{
			runningID:  now.Add(-1 * time.Minute).UnixMilli(),
			finishedID: baseTime.UnixMilli(),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	legacyCursor := base64.RawURLEncoding.EncodeToString(legacyPayload)

	waitDone := make(chan requestOutcome, 1)
	go func() {
		waitDone <- server.handleJobWait(context.Background(), mustJSON(t, protocol.JobWaitParams{
			Tags:              tags,
			Cursor:            legacyCursor,
			TimeoutMS:         1000,
			QuietAfterMS:      int64((3 * time.Minute) / time.Millisecond),
			QueuedAfterMS:     int64((5 * time.Minute) / time.Millisecond),
			FirstCheckAfterMS: int64((1 * time.Minute) / time.Millisecond),
		}))
	}()
	time.Sleep(25 * time.Millisecond)
	clockMu.Lock()
	now = now.Add(2 * time.Second)
	clockMu.Unlock()
	server.notifyWaiters()

	res := waitResultForTest(t, <-waitDone)
	if !res.TimedOut || len(res.Events) != 0 {
		t.Fatalf("legacy cursor wait = %+v, want timed out with all legacy states suppressed", res)
	}

	rawJSON, err := base64.RawURLEncoding.DecodeString(res.Cursor)
	if err != nil {
		t.Fatal(err)
	}
	for _, legacyKey := range []string{`"f":`, `"c":`, `"l":`, `"q":`} {
		if strings.Contains(string(rawJSON), legacyKey) {
			t.Fatalf("migrated cursor %s still contains legacy key %s", rawJSON, legacyKey)
		}
	}
	decoded, err := decodeJobWaitCursor(res.Cursor)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.FinishedSeq == 0 ||
		len(decoded.FirstChecked) != 1 || decoded.FirstChecked[0] != runningRec.Seq ||
		len(decoded.QueuedNotified) != 1 || decoded.QueuedNotified[0] != queuedRec.Seq ||
		len(decoded.QuietCheckedAt) != 1 || decoded.QuietCheckedAt[runningRec.Seq] == 0 {
		t.Fatalf("migrated cursor = %+v, want fs>0, cs=[%d], ls=[%d], qs[%d]>0", decoded, runningRec.Seq, queuedRec.Seq, runningRec.Seq)
	}
}

func TestJobWaitRejectsZeroSequenceInCursor(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{Backends: []engine.Backend{helloBackend{name: "fake"}}})
	for _, rawJSON := range []string{
		`{"cs":[0]}`,
		`{"ls":[0]}`,
		`{"qs":{"0":1000}}`,
		`{"fs":-1}`,
	} {
		t.Run(rawJSON, func(t *testing.T) {
			token := base64.RawURLEncoding.EncodeToString([]byte(rawJSON))
			outcome := waitForTest(t, context.Background(), server, protocol.JobWaitParams{
				WorkspaceKey: "ws-bad-seq",
				Cursor:       token,
				TimeoutMS:    1000,
			})
			if outcome.err == nil || outcome.err.Data.Code != protocol.ErrorInvalidTaskSpec {
				t.Fatalf("outcome = %+v, want invalid_task_spec", outcome.err)
			}
		})
	}
}
