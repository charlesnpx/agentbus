//go:build darwin || linux

package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/internal/jobstore"
	"github.com/charlesnpx/agentbus/internal/protocol"
)

func TestPruneDryRunApplyEligibilityAndTranscriptMarker(t *testing.T) {
	root := t.TempDir()
	server := newTestServer(t, root, Config{})
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}

	completed := newPruneTestJob(t, server, "completed", protocol.PublicStateCompleted, protocol.CleanupClean, false, "")
	failed := newPruneTestJob(t, server, "failed", protocol.PublicStateFailed, protocol.CleanupClean, false, "")
	retained := newPruneTestJob(t, server, "retained", protocol.PublicStateCompleted, protocol.CleanupClean, true, "session-retained")
	resumable := newPruneTestJob(t, server, "resumable", protocol.PublicStateFailed, protocol.CleanupClean, false, "session-resumable")
	uncertain := newPruneTestJob(t, server, "uncertain", protocol.PublicStateCompleted, protocol.CleanupUncertain, false, "")
	queued := newPruneTestJob(t, server, "queued", protocol.PublicStateQueued, protocol.CleanupClean, false, "")
	running := newPruneTestJob(t, server, "running", protocol.PublicStateRunning, protocol.CleanupClean, false, "")
	young := newPruneTestJob(t, server, "young", protocol.PublicStateCompleted, protocol.CleanupClean, false, "", time.Hour)

	completedLogs := writePruneTestLogs(t, completed, map[string]string{
		"stdout": "out",
		"stderr": "error",
		"items":  "item",
	})
	failedLogs := writePruneTestLogs(t, failed, map[string]string{
		"stdout": "failed",
		"stderr": "ferr",
		"items":  "fi",
	})
	eligibleLogs := make([]string, 0)
	for _, record := range []jobstore.Record{retained, resumable, uncertain} {
		eligibleLogs = append(eligibleLogs, writePruneTestLogs(t, record, map[string]string{"stdout": "keep"})...)
	}
	protectedLogs := make([]string, 0)
	for _, record := range []jobstore.Record{queued, running, young} {
		protectedLogs = append(protectedLogs, writePruneTestLogs(t, record, map[string]string{"stdout": "keep"})...)
	}
	resultPath := filepath.Join(root, "artifacts", "results", completed.JobID+".txt")
	if err := os.MkdirAll(filepath.Dir(resultPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(resultPath, []byte("authoritative result"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := store.MarkStarting(running.JobID); err != nil {
		t.Fatal(err)
	}

	const successfulAge = 7 * 24 * time.Hour
	const failedAge = 30 * 24 * time.Hour
	dryRunOutcome := server.handleArtifactsPrune(mustJSON(t, protocol.ArtifactsPruneParams{}))
	if dryRunOutcome.err != nil {
		t.Fatalf("default prune dry-run error: %+v", dryRunOutcome.err)
	}
	dryRun, ok := dryRunOutcome.result.(protocol.ArtifactsPruneResult)
	if !ok {
		t.Fatalf("default prune dry-run result type = %T", dryRunOutcome.result)
	}
	if !dryRun.DryRun || dryRun.SuccessfulOlderThan != "168h0m0s" || dryRun.FailedOlderThan != "720h0m0s" || len(dryRun.WouldRemove) != 9 || dryRun.WouldRemoveBytes != 36 || len(dryRun.Removed) != 0 {
		t.Fatalf("dry-run selection = %d items, %d bytes, removed=%d: %+v", len(dryRun.WouldRemove), dryRun.WouldRemoveBytes, len(dryRun.Removed), dryRun)
	}
	for _, path := range append(append([]string(nil), completedLogs...), failedLogs...) {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("dry-run changed %s: %v", path, err)
		}
	}
	if record, err := store.Get(completed.JobID); err != nil || record.LogsPruned {
		t.Fatalf("dry-run changed log marker: record=%+v err=%v", record, err)
	}

	var reasonByJob = make(map[string]string)
	for _, skipped := range dryRun.Skipped {
		reasonByJob[skipped.JobID] = skipped.Reason
	}
	for jobID, want := range map[string]string{
		queued.JobID:  "job is active or queued",
		running.JobID: "job is active or queued",
		young.JobID:   "job is younger than the 168h0m0s retention threshold",
	} {
		if reasonByJob[jobID] != want {
			t.Errorf("skip reason for %s = %q, want %q", jobID, reasonByJob[jobID], want)
		}
	}

	applied, err := server.pruneArtifacts(store, false, successfulAge, failedAge)
	if err != nil {
		t.Fatal(err)
	}
	if len(applied.Removed) != 9 || applied.RemovedBytes != 36 || len(applied.WouldRemove) != 0 {
		t.Fatalf("apply result = %d items, %d bytes, would-remove=%d: %+v", len(applied.Removed), applied.RemovedBytes, len(applied.WouldRemove), applied)
	}
	for _, path := range append(append([]string(nil), completedLogs...), failedLogs...) {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("apply left log %s: %v", path, err)
		}
	}
	for _, path := range eligibleLogs {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("apply left eligible retained or uncertain log %s: %v", path, err)
		}
	}
	for _, path := range protectedLogs {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("apply removed ineligible log %s: %v", path, err)
		}
	}
	if got, err := os.ReadFile(resultPath); err != nil || string(got) != "authoritative result" {
		t.Errorf("result artifact = %q, %v", got, err)
	}
	marked, err := store.Get(completed.JobID)
	if err != nil || !marked.LogsPruned {
		t.Fatalf("job log marker = %+v, %v; want logsPruned", marked, err)
	}
	transcript := transcriptResultForTest(t, server, protocol.JobTranscriptParams{JobID: completed.JobID})
	if !transcript.Pruned || !transcript.Gap || transcript.ItemCount != 0 {
		t.Fatalf("pruned transcript = %+v", transcript)
	}
	if _, err := store.Get(failed.JobID); err != nil {
		t.Fatalf("pruning removed the job record: %v", err)
	}
}

func TestAutomaticPruneSweepVisitsAllRecordsAndBoundsDetails(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{})
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	taskSpec, err := json.Marshal(protocol.TaskSpec{Intent: engine.IntentInspect, Backend: "fake"})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 140 {
		requestID := fmt.Sprintf("automatic-%02d", i)
		if _, _, err := store.SubmitTx(jobstore.RequestKey{WorkspaceKey: "automatic-prune", RequestID: requestID}, taskSpec, func(string) (jobstore.Record, error) {
			return jobstore.Record{Backend: "fake"}, nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	sweep, err := server.automaticPruneSweep(store)
	if err != nil || len(sweep.Skipped) != maxPruneDetails || sweep.SkippedCount != 140 || !sweep.DetailsTruncated {
		t.Fatalf("sweep skipped=%d count=%d truncated=%t err=%v, want all 140 records and bounded details", len(sweep.Skipped), sweep.SkippedCount, sweep.DetailsTruncated, err)
	}
}

func TestAutomaticPruneSweepRetriesMarkedLogSidecars(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{})
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	record := newPruneTestJob(t, server, "marked-sidecars", protocol.PublicStateCompleted, protocol.CleanupClean, false, "")
	paths := writePruneTestLogs(t, record, map[string]string{
		"stdout": "out",
		"stderr": "error",
		"items":  "item",
	})
	if _, err := store.MarkLogsPruned(record.JobID); err != nil {
		t.Fatal(err)
	}

	result, err := server.automaticPruneSweep(store)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Removed) != len(paths) {
		t.Fatalf("sweep removed %d sidecars, want %d: %+v", len(result.Removed), len(paths), result)
	}
	for _, path := range paths {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("sweep left marked sidecar %s: %v", path, err)
		}
	}
}

func TestPruneWaitsForTerminalExecutionCaptureToRetire(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{})
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	record := newPruneTestJob(t, server, "terminal-with-capture", protocol.PublicStateCompleted, protocol.CleanupUncertain, false, "")
	paths := writePruneTestLogs(t, record, map[string]string{"stdout": "still draining"})
	server.executionMu.Lock()
	server.executions = map[string]*activeExecution{record.JobID: {jobID: record.JobID}}
	server.executionMu.Unlock()
	result, err := server.pruneArtifacts(store, false, defaultSuccessfulPruneAge, defaultFailedPruneAge)
	if err != nil || result.SkippedCount != 1 || len(result.Skipped) != 1 || result.Skipped[0].Reason != "job still has an active execution" {
		t.Fatalf("prune while capture active = %#v, %v", result, err)
	}
	if stored, err := store.Get(record.JobID); err != nil || stored.LogsPruned {
		t.Fatalf("active capture was marked pruned: %#v, %v", stored, err)
	}
	if _, err := os.Stat(paths[0]); err != nil {
		t.Fatalf("active capture file was removed: %v", err)
	}
	server.executionMu.Lock()
	delete(server.executions, record.JobID)
	server.executionMu.Unlock()
	result, err = server.pruneArtifacts(store, false, defaultSuccessfulPruneAge, defaultFailedPruneAge)
	if err != nil || result.RemovedCount != 1 {
		t.Fatalf("prune after capture retirement = %#v, %v", result, err)
	}
	stored, err := store.Get(record.JobID)
	if err != nil || !stored.LogsPruned || stored.Cleanup != protocol.CleanupUncertain {
		t.Fatalf("retired capture marker = %#v, %v", stored, err)
	}
}

func TestPruneCodexCacheAndSessionsPreservesResults(t *testing.T) {
	root := t.TempDir()
	server := newTestServer(t, root, Config{})
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}

	writeRel := func(rel, content string) string {
		t.Helper()
		full := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return full
	}

	// 1. Young retained Codex job (1h old): logs/results stay, codex_cache is cleaned, resume files survive.
	retainedYoung := newPruneTestJob(t, server, "retained-young", protocol.PublicStateCompleted, protocol.CleanupClean, true, "thread-young", time.Hour)
	writeRel(filepath.Join("sessions", "codex", retainedYoung.JobID, "plugins", "p.js"), "12345")
	writeRel(filepath.Join("sessions", "codex", retainedYoung.JobID, "cache", "c.bin"), "1234")
	writeRel(filepath.Join("sessions", "codex", retainedYoung.JobID, "tmp", "t.tmp"), "123")
	writeRel(filepath.Join("sessions", "codex", retainedYoung.JobID, "logs_2.sqlite"), "123456")
	writeRel(filepath.Join("sessions", "codex", retainedYoung.JobID, "logs_2.sqlite-wal"), "12")
	writeRel(filepath.Join("sessions", "codex", retainedYoung.JobID, "logs_2.sqlite-shm"), "1")
	keptSessionFile := writeRel(filepath.Join("sessions", "codex", retainedYoung.JobID, "sessions", "rollout.jsonl"), "keep-session")
	keptStateFile := writeRel(filepath.Join("sessions", "codex", retainedYoung.JobID, "state_5.sqlite"), "keep-state")

	// 2. Retained Codex job with an active/queued resuming descendant: lineage-protected (untouched).
	lineageRoot := newPruneTestJob(t, server, "lineage-root", protocol.PublicStateCompleted, protocol.CleanupClean, true, "thread-lineage", 40*24*time.Hour)
	lineageChildSpec, err := json.Marshal(protocol.TaskSpec{
		Backend:     "codex",
		CWD:         lineageRoot.CWD,
		Prompt:      "continue",
		Intent:      engine.IntentEdit,
		ResumeJobID: lineageRoot.JobID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.SubmitTx(jobstore.RequestKey{WorkspaceKey: lineageRoot.WorkspaceKey, RequestID: "lineage-child"}, lineageChildSpec, func(id string) (jobstore.Record, error) {
		return jobstore.Record{
			JobID:        id,
			WorkspaceKey: lineageRoot.WorkspaceKey,
			RequestID:    "lineage-child",
			Backend:      "codex",
			CWD:          lineageRoot.CWD,
			Intent:       engine.IntentEdit,
		}, nil
	}); err != nil {
		t.Fatal(err)
	}
	protectedCacheFile := writeRel(filepath.Join("sessions", "codex", lineageRoot.JobID, "cache", "active.bin"), "in-use")

	// 3. Unretained completed job past 7d with leftover Codex home: whole codex_session removed; result preserved.
	unretained := newPruneTestJob(t, server, "unretained", protocol.PublicStateCompleted, protocol.CleanupClean, false, "", 10*24*time.Hour)
	writeRel(filepath.Join("sessions", "codex", unretained.JobID, "state_5.sqlite"), "stale-home")
	recentResult := writeRel(filepath.Join("artifacts", "results", unretained.JobID+".txt"), "recent-result")

	// 4. Discarded retained job past 7d with leftover Codex home and >30d result: home removed, result preserved.
	discarded := newPruneTestJob(t, server, "discarded", protocol.PublicStateCompleted, protocol.CleanupClean, true, "thread-discarded", 40*24*time.Hour)
	if _, err := store.DiscardSession(discarded.JobID); err != nil {
		t.Fatal(err)
	}
	writeRel(filepath.Join("sessions", "codex", discarded.JobID, "sessions", "old.jsonl"), "discarded-home")
	agedResult := writeRel(filepath.Join("artifacts", "results", discarded.JobID+".txt"), "aged-result-bytes")

	// 5. CleanupUncertain old job with Codex home: home and >30d result both preserved.
	uncertain := newPruneTestJob(t, server, "uncertain-home", protocol.PublicStateCompleted, protocol.CleanupUncertain, false, "", 40*24*time.Hour)
	uncertainHomeFile := writeRel(filepath.Join("sessions", "codex", uncertain.JobID, "cache", "uncertain.bin"), "keep-uncertain")
	uncertainAgedResult := writeRel(filepath.Join("artifacts", "results", uncertain.JobID+".txt"), "uncertain-aged-res")

	// 6. Aged orphaned Codex home (no job record in store) and young orphaned Codex home.
	agedOrphanDir := filepath.Join(root, "sessions", "codex", "job_orphan_aged")
	writeRel(filepath.Join("sessions", "codex", "job_orphan_aged", "state_5.sqlite"), "orphan-old")
	oldTime := time.Now().UTC().Add(-40 * 24 * time.Hour)
	if err := os.Chtimes(agedOrphanDir, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	youngOrphanFile := writeRel(filepath.Join("sessions", "codex", "job_orphan_young", "state_5.sqlite"), "orphan-new")

	// Dry-run check.
	dryRun, err := server.pruneArtifacts(store, true, defaultSuccessfulPruneAge, defaultFailedPruneAge)
	if err != nil {
		t.Fatal(err)
	}
	kindCounts := make(map[string]int)
	for _, item := range dryRun.WouldRemove {
		kindCounts[item.Kind]++
	}
	if kindCounts["codex_cache"] != 6 || kindCounts["codex_session"] != 3 || kindCounts["result"] != 0 {
		t.Fatalf("dry-run kinds = %+v (items=%+v), want codex_cache=6 codex_session=3 result=0", kindCounts, dryRun.WouldRemove)
	}
	// Expected bytes:
	// codex_cache: 5+4+3+6+2+1 = 21
	// codex_session: len("stale-home")(10) + len("discarded-home")(14) + len("orphan-old")(10) = 34
	// total = 55
	if dryRun.WouldRemoveBytes != 55 || dryRun.RemovedCount != 0 {
		t.Fatalf("dry-run bytes=%d removed=%d, want 55 and 0", dryRun.WouldRemoveBytes, dryRun.RemovedCount)
	}

	// Apply check.
	applied, err := server.pruneArtifacts(store, false, defaultSuccessfulPruneAge, defaultFailedPruneAge)
	if err != nil {
		t.Fatal(err)
	}
	appliedKinds := make(map[string]int)
	for _, item := range applied.Removed {
		appliedKinds[item.Kind]++
	}
	if appliedKinds["codex_cache"] != 6 || appliedKinds["codex_session"] != 3 || appliedKinds["result"] != 0 || applied.RemovedBytes != 55 {
		t.Fatalf("apply kinds = %+v bytes=%d (items=%+v), want codex_cache=6 codex_session=3 result=0 bytes=55", appliedKinds, applied.RemovedBytes, applied.Removed)
	}

	// Verify removed paths are gone.
	for _, gone := range []string{
		filepath.Join(root, "sessions", "codex", retainedYoung.JobID, "plugins"),
		filepath.Join(root, "sessions", "codex", retainedYoung.JobID, "cache"),
		filepath.Join(root, "sessions", "codex", retainedYoung.JobID, "tmp"),
		filepath.Join(root, "sessions", "codex", retainedYoung.JobID, "logs_2.sqlite"),
		filepath.Join(root, "sessions", "codex", retainedYoung.JobID, "logs_2.sqlite-wal"),
		filepath.Join(root, "sessions", "codex", retainedYoung.JobID, "logs_2.sqlite-shm"),
		filepath.Join(root, "sessions", "codex", unretained.JobID),
		filepath.Join(root, "sessions", "codex", discarded.JobID),
		agedOrphanDir,
	} {
		if _, err := os.Lstat(gone); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("expected %s to be pruned, stat err = %v", gone, err)
		}
	}

	// Verify preserved paths (including >30d results) remain intact.
	for _, kept := range []string{
		keptSessionFile,
		keptStateFile,
		protectedCacheFile,
		recentResult,
		agedResult,
		uncertainAgedResult,
		uncertainHomeFile,
		youngOrphanFile,
	} {
		if _, err := os.Stat(kept); err != nil {
			t.Errorf("expected %s to be preserved, stat err = %v", kept, err)
		}
	}
}

func TestPruneRechecksProtectionWhenResumeAdmittedMidPass(t *testing.T) {
	root := t.TempDir()
	server := newTestServer(t, root, Config{Backends: []engine.Backend{helloBackend{name: "codex"}}})
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}

	retained := newPruneTestJob(t, server, "midpass-root", protocol.PublicStateCompleted, protocol.CleanupClean, true, "thread-midpass", 40*24*time.Hour)
	cacheFile := filepath.Join(root, "sessions", "codex", retained.JobID, "cache", "live.bin")
	if err := os.MkdirAll(filepath.Dir(cacheFile), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cacheFile, []byte("live-cache"), 0o600); err != nil {
		t.Fatal(err)
	}

	admittedMidPass := false
	server.beforePruneCodexHome = func(jobID string) {
		if jobID != retained.JobID || admittedMidPass {
			return
		}
		admittedMidPass = true
		resumeParams := submissionParams("midpass-resume", "child", "codex", t.TempDir(), "continue")
		resumeParams.TaskSpec.ResumeJobID = retained.JobID
		resumed := submitResultForTest(t, submitForTest(t, server, resumeParams))
		if resumed.State != protocol.PublicStateQueued {
			t.Errorf("mid-pass resume state = %q, want queued", resumed.State)
		}
	}

	applied, err := server.pruneArtifacts(store, false, defaultSuccessfulPruneAge, defaultFailedPruneAge)
	if err != nil {
		t.Fatal(err)
	}
	if !admittedMidPass {
		t.Fatal("beforePruneCodexHome hook was not invoked")
	}
	if applied.RemovedCount != 0 {
		t.Fatalf("mid-pass resumed home was pruned: %+v", applied)
	}
	if _, err := os.Stat(cacheFile); err != nil {
		t.Fatalf("mid-pass resumed home cache was removed: %v", err)
	}
}

func TestPruneSkipsSymlinkReplacedCodexHome(t *testing.T) {
	root := t.TempDir()
	server := newTestServer(t, root, Config{})
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	unretained := newPruneTestJob(t, server, "symlink-home", protocol.PublicStateCompleted, protocol.CleanupClean, false, "", 40*24*time.Hour)
	outside := t.TempDir()
	victim := filepath.Join(outside, "victim.txt")
	if err := os.WriteFile(victim, []byte("do-not-delete"), 0o600); err != nil {
		t.Fatal(err)
	}
	codexRoot := filepath.Join(root, "sessions", "codex")
	if err := os.MkdirAll(codexRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(codexRoot, unretained.JobID)); err != nil {
		t.Fatal(err)
	}

	applied, err := server.pruneArtifacts(store, false, defaultSuccessfulPruneAge, defaultFailedPruneAge)
	if err != nil {
		t.Fatal(err)
	}
	if applied.RemovedCount != 0 || applied.SkippedCount == 0 {
		t.Fatalf("symlink codex home prune = %+v, want skip and no removal", applied)
	}
	if _, err := os.Stat(victim); err != nil {
		t.Fatalf("symlink target was deleted: %v", err)
	}
}

func newPruneTestJob(t *testing.T, server *Server, requestID string, state protocol.PublicState, cleanup protocol.Cleanup, retain bool, sessionID string, finishedAgo ...time.Duration) jobstore.Record {
	t.Helper()
	cwd := t.TempDir()
	canonicalCWD, err := engine.CanonicalWorkspace(cwd)
	if err != nil {
		t.Fatal(err)
	}
	workspaceKey := engine.WorkspaceKey(canonicalCWD)
	spec := protocol.TaskSpec{Backend: "codex", CWD: canonicalCWD, Prompt: "prune test", Intent: engine.IntentEdit, RetainSession: retain}
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	store, err := server.ensureJobStore()
	if err != nil {
		t.Fatal(err)
	}
	record, _, err := store.SubmitTx(jobstore.RequestKey{WorkspaceKey: workspaceKey, RequestID: requestID}, raw, func(id string) (jobstore.Record, error) {
		return jobstore.Record{
			JobID:            id,
			WorkspaceKey:     workspaceKey,
			RequestID:        requestID,
			Backend:          spec.Backend,
			BackendSessionID: sessionID,
			RetainSession:    retain,
			CWD:              canonicalCWD,
			Intent:           spec.Intent,
			Cleanup:          cleanup,
		}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if state == protocol.PublicStateRunning {
		return record
	}
	if state == protocol.PublicStateQueued {
		return record
	}
	failureClass := protocol.FailureClass("")
	if state == protocol.PublicStateFailed {
		failureClass = protocol.FailureClassBackendError
	}
	age := 40 * 24 * time.Hour
	if len(finishedAgo) > 0 {
		age = finishedAgo[0]
	}
	finished := time.Now().UTC().Add(-age)
	terminal, err := store.MarkTerminal(record.JobID, jobstore.TerminalUpdate{
		State:            state,
		Cleanup:          cleanup,
		BackendSessionID: sessionID,
		FailureClass:     failureClass,
		FinishedAt:       finished,
	})
	if err != nil {
		t.Fatal(err)
	}
	return terminal
}

func writePruneTestLogs(t *testing.T, record jobstore.Record, content map[string]string) []string {
	t.Helper()
	paths, err := engine.LogPathsForLayout(engine.WorkspaceLayout{Logs: filepath.Dir(record.Artifacts.Log)}, record.JobID)
	if err != nil {
		t.Fatal(err)
	}
	items, err := itemSidecarPath(paths.Stdout)
	if err != nil {
		t.Fatal(err)
	}
	all := map[string]string{"stdout": paths.Stdout, "stderr": paths.Stderr, "items": items}
	var written []string
	for kind, value := range content {
		path := all[kind]
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
		written = append(written, path)
	}
	return written
}
