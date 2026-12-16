//go:build darwin || linux

package service

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/internal/jobstore"
	"github.com/charlesnpx/agentbus/internal/protocol"
)

const processGroupPollInterval = 10 * time.Millisecond

// handleJobGet returns a bare detailed record for an identified lookup.
func (s *Server) handleJobGet(raw json.RawMessage) requestOutcome {
	var params protocol.JobGetParams
	if err := decodeStrict(raw, &params); err != nil {
		return invalidParams(err)
	}
	if strings.TrimSpace(params.JobID) == "" {
		return invalidParams(errors.New("jobId is required"))
	}
	store, err := s.ensureJobStore()
	if err != nil {
		return jobStoreUnavailable("open job store", err)
	}
	record, err := store.Get(params.JobID)
	if err != nil {
		if errors.Is(err, jobstore.ErrNotFound) {
			return requestOutcome{err: unknownJobError(params.JobID)}
		}
		return jobStoreUnavailable("get job", err)
	}
	wire, err := s.jobRecordWire(record)
	if err != nil {
		return jobStoreUnavailable("project job record", err)
	}
	return requestOutcome{result: wire}
}

// handleJobList returns compact summaries after applying every supplied
// filter and optional newest-first cursor page.
func (s *Server) handleJobList(raw json.RawMessage) requestOutcome {
	var params protocol.JobListParams
	if err := decodeStrict(raw, &params); err != nil {
		return invalidParams(err)
	}
	if err := validateJobListParams(params); err != nil {
		return invalidParams(err)
	}
	var cursor *jobListCursor
	if params.Cursor != "" {
		decoded, err := decodeJobListCursor(params.Cursor)
		if err != nil {
			return invalidParams(err)
		}
		cursor = &decoded
	}
	store, err := s.ensureJobStore()
	if err != nil {
		return jobStoreUnavailable("open job store", err)
	}
	records, err := store.List()
	if err != nil {
		return jobStoreUnavailable("list jobs", err)
	}
	jobs := make([]protocol.JobSummaryWire, 0, len(records))
	for _, record := range records {
		spec, _, err := taskSpecForProjection(record)
		if err != nil {
			return jobStoreUnavailable("project job summary", err)
		}
		if !jobListMatches(record, spec, params) {
			continue
		}
		summary := s.jobSummaryWireFromSpec(record, spec)
		if cursor != nil && !jobListAfterCursor(summary, *cursor) {
			continue
		}
		jobs = append(jobs, summary)
	}
	sort.Slice(jobs, func(i, j int) bool {
		if jobs[i].CreatedAt.Equal(jobs[j].CreatedAt) {
			return jobs[i].JobID > jobs[j].JobID
		}
		return jobs[i].CreatedAt.After(jobs[j].CreatedAt)
	})
	result := protocol.JobListResult{Jobs: jobs}
	if params.Limit > 0 && len(jobs) > params.Limit {
		result.Truncated = true
		result.Jobs = jobs[:params.Limit]
		result.NextCursor = encodeJobListCursor(jobListCursor{CreatedAt: result.Jobs[len(result.Jobs)-1].CreatedAt, JobID: result.Jobs[len(result.Jobs)-1].JobID})
	}
	return requestOutcome{result: result}
}

func validateJobListParams(params protocol.JobListParams) error {
	if params.Limit < 0 {
		return errors.New("limit must not be negative")
	}
	for _, state := range params.States {
		if !state.Valid() {
			return fmt.Errorf("states contains invalid public state %q", state)
		}
	}
	return nil
}

type jobListCursor struct {
	CreatedAt time.Time `json:"createdAt"`
	JobID     string    `json:"jobId"`
}

func encodeJobListCursor(cursor jobListCursor) string {
	raw, _ := json.Marshal(cursor)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeJobListCursor(value string) (jobListCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return jobListCursor{}, errors.New("cursor is invalid")
	}
	var cursor jobListCursor
	if err := json.Unmarshal(raw, &cursor); err != nil || cursor.JobID == "" || cursor.CreatedAt.IsZero() {
		return jobListCursor{}, errors.New("cursor is invalid")
	}
	return cursor, nil
}

func jobListAfterCursor(summary protocol.JobSummaryWire, cursor jobListCursor) bool {
	if summary.CreatedAt.Before(cursor.CreatedAt) {
		return true
	}
	return summary.CreatedAt.Equal(cursor.CreatedAt) && summary.JobID < cursor.JobID
}

func jobListMatches(record jobstore.Record, spec protocol.TaskSpec, params protocol.JobListParams) bool {
	if params.WorkspaceKey != "" && record.WorkspaceKey != params.WorkspaceKey {
		return false
	}
	if params.ParentJobID != "" && record.ParentJobID != params.ParentJobID {
		return false
	}
	if params.RootJobID != "" && effectiveRootJobID(record) != params.RootJobID {
		return false
	}
	if params.OriginSessionID != "" && (record.Origin == nil || record.Origin.SessionID != params.OriginSessionID) {
		return false
	}
	if len(params.Tags) > 0 {
		var tags map[string]string
		if spec.Tags != nil {
			tags = *spec.Tags
		}
		for key, want := range params.Tags {
			if got, ok := tags[key]; !ok || got != want {
				return false
			}
		}
	}
	if len(params.States) > 0 {
		state := projectedState(record)
		matched := false
		for _, allowed := range params.States {
			if state == allowed {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

// handleJobCancel first prevents the locally owned execution from crossing a
// launch boundary, then commits the same first-terminal-wins record transition
// used by ordinary execution. The in-memory interruption is containment only;
// MarkTerminal is the durable cancellation fact.
func (s *Server) handleJobCancel(raw json.RawMessage) requestOutcome {
	var params protocol.JobCancelParams
	if err := decodeStrict(raw, &params); err != nil {
		return invalidParams(err)
	}
	if strings.TrimSpace(params.JobID) == "" {
		return invalidParams(errors.New("jobId is required"))
	}

	store, err := s.ensureJobStore()
	if err != nil {
		return jobStoreUnavailable("open job store", err)
	}
	record, err := store.Get(params.JobID)
	if err != nil {
		if errors.Is(err, jobstore.ErrNotFound) {
			return requestOutcome{err: unknownJobError(params.JobID)}
		}
		return invalidParams(fmt.Errorf("get job for cancellation: %w", err))
	}
	if record.State.IsTerminal() {
		return requestOutcome{result: protocol.JobCancelResult{JobID: record.JobID, State: projectedState(record)}}
	}
	if record.State == protocol.PublicStateQueued && !record.Starting {
		if outcome, handled := s.cancelQueuedJob(store, record); handled {
			return outcome
		}
	}

	run := s.activeExecution(record.JobID)
	if run != nil {
		if !s.cancelSteering(store, run) {
			current, getErr := store.Get(record.JobID)
			if getErr != nil {
				return jobStoreUnavailable("read completed job after cancellation race", getErr)
			}
			return requestOutcome{result: protocol.JobCancelResult{JobID: current.JobID, State: projectedState(current)}}
		}
		run.mu.Lock()
		cancelFinalized := run.cancelFinalized
		run.mu.Unlock()
		defer close(cancelFinalized)
		defer s.finishSteering(store, run)
	}
	cleanup, diagnostics := s.cancelActiveOrRecordedProcess(store, record)
	backendSessionID := record.BackendSessionID
	if run != nil {
		if retired, observed := run.retiredTurnOutcome(); observed {
			if retired.cleanup == protocol.CleanupUncertain {
				cleanup = protocol.CleanupUncertain
			}
			diagnostics = append(diagnostics, retired.diagnostics...)
			if retired.backendSessionID != "" {
				backendSessionID = retired.backendSessionID
			}
		}
		diagnostics = append(diagnostics, run.takeSteerDiagnostics()...)
		diagnostics = append(diagnostics, run.itemSidecarDiagnostics()...)
	}
	diagnostics = appendRecordDiagnostics(record.Diagnostics, diagnostics)
	terminal, err := store.MarkTerminal(record.JobID, jobstore.TerminalUpdate{
		State:              protocol.PublicStateCanceled,
		Cleanup:            cleanup,
		BackendSessionID:   backendSessionID,
		CancellationReason: protocol.CancellationReasonOperator,
		Diagnostics:        diagnostics,
		FinishedAt:         time.Now().UTC(),
	})
	if err != nil {
		if errors.Is(err, jobstore.ErrTerminal) {
			// Completion or another cancellation committed first. First terminal
			// wins, so return that durable fact without overwriting it.
			current, getErr := store.Get(record.JobID)
			if getErr == nil {
				return requestOutcome{result: protocol.JobCancelResult{JobID: current.JobID, State: projectedState(current)}}
			}
			return jobStoreUnavailable("read concurrent terminal cancellation", getErr)
		}
		return jobStoreUnavailable("persist cancellation", err)
	}
	s.appendLineageEvent(lineageEventTerminal, terminal)
	if home := s.takeManagedCodexHome(record.JobID); home != nil {
		_, homeDiagnostics := finalizeManagedCodexHome(home, terminal, terminal.Cleanup, nil)
		for _, diagnostic := range homeDiagnostics {
			diagnostic = boundProviderValue(diagnostic, 512)
			if _, err := store.AppendDiagnostic(record.JobID, diagnostic); err != nil {
				log.Printf("agentbus service: job %s: %s", record.JobID, diagnostic)
			}
		}
	}

	s.notifyWaiters()
	return requestOutcome{result: protocol.JobCancelResult{JobID: terminal.JobID, State: projectedState(terminal)}}
}

// cancelQueuedJob commits cancellation while holding the scheduler lock, so a
// queued record cannot be selected for provider launch between removal and
// terminalization. A record with a reserved slot uses the normal active-run
// cancellation path even if MarkStarting has not committed yet.
func (s *Server) cancelQueuedJob(store *jobstore.Store, record jobstore.Record) (requestOutcome, bool) {
	s.executionMu.Lock()
	if _, running := s.executions[record.JobID]; running {
		s.executionMu.Unlock()
		return requestOutcome{}, false
	}
	index := -1
	for i, queued := range s.queuedJobs {
		if queued.record.JobID == record.JobID {
			index = i
			break
		}
	}
	cleanup, diagnostics := protocol.CleanupClean, record.Diagnostics
	terminal, err := store.MarkTerminal(record.JobID, jobstore.TerminalUpdate{
		State:              protocol.PublicStateCanceled,
		Cleanup:            cleanup,
		CancellationReason: protocol.CancellationReasonOperator,
		Diagnostics:        diagnostics,
		FinishedAt:         time.Now().UTC(),
	})
	if err != nil {
		if errors.Is(err, jobstore.ErrTerminal) {
			current, getErr := store.Get(record.JobID)
			if getErr == nil && current.State.IsTerminal() {
				if index >= 0 {
					s.removeQueuedJobLocked(index)
					s.activeJobs.Add(-1)
				}
				s.dispatchQueuedLocked()
				s.executionMu.Unlock()
				return requestOutcome{result: protocol.JobCancelResult{JobID: current.JobID, State: projectedState(current)}}, true
			}
			if getErr == nil {
				getErr = errors.New("job did not reach a terminal state")
			}
			s.executionMu.Unlock()
			return jobStoreUnavailable("read concurrent terminal cancellation", getErr), true
		}
		s.executionMu.Unlock()
		return jobStoreUnavailable("persist queued cancellation", err), true
	}
	if index >= 0 {
		s.removeQueuedJobLocked(index)
		s.activeJobs.Add(-1)
		s.notifyQuietChange()
	}

	s.dispatchQueuedLocked()
	s.executionMu.Unlock()
	s.appendLineageEvent(lineageEventTerminal, terminal)
	s.notifyWaiters()
	return requestOutcome{result: protocol.JobCancelResult{JobID: terminal.JobID, State: projectedState(terminal)}}, true
}

// removeQueuedJobLocked removes an indexed queue item. The caller holds
// executionMu.
func (s *Server) removeQueuedJobLocked(index int) {
	copy(s.queuedJobs[index:], s.queuedJobs[index+1:])
	s.queuedJobs[len(s.queuedJobs)-1] = queuedJob{}
	s.queuedJobs = s.queuedJobs[:len(s.queuedJobs)-1]
}

func jobStoreUnavailable(action string, err error) requestOutcome {
	return requestOutcome{err: protocol.NewError(protocol.ErrorBackendUnavailable, action+": "+err.Error(), protocol.ErrorData{})}
}

func unknownJobError(jobID string) *protocol.ErrorObject {
	return protocol.NewError(protocol.ErrorUnknownJob, "unknown job", protocol.ErrorData{JobID: jobID})
}

func projectedState(record jobstore.Record) protocol.PublicState {
	if record.Starting {
		return protocol.PublicStateRunning
	}
	return record.State
}

func (s *Server) jobRecordWire(record jobstore.Record) (protocol.JobRecordWire, error) {
	spec, timeout, err := taskSpecForProjection(record)
	if err != nil {
		return protocol.JobRecordWire{}, err
	}
	store, err := s.ensureJobStore()
	if err != nil {
		return protocol.JobRecordWire{}, err
	}
	record, resumable, err := s.projectResumable(store, record)
	if err != nil {
		return protocol.JobRecordWire{}, err
	}
	root, err := resumeThreadSource(store, record)
	if err != nil {
		return protocol.JobRecordWire{}, err
	}
	var tags map[string]string
	if spec.Tags != nil {
		tags = *spec.Tags
	}
	steers := make([]protocol.SteerSummaryWire, 0, len(record.Steers))
	for _, steer := range record.Steers {
		steers = append(steers, protocol.SteerSummaryWire{
			MessageID: steer.MessageID,
			Status:    steer.Status,
			Mechanism: steer.Mechanism,
			Time:      steer.UpdatedAt,
		})
	}
	inputMode := protocol.EffectiveInputMode(spec.InputMode)
	if record.InputMode != "" {
		inputMode = record.InputMode
	}
	deadline, remaining := s.jobDeadlineProjection(record, timeout, time.Now().UTC())
	modelRequested := cloneRequestedValue(spec.Model)
	effortRequested := cloneRequestedValue(spec.Effort)
	modelReported, effortReported := s.projectedSelection(record)
	wire := protocol.JobRecordWire{
		JobID:              record.JobID,
		WorkspaceKey:       record.WorkspaceKey,
		RequestID:          record.RequestID,
		Backend:            record.Backend,
		InputMode:          inputMode,
		State:              projectedState(record),
		Tags:               tags,
		CreatedAt:          record.CreatedAt,
		QueuedAt:           record.CreatedAt,
		StartedAt:          record.StartedAt,
		FinishedAt:         record.FinishedAt,
		Timeout:            timeout,
		Deadline:           deadline,
		RemainingMs:        remaining,
		Resumable:          resumable,
		ModelRequested:     modelRequested,
		EffortRequested:    effortRequested,
		Result:             projectResult(record),
		Contract:           projectContract(record, spec),
		Failure:            projectFailure(record),
		Diagnostics:        append([]string(nil), record.Diagnostics...),
		Cleanup:            record.Cleanup,
		LogsPruned:         record.LogsPruned,
		LogPaths:           projectLogPaths(record),
		ModelReported:      modelReported,
		EffortReported:     effortReported,
		Intent:             record.Intent,
		Selection:          record.Selection,
		SessionDiscardedAt: root.SessionDiscardedAt,
		Steers:             steers,
		CancellationReason: record.CancellationReason,
		ParentJobID:        record.ParentJobID,
		RootJobID:          effectiveRootJobID(record),
		Origin:             cloneJobOrigin(record.Origin),
		ProviderSessionID:  projectedProviderSessionID(record),
		ProviderSessionDir: record.ProviderSessionDir,
	}
	if record.State == protocol.PublicStateQueued && !record.Starting {
		wire.Queue = s.queueProjection(record.JobID, record.Backend)
	}
	return wire, nil
}

func (s *Server) projectedSelection(record jobstore.Record) (string, string) {
	if record.State.IsTerminal() {
		return record.ModelReported, record.EffortReported
	}
	if run := s.activeExecution(record.JobID); run != nil {
		return run.reportedSelection()
	}
	return record.ModelReported, record.EffortReported
}

func (s *Server) jobSummaryWireFromSpec(record jobstore.Record, spec protocol.TaskSpec) protocol.JobSummaryWire {
	var tags map[string]string
	if spec.Tags != nil {
		tags = *spec.Tags
	}
	modelReported, effortReported := s.projectedSelection(record)
	wire := protocol.JobSummaryWire{
		JobID:              record.JobID,
		Backend:            record.Backend,
		State:              projectedState(record),
		Tags:               tags,
		Cleanup:            record.Cleanup,
		CreatedAt:          record.CreatedAt,
		QueuedAt:           record.CreatedAt,
		UpdatedAt:          record.UpdatedAt,
		ModelReported:      modelReported,
		EffortReported:     effortReported,
		FailureClass:       projectFailureClass(record),
		Contract:           projectContractVerdict(record, spec),
		ParentJobID:        record.ParentJobID,
		RootJobID:          effectiveRootJobID(record),
		Origin:             cloneJobOrigin(record.Origin),
		ProviderSessionID:  projectedProviderSessionID(record),
		ProviderSessionDir: record.ProviderSessionDir,
	}
	if record.State.IsTerminal() {
		return wire
	}
	activity, active := s.ItemActivity(record.JobID)
	if !active {
		return wire
	}
	itemCount := activity.ItemCount
	wire.ItemCount = &itemCount
	if !activity.LastItemAt.IsZero() {
		lastItemAt := activity.LastItemAt
		wire.LastItemAt = &lastItemAt
	}
	if !activity.LastActivityAt.IsZero() {
		lastActivityAt := activity.LastActivityAt
		wire.LastActivityAt = &lastActivityAt
	}
	wire.Liveness = s.exactClaimDiagnostic(record.ProcessClaim).liveness
	return wire
}

func cloneRequestedValue(value *string) *string {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}

func (s *Server) jobDeadlineProjection(record jobstore.Record, timeout *engine.TimeoutResolution, now time.Time) (*time.Time, *int64) {
	if projectedState(record) != protocol.PublicStateRunning || timeout == nil || timeout.Effective <= 0 {
		return nil, nil
	}
	startedAt := record.StartedAt
	s.executionMu.Lock()
	if run := s.executions[record.JobID]; run != nil && !run.slotAcquiredAt.IsZero() {
		slotAcquiredAt := run.slotAcquiredAt
		startedAt = &slotAcquiredAt
	}
	s.executionMu.Unlock()
	if startedAt == nil {
		return nil, nil
	}
	deadline := startedAt.Add(time.Duration(timeout.Effective) * time.Millisecond).UTC()
	remaining := deadline.Sub(now).Milliseconds()
	if remaining < 0 {
		remaining = 0
	}
	return &deadline, &remaining
}

func (s *Server) resumableProjection(record jobstore.Record) *protocol.ResumableProjection {
	spec := protocol.TaskSpec{Backend: record.Backend, ResumeJobID: record.JobID}
	if reason := resumeTargetIneligibilityReason(spec, record); reason != "" {
		return &protocol.ResumableProjection{Eligible: false, Reason: reason}
	}
	store, err := s.ensureJobStore()
	if err != nil {
		return &protocol.ResumableProjection{Eligible: false, Reason: err.Error()}
	}
	_, projection, err := s.projectResumable(store, record)
	if err != nil {
		return &protocol.ResumableProjection{Eligible: false, Reason: err.Error()}
	}
	return projection
}

func (s *Server) projectResumable(store *jobstore.Store, record jobstore.Record) (jobstore.Record, *protocol.ResumableProjection, error) {
	spec := protocol.TaskSpec{Backend: record.Backend, ResumeJobID: record.JobID}
	reason := resumeTargetIneligibilityReason(spec, record)
	if !record.State.IsTerminal() {
		return record, &protocol.ResumableProjection{Eligible: false, Reason: reason}, nil
	}
	if reason != "" && record.Cleanup != protocol.CleanupUncertain {
		return record, &protocol.ResumableProjection{Eligible: false, Reason: reason}, nil
	}
	records, active, err := s.lineageSnapshot(store)
	if err != nil {
		if reason != "" {
			return record, &protocol.ResumableProjection{Eligible: false, Reason: reason}, nil
		}
		return record, &protocol.ResumableProjection{Eligible: false, Reason: err.Error()}, nil
	}
	root, members, err := lineageMembers(records, spec.ResumeJobID)
	if err != nil {
		if reason != "" {
			return record, &protocol.ResumableProjection{Eligible: false, Reason: reason}, nil
		}
		return record, &protocol.ResumableProjection{Eligible: false, Reason: err.Error()}, nil
	}
	if err := s.reobserveLineageCleanup(store, members, active); err != nil {
		return record, nil, err
	}
	for _, member := range members {
		if member.JobID == record.JobID {
			record = member
		}
		if member.JobID == root.JobID {
			root = member
		}
	}
	if reason != "" {
		return record, &protocol.ResumableProjection{Eligible: false, Reason: reason}, nil
	}
	if err := s.validateResumeLineage(spec, root, members, active); err != nil {
		return record, &protocol.ResumableProjection{Eligible: false, Reason: err.Error()}, nil
	}
	if record.State == protocol.PublicStateCompleted {
		return record, &protocol.ResumableProjection{
			Eligible: true,
			Reason:   "recorded backend session was retained because the job was submitted with session retention",
		}, nil
	}
	return record, &protocol.ResumableProjection{
		Eligible: true,
		Reason:   fmt.Sprintf("backend session is recorded and was kept because the job ended %s; failed, canceled, and unknown jobs keep their session", record.State),
	}, nil
}

func taskSpecForProjection(record jobstore.Record) (protocol.TaskSpec, *engine.TimeoutResolution, error) {
	spec, err := decodeTaskSpec(record.TaskSpec)
	if err != nil {
		return protocol.TaskSpec{}, nil, fmt.Errorf("decode durable task spec: %w", err)
	}
	timeout, errObj := timeoutFromMillis(spec.TimeoutMS)
	if errObj != nil {
		return protocol.TaskSpec{}, nil, errors.New(errObj.Message)
	}
	return spec, timeout, nil
}

func projectContract(record jobstore.Record, spec protocol.TaskSpec) *protocol.ContractResult {
	if len(spec.OutputSchema) == 0 {
		return nil
	}
	return &record.Contract
}

func projectContractVerdict(record jobstore.Record, spec protocol.TaskSpec) *protocol.ContractVerdict {
	if len(spec.OutputSchema) == 0 {
		return nil
	}
	return &protocol.ContractVerdict{Evaluated: record.Contract.Evaluated, Compliant: record.Contract.Compliant}
}

func projectFailure(record jobstore.Record) *protocol.JobFailureWire {
	if record.State != protocol.PublicStateFailed {
		return nil
	}
	return &protocol.JobFailureWire{
		Class:           record.FailureClass,
		Reason:          record.FailureReason,
		ProviderCode:    record.FailureProviderCode,
		ProviderMessage: record.FailureProviderMessage,
		Stage:           record.FailureStage,
		RetryAfter:      record.FailureRetryAfter,
	}
}

func projectFailureClass(record jobstore.Record) protocol.FailureClass {
	if record.State != protocol.PublicStateFailed {
		return ""
	}
	return record.FailureClass
}

func projectResult(record jobstore.Record) *protocol.ResultInfoWire {
	if record.State != protocol.PublicStateCompleted || record.ResultPath == "" {
		return nil
	}
	return &protocol.ResultInfoWire{
		Text:       record.ResultText,
		ResultPath: record.ResultPath,
		SHA256:     record.ResultSHA256,
		Bytes:      record.ResultBytes,
	}
}

func projectLogPaths(record jobstore.Record) *protocol.LogPathsWire {
	if record.Artifacts.Log == "" {
		return nil
	}
	paths, err := engine.LogPathsForLayout(engine.WorkspaceLayout{Logs: filepath.Dir(record.Artifacts.Log)}, record.JobID)
	if err != nil {
		return nil
	}
	stdoutExists := fileExists(paths.Stdout)
	stderrExists := fileExists(paths.Stderr)
	stdoutFailed, stderrFailed := false, false
	for _, diagnostic := range record.Diagnostics {
		stdoutFailed = stdoutFailed || strings.HasPrefix(diagnostic, "capture warning: raw stdout log stopped after ")
		stderrFailed = stderrFailed || strings.HasPrefix(diagnostic, "capture warning: raw stderr log stopped after ")
	}
	if !stdoutExists && !stderrExists && (!stdoutFailed && !stderrFailed || record.LogsPruned) {
		return nil
	}
	wire := &protocol.LogPathsWire{}
	if stdoutExists {
		wire.Stdout = paths.Stdout
		wire.StdoutTruncated = logEndsWithTruncationMarker(paths.Stdout)
	}
	if stderrExists {
		wire.Stderr = paths.Stderr
		wire.StderrTruncated = logEndsWithTruncationMarker(paths.Stderr)
	}
	// Capture failures mean the log is incomplete or its durability is unknown,
	// including when a correction later appended to the same file.
	if stdoutFailed {
		wire.StdoutTruncated = &stdoutFailed
	}
	if stderrFailed {
		wire.StderrTruncated = &stderrFailed
	}
	return wire
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// logEndsWithTruncationMarker reads only the marker-sized tail so projection
// stays bounded even when a log reaches its maximum size. A nil result means
// the file could not be inspected.
func logEndsWithTruncationMarker(path string) *bool {
	file, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil
	}
	marker := engine.TruncationMarker()
	truncated := false
	if info.Size() != engine.DefaultCappedLogCapBytes {
		return &truncated
	}
	if _, err := file.Seek(-int64(len(marker)), io.SeekEnd); err != nil {
		return nil
	}
	tail := make([]byte, len(marker))
	if _, err := io.ReadFull(file, tail); err != nil {
		return nil
	}
	truncated = string(tail) == marker
	return &truncated
}

// reconcileRecoveredJobs is intentionally called before the listener exists.
// It snapshots all records once and never enqueues recovered work. Terminal
// outcomes are preserved while cleanup evidence may become more certain.
func (s *Server) reconcileRecoveredJobs(store *jobstore.Store) error {
	if store == nil {
		return errors.New("restart reconciliation requires a job store")
	}
	records, err := store.List()
	if err != nil {
		return err
	}
	for _, record := range records {
		for _, steer := range record.Steers {
			if steer.Status != protocol.SteerStatusAdmitted {
				continue
			}
			if err := store.MarkPendingSteersUnknown(record.JobID); err != nil {
				return fmt.Errorf("reconcile steering receipts for job %s: %w", record.JobID, err)
			}
			break
		}
		var terminal jobstore.TerminalUpdate
		switch {
		case record.State == protocol.PublicStateQueued:
			terminal = jobstore.TerminalUpdate{
				State:         protocol.PublicStateFailed,
				Cleanup:       protocol.CleanupClean,
				FailureClass:  protocol.FailureClassInternal,
				FailureReason: "daemon restarted before job launch",
				Diagnostics:   appendRecordDiagnostics(record.Diagnostics, []string{"restart reconciliation: queued job was never relaunched"}),
				FinishedAt:    time.Now().UTC(),
			}
		case record.Starting || record.State == protocol.PublicStateRunning:
			cleanup, diagnostics := s.terminateRecordedProcessClaim(record.ProcessClaim)
			terminal = jobstore.TerminalUpdate{
				State:            protocol.PublicStateUnknown,
				Cleanup:          cleanup,
				BackendSessionID: record.BackendSessionID,
				Diagnostics: appendRecordDiagnostics(record.Diagnostics, append([]string{
					"restart reconciliation: no relaunch",
				}, diagnostics...)),
				FinishedAt: time.Now().UTC(),
			}
		default:
			if record.State.IsTerminal() && record.Cleanup == protocol.CleanupUncertain {
				if _, err := s.reobserveTerminalCleanup(store, record); err != nil {
					return fmt.Errorf("reobserve cleanup for job %s: %w", record.JobID, err)
				}
			}
			continue
		}
		persisted, err := store.MarkTerminal(record.JobID, terminal)
		if err != nil && !errors.Is(err, jobstore.ErrTerminal) {
			return fmt.Errorf("reconcile recovered job %s: %w", record.JobID, err)
		}
		if err == nil {
			s.appendLineageEvent(lineageEventTerminal, persisted)
		}
	}
	return nil
}

// cancelActiveOrRecordedProcess gives queued work a clean cancellation without
// a signal. An active local session uses the retained command terminator;
// recovery-like records without such a session use the same exact-token fence
// as the orphan reaper.
func (s *Server) cancelActiveOrRecordedProcess(store *jobstore.Store, record jobstore.Record) (protocol.Cleanup, []string) {
	if run := s.activeExecution(record.JobID); run != nil {
		sessionPresent, interruptErr := run.requestCancellation()
		if interruptErr != nil {
			return protocol.CleanupUncertain, []string{"cancel live process group: " + interruptErr.Error()}
		}
		current, err := store.Get(record.JobID)
		if err != nil {
			return protocol.CleanupUncertain, []string{"read process claim after live cancellation: " + err.Error()}
		}
		// The initial Get may have observed queued just before runJob committed
		// MarkStarting. Re-read after the launch gate is held so that a cancel
		// that actually raced past that commit is handled as an active process,
		// never as a clean no-spawn cancellation.
		if current.State == protocol.PublicStateQueued && !current.Starting {
			return protocol.CleanupClean, nil
		}
		claim := current.ProcessClaim
		if activeClaim := run.currentProcessClaim(); activeClaim != nil {
			claim = activeClaim
		}
		if claim == nil {
			return protocol.CleanupUncertain, []string{"cancel live process group: process claim is missing"}
		}
		if !sessionPresent {
			return s.terminateRecordedProcessClaim(claim)
		}
		gone, err := s.waitForProcessGroupGone(claim.PGID, s.processGroupCancellationGrace())
		if err != nil {
			return protocol.CleanupUncertain, []string{"verify canceled process group: " + err.Error()}
		}
		if !gone {
			return protocol.CleanupUncertain, []string{"canceled process group did not exit within grace"}
		}
		return protocol.CleanupClean, nil
	}
	if record.State == protocol.PublicStateQueued && !record.Starting {
		return protocol.CleanupClean, nil
	}

	return s.terminateRecordedProcessClaim(record.ProcessClaim)
}

func (s *Server) activeExecution(jobID string) *activeExecution {
	if s == nil || jobID == "" {
		return nil
	}
	s.executionMu.Lock()
	run := s.executions[jobID]
	s.executionMu.Unlock()
	return run
}

func (s *Server) cancellationPending(jobID string) bool {
	if run := s.activeExecution(jobID); run != nil {
		return run.cancellationRequested()
	}
	return false
}

// processClaimDiagnostic preserves the identity-check result for both the
// reaper and the public liveness projection.
type processClaimDiagnostic struct {
	message  string
	liveness protocol.Liveness
}

func (diagnostic processClaimDiagnostic) exact() bool {
	return diagnostic.message == ""
}

// terminateRecordedProcessClaim is the reaper's only signaling path. Group
// absence needs a matching scope, while signaling additionally requires exact
// live-leader identity immediately before TERM and again before KILL.
func (s *Server) terminateRecordedProcessClaim(claim *jobstore.ProcessClaim) (protocol.Cleanup, []string) {
	gone, diagnostic := s.observeRecordedProcessGroup(claim)
	if !diagnostic.exact() {
		return protocol.CleanupUncertain, []string{diagnostic.message}
	}
	if gone {
		return protocol.CleanupClean, nil
	}
	// Inspecting group existence is not an identity proof. Check the exact
	// leader token immediately before the first signal so a PID recycled in
	// that small observation window is never targeted.
	if diagnostic := s.exactClaimDiagnostic(claim); !diagnostic.exact() {
		return protocol.CleanupUncertain, []string{diagnostic.message}
	}

	if err := s.processGroupSignaler().SignalProcessGroup(claim.PGID, syscall.SIGTERM); err != nil {
		return protocol.CleanupUncertain, []string{"orphan reaper: send SIGTERM to exact claimed group: " + err.Error()}
	}
	if gone, err := s.waitForProcessGroupGone(claim.PGID, s.processGroupCancellationGrace()); err != nil {
		return protocol.CleanupUncertain, []string{"orphan reaper: verify SIGTERM cleanup: " + err.Error()}
	} else if gone {
		return protocol.CleanupClean, nil
	}

	if diagnostic := s.exactClaimDiagnostic(claim); !diagnostic.exact() {
		return protocol.CleanupUncertain, []string{diagnostic.message}
	}
	if err := s.processGroupSignaler().SignalProcessGroup(claim.PGID, syscall.SIGKILL); err != nil {
		return protocol.CleanupUncertain, []string{"orphan reaper: send SIGKILL to exact claimed group: " + err.Error()}
	}
	// The grace elapsed while waiting after TERM. A KILL sent afterward lowers
	// the orphan risk but cannot establish clean cleanup inside that grace.
	return protocol.CleanupUncertain, []string{"orphan reaper: process group did not exit within cancellation grace"}
}

// reobserveTerminalCleanup never signals and never changes the terminal outcome.
func (s *Server) reobserveTerminalCleanup(store *jobstore.Store, record jobstore.Record) (jobstore.Record, error) {
	if !record.State.IsTerminal() || record.Cleanup != protocol.CleanupUncertain {
		return record, nil
	}
	// A failed claim can mean a process was never recorded, or more than one
	// process was reported. The one stored group cannot prove all are gone.
	for _, diagnostic := range record.Diagnostics {
		if strings.HasPrefix(diagnostic, "process claim: ") {
			return record, nil
		}
	}
	gone, diagnostic := s.observeRecordedProcessGroup(record.ProcessClaim)
	if !diagnostic.exact() || !gone {
		return record, nil
	}
	return store.MarkCleanupClean(record.JobID, *record.ProcessClaim)
}

func (s *Server) observeRecordedProcessGroup(claim *jobstore.ProcessClaim) (bool, processClaimDiagnostic) {
	if diagnostic := s.claimScopeDiagnostic(claim); !diagnostic.exact() {
		return false, diagnostic
	}
	gone, err := s.processGroupGone(claim.PGID)
	if err != nil {
		return false, processClaimDiagnostic{message: "orphan reaper: inspect process group: " + err.Error(), liveness: protocol.LivenessUnknown}
	}
	return gone, processClaimDiagnostic{}
}

func (s *Server) claimScopeDiagnostic(claim *jobstore.ProcessClaim) processClaimDiagnostic {
	if claim == nil {
		return processClaimDiagnostic{
			message:  "orphan reaper: process claim is missing; no signal sent",
			liveness: protocol.LivenessUnknown,
		}
	}
	currentScope, scopeErr := s.currentProcessScope()
	if scopeErr != nil {
		return processClaimDiagnostic{message: "orphan reaper: process scope is unreadable; no signal sent: " + scopeErr.Error(), liveness: protocol.LivenessUnknown}
	}
	if claim.Scope.Validate() != nil || currentScope.Validate() != nil || claim.Scope != currentScope {
		return processClaimDiagnostic{message: "orphan reaper: process scope mismatch; no signal sent", liveness: protocol.LivenessUnknown}
	}
	if claim.PGID <= 0 {
		return processClaimDiagnostic{
			message:  "orphan reaper: process group id is invalid; no signal sent",
			liveness: protocol.LivenessUnknown,
		}
	}
	return processClaimDiagnostic{}
}

func (s *Server) exactClaimDiagnostic(claim *jobstore.ProcessClaim) processClaimDiagnostic {
	if diagnostic := s.claimScopeDiagnostic(claim); !diagnostic.exact() {
		return diagnostic
	}
	if claim.PID <= 0 || claim.PGID != claim.PID || claim.StartToken == "" {
		return processClaimDiagnostic{
			message:  "orphan reaper: process claim is incomplete; no signal sent",
			liveness: protocol.LivenessUnknown,
		}
	}
	table := s.processTable
	if table == nil {
		table = engine.NativeProcessTable{}
	}
	info, alive, err := table.Lookup(claim.PID)
	if err != nil {
		return processClaimDiagnostic{
			message:  "orphan reaper: leader start token is unreadable; no signal sent: " + err.Error(),
			liveness: protocol.LivenessUnknown,
		}
	}
	if !alive {
		return processClaimDiagnostic{
			message:  "orphan reaper: leader start token is unavailable; no signal sent",
			liveness: protocol.LivenessGone,
		}
	}
	if info.StartTime == "" {
		return processClaimDiagnostic{
			message:  "orphan reaper: leader start token is unavailable; no signal sent",
			liveness: protocol.LivenessUnknown,
		}
	}
	if info.PID != claim.PID || info.PGID != claim.PGID || info.StartTime != claim.StartToken {
		return processClaimDiagnostic{
			message:  "orphan reaper: leader start token mismatch; no signal sent",
			liveness: protocol.LivenessGone,
		}
	}
	return processClaimDiagnostic{liveness: protocol.LivenessAlive}
}

func (s *Server) processGroupSignaler() engine.ProcessGroupSignaler {
	if s != nil && s.processGroups != nil {
		return s.processGroups
	}
	return engine.NativeProcessGroupSignaler{}
}

func (s *Server) processGroupCancellationGrace() time.Duration {
	if s != nil && s.processGroupGrace > 0 {
		return s.processGroupGrace
	}
	return engine.DefaultCancelGrace
}

func (s *Server) processGroupGone(pgid int) (bool, error) {
	if pgid <= 0 {
		return false, errors.New("process group id is invalid")
	}
	if s != nil && s.processGroupGoneFn != nil {
		return s.processGroupGoneFn(pgid)
	}
	err := syscall.Kill(-pgid, 0)
	if err == nil {
		return false, nil
	}
	if errors.Is(err, syscall.ESRCH) {
		return true, nil
	}
	return false, err
}

func (s *Server) waitForProcessGroupGone(pgid int, grace time.Duration) (bool, error) {
	if grace <= 0 {
		grace = engine.DefaultCancelGrace
	}
	deadline := time.Now().Add(grace)
	for {
		gone, err := s.processGroupGone(pgid)
		if err != nil || gone {
			return gone, err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return false, nil
		}
		if remaining > processGroupPollInterval {
			remaining = processGroupPollInterval
		}
		time.Sleep(remaining)
	}
}
