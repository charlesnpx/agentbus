//go:build darwin || linux

package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/internal/jcs"
	"github.com/charlesnpx/agentbus/internal/jobstore"
	"github.com/charlesnpx/agentbus/internal/protocol"
	"github.com/charlesnpx/agentbus/internal/schema"
)

const jobStoreFilename = "jobs.db"

var errQueueFull = errors.New("agentbus submission queue is full")

type jobSubmitInput struct {
	key               jobstore.RequestKey
	taskSpec          map[string]json.RawMessage
	canonicalTaskSpec []byte
}

// resumeTargetError identifies a resume target that makes a new task invalid.
// It remains an invalid_task_spec protocol error because the protocol has no
// separate resume error code, while retaining the target job ID in ErrorData.
type resumeTargetError struct {
	jobID  string
	reason string
	cause  error
}

func (err *resumeTargetError) Error() string {
	if err == nil || err.cause == nil {
		return "resume target is unavailable"
	}
	return fmt.Sprintf("resume target %q: %v", err.jobID, err.cause)
}

func (err *resumeTargetError) Unwrap() error {
	if err == nil {
		return nil
	}
	return err.cause
}

// handleJobSubmit keeps idempotency ahead of all present-time backend and
// filesystem checks. In particular, SubmitTx does not invoke its factory for a
// matching replay, so the code below never validates a new record or resolves
// its cwd for one.
func (s *Server) handleJobSubmit(raw json.RawMessage) requestOutcome {
	input, err := parseJobSubmitInput(raw)
	if err != nil {
		return invalidParams(err)
	}
	// This is deliberately the only identity validation before hashing. It
	// neither resolves cwd nor checks whether the requested backend exists.
	if err := input.key.Validate(); err != nil {
		return invalidParams(err)
	}

	store, err := s.ensureJobStore()
	if err != nil {
		return requestOutcome{err: protocol.NewError(protocol.ErrorBackendUnavailable, "open job store: "+err.Error(), protocol.ErrorData{})}
	}
	// Serialize admission through queue insertion so concurrent submissions
	// cannot all observe the same final queue slot. The capacity snapshot is
	// taken before entering bbolt to keep scheduler and store lock order
	// independent. A full-queue rejection is still checked only in SubmitTx's
	// new-record factory, so matching idempotent retries always return their
	// original job.
	s.submissionMu.Lock()
	defer s.submissionMu.Unlock()
	// Prepare lineage and reobserve cleanup before entering the write
	// transaction. The factory applies validation errors only to new bindings,
	// after SubmitTx has resolved exact replays. New conversations need no scan.
	var root jobstore.Record
	var members []jobstore.Record
	var active map[string]bool
	var snapshotErr error
	var lineageErr error
	var resumeID string
	if json.Unmarshal(input.taskSpec["resumeJobId"], &resumeID) == nil && resumeID != "" {
		var records map[string]jobstore.Record
		records, active, snapshotErr = s.lineageSnapshot(store)
		if snapshotErr == nil {
			root, members, lineageErr = lineageMembers(records, resumeID)
			if lineageErr == nil {
				snapshotErr = s.reobserveLineageCleanup(store, members, active)
			}
		}
	}
	backendName := taskSpecBackendName(input.taskSpec)
	queueFullAtAdmission := backendName != "" && s.queueWouldExceed(backendName)
	lowSpaceErr := s.checkAdmissionFreeSpace()
	var executionBackend engine.Backend
	record, deduplicated, err := store.SubmitTxWithLookup(input.key, input.canonicalTaskSpec, func(id string, lookup jobstore.RecordLookup) (jobstore.Record, error) {
		// Everything in this factory is new-key-only: SubmitTx has already
		// compared the canonical TaskSpec hash with a durable binding.
		spec, err := decodeTaskSpec(input.canonicalTaskSpec)
		if err != nil {
			return jobstore.Record{}, err
		}
		if err := validateNewTaskSpec(spec, input.taskSpec); err != nil {
			return jobstore.Record{}, err
		}
		if spec.ResumeJobID != "" {
			if snapshotErr != nil {
				return jobstore.Record{}, snapshotErr
			}
			if lineageErr != nil {
				return jobstore.Record{}, &resumeTargetError{jobID: spec.ResumeJobID, cause: lineageErr}
			}
			if err := s.validateResumeLineage(spec, root, members, active); err != nil {
				return jobstore.Record{}, err
			}
			if _, err := s.resumeTargetFromLookup(spec, lookup); err != nil {
				return jobstore.Record{}, err
			}
		}
		rootJobID := id
		origin := cloneJobOrigin(spec.Origin)
		if spec.ParentJobID != "" {
			if lookup == nil {
				return jobstore.Record{}, errors.New("parent job lookup is unavailable")
			}
			parent, err := lookup(spec.ParentJobID)
			if err != nil {
				return jobstore.Record{}, fmt.Errorf("parent job %q: %w", spec.ParentJobID, err)
			}
			if parent.RootJobID != "" {
				rootJobID = parent.RootJobID
			} else {
				rootJobID = parent.JobID
			}
			if origin == nil && parent.Origin != nil {
				origin = cloneJobOrigin(parent.Origin)
			}
		}
		// Production Server instances never mutate their private configured
		// backend map after New. Capture the admitted adapter with this new job
		// so execution does not repeat a backend map lookup after queueing.
		backend, ok := s.backends[spec.Backend]
		if !ok || backend == nil {
			return jobstore.Record{}, fmt.Errorf("backend %q is unavailable", spec.Backend)
		}
		executionBackend = backend
		canonicalCWD, err := engine.CanonicalWorkspace(spec.CWD)
		if err != nil {
			return jobstore.Record{}, err
		}
		if lowSpaceErr != nil {
			return jobstore.Record{}, lowSpaceErr
		}
		if queueFullAtAdmission && spec.Backend == backendName {
			return jobstore.Record{}, errQueueFull
		}
		return jobstore.Record{
			JobID:         id,
			WorkspaceKey:  input.key.WorkspaceKey,
			RequestID:     input.key.RequestID,
			Backend:       spec.Backend,
			InputMode:     protocol.EffectiveInputMode(spec.InputMode),
			CWD:           canonicalCWD,
			Intent:        spec.Intent,
			RetainSession: spec.RetainSession,
			ParentJobID:   spec.ParentJobID,
			RootJobID:     rootJobID,
			Origin:        origin,
		}, nil
	})
	if err != nil {
		var spaceErr *insufficientDiskSpaceError
		if errors.As(err, &spaceErr) {
			return requestOutcome{err: protocol.NewError(protocol.ErrorBackendUnavailable, "submission rejected: "+spaceErr.Error(), protocol.ErrorData{})}
		}
		if errors.Is(err, errQueueFull) {
			return requestOutcome{err: protocol.NewError(protocol.ErrorQueueFull, fmt.Sprintf("submission rejected: daemon queue is full (maximum %d waiting jobs)", s.maxQueued), protocol.ErrorData{})}
		}
		if errors.Is(err, jobstore.ErrConflict) {
			return s.jobSubmitConflict(err)
		}
		var resumeErr *resumeTargetError
		if errors.As(err, &resumeErr) {
			return requestOutcome{err: protocol.NewError(protocol.ErrorInvalidTaskSpec, "submit job: "+resumeErr.Error(), protocol.ErrorData{JobID: resumeErr.jobID, Reason: resumeErr.reason})}
		}
		return requestOutcome{err: protocol.NewError(protocol.ErrorInvalidTaskSpec, "submit job: "+err.Error(), protocol.ErrorData{})}
	}
	timeout, err := timeoutFromStoredTaskSpec(record.TaskSpec)
	if err != nil {
		return requestOutcome{err: protocol.NewError(protocol.ErrorInvalidTaskSpec, "stored taskSpec timeout: "+err.Error(), protocol.ErrorData{JobID: record.JobID})}
	}
	// Only a live daemon owns new execution, and only a genuinely new job is
	// enqueued: a deduplicated replay is already running or terminal, so
	// enqueueing it again would be the second launch the ordering forbids.
	if !deduplicated {
		s.enqueueQueuedJob(record, executionBackend)
		s.notifyWaiters()
	}
	result := jobSubmitResult(record, deduplicated, timeout)
	if record.State == protocol.PublicStateQueued {
		result.Queue = s.queueProjection(record.JobID, record.Backend)
	}
	return requestOutcome{result: result}
}

func taskSpecBackendName(fields map[string]json.RawMessage) string {
	var backend string
	if err := json.Unmarshal(fields["backend"], &backend); err != nil {
		return ""
	}
	return backend
}

// parseJobSubmitInput performs only the JSON work needed to derive the
// immutable TaskSpec hash and validate the compound identity. In particular,
// TaskSpec semantics intentionally remain in SubmitTx's new-record factory.
func parseJobSubmitInput(raw json.RawMessage) (jobSubmitInput, error) {
	canonicalParams, err := jcs.Render(raw)
	if err != nil {
		return jobSubmitInput{}, err
	}
	if len(canonicalParams) == 0 || canonicalParams[0] != '{' {
		return jobSubmitInput{}, fmt.Errorf("params must be a JSON object")
	}

	var root map[string]json.RawMessage
	if err := json.Unmarshal(canonicalParams, &root); err != nil {
		return jobSubmitInput{}, err
	}

	input := jobSubmitInput{}
	hasTaskSpec := false
	var taskSpecRaw json.RawMessage
	for name, value := range root {
		switch name {
		case "workspaceKey":
			if len(value) == 0 || value[0] != '"' {
				return jobSubmitInput{}, fmt.Errorf("workspaceKey must be a string")
			}
			if err := json.Unmarshal(value, &input.key.WorkspaceKey); err != nil {
				return jobSubmitInput{}, err
			}
		case "requestId":
			if len(value) == 0 || value[0] != '"' {
				return jobSubmitInput{}, fmt.Errorf("requestId must be a string")
			}
			if err := json.Unmarshal(value, &input.key.RequestID); err != nil {
				return jobSubmitInput{}, err
			}
		case "taskSpec":
			taskSpecRaw = value
			hasTaskSpec = true
		default:
			return jobSubmitInput{}, fmt.Errorf("json: unknown field %q", name)
		}
	}
	if !hasTaskSpec {
		return jobSubmitInput{}, fmt.Errorf("taskSpec is required")
	}
	if len(taskSpecRaw) == 0 || taskSpecRaw[0] != '{' {
		return jobSubmitInput{}, fmt.Errorf("taskSpec must be an object")
	}
	if err := json.Unmarshal(taskSpecRaw, &input.taskSpec); err != nil {
		return jobSubmitInput{}, err
	}
	for name := range input.taskSpec {
		switch name {
		case "backend", "cwd", "intent", "prompt", "inputMode", "resumeJobId", "retainSession", "parentJobId", "origin", "model", "effort", "outputSchema", "tags", "timeoutMs":
		default:
			return jobSubmitInput{}, fmt.Errorf("json: unknown field %q", name)
		}
	}
	input.canonicalTaskSpec = taskSpecRaw
	return input, nil
}

func decodeTaskSpec(raw json.RawMessage) (protocol.TaskSpec, error) {
	var spec protocol.TaskSpec
	if err := decodeStrict(raw, &spec); err != nil {
		return protocol.TaskSpec{}, err
	}
	return spec, nil
}

func validateNewTaskSpec(spec protocol.TaskSpec, raw map[string]json.RawMessage) error {
	for _, required := range []string{"backend", "cwd", "intent", "prompt"} {
		value, present := raw[required]
		if !present || string(value) == "null" {
			return fmt.Errorf("taskSpec missing required field %s", required)
		}
	}
	for _, optional := range []string{"inputMode", "resumeJobId", "retainSession", "parentJobId", "origin", "model", "effort", "outputSchema", "tags", "timeoutMs"} {
		value, present := raw[optional]
		if present && string(value) == "null" {
			return fmt.Errorf("taskSpec.%s cannot be null", optional)
		}
	}
	if spec.Backend == "" || spec.CWD == "" || !filepath.IsAbs(spec.CWD) || spec.Prompt == "" {
		return fmt.Errorf("taskSpec requires backend, absolute cwd, intent, and prompt")
	}
	if !spec.Intent.Valid() {
		return fmt.Errorf("taskSpec.intent must be inspect or edit")
	}
	for name, value := range map[string]*string{"model": spec.Model, "effort": spec.Effort} {
		if value != nil && !validSelectionValue(*value) {
			return fmt.Errorf("taskSpec.%s must be nonempty valid UTF-8 without control characters", name)
		}
	}
	if _, supplied := raw["inputMode"]; supplied && spec.InputMode != protocol.InputModeFixed && spec.InputMode != protocol.InputModeSteerable {
		return fmt.Errorf("taskSpec.inputMode must be %q or %q", protocol.InputModeFixed, protocol.InputModeSteerable)
	}
	if _, supplied := raw["resumeJobId"]; supplied && strings.TrimSpace(spec.ResumeJobID) == "" {
		return errors.New("taskSpec.resumeJobId must name a job")
	}
	if _, supplied := raw["parentJobId"]; supplied {
		if err := validateOpaqueIdentity("taskSpec.parentJobId", spec.ParentJobID); err != nil {
			return err
		}
	}
	if err := validateJobOrigin(spec.Origin); err != nil {
		return err
	}
	if tags, supplied := raw["tags"]; supplied {
		var values map[string]json.RawMessage
		if err := json.Unmarshal(tags, &values); err != nil || values == nil {
			return errors.New("taskSpec.tags must be an object with string values")
		}
		for _, value := range values {
			if len(value) == 0 || value[0] != '"' {
				return errors.New("taskSpec.tags must contain only string values")
			}
		}
	}
	if _, errObj := timeoutFromMillis(spec.TimeoutMS); errObj != nil {
		return errors.New(errObj.Message)
	}
	if _, supplied := raw["outputSchema"]; supplied {
		// Validate compiles Draft 2020-12 schemas, including boolean roots,
		// and rejects non-schema roots and non-2020-12 declared dialects.
		// "null" is a valid JSON instance, so only a schema compilation
		// error matters here.
		if _, err := schema.Validate("null", spec.OutputSchema); err != nil {
			return fmt.Errorf("outputSchema: %w", err)
		}
	}
	return nil
}

func (s *Server) resumeTargetFromLookup(spec protocol.TaskSpec, lookup jobstore.RecordLookup) (jobstore.Record, error) {
	if lookup == nil {
		return jobstore.Record{}, &resumeTargetError{jobID: spec.ResumeJobID, cause: errors.New("resume lookup is unavailable")}
	}
	target, err := lookup(spec.ResumeJobID)
	if err != nil {
		return jobstore.Record{}, &resumeTargetError{jobID: spec.ResumeJobID, cause: err}
	}
	if err := validateResumeTarget(spec, target); err != nil {
		return jobstore.Record{}, &resumeTargetError{jobID: spec.ResumeJobID, cause: err}
	}
	return target, nil
}

// validateResumeTarget limits resume to a retired job whose backend session
// home was retained. Failed, canceled, and unknown terminal jobs retain their
// homes as before; a completed job must have declared session retention.
func validateResumeTarget(spec protocol.TaskSpec, target jobstore.Record) error {
	if reason := resumeTargetIneligibilityReason(spec, target); reason != "" {
		return errors.New(reason)
	}
	return nil
}

// resumeTargetIneligibilityReason is shared by admission and job.get's
// resumability projection so both use the same durable session rules.
func resumeTargetIneligibilityReason(spec protocol.TaskSpec, target jobstore.Record) string {
	if target.JobID != spec.ResumeJobID {
		return "resume lookup returned a different job"
	}
	if spec.Backend != "" && target.Backend != spec.Backend {
		return fmt.Sprintf("resume target backend %q does not match taskSpec.backend %q", target.Backend, spec.Backend)
	}
	if !target.SessionHomeRetained() {
		return "completed jobs are not resumable unless submitted with session retention; submit a new job"
	}
	if !target.State.IsTerminal() {
		return fmt.Sprintf("resume target is %s rather than terminal", target.State)
	}
	if strings.TrimSpace(target.BackendSessionID) == "" {
		return "resume target has no recorded backend session"
	}
	return ""
}

// taskSpecOptionalString selects a submitted optional value without adding it
// to the canonical task bytes.
func taskSpecOptionalString(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func jobSubmitResult(record jobstore.Record, deduplicated bool, timeout *engine.TimeoutResolution) protocol.JobSubmitResult {
	return protocol.JobSubmitResult{
		JobID:        record.JobID,
		Intent:       record.Intent,
		State:        record.State,
		Deduplicated: deduplicated,
		Timeout:      engine.CloneTimeoutResolution(timeout),
		ParentJobID:  record.ParentJobID,
		RootJobID:    effectiveRootJobID(record),
		Origin:       cloneJobOrigin(record.Origin),
	}
}

func timeoutFromStoredTaskSpec(raw json.RawMessage) (*engine.TimeoutResolution, error) {
	spec, err := decodeTaskSpec(raw)
	if err != nil {
		return nil, err
	}
	timeout, errObj := timeoutFromMillis(spec.TimeoutMS)
	if errObj != nil {
		return nil, errors.New(errObj.Message)
	}
	return timeout, nil
}

func (s *Server) jobSubmitConflict(submitErr error) requestOutcome {
	var conflict *jobstore.ConflictError
	if !errors.As(submitErr, &conflict) {
		return requestOutcome{err: protocol.NewError(protocol.ErrorInvalidTaskSpec, submitErr.Error(), protocol.ErrorData{})}
	}
	data := protocol.ErrorData{JobID: conflict.ExistingJobID}
	// The protocol has no distinct conflict error code. Keep the typed store
	// conflict visible as an invalid-task response without violating JSON-RPC's
	// result XOR error response invariant.
	return requestOutcome{
		err: protocol.NewError(protocol.ErrorInvalidTaskSpec, submitErr.Error(), data),
	}
}

func (s *Server) ensureJobStore() (*jobstore.Store, error) {
	if s == nil {
		return nil, errors.New("nil service server")
	}
	s.jobStoreMu.Lock()
	defer s.jobStoreMu.Unlock()
	if s.storeRetired {
		return nil, errors.New("job store has retired during daemon shutdown")
	}
	if s.jobStore != nil {
		return s.jobStore, nil
	}
	store, err := jobstore.Open(filepath.Join(s.stateRoot, jobStoreFilename))
	if err != nil {
		return nil, err
	}
	s.jobStore = store
	return store, nil
}

func (s *Server) closeJobStore() {
	if s == nil {
		return
	}
	s.stopExecutions()
	s.jobStoreMu.Lock()
	store := s.jobStore
	s.jobStore = nil
	s.jobStoreMu.Unlock()
	if store != nil {
		_ = store.Close()
	}
}

func timeoutFromMillis(ms *int64) (*engine.TimeoutResolution, *protocol.ErrorObject) {
	if ms == nil {
		return &engine.TimeoutResolution{
			Effective: protocol.DefaultTimeout.Milliseconds(),
			Source:    engine.TimeoutSourceDaemonDefault,
		}, nil
	}
	if *ms < 0 {
		return nil, protocol.NewError(protocol.ErrorInvalidTaskSpec, "timeoutMs cannot be negative", protocol.ErrorData{})
	}
	if *ms == 0 {
		return &engine.TimeoutResolution{
			Requested: ms,
			Effective: 0,
			Source:    engine.TimeoutSourceClient,
		}, nil
	}
	if *ms > protocol.MaxTimeout.Milliseconds() {
		return nil, protocol.NewError(protocol.ErrorInvalidTaskSpec, "timeoutMs exceeds maximum", protocol.ErrorData{})
	}
	return &engine.TimeoutResolution{
		Requested: ms,
		Effective: *ms,
		Source:    engine.TimeoutSourceClient,
	}, nil
}
