package protocol

import (
	"encoding/json"
	"time"

	"github.com/charlesnpx/agentbus/engine"
)

const (
	// Version is the protocol major version served by the simplified daemon.
	Version = 4

	// MethodJobGet retrieves one identified job.
	MethodJobGet = "job.get"
	// MethodJobList retrieves compact job summaries.
	MethodJobList = "job.list"
	// MethodJobTranscript retrieves the captured transcript for one job.
	MethodJobTranscript = "job.transcript"
	// MethodArtifactsPrune removes eligible Agentbus-owned diagnostic artifacts.
	MethodArtifactsPrune = "artifacts.prune"
	// MethodJobSteer submits one in-flight instruction to an active steerable job.
	MethodJobSteer = "job.steer"
	// MethodJobWait blocks until a matching job event occurs or the timeout elapses.
	MethodJobWait = "job.wait"
)

// The protocol error codes are the only codes protocol.hello, backend.inspect,
// job.submit, job.get, job.list, job.wait, job.transcript, job.cancel,
// job.steer, artifacts.prune, and session.discard may produce.
const (
	ErrorUnauthorized          = "unauthorized"
	ErrorVersionMismatch       = "protocol_version_mismatch"
	ErrorMethodNotFound        = "method_not_found"
	ErrorBackendUnavailable    = "backend_unavailable"
	ErrorInvalidTaskSpec       = "invalid_task_spec"
	ErrorQueueFull             = "queue_full"
	ErrorUnknownJob            = "unknown_job"
	ErrorDaemonDraining        = "daemon_draining"
	ErrorSessionDiscardRefused = "session_discard_refused"
)

// InputMode determines whether a running task accepts follow-up instructions.
// The Go zero value represents an omitted field, which defaults to fixed.
// Explicitly supplied wire values must be fixed or steerable.
type InputMode string

const (
	// InputModeFixed freezes the submitted prompt for the life of the job.
	InputModeFixed InputMode = "fixed"
	// InputModeSteerable allows bounded follow-up instructions during its active turn.
	InputModeSteerable InputMode = "steerable"
)

// EffectiveInputMode maps an omitted value to the fail-closed default.
func EffectiveInputMode(mode InputMode) InputMode {
	if mode == "" {
		return InputModeFixed
	}
	return mode
}

// PublicState is the stable job state exposed by protocol v4. The daemon
// persists an internal "starting" state to enforce the no-relaunch boundary,
// but projects it on the wire as "running", so it has no constant here.
type PublicState string

const (
	PublicStateQueued    PublicState = "queued"
	PublicStateRunning   PublicState = "running"
	PublicStateCompleted PublicState = "completed"
	PublicStateFailed    PublicState = "failed"
	PublicStateCanceled  PublicState = "canceled"
	PublicStateUnknown   PublicState = "unknown"
)

// IsTerminal reports whether state cannot transition to another public state.
func (state PublicState) IsTerminal() bool {
	switch state {
	case PublicStateCompleted, PublicStateFailed, PublicStateCanceled, PublicStateUnknown:
		return true
	default:
		return false
	}
}

// Valid reports whether state is a public job state.
func (state PublicState) Valid() bool {
	switch state {
	case PublicStateQueued,
		PublicStateRunning,
		PublicStateCompleted,
		PublicStateFailed,
		PublicStateCanceled,
		PublicStateUnknown:
		return true
	default:
		return false
	}
}

// Liveness is the daemon's current verdict for an active job's recorded
// process claim. It deliberately exposes no process identifiers.
type Liveness string

const (
	LivenessAlive   Liveness = "alive"
	LivenessGone    Liveness = "gone"
	LivenessUnknown Liveness = "unknown"
)

// FailureClass is the stable, machine-readable category for a failed job.
type FailureClass string

const (
	FailureClassBackendUnavailable FailureClass = "backend_unavailable"
	FailureClassProviderOverloaded FailureClass = "provider_overloaded"
	FailureClassUsageLimit         FailureClass = "usage_limit"
	FailureClassModelUnavailable   FailureClass = "model_unavailable"
	FailureClassContentPolicy      FailureClass = "content_policy"
	// FailureClassAuthentication records distinguishable provider authentication failures.
	FailureClassAuthentication FailureClass = "authentication"
	FailureClassBackendError   FailureClass = "backend_error"
	FailureClassTimeout        FailureClass = "timeout"
	FailureClassInterrupted    FailureClass = "interrupted"
	FailureClassInternal       FailureClass = "internal"
	FailureClassStorage        FailureClass = "storage"
)

// Valid reports whether class is one of the protocol v4 failure categories.
func (class FailureClass) Valid() bool {
	switch class {
	case FailureClassBackendUnavailable,
		FailureClassProviderOverloaded,
		FailureClassUsageLimit,
		FailureClassModelUnavailable,
		FailureClassContentPolicy,
		FailureClassAuthentication,
		FailureClassBackendError,
		FailureClassTimeout,
		FailureClassInterrupted,
		FailureClassInternal,
		FailureClassStorage:
		return true
	default:
		return false
	}
}

// Cleanup describes post-run cleanup certainty. It is an axis orthogonal to
// state: a job may be completed with cleanup=uncertain without losing its
// result.
type Cleanup string

const (
	CleanupClean     Cleanup = "clean"
	CleanupUncertain Cleanup = "uncertain"
)

// Valid reports whether cleanup is one of the protocol v4 cleanup values.
func (cleanup Cleanup) Valid() bool {
	switch cleanup {
	case CleanupClean, CleanupUncertain:
		return true
	default:
		return false
	}
}

// ContractResult records the outcome of output-schema evaluation.
type ContractResult struct {
	SchemaSHA256 string   `json:"schemaSha256"`
	Evaluated    bool     `json:"evaluated"`
	Compliant    bool     `json:"compliant"`
	Attempts     int      `json:"attempts"`
	Violations   []string `json:"violations"`
}

// ContractVerdict is the compact output-schema evaluation result included in
// a listed job.
type ContractVerdict struct {
	Evaluated bool `json:"evaluated"`
	Compliant bool `json:"compliant"`
}

// JobOrigin records caller-supplied provenance for a job.
type JobOrigin struct {
	Harness   string `json:"harness"`
	SessionID string `json:"sessionId"`
}

// TaskSpec describes a job submitted through protocol v4.
type TaskSpec struct {
	Backend string        `json:"backend"`
	CWD     string        `json:"cwd"`
	Prompt  string        `json:"prompt"`
	Intent  engine.Intent `json:"intent"`
	// InputMode is immutable request data and participates in replay hashing.
	// Omission means fixed and, due to omitempty, preserves existing hashes.
	InputMode InputMode `json:"inputMode,omitempty"`
	// ResumeJobID names the prior job whose recorded backend session should be
	// resumed for this new job. It is part of the immutable task specification
	// and therefore participates in identified-replay hashing.
	ResumeJobID string `json:"resumeJobId,omitempty"`
	// RetainSession declares that the submitter intends to continue this
	// conversation after it completes, so the backend session home must not be
	// cleaned up.
	RetainSession bool               `json:"retainSession,omitempty"`
	ParentJobID   string             `json:"parentJobId,omitempty"`
	Origin        *JobOrigin         `json:"origin,omitempty"`
	Model         *string            `json:"model,omitempty"`
	Effort        *string            `json:"effort,omitempty"`
	TimeoutMS     *int64             `json:"timeoutMs,omitempty"`
	OutputSchema  json.RawMessage    `json:"outputSchema,omitempty"`
	Tags          *map[string]string `json:"tags,omitempty"`
}

// JobSteerParams is one caller-identified follow-up instruction. MessageID is
// bounded to 256 bytes and Text to 64 KiB by the daemon.
type JobSteerParams struct {
	JobID     string `json:"jobId"`
	MessageID string `json:"messageId"`
	Text      string `json:"text"`
}

// SteerStatus is the stable result of a steering request.
type SteerStatus string

const (
	SteerStatusAdmitted  SteerStatus = "admitted"
	SteerStatusDelivered SteerStatus = "delivered"
	SteerStatusRejected  SteerStatus = "rejected"
	SteerStatusUnknown   SteerStatus = "unknown"
)

// SteerReason is a stable, machine-readable rejection or uncertainty cause.
type SteerReason string

const (
	SteerReasonNotSteerable           SteerReason = "not_steerable"
	SteerReasonNotRunning             SteerReason = "not_running"
	SteerReasonDuplicateConflict      SteerReason = "duplicate_conflict"
	SteerReasonQueueFull              SteerReason = "queue_full"
	SteerReasonSchemaCorrectionActive SteerReason = "schema_correction_active"
	SteerReasonBackendUnsupported     SteerReason = "backend_unsupported"
	SteerReasonDeliveryUnconfirmed    SteerReason = "delivery_unconfirmed"
)

// JobSteerResult is the immediate receipt from job.steer. An admitted receipt
// is updated asynchronously in job.get once the adapter reports an outcome.
type JobSteerResult struct {
	JobID        string      `json:"jobId"`
	MessageID    string      `json:"messageId"`
	Status       SteerStatus `json:"status"`
	Mechanism    string      `json:"mechanism"`
	Reason       SteerReason `json:"reason"`
	Deduplicated bool        `json:"deduplicated"`
}

// SteerRecord is the durable audit metadata for one message. Text itself is
// never stored; TextSHA256 and TextBytes allow identity checks on retries.
type SteerRecord struct {
	MessageID  string      `json:"messageId"`
	TextSHA256 string      `json:"textSha256"`
	TextBytes  int         `json:"textBytes"`
	Status     SteerStatus `json:"status"`
	Mechanism  string      `json:"mechanism,omitempty"`
	Reason     SteerReason `json:"reason,omitempty"`
	CreatedAt  time.Time   `json:"createdAt"`
	UpdatedAt  time.Time   `json:"updatedAt"`
}

// SteerSummaryWire is the text-free steering projection included in job.get.
type SteerSummaryWire struct {
	MessageID string      `json:"messageId"`
	Status    SteerStatus `json:"status"`
	Mechanism string      `json:"mechanism"`
	Time      time.Time   `json:"time"`
}

// JobSteerRecordUpdate changes the durable outcome for an admitted message.
type JobSteerRecordUpdate struct {
	JobID     string
	MessageID string
	Status    SteerStatus
	Mechanism string
	Reason    SteerReason
}

// JobSubmitParams is the parameter object for job.submit.
type JobSubmitParams struct {
	WorkspaceKey string   `json:"workspaceKey,omitempty"`
	RequestID    string   `json:"requestId,omitempty"`
	TaskSpec     TaskSpec `json:"taskSpec"`
}

// JobSubmitResult is the result object for job.submit.
type JobSubmitResult struct {
	JobID        string                    `json:"jobId"`
	Intent       engine.Intent             `json:"intent"`
	State        PublicState               `json:"state"`
	Deduplicated bool                      `json:"deduplicated"`
	Timeout      *engine.TimeoutResolution `json:"timeout,omitempty"`
	Queue        *QueueProjection          `json:"queue,omitempty"`
	ParentJobID  string                    `json:"parentJobId,omitempty"`
	RootJobID    string                    `json:"rootJobId,omitempty"`
	Origin       *JobOrigin                `json:"origin,omitempty"`
}

// QueueProjection describes a queued job's current place and occupied limits.
// It is derived from the daemon's in-memory queue and omitted when unavailable.
type QueueProjection struct {
	Position       int `json:"position"`
	BackendRunning int `json:"backendRunning"`
	BackendLimit   int `json:"backendLimit"`
	Running        int `json:"running"`
	Limit          int `json:"limit"`
}

// JobGetParams is the parameter object for job.get.
type JobGetParams struct {
	JobID string `json:"jobId,omitempty"`
}

// JobListParams is the parameter object for job.list. Every field is optional;
// omitted or empty filters do not restrict results, while limit and cursor
// select an optional page.
type JobListParams struct {
	WorkspaceKey    string            `json:"workspaceKey,omitempty"`
	Tags            map[string]string `json:"tags,omitempty"`
	States          []PublicState     `json:"states,omitempty"`
	ParentJobID     string            `json:"parentJobId,omitempty"`
	RootJobID       string            `json:"rootJobId,omitempty"`
	OriginSessionID string            `json:"originSessionId,omitempty"`
	Limit           int               `json:"limit,omitempty"`
	Cursor          string            `json:"cursor,omitempty"`
}

// JobListResult is the response to job.list. Truncated and NextCursor are set
// only when another page exists.
type JobListResult struct {
	Jobs       []JobSummaryWire `json:"jobs"`
	Truncated  bool             `json:"truncated,omitempty"`
	NextCursor string           `json:"nextCursor,omitempty"`
}

// WaitEventKind identifies the condition reported by job.wait.
type WaitEventKind string

const (
	WaitEventFinished      WaitEventKind = "finished"
	WaitEventProcessGone   WaitEventKind = "process_gone"
	WaitEventQuiet         WaitEventKind = "quiet"
	WaitEventQueuedTooLong WaitEventKind = "queued_too_long"
	WaitEventFirstCheck    WaitEventKind = "first_check"
)

// Valid reports whether kind is one of the protocol v4 wait event kinds.
func (kind WaitEventKind) Valid() bool {
	switch kind {
	case WaitEventFinished,
		WaitEventProcessGone,
		WaitEventQuiet,
		WaitEventQueuedTooLong,
		WaitEventFirstCheck:
		return true
	default:
		return false
	}
}

// JobWaitParams selects jobs to watch and thresholds for job.wait.
type JobWaitParams struct {
	JobIDs            []string          `json:"jobIds,omitempty"`
	WorkspaceKey      string            `json:"workspaceKey,omitempty"`
	Tags              map[string]string `json:"tags,omitempty"`
	Cursor            string            `json:"cursor,omitempty"`
	IgnoreFinished    bool              `json:"ignoreFinished,omitempty"`
	TimeoutMS         int64             `json:"timeoutMs"`
	QuietAfterMS      int64             `json:"quietAfterMs,omitempty"`
	QueuedAfterMS     int64             `json:"queuedAfterMs,omitempty"`
	FirstCheckAfterMS int64             `json:"firstCheckAfterMs,omitempty"`
}

// WaitEventWire describes one event emitted by job.wait.
type WaitEventWire struct {
	Event          WaitEventKind     `json:"event"`
	JobID          string            `json:"jobId"`
	Backend        string            `json:"backend"`
	State          PublicState       `json:"state"`
	Liveness       Liveness          `json:"liveness,omitempty"`
	Tags           map[string]string `json:"tags,omitempty"`
	QueuedAt       time.Time         `json:"queuedAt"`
	StartedAt      *time.Time        `json:"startedAt,omitempty"`
	LastActivityAt *time.Time        `json:"lastActivityAt,omitempty"`
	FinishedAt     *time.Time        `json:"finishedAt,omitempty"`
}

// JobWaitResult is the response to job.wait.
type JobWaitResult struct {
	Events   []WaitEventWire `json:"events"`
	Cursor   string          `json:"cursor"`
	TimedOut bool            `json:"timedOut"`
}

// JobTranscriptParams selects a stateless view of one job's captured
// transcript. JobID is required. Every selector is optional and selectors
// combine with AND.
type JobTranscriptParams struct {
	JobID        string     `json:"jobId"`
	Kinds        []string   `json:"kinds,omitempty"`
	Since        *time.Time `json:"since,omitempty"`
	SinceOrdinal *int       `json:"sinceOrdinal,omitempty"`
	Last         *int       `json:"last,omitempty"`
	Limit        *int       `json:"limit,omitempty"`
}

// TranscriptItem is one normalized, backend-neutral event captured for a
// job. Kind is one of message, reasoning, tool, toolResult, fileChange,
// warning, or error.
type TranscriptItem struct {
	Ordinal   int       `json:"ordinal"`
	At        time.Time `json:"at"`
	Kind      string    `json:"kind"`
	Name      string    `json:"name,omitempty"`
	Text      string    `json:"text,omitempty"`
	Truncated bool      `json:"truncated"`
}

// JobTranscriptResult is the captured transcript digest and selected items
// for one job. Counts, itemCount, firstAt, lastAt, and gap describe the
// captured sidecar rather than only the selected Items.
type JobTranscriptResult struct {
	State     PublicState      `json:"state"`
	Liveness  Liveness         `json:"liveness,omitempty"`
	Pruned    bool             `json:"pruned,omitempty"`
	ItemCount int              `json:"itemCount"`
	Counts    map[string]int   `json:"counts"`
	FirstAt   *time.Time       `json:"firstAt,omitempty"`
	LastAt    *time.Time       `json:"lastAt,omitempty"`
	Items     []TranscriptItem `json:"items"`
	Gap       bool             `json:"gap"`
}

// ArtifactsPruneParams configures a dry-run or apply pass over owned
// diagnostic artifacts. Thresholds use time.ParseDuration syntax.
type ArtifactsPruneParams struct {
	DryRun              *bool  `json:"dryRun,omitempty"`
	SuccessfulOlderThan string `json:"successfulOlderThan,omitempty"`
	FailedOlderThan     string `json:"failedOlderThan,omitempty"`
}

// PruneItem identifies one owned artifact selected or removed by a prune pass.
type PruneItem struct {
	JobID string `json:"jobId"`
	Kind  string `json:"kind"`
	Path  string `json:"path"`
	Bytes int64  `json:"bytes"`
}

// PruneSkip identifies a job or artifact that could not be safely pruned.
type PruneSkip struct {
	JobID  string `json:"jobId"`
	Path   string `json:"path,omitempty"`
	Reason string `json:"reason"`
}

// ArtifactsPruneResult reports selected or removed items and retained items.
type ArtifactsPruneResult struct {
	DryRun              bool        `json:"dryRun"`
	SuccessfulOlderThan string      `json:"successfulOlderThan"`
	FailedOlderThan     string      `json:"failedOlderThan"`
	WouldRemove         []PruneItem `json:"wouldRemove"`
	Removed             []PruneItem `json:"removed"`
	Skipped             []PruneSkip `json:"skipped"`
	WouldRemoveBytes    int64       `json:"wouldRemoveBytes"`
	RemovedBytes        int64       `json:"removedBytes"`
	WouldRemoveCount    int         `json:"wouldRemoveCount"`
	RemovedCount        int         `json:"removedCount"`
	SkippedCount        int         `json:"skippedCount"`
	DetailsTruncated    bool        `json:"detailsTruncated,omitempty"`
}

// SessionDiscardParams names a job in the conversation to dispose.
type SessionDiscardParams struct {
	JobID string `json:"jobId"`
}

// SessionDiscardResult reports revocation and whole-home removal.
type SessionDiscardResult struct {
	RootJobID          string    `json:"rootJobId"`
	SessionDiscardedAt time.Time `json:"sessionDiscardedAt"`
	HomeRemoval        string    `json:"homeRemoval"`
	Diagnostic         string    `json:"diagnostic,omitempty"`
}

const (
	SessionDiscardUnsupportedBackend = "unsupported_backend"
	SessionDiscardInvalidLineage     = "invalid_lineage"
	SessionDiscardActiveLineage      = "active_lineage"
	SessionDiscardCleanupUncertain   = "cleanup_uncertain"
	SessionDiscarded                 = "session_discarded"
	HomeRemovalRemoved               = "removed"
	HomeRemovalAlreadyAbsent         = "already_absent"
	HomeRemovalFailed                = "failed"
)

// JobCancelParams is the parameter object for job.cancel.
type JobCancelParams struct {
	JobID string `json:"jobId"`
}

// JobCancelResult is the result object for job.cancel.
type JobCancelResult struct {
	JobID string      `json:"jobId"`
	State PublicState `json:"state"`
}

// HelloResult is the result object for protocol.hello.
type HelloResult struct {
	ProtocolVersion  int           `json:"protocolVersion"`
	DaemonRelease    string        `json:"daemonRelease"`
	DaemonExecutable string        `json:"daemonExecutable,omitempty"`
	BackendMetadata  []BackendInfo `json:"backends"`
}

// JobRecordWire is the detailed response to job.get when JobID is provided.
type JobRecordWire struct {
	JobID              string                    `json:"jobId"`
	WorkspaceKey       string                    `json:"workspaceKey"`
	RequestID          string                    `json:"requestId"`
	Backend            string                    `json:"backend"`
	InputMode          InputMode                 `json:"inputMode"`
	State              PublicState               `json:"state"`
	Tags               map[string]string         `json:"tags,omitempty"`
	CreatedAt          time.Time                 `json:"createdAt"`
	QueuedAt           time.Time                 `json:"queuedAt"`
	StartedAt          *time.Time                `json:"startedAt,omitempty"`
	FinishedAt         *time.Time                `json:"finishedAt,omitempty"`
	Timeout            *engine.TimeoutResolution `json:"timeout,omitempty"`
	Deadline           *time.Time                `json:"deadline,omitempty"`
	RemainingMs        *int64                    `json:"remainingMs,omitempty"`
	Resumable          *ResumableProjection      `json:"resumable,omitempty"`
	ModelRequested     *string                   `json:"modelRequested,omitempty"`
	EffortRequested    *string                   `json:"effortRequested,omitempty"`
	Result             *ResultInfoWire           `json:"result,omitempty"`
	Contract           *ContractResult           `json:"contract,omitempty"`
	Failure            *JobFailureWire           `json:"failure,omitempty"`
	Diagnostics        []string                  `json:"diagnostics,omitempty"`
	Cleanup            Cleanup                   `json:"cleanup"`
	LogsPruned         bool                      `json:"logsPruned,omitempty"`
	LogPaths           *LogPathsWire             `json:"logPaths,omitempty"`
	ModelReported      string                    `json:"modelReported,omitempty"`
	EffortReported     string                    `json:"effortReported,omitempty"`
	Intent             engine.Intent             `json:"intent"`
	Selection          *InvocationSelection      `json:"selection,omitempty"`
	SessionDiscardedAt *time.Time                `json:"sessionDiscardedAt,omitempty"`
	Steers             []SteerSummaryWire        `json:"steers"`
	CancellationReason CancellationReason        `json:"cancellationReason,omitempty"`
	Queue              *QueueProjection          `json:"queue,omitempty"`
	ParentJobID        string                    `json:"parentJobId,omitempty"`
	RootJobID          string                    `json:"rootJobId,omitempty"`
	Origin             *JobOrigin                `json:"origin,omitempty"`
	ProviderSessionID  string                    `json:"providerSessionId,omitempty"`
	ProviderSessionDir string                    `json:"providerSessionDir,omitempty"`
}

// JobSummaryWire is the compact item returned when job.list lists jobs. It
// deliberately excludes request-local identifiers, task details, detailed
// results, failure reasons, logs, and process claims.
type JobSummaryWire struct {
	// JobID lets a client select this job for a subsequent detailed lookup.
	JobID string `json:"jobId"`
	// Backend identifies the executor for a listed job.
	Backend string `json:"backend"`
	// State lets a client distinguish pending work from terminal work.
	State PublicState `json:"state"`
	// Tags identifies the submitted labels that can be used to filter a list.
	Tags map[string]string `json:"tags,omitempty"`
	// Cleanup reports post-run cleanup certainty alongside the public state.
	Cleanup Cleanup `json:"cleanup"`
	// CreatedAt reports when the job was created.
	CreatedAt time.Time `json:"createdAt"`
	// QueuedAt reports when the job entered the daemon queue.
	QueuedAt time.Time `json:"queuedAt"`
	// UpdatedAt reports when the job was last updated.
	UpdatedAt time.Time `json:"updatedAt"`
	// ModelReported is the latest model value reported by the backend, when available.
	ModelReported string `json:"modelReported,omitempty"`
	// EffortReported is the latest effort value reported by the backend, when available.
	EffortReported string `json:"effortReported,omitempty"`
	// FailureClass is the compact failure category for a failed job, when set.
	FailureClass FailureClass `json:"failureClass,omitempty"`
	// Contract is the compact output-schema verdict, when evaluation occurred.
	Contract *ContractVerdict `json:"contract,omitempty"`
	// ItemCount is present only while this daemon has an active execution.
	ItemCount *int `json:"itemCount,omitempty"`
	// LastItemAt is present after an active execution has assembled an item.
	LastItemAt *time.Time `json:"lastItemAt,omitempty"`
	// LastActivityAt is present after an active execution observes backend activity.
	LastActivityAt *time.Time `json:"lastActivityAt,omitempty"`
	// Liveness is present only while this daemon has an active execution.
	// It is a verdict, never a process identifier or process claim.
	Liveness           Liveness   `json:"liveness,omitempty"`
	ParentJobID        string     `json:"parentJobId,omitempty"`
	RootJobID          string     `json:"rootJobId,omitempty"`
	Origin             *JobOrigin `json:"origin,omitempty"`
	ProviderSessionID  string     `json:"providerSessionId,omitempty"`
	ProviderSessionDir string     `json:"providerSessionDir,omitempty"`
}

// InvocationSelection is the immutable selection committed before launch.
type InvocationSelection struct {
	Model  string `json:"model,omitempty"`
	Effort string `json:"effort,omitempty"`
}

// JobFailureWire records the public failure category and reason for a job.
type JobFailureWire struct {
	Class           FailureClass `json:"class"`
	Reason          string       `json:"reason"`
	ProviderCode    string       `json:"providerCode,omitempty"`
	ProviderMessage string       `json:"providerMessage,omitempty"`
	Stage           string       `json:"stage,omitempty"`
	RetryAfter      *time.Time   `json:"retryAfter,omitempty"`
}

// CancellationReason records why cancellation, timeout, or interruption ended
// a job. It is independent of the terminal public state.
type CancellationReason string

const (
	CancellationReasonOperator             CancellationReason = "operator"
	CancellationReasonDeadline             CancellationReason = "deadline"
	CancellationReasonDaemonShutdown       CancellationReason = "daemon_shutdown"
	CancellationReasonProviderInterruption CancellationReason = "provider_interruption"
)

// Valid reports whether reason is one of the protocol cancellation causes.
func (reason CancellationReason) Valid() bool {
	switch reason {
	case CancellationReasonOperator, CancellationReasonDeadline, CancellationReasonDaemonShutdown, CancellationReasonProviderInterruption:
		return true
	default:
		return false
	}
}

// ResumableProjection explains whether the durable record satisfies the local
// admission rules for creating a resumed job.
type ResumableProjection struct {
	Eligible bool   `json:"eligible"`
	Reason   string `json:"reason"`
}

// BackendInspectParams selects no options; inspection is a narrow read-only
// view of configured local executables.
type BackendInspectParams struct{}

// BackendInspectionWire is one backend's executable inspection. Error is
// isolated to this entry so one failing executable cannot hide the others.
type BackendInspectionWire struct {
	Backend        string `json:"backend"`
	ExecutablePath string `json:"executablePath,omitempty"`
	Version        string `json:"version,omitempty"`
	DefaultModel   string `json:"defaultModel,omitempty"`
	DefaultEffort  string `json:"defaultEffort,omitempty"`
	Error          string `json:"error,omitempty"`
}

// BackendInspectResult is the response to backend.inspect.
type BackendInspectResult struct {
	DaemonRelease    string                  `json:"daemonRelease"`
	DaemonExecutable string                  `json:"daemonExecutable,omitempty"`
	ProtocolVersion  int                     `json:"protocolVersion"`
	Backends         []BackendInspectionWire `json:"backends"`
}

// ResultInfoWire describes the authoritative spilled final result.
type ResultInfoWire struct {
	Text       string `json:"text,omitempty"`
	ResultPath string `json:"resultPath"`
	SHA256     string `json:"sha256"`
	Bytes      int64  `json:"bytes"`
}

// MarshalJSON preserves an inline empty result as a string while omitting text
// for artifacts too large to inline.
func (info ResultInfoWire) MarshalJSON() ([]byte, error) {
	type resultInfo ResultInfoWire
	var text *string
	if info.Bytes >= 0 && info.Bytes < engine.DefaultInlineResultCap {
		text = &info.Text
	}
	return json.Marshal(struct {
		resultInfo
		Text *string `json:"text,omitempty"`
	}{resultInfo: resultInfo(info), Text: text})
}

// LogPathsWire identifies captured backend log files and whether capture was
// truncated or could not be retained completely.
type LogPathsWire struct {
	Stdout          string `json:"stdout,omitempty"`
	StdoutTruncated *bool  `json:"stdoutTruncated,omitempty"`
	Stderr          string `json:"stderr,omitempty"`
	StderrTruncated *bool  `json:"stderrTruncated,omitempty"`
}
