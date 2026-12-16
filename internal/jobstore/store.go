// Package jobstore persists format-2 jobs and their immutable replay bindings.
package jobstore

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

const (
	storeFormatVersion      = "2"
	diagnosticEntryMaxRunes = 512
	diagnosticEntryMaxCount = 64
	// defaultOpenTimeout bounds how long Open waits for the database file lock.
	// bbolt with nil options blocks indefinitely on the flock, which would let a
	// replacement daemon hang silently while a draining predecessor still holds
	// the database.
	defaultOpenTimeout = 500 * time.Millisecond
)

var (
	// ErrInvalid reports invalid caller input.
	ErrInvalid = errors.New("jobstore: invalid input")
	// ErrNotFound reports an unknown job ID.
	ErrNotFound = errors.New("jobstore: job not found")
	// ErrConflict reports an attempted replay with a different task hash.
	ErrConflict = errors.New("jobstore: request conflict")
	// ErrTerminal reports an attempt to alter a recorded terminal job.
	ErrTerminal = errors.New("jobstore: terminal job is immutable")
	// ErrStarting reports an attempt to start a job that already crossed the
	// durable no-relaunch boundary.
	ErrStarting = errors.New("jobstore: job is already starting")
	// ErrBusy reports a database held by another daemon beyond Open's timeout.
	ErrBusy = errors.New("jobstore: root busy")
	// ErrCorrupt reports an unsafe or structurally invalid bbolt database.
	ErrCorrupt = errors.New("jobstore: corrupt database")
	// ErrIncompatible reports a bbolt file that is not this store's clean format.
	ErrIncompatible = errors.New("jobstore: incompatible database")

	bucketMeta     = []byte("meta")
	bucketRequests = []byte("requests")
	bucketJobs     = []byte("jobs")
	keyFormat      = []byte("format")
	keyOwnerRoot   = []byte("ownerRoot")
)

// RequestKey is the public compound idempotency identity. Both fields are
// opaque tokens; callers, not this store, establish any workspace identity.
type RequestKey struct {
	WorkspaceKey string
	RequestID    string
}

// Validate checks identity syntax only. It intentionally does not inspect a
// cwd, backend, schema, or any other part of the task.
func (key RequestKey) Validate() error {
	if err := validateOpaqueIdentityPart("workspaceKey", key.WorkspaceKey); err != nil {
		return err
	}
	return validateOpaqueIdentityPart("requestId", key.RequestID)
}

func validateOpaqueIdentityPart(field, value string) error {
	if value == "" || len(value) > 256 || !utf8.ValidString(value) {
		return fmt.Errorf("%w: %s must be non-empty valid UTF-8 of at most 256 bytes", ErrInvalid, field)
	}
	for _, r := range value {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("%w: %s contains whitespace or a control character", ErrInvalid, field)
		}
	}
	return nil
}

func (key RequestKey) storageKey() []byte {
	// Identity validation rejects control characters, including NUL, so the
	// separator cannot make two compound identities collide.
	return []byte(key.WorkspaceKey + "\x00" + key.RequestID)
}

// RequestBinding is the immutable value stored in the requests bucket.
type RequestBinding struct {
	JobID       string   `json:"jobId"`
	RequestHash [32]byte `json:"requestHash"`
}

// ArtifactPaths names the durable log and result sidecars for a job.
type ArtifactPaths struct {
	Log    string `json:"log,omitempty"`
	Result string `json:"result,omitempty"`
}

// ProcessScope binds a process claim to a boot, directory instance, and PID namespace.
type ProcessScope struct {
	BootID       string `json:"bootId"`
	RootDevice   string `json:"rootDevice"`
	RootInode    string `json:"rootInode"`
	PIDNamespace string `json:"pidNamespace,omitempty"`
}

// ProcessClaim identifies a process group and its exact leader during recovery.
type ProcessClaim struct {
	PID        int          `json:"pid"`
	PGID       int          `json:"pgid"`
	StartToken string       `json:"startToken"`
	Scope      ProcessScope `json:"scope"`
}

// Record is the durable job record. State, cleanup, failure class, and contract
// deliberately use the protocol types rather than parallel store types.
// Starting is the private persisted no-relaunch marker; its public projection
// is always State=running.
type Record struct {
	JobID        string `json:"jobId"`
	WorkspaceKey string `json:"workspaceKey"`
	RequestID    string `json:"requestId"`
	Backend      string `json:"backend"`
	// InputMode snapshots the immutable task mode.
	InputMode protocol.InputMode `json:"inputMode,omitempty"`
	// BackendSessionID is assigned only from a backend's turn-final
	// observation. An omitted value means the job never produced a resumable
	// backend session; it is not an unknown-session marker.
	BackendSessionID   string                        `json:"backendSessionId,omitempty"`
	ProviderSessionID  string                        `json:"providerSessionId,omitempty"`
	ProviderSessionDir string                        `json:"providerSessionDir,omitempty"`
	ParentJobID        string                        `json:"parentJobId,omitempty"`
	RootJobID          string                        `json:"rootJobId,omitempty"`
	Origin             *protocol.JobOrigin           `json:"origin,omitempty"`
	SessionDiscardedAt *time.Time                    `json:"sessionDiscardedAt,omitempty"`
	RetainSession      bool                          `json:"retainSession,omitempty"`
	ModelReported      string                        `json:"modelReported,omitempty"`
	EffortReported     string                        `json:"effortReported,omitempty"`
	CWD                string                        `json:"cwd,omitempty"`
	Intent             engine.Intent                 `json:"intent"`
	Selection          *protocol.InvocationSelection `json:"selection,omitempty"`
	TaskSpec           json.RawMessage               `json:"taskSpec,omitempty"`
	// Steers contains text-free delivery metadata separate from immutable TaskSpec.
	Steers                 []protocol.SteerRecord      `json:"steers,omitempty"`
	State                  protocol.PublicState        `json:"state"`
	Starting               bool                        `json:"starting,omitempty"`
	ProcessClaim           *ProcessClaim               `json:"processClaim,omitempty"`
	Cleanup                protocol.Cleanup            `json:"cleanup"`
	LogsPruned             bool                        `json:"logsPruned,omitempty"`
	CreatedAt              time.Time                   `json:"createdAt"`
	UpdatedAt              time.Time                   `json:"updatedAt"`
	StartedAt              *time.Time                  `json:"startedAt,omitempty"`
	FinishedAt             *time.Time                  `json:"finishedAt,omitempty"`
	FailureClass           protocol.FailureClass       `json:"failureClass,omitempty"`
	FailureReason          string                      `json:"failureReason,omitempty"`
	FailureProviderCode    string                      `json:"failureProviderCode,omitempty"`
	FailureProviderMessage string                      `json:"failureProviderMessage,omitempty"`
	FailureStage           string                      `json:"failureStage,omitempty"`
	FailureRetryAfter      *time.Time                  `json:"failureRetryAfter,omitempty"`
	CancellationReason     protocol.CancellationReason `json:"cancellationReason,omitempty"`
	Diagnostics            []string                    `json:"diagnostics"`
	Contract               protocol.ContractResult     `json:"contract"`
	ResultText             string                      `json:"resultText,omitempty"`
	ResultPath             string                      `json:"resultPath,omitempty"`
	ResultSHA256           string                      `json:"resultSHA256,omitempty"`
	ResultBytes            int64                       `json:"resultBytes,omitempty"`
	Artifacts              ArtifactPaths               `json:"artifacts"`
	Seq                    uint64                      `json:"seq,omitempty"`
	TerminalSeq            uint64                      `json:"terminalSeq,omitempty"`
}

// SessionHomeRetained reports whether this record's backend session home is
// retained after completion.
func (record Record) SessionHomeRetained() bool {
	return record.State != protocol.PublicStateCompleted || record.RetainSession
}

// TerminalUpdate supplies the durable data for a first terminal transition.
// State must be completed, failed, canceled, or unknown. A completed record
// without session retention clears BackendSessionID; for retained completed
// records and other terminal states, an empty ID retains one already recorded
// by a retired turn.
type TerminalUpdate struct {
	State                  protocol.PublicState
	Cleanup                protocol.Cleanup
	BackendSessionID       string
	FailureClass           protocol.FailureClass
	FailureReason          string
	FailureProviderCode    string
	FailureProviderMessage string
	FailureStage           string
	FailureRetryAfter      *time.Time
	CancellationReason     protocol.CancellationReason
	Diagnostics            []string
	Contract               protocol.ContractResult
	ResultText             string
	ResultPath             string
	ResultSHA256           string
	ResultBytes            int64
	FinishedAt             time.Time
}

// RecordLookup reads a record from the same submit transaction that is
// deciding a request binding. It lets a new-record factory validate an
// existing dependency without breaking the same-hash replay ordering.
type RecordLookup func(id string) (Record, error)

// ConflictError identifies the existing binding that disagrees with a replay.
type ConflictError struct {
	Key           RequestKey
	ExistingJobID string
}

func (err *ConflictError) Error() string {
	return fmt.Sprintf("%s: (%s, %s) is already bound to %s", ErrConflict, err.Key.WorkspaceKey, err.Key.RequestID, err.ExistingJobID)
}

func (*ConflictError) Is(target error) bool { return target == ErrConflict }

// BusyError reports that the root remains exclusively locked after the bounded
// open timeout.
type BusyError struct {
	Path    string
	Timeout time.Duration
	Cause   error
}

func (err *BusyError) Error() string {
	return fmt.Sprintf("%s after %s: %s", ErrBusy, err.Timeout, err.Path)
}

func (err *BusyError) Unwrap() error { return err.Cause }

func (err *BusyError) Is(target error) bool { return target == ErrBusy }

// CorruptError identifies a database rejected before it can serve jobs.
type CorruptError struct {
	Path  string
	Cause error
}

func (err *CorruptError) Error() string {
	if err.Cause == nil {
		return fmt.Sprintf("%s: %s", ErrCorrupt, err.Path)
	}
	return fmt.Sprintf("%s: %s: %v", ErrCorrupt, err.Path, err.Cause)
}

func (err *CorruptError) Unwrap() error { return err.Cause }

func (*CorruptError) Is(target error) bool { return target == ErrCorrupt }

type artifactLayout struct {
	logs    string
	results string
}

// Store owns a single bbolt database and its sidecar artifact directories.
type Store struct {
	db        *bolt.DB
	path      string
	ownerRoot string
	artifacts artifactLayout
}

// Open opens or creates one format-2 jobstore database at path. Existing
// databases receive a fault-isolated preflight before bbolt can mmap them.
func Open(path string) (*Store, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("%w: database path is required", ErrInvalid)
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	root, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return nil, fmt.Errorf("resolve state root: %w", err)
	}
	path = filepath.Join(root, filepath.Base(path))

	fresh := false
	info, err := os.Lstat(path)
	switch {
	case err == nil:
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: database is not a regular file: %s", ErrInvalid, path)
		}
		if info.Size() == 0 {
			return nil, newCorruptError(path, fmt.Errorf("%w: bbolt database is zero-length", ErrCorrupt))
		}
		if err := preflightBoltPageHeaders(path); err != nil {
			return nil, typedOpenError(path, err)
		}
		if err := preflightBoltFreelist(path); err != nil {
			return nil, typedOpenError(path, err)
		}
	case errors.Is(err, os.ErrNotExist):
		for _, rel := range []string{"artifacts/logs", "artifacts/results", "sessions/codex"} {
			owned := filepath.Join(root, rel)
			info, statErr := os.Lstat(owned)
			if errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			if statErr != nil {
				return nil, fmt.Errorf("inspect owned data %s: %w", owned, statErr)
			}
			if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
				return nil, fmt.Errorf("%w: missing database alongside owned data %s", ErrIncompatible, owned)
			}
			entries, readErr := os.ReadDir(owned)
			if readErr != nil {
				return nil, fmt.Errorf("inspect owned data %s: %w", owned, readErr)
			}
			if len(entries) != 0 {
				return nil, fmt.Errorf("%w: missing database alongside owned data %s", ErrIncompatible, owned)
			}
		}
		fresh = true
	default:
		return nil, err
	}

	db, err := openBoltSafely(path, 0o600, &bolt.Options{Timeout: defaultOpenTimeout})
	if err != nil {
		return nil, typedOpenError(path, err)
	}

	store := &Store{
		db:        db,
		path:      path,
		ownerRoot: root,
		artifacts: artifactLayout{
			logs:    filepath.Join(filepath.Dir(path), "artifacts", "logs"),
			results: filepath.Join(filepath.Dir(path), "artifacts", "results"),
		},
	}
	if fresh {
		err = store.initialize()
	} else {
		err = store.verifyInitialized()
	}
	if err == nil {
		err = store.verifyIntegrity()
	}
	if err == nil {
		err = store.backfillSequences()
	}
	if err != nil {
		_ = db.Close()
		return nil, typedOpenError(path, err)
	}
	return store, nil
}

// Close releases the bbolt file lock.
func (store *Store) Close() error {
	if store == nil || store.db == nil {
		return nil
	}
	return store.db.Close()
}

func (store *Store) initialize() error {
	return store.update(func(tx *bolt.Tx) error {
		meta, err := tx.CreateBucket(bucketMeta)
		if err != nil {
			return err
		}
		if _, err := tx.CreateBucket(bucketRequests); err != nil {
			return err
		}
		if _, err := tx.CreateBucket(bucketJobs); err != nil {
			return err
		}
		if err := meta.Put(keyFormat, []byte(storeFormatVersion)); err != nil {
			return err
		}
		return meta.Put(keyOwnerRoot, []byte(store.ownerRoot))
	})
}

func (store *Store) verifyInitialized() error {
	return store.view(func(tx *bolt.Tx) error {
		found := make(map[string]bool, 3)
		if err := tx.ForEach(func(name []byte, bucket *bolt.Bucket) error {
			if bucket == nil {
				return fmt.Errorf("%w: top-level key %q is not a bucket", ErrIncompatible, name)
			}
			switch string(name) {
			case string(bucketMeta), string(bucketRequests), string(bucketJobs):
				found[string(name)] = true
				return nil
			default:
				return fmt.Errorf("%w: unexpected top-level bucket %q", ErrIncompatible, name)
			}
		}); err != nil {
			return err
		}
		if len(found) != 3 {
			return fmt.Errorf("%w: expected exactly meta, requests, and jobs buckets", ErrIncompatible)
		}
		meta := tx.Bucket(bucketMeta)
		if meta == nil || string(meta.Get(keyFormat)) != storeFormatVersion {
			return fmt.Errorf("%w: unsupported or missing store format", ErrIncompatible)
		}
		owner := string(meta.Get(keyOwnerRoot))
		if owner == "" || owner != store.ownerRoot {
			return fmt.Errorf("%w: state root ownership mismatch: stored %q, selected %q", ErrIncompatible, owner, store.ownerRoot)
		}
		count := 0
		if err := meta.ForEach(func(k, v []byte) error {
			count++
			if v == nil || (string(k) != string(keyFormat) && string(k) != string(keyOwnerRoot)) {
				return fmt.Errorf("%w: unexpected owner metadata %q", ErrIncompatible, k)
			}
			return nil
		}); err != nil {
			return err
		}
		if count != 2 {
			return fmt.Errorf("%w: incomplete owner metadata", ErrIncompatible)
		}
		return nil
	})
}

func (store *Store) verifyIntegrity() error {
	return store.view(func(tx *bolt.Tx) error {
		for err := range tx.Check() {
			if err != nil {
				return fmt.Errorf("%w: bbolt integrity check: %v", ErrCorrupt, err)
			}
		}
		return nil
	})
}

func (store *Store) backfillSequences() error {
	needsBackfill := false
	err := store.view(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		return jobs.ForEach(func(key, value []byte) error {
			if value == nil {
				return fmt.Errorf("%w: nested jobs bucket %q", ErrCorrupt, key)
			}
			record, err := decodeRecord(value, string(key))
			if err != nil {
				// Leave corrupt records untouched so Open stays resilient and
				// individual reads still surface ErrCorrupt on demand.
				return nil
			}
			if record.Seq == 0 || (record.State.IsTerminal() && record.TerminalSeq == 0) {
				needsBackfill = true
			}
			return nil
		})
	})
	if err != nil || !needsBackfill {
		return err
	}

	return store.update(func(tx *bolt.Tx) error {
		requests, jobs, err := requiredBuckets(tx)
		if err != nil {
			return err
		}
		var (
			records         []Record
			missingSeq      []int
			missingTerminal []int
			modified        []bool
			maxSeq          uint64
			maxTerminalSeq  uint64
		)
		if err := jobs.ForEach(func(key, value []byte) error {
			if value == nil {
				return fmt.Errorf("%w: nested jobs bucket %q", ErrCorrupt, key)
			}
			record, err := decodeRecord(value, string(key))
			if err != nil {
				return nil
			}
			if record.Seq > maxSeq {
				maxSeq = record.Seq
			}
			if record.TerminalSeq > maxTerminalSeq {
				maxTerminalSeq = record.TerminalSeq
			}
			idx := len(records)
			records = append(records, record)
			dirty := false
			if record.Seq == 0 {
				missingSeq = append(missingSeq, idx)
				dirty = true
			}
			if record.State.IsTerminal() && record.TerminalSeq == 0 {
				missingTerminal = append(missingTerminal, idx)
				dirty = true
			}
			modified = append(modified, dirty)
			return nil
		}); err != nil {
			return err
		}
		if len(missingSeq) == 0 && len(missingTerminal) == 0 {
			return nil
		}
		if requests.Sequence() < maxSeq {
			if err := requests.SetSequence(maxSeq); err != nil {
				return err
			}
		}
		if jobs.Sequence() < maxTerminalSeq {
			if err := jobs.SetSequence(maxTerminalSeq); err != nil {
				return err
			}
		}
		sort.Slice(missingSeq, func(i, j int) bool {
			a, b := records[missingSeq[i]], records[missingSeq[j]]
			if a.CreatedAt.Equal(b.CreatedAt) {
				return a.JobID < b.JobID
			}
			return a.CreatedAt.Before(b.CreatedAt)
		})
		for _, idx := range missingSeq {
			seq, err := requests.NextSequence()
			if err != nil {
				return err
			}
			records[idx].Seq = seq
		}
		sort.Slice(missingTerminal, func(i, j int) bool {
			a, b := records[missingTerminal[i]], records[missingTerminal[j]]
			if a.FinishedAt != nil && b.FinishedAt != nil && !a.FinishedAt.Equal(*b.FinishedAt) {
				return a.FinishedAt.Before(*b.FinishedAt)
			}
			return a.JobID < b.JobID
		})
		for _, idx := range missingTerminal {
			seq, err := jobs.NextSequence()
			if err != nil {
				return err
			}
			records[idx].TerminalSeq = seq
		}
		for idx, dirty := range modified {
			if !dirty {
				continue
			}
			if err := putRecord(jobs, records[idx]); err != nil {
				return err
			}
		}
		return nil
	})
}

// SubmitTx binds a new record or returns a matching replay in one bbolt.Update.
// taskSpec must be the canonical bytes of the exact task specification. The
// method copies and hashes them before it opens a transaction or invokes mk, so
// no caller-side cwd or backend validation can precede the identity check.
// For a new identity, mk may return a validation error; SubmitTx returns it
// before either the job or its request binding is persisted.
func (store *Store) SubmitTx(key RequestKey, taskSpec []byte, mk func(id string) (Record, error)) (Record, bool, error) {
	if mk == nil {
		return Record{}, false, fmt.Errorf("%w: record factory is required", ErrInvalid)
	}
	return store.submitTx(key, taskSpec, func(id string, _ RecordLookup) (Record, error) {
		return mk(id)
	})
}

// SubmitTxWithLookup is SubmitTx for a new record that must validate another
// durable record. lookup reads through the active jobs bucket only after a
// matching replay has returned or a conflicting replay has failed, preserving
// SubmitTx's identity-before-validation rule.
func (store *Store) SubmitTxWithLookup(key RequestKey, taskSpec []byte, mk func(id string, lookup RecordLookup) (Record, error)) (Record, bool, error) {
	if mk == nil {
		return Record{}, false, fmt.Errorf("%w: record factory is required", ErrInvalid)
	}
	return store.submitTx(key, taskSpec, mk)
}

func (store *Store) submitTx(key RequestKey, taskSpec []byte, mk func(id string, lookup RecordLookup) (Record, error)) (Record, bool, error) {
	if err := key.Validate(); err != nil {
		return Record{}, false, err
	}
	canonicalTaskSpec := append([]byte(nil), taskSpec...)
	hash := sha256.Sum256(canonicalTaskSpec)

	var result Record
	deduplicated := false
	err := store.update(func(tx *bolt.Tx) error {
		// The canonical task was copied and hashed before this transaction; no
		// caller-owned record code has run yet.
		requests, jobs, err := requiredBuckets(tx)
		if err != nil {
			return err
		}
		requestKey := key.storageKey()
		if encoded := requests.Get(requestKey); encoded != nil {
			binding, err := decodeBinding(encoded)
			if err != nil {
				return err
			}
			// A matching hash returns the original record without touching mk.
			if binding.RequestHash == hash {
				record, err := getRecord(jobs, binding.JobID)
				if err != nil {
					return err
				}
				if record.WorkspaceKey != key.WorkspaceKey || record.RequestID != key.RequestID {
					return fmt.Errorf("%w: binding %q disagrees with job %q identity", ErrCorrupt, requestKey, binding.JobID)
				}
				result = record
				deduplicated = true
				return nil
			}
			// A different hash is a typed conflict and writes nothing.
			return &ConflictError{Key: key, ExistingJobID: binding.JobID}
		}

		// A new key is the only path that calls the new-record factory. Caller
		// backend and cwd validation belongs outside this storage unit.
		id, err := newJobID(jobs)
		if err != nil {
			return err
		}
		record, err := mk(id, func(id string) (Record, error) {
			return getRecord(jobs, id)
		})
		if err != nil {
			return err
		}
		if record.JobID == "" {
			record.JobID = id
		}
		if record.JobID != id {
			return fmt.Errorf("%w: record factory changed generated job ID", ErrInvalid)
		}
		if record.WorkspaceKey == "" {
			record.WorkspaceKey = key.WorkspaceKey
		}
		if record.RequestID == "" {
			record.RequestID = key.RequestID
		}
		if record.WorkspaceKey != key.WorkspaceKey || record.RequestID != key.RequestID {
			return fmt.Errorf("%w: record factory changed request identity", ErrInvalid)
		}
		// The stored bytes are the exact copied bytes that were hashed above, so
		// a factory cannot make the durable task disagree with its binding.
		record.TaskSpec = canonicalTaskSpec
		record.Artifacts = store.artifactPathsForID(id)
		normalizeNewRecord(&record, time.Now().UTC())
		if err := validateRecord(record); err != nil {
			return err
		}
		seq, err := requests.NextSequence()
		if err != nil {
			return err
		}
		record.Seq = seq
		// Put the job first, then the binding, in this one transaction. An
		// error after the first Put rolls both writes back.
		if err := putRecord(jobs, record); err != nil {
			return err
		}
		binding, err := json.Marshal(RequestBinding{JobID: id, RequestHash: hash})
		if err != nil {
			return err
		}
		if err := requests.Put(requestKey, binding); err != nil {
			return err
		}
		result = record
		return nil
	})
	if err != nil {
		return Record{}, false, err
	}
	return result, deduplicated, nil
}

// Get returns one durable record by opaque job ID.
func (store *Store) Get(id string) (Record, error) {
	if err := validateJobID(id); err != nil {
		return Record{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	var result Record
	err := store.view(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		record, err := getRecord(jobs, id)
		if err != nil {
			return err
		}
		result = record
		return nil
	})
	return result, err
}

// List returns all records ordered by job ID.
func (store *Store) List() ([]Record, error) {
	var records []Record
	err := store.view(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		return jobs.ForEach(func(key, value []byte) error {
			if value == nil {
				return fmt.Errorf("%w: nested jobs bucket %q", ErrCorrupt, key)
			}
			record, err := decodeRecord(value, string(key))
			if err != nil {
				return err
			}
			records = append(records, record)
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return records, nil
}

// ListSnapshot returns all records ordered by job ID along with the terminal
// sequence watermark observed in the same read transaction.
func (store *Store) ListSnapshot() (records []Record, terminalSeq uint64, err error) {
	err = store.view(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		terminalSeq = jobs.Sequence()
		return jobs.ForEach(func(key, value []byte) error {
			if value == nil {
				return fmt.Errorf("%w: nested jobs bucket %q", ErrCorrupt, key)
			}
			record, err := decodeRecord(value, string(key))
			if err != nil {
				return err
			}
			records = append(records, record)
			return nil
		})
	})
	if err != nil {
		return nil, 0, err
	}
	return records, terminalSeq, nil
}

// GetManySnapshot returns the unique requested records in input order along
// with the terminal sequence watermark observed in the same read transaction.
// If any ID is absent, missingID names that ID and err wraps ErrNotFound.
func (store *Store) GetManySnapshot(ids []string) (records []Record, terminalSeq uint64, missingID string, err error) {
	records = make([]Record, 0, len(ids))
	err = store.view(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		terminalSeq = jobs.Sequence()
		seen := make(map[string]struct{}, len(ids))
		for _, id := range ids {
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			if err := validateJobID(id); err != nil {
				return fmt.Errorf("%w: %v", ErrInvalid, err)
			}
			record, err := getRecord(jobs, id)
			if err != nil {
				if errors.Is(err, ErrNotFound) {
					missingID = id
				}
				return err
			}
			records = append(records, record)
		}
		return nil
	})
	if err != nil {
		return nil, 0, missingID, err
	}
	return records, terminalSeq, "", nil
}

// ListPage returns up to limit records after afterID in job-ID order. more is
// true when another page exists; nextAfter is the last returned job ID.
func (store *Store) ListPage(limit int, afterID string) (records []Record, nextAfter string, more bool, err error) {
	if limit <= 0 {
		return nil, "", false, fmt.Errorf("%w: page limit must be positive", ErrInvalid)
	}
	records = make([]Record, 0, limit)
	err = store.view(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		cursor := jobs.Cursor()
		var key, value []byte
		if afterID == "" {
			key, value = cursor.First()
		} else {
			key, value = cursor.Seek([]byte(afterID))
			if string(key) == afterID {
				key, value = cursor.Next()
			}
		}
		for key != nil && len(records) < limit {
			if value == nil {
				return fmt.Errorf("%w: nested jobs bucket %q", ErrCorrupt, key)
			}
			record, err := decodeRecord(value, string(key))
			if err != nil {
				return err
			}
			records = append(records, record)
			nextAfter = record.JobID
			key, value = cursor.Next()
		}
		more = key != nil
		return nil
	})
	if err != nil {
		return nil, "", false, err
	}
	return records, nextAfter, more, nil
}

// MarkLogsPruned marks that the job's diagnostic log sidecars are pruned. It
// is persisted before unlinking so a later sweep can retry after interruption.
// It leaves UpdatedAt unchanged because pruning is artifact lifecycle metadata,
// not a new job state transition.
func (store *Store) MarkLogsPruned(id string) (Record, error) {
	if err := validateJobID(id); err != nil {
		return Record{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	var result Record
	err := store.update(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		current, err := getRecord(jobs, id)
		if err != nil {
			return err
		}
		if !current.State.IsTerminal() {
			return fmt.Errorf("%w: only terminal jobs can have logs marked pruned", ErrInvalid)
		}
		if !current.LogsPruned {
			current.LogsPruned = true
			if err := putRecord(jobs, current); err != nil {
				return err
			}
		}
		result = current
		return nil
	})
	return result, err
}

// DiscardSession durably revokes continuation at the lineage root. It does
// not change the job's outcome, timestamps, or observed provider identity.
func (store *Store) DiscardSession(id string) (Record, error) {
	if err := validateJobID(id); err != nil {
		return Record{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	var result Record
	err := store.update(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		current, err := getRecord(jobs, id)
		if err != nil {
			return err
		}
		if current.SessionDiscardedAt == nil {
			now := time.Now().UTC()
			current.SessionDiscardedAt = &now
			if err := putRecord(jobs, current); err != nil {
				return err
			}
		}
		result = current
		return nil
	})
	return result, err
}

// MarkCleanupClean improves only the cleanup evidence for a terminal record
// whose recorded process claim is the one that was observed absent.
func (store *Store) MarkCleanupClean(id string, claim ProcessClaim) (Record, error) {
	if err := validateJobID(id); err != nil {
		return Record{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	var result Record
	err := store.update(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		current, err := getRecord(jobs, id)
		if err != nil {
			return err
		}
		if !current.State.IsTerminal() || current.ProcessClaim == nil || *current.ProcessClaim != claim {
			return fmt.Errorf("%w: terminal process claim changed", ErrInvalid)
		}
		if current.Cleanup == protocol.CleanupUncertain {
			current.Cleanup = protocol.CleanupClean
			if err := putRecord(jobs, current); err != nil {
				return err
			}
		}
		result = current
		return nil
	})
	return result, err
}

// ClearProcessClaim removes a claim that no longer describes all processes
// requiring cleanup, before another turn or after invalid claim reporting.
func (store *Store) ClearProcessClaim(id string) error {
	if err := validateJobID(id); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	return store.update(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		current, err := getRecord(jobs, id)
		if err != nil {
			return err
		}
		if current.State.IsTerminal() {
			return ErrTerminal
		}
		if current.ProcessClaim != nil {
			current.ProcessClaim = nil
			return putRecord(jobs, current)
		}
		return nil
	})
}

// MarkStarting commits the private no-relaunch marker before a caller spawns
// a backend process. Only queued jobs may make this transition.
func (store *Store) MarkStarting(id string) (Record, error) {
	return store.MarkStartingWithSelection(id, protocol.InvocationSelection{})
}

// MarkStartingWithSelection commits the starting marker and immutable invocation
// selection atomically before a caller spawns a backend process.
// Only queued jobs may make this transition.
func (store *Store) MarkStartingWithSelection(id string, selection protocol.InvocationSelection) (Record, error) {
	return store.MarkStartingWithSessionDir(id, selection, "")
}

// MarkStartingWithSessionDir commits the starting marker, immutable invocation
// selection, and optional provider session directory atomically before launch.
func (store *Store) MarkStartingWithSessionDir(id string, selection protocol.InvocationSelection, providerSessionDir string) (Record, error) {
	if err := validateJobID(id); err != nil {
		return Record{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	providerSessionDir = strings.TrimSpace(providerSessionDir)

	var result Record
	err := store.update(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		current, err := getRecord(jobs, id)
		if err != nil {
			return err
		}
		if current.State.IsTerminal() {
			return ErrTerminal
		}
		if current.Starting {
			return ErrStarting
		}
		if current.State != protocol.PublicStateQueued {
			return fmt.Errorf("%w: queued state is required to start job", ErrInvalid)
		}
		var requested struct {
			Model  *string `json:"model"`
			Effort *string `json:"effort"`
		}
		if err := json.Unmarshal(current.TaskSpec, &requested); err != nil {
			return fmt.Errorf("%w: invalid stored task spec: %v", ErrCorrupt, err)
		}
		if (requested.Model != nil && *requested.Model != selection.Model) || (requested.Effort != nil && *requested.Effort != selection.Effort) {
			return fmt.Errorf("%w: invocation selection disagrees with task", ErrInvalid)
		}

		next := current
		now := time.Now().UTC()
		next.State = protocol.PublicStateRunning
		next.Starting = true
		next.StartedAt = &now
		next.UpdatedAt = now
		next.Selection = &selection
		if providerSessionDir != "" {
			next.ProviderSessionDir = providerSessionDir
		}
		normalizeRecord(&next)
		if err := validateRecord(next); err != nil {
			return err
		}
		if err := putRecord(jobs, next); err != nil {
			return err
		}
		result = next
		return nil
	})
	return result, err
}

// RecordProcessClaim records the process identity in its own transaction after
// a backend has been spawned. It may transition a private starting record to
// ordinary running, but never changes immutable request fields or bindings.
func (store *Store) RecordProcessClaim(id string, claim ProcessClaim) (Record, error) {
	if err := validateJobID(id); err != nil {
		return Record{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if err := claim.validate(); err != nil {
		return Record{}, err
	}

	var result Record
	err := store.update(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		current, err := getRecord(jobs, id)
		if err != nil {
			return err
		}
		if current.State.IsTerminal() {
			return ErrTerminal
		}
		if !current.Starting && current.State != protocol.PublicStateRunning {
			return fmt.Errorf("%w: process claim requires starting or running job", ErrInvalid)
		}

		next := current
		next.State = protocol.PublicStateRunning
		next.Starting = false
		next.ProcessClaim = &ProcessClaim{
			PID:        claim.PID,
			PGID:       claim.PGID,
			StartToken: claim.StartToken,
			Scope:      claim.Scope,
		}
		next.UpdatedAt = time.Now().UTC()
		normalizeRecord(&next)
		if err := validateRecord(next); err != nil {
			return err
		}
		if err := putRecord(jobs, next); err != nil {
			return err
		}
		result = next
		return nil
	})
	return result, err
}

// RecordBackendSessionID records a non-empty backend session ID after a turn
// retires. It is deliberately a separate transaction from the process claim:
// a daemon can stop after a retired turn but before the job reaches terminal
// state, and the session must still be available for restart recovery.
func (store *Store) RecordBackendSessionID(id, sessionID string) (Record, error) {
	if err := validateJobID(id); err != nil {
		return Record{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if strings.TrimSpace(sessionID) == "" {
		return Record{}, fmt.Errorf("%w: backend session id is required", ErrInvalid)
	}

	var result Record
	err := store.update(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		current, err := getRecord(jobs, id)
		if err != nil {
			return err
		}
		if current.State.IsTerminal() {
			return ErrTerminal
		}

		next := current
		next.BackendSessionID = sessionID
		next.ProviderSessionID = sessionID
		next.UpdatedAt = time.Now().UTC()
		normalizeRecord(&next)
		if err := validateRecord(next); err != nil {
			return err
		}
		if err := putRecord(jobs, next); err != nil {
			return err
		}
		result = next
		return nil
	})
	return result, err
}

// RecordModelReported records the latest non-empty model observation from a
// backend. It is separate from the requested Model: an omitted observation
// remains omitted rather than being inferred from the request.
func (store *Store) RecordModelReported(id, model string) error {
	return store.RecordObservedSelection(id, model, "")
}

// RecordObservedSelection stores the latest non-empty model and effort values
// actually reported by a backend. Empty inputs leave the prior observation
// unchanged.
func (store *Store) RecordObservedSelection(id, model, effort string) error {
	if err := validateJobID(id); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	model = strings.TrimSpace(model)
	effort = strings.TrimSpace(effort)
	if model == "" && effort == "" {
		return fmt.Errorf("%w: reported model or effort is required", ErrInvalid)
	}

	return store.update(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		current, err := getRecord(jobs, id)
		if err != nil {
			return err
		}
		if current.State.IsTerminal() {
			return ErrTerminal
		}
		if model == "" && effort == "" {
			return nil
		}

		next := current
		if model != "" {
			next.ModelReported = model
		}
		if effort != "" {
			next.EffortReported = effort
		}
		next.UpdatedAt = time.Now().UTC()
		normalizeRecord(&next)
		if err := validateRecord(next); err != nil {
			return err
		}
		if err := putRecord(jobs, next); err != nil {
			return err
		}
		return nil
	})
}

// AppendDiagnostic records one bounded operational diagnostic without
// changing the job's execution state.
func (store *Store) AppendDiagnostic(id, diagnostic string) (Record, error) {
	if err := validateJobID(id); err != nil {
		return Record{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	diagnostic = strings.TrimSpace(diagnostic)
	if diagnostic == "" {
		return Record{}, fmt.Errorf("%w: diagnostic is required", ErrInvalid)
	}
	runes := []rune(diagnostic)
	if len(runes) > diagnosticEntryMaxRunes {
		diagnostic = string(runes[:diagnosticEntryMaxRunes-3]) + "..."
	}
	var result Record
	err := store.update(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		current, err := getRecord(jobs, id)
		if err != nil {
			return err
		}
		next := current
		next.Diagnostics = append(append([]string(nil), current.Diagnostics...), diagnostic)
		if len(next.Diagnostics) > diagnosticEntryMaxCount {
			next.Diagnostics = append([]string(nil), next.Diagnostics[len(next.Diagnostics)-diagnosticEntryMaxCount:]...)
		}
		if !current.State.IsTerminal() {
			next.UpdatedAt = time.Now().UTC()
		}
		normalizeRecord(&next)
		if err := validateRecord(next); err != nil {
			return err
		}
		if err := putRecord(jobs, next); err != nil {
			return err
		}
		result = next
		return nil
	})
	return result, err
}

// RecordSteer appends one text-free steering record. Existing message IDs are
// returned unchanged so the caller can enforce message identity without
// rewriting the first receipt.
func (store *Store) RecordSteer(id string, steer protocol.SteerRecord) (protocol.SteerRecord, bool, error) {
	if err := validateJobID(id); err != nil {
		return protocol.SteerRecord{}, false, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	now := time.Now().UTC()
	if steer.CreatedAt.IsZero() {
		steer.CreatedAt = now
	}
	if steer.UpdatedAt.IsZero() {
		steer.UpdatedAt = steer.CreatedAt
	}
	steer.CreatedAt = steer.CreatedAt.UTC()
	steer.UpdatedAt = steer.UpdatedAt.UTC()
	if err := validateSteerRecord(steer); err != nil {
		return protocol.SteerRecord{}, false, err
	}
	var result protocol.SteerRecord
	var existed bool
	err := store.update(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		current, err := getRecord(jobs, id)
		if err != nil {
			return err
		}
		for _, existing := range current.Steers {
			if existing.MessageID == steer.MessageID {
				result = existing
				existed = true
				return nil
			}
		}
		current.Steers = append(current.Steers, steer)
		current.UpdatedAt = now
		normalizeRecord(&current)
		if err := validateRecord(current); err != nil {
			return err
		}
		if err := putRecord(jobs, current); err != nil {
			return err
		}
		result = steer
		return nil
	})
	return result, existed, err
}

// UpdateSteer records the outcome of an admitted steering request. An outcome
// may be written only once, so a late worker cannot overwrite a restart's
// unknown-delivery reconciliation.
func (store *Store) UpdateSteer(update protocol.JobSteerRecordUpdate) (protocol.SteerRecord, error) {
	if err := validateJobID(update.JobID); err != nil {
		return protocol.SteerRecord{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if update.MessageID == "" || !validSteerStatus(update.Status) || update.Status == protocol.SteerStatusAdmitted {
		return protocol.SteerRecord{}, fmt.Errorf("%w: invalid steering outcome", ErrInvalid)
	}
	var result protocol.SteerRecord
	err := store.update(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		current, err := getRecord(jobs, update.JobID)
		if err != nil {
			return err
		}
		for index := range current.Steers {
			if current.Steers[index].MessageID != update.MessageID {
				continue
			}
			result = current.Steers[index]
			if result.Status != protocol.SteerStatusAdmitted {
				return nil
			}
			now := time.Now().UTC()
			current.Steers[index].Status = update.Status
			current.Steers[index].Mechanism = update.Mechanism
			current.Steers[index].Reason = update.Reason
			current.Steers[index].UpdatedAt = now
			current.UpdatedAt = now
			result = current.Steers[index]
			normalizeRecord(&current)
			if err := validateRecord(current); err != nil {
				return err
			}
			return putRecord(jobs, current)
		}
		return fmt.Errorf("%w: steering message not found", ErrInvalid)
	})
	return result, err
}

// MarkPendingSteersUnknown records uncertainty for admitted messages recovered
// after daemon restart. It never returns them to a delivery queue.
func (store *Store) MarkPendingSteersUnknown(id string) error {
	if err := validateJobID(id); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	return store.update(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		current, err := getRecord(jobs, id)
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		changed := false
		for index := range current.Steers {
			if current.Steers[index].Status != protocol.SteerStatusAdmitted {
				continue
			}
			current.Steers[index].Status = protocol.SteerStatusUnknown
			current.Steers[index].Reason = protocol.SteerReasonDeliveryUnconfirmed
			current.Steers[index].Mechanism = ""
			current.Steers[index].UpdatedAt = now
			changed = true
		}
		if !changed {
			return nil
		}
		current.UpdatedAt = now
		normalizeRecord(&current)
		if err := validateRecord(current); err != nil {
			return err
		}
		return putRecord(jobs, current)
	})
}

// MarkTerminal records the first terminal state. Later updates are rejected so
// a known result can never be overwritten by a late finalization or recovery.
func (store *Store) MarkTerminal(id string, terminal TerminalUpdate) (Record, error) {
	if !terminal.State.IsTerminal() {
		return Record{}, fmt.Errorf("%w: terminal state is required", ErrInvalid)
	}
	if err := validateJobID(id); err != nil {
		return Record{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}

	var result Record
	err := store.update(func(tx *bolt.Tx) error {
		jobs := tx.Bucket(bucketJobs)
		if jobs == nil {
			return fmt.Errorf("%w: missing jobs bucket", ErrCorrupt)
		}
		current, err := getRecord(jobs, id)
		if err != nil {
			return err
		}
		if current.State.IsTerminal() {
			return ErrTerminal
		}

		next := current
		next.State = terminal.State
		next.Starting = false
		next.Cleanup = terminal.Cleanup
		if !next.SessionHomeRetained() {
			next.BackendSessionID = ""
		} else if terminal.BackendSessionID != "" {
			next.BackendSessionID = terminal.BackendSessionID
		}
		if strings.TrimSpace(terminal.BackendSessionID) != "" {
			next.ProviderSessionID = terminal.BackendSessionID
		} else if next.ProviderSessionID == "" && strings.TrimSpace(current.BackendSessionID) != "" {
			next.ProviderSessionID = current.BackendSessionID
		}
		next.FailureClass = terminal.FailureClass
		next.FailureReason = terminal.FailureReason
		next.FailureProviderCode = terminal.FailureProviderCode
		next.FailureProviderMessage = terminal.FailureProviderMessage
		next.FailureStage = terminal.FailureStage
		next.FailureRetryAfter = cloneTime(terminal.FailureRetryAfter)
		next.CancellationReason = terminal.CancellationReason
		next.Diagnostics = append([]string(nil), terminal.Diagnostics...)
		next.Contract = terminal.Contract
		next.ResultText = terminal.ResultText
		next.ResultPath = terminal.ResultPath
		next.ResultSHA256 = terminal.ResultSHA256
		next.ResultBytes = terminal.ResultBytes
		if terminal.FinishedAt.IsZero() {
			now := time.Now().UTC()
			next.FinishedAt = &now
		} else {
			finished := terminal.FinishedAt.UTC()
			next.FinishedAt = &finished
		}

		next.UpdatedAt = time.Now().UTC()
		normalizeRecord(&next)
		terminalSeq, err := jobs.NextSequence()
		if err != nil {
			return err
		}
		next.TerminalSeq = terminalSeq
		if err := validateRecord(next); err != nil {
			return err
		}
		if err := putRecord(jobs, next); err != nil {
			return err
		}
		result = next
		return nil
	})
	return result, err
}
func (store *Store) artifactPathsForID(id string) ArtifactPaths {
	return ArtifactPaths{
		Log:    filepath.Join(store.artifacts.logs, id+".log"),
		Result: filepath.Join(store.artifacts.results, id+".txt"),
	}
}

func requiredBuckets(tx *bolt.Tx) (requests, jobs *bolt.Bucket, err error) {
	requests = tx.Bucket(bucketRequests)
	jobs = tx.Bucket(bucketJobs)
	if requests == nil || jobs == nil {
		return nil, nil, fmt.Errorf("%w: missing requests or jobs bucket", ErrCorrupt)
	}
	return requests, jobs, nil
}

func getRecord(jobs *bolt.Bucket, id string) (Record, error) {
	encoded := jobs.Get([]byte(id))
	if encoded == nil {
		return Record{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return decodeRecord(encoded, id)
}

func putRecord(jobs *bolt.Bucket, record Record) error {
	encoded, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return jobs.Put([]byte(record.JobID), encoded)
}

func decodeBinding(encoded []byte) (RequestBinding, error) {
	var binding RequestBinding
	if err := json.Unmarshal(encoded, &binding); err != nil {
		return RequestBinding{}, fmt.Errorf("%w: invalid request binding: %v", ErrCorrupt, err)
	}
	if err := validateJobID(binding.JobID); err != nil {
		return RequestBinding{}, fmt.Errorf("%w: invalid binding job ID: %v", ErrCorrupt, err)
	}
	return binding, nil
}

func decodeRecord(encoded []byte, expectedID string) (Record, error) {
	var record Record
	if err := json.Unmarshal(encoded, &record); err != nil {
		return Record{}, fmt.Errorf("%w: invalid job record %q: %v", ErrCorrupt, expectedID, err)
	}
	if record.JobID != expectedID {
		return Record{}, fmt.Errorf("%w: job key %q does not match job ID %q", ErrCorrupt, expectedID, record.JobID)
	}
	normalizeRecord(&record)
	if err := validateRecord(record); err != nil {
		return Record{}, fmt.Errorf("%w: invalid job record %q: %v", ErrCorrupt, expectedID, err)
	}
	return record, nil
}

func normalizeNewRecord(record *Record, now time.Time) {
	record.State = protocol.PublicStateQueued
	record.BackendSessionID = ""
	record.ProviderSessionID = ""
	if record.Cleanup == "" {
		record.Cleanup = protocol.CleanupClean
	}
	if record.CreatedAt.IsZero() {
		record.CreatedAt = now
	}
	if record.UpdatedAt.IsZero() {
		record.UpdatedAt = now
	}
	normalizeRecord(record)
}

func normalizeRecord(record *Record) {
	record.CreatedAt = record.CreatedAt.UTC()
	record.UpdatedAt = record.UpdatedAt.UTC()
	if record.StartedAt != nil {
		value := record.StartedAt.UTC()
		record.StartedAt = &value
	}
	if record.FinishedAt != nil {
		value := record.FinishedAt.UTC()
		record.FinishedAt = &value
	}
	if record.ProcessClaim != nil {
		claim := *record.ProcessClaim
		record.ProcessClaim = &claim
	}
	if record.Origin != nil {
		origin := *record.Origin
		record.Origin = &origin
	}
	if record.Diagnostics == nil {
		record.Diagnostics = []string{}
	}
	if record.Contract.Violations == nil {
		record.Contract.Violations = []string{}
	}
	for index := range record.Steers {
		record.Steers[index].CreatedAt = record.Steers[index].CreatedAt.UTC()
		record.Steers[index].UpdatedAt = record.Steers[index].UpdatedAt.UTC()
	}
}

func validateRecord(record Record) error {
	if err := validateJobID(record.JobID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if err := (RequestKey{WorkspaceKey: record.WorkspaceKey, RequestID: record.RequestID}).Validate(); err != nil {
		return err
	}
	if !validPublicState(record.State) {
		return fmt.Errorf("%w: invalid public state %q", ErrInvalid, record.State)
	}
	if record.InputMode != "" && record.InputMode != protocol.InputModeFixed && record.InputMode != protocol.InputModeSteerable {
		return fmt.Errorf("%w: invalid input mode %q", ErrInvalid, record.InputMode)
	}
	if record.Starting && record.State != protocol.PublicStateRunning {
		return fmt.Errorf("%w: starting marker requires running public state", ErrInvalid)
	}
	// A malformed stored claim must remain readable so recovery can report
	// uncertain cleanup without signaling. New claims are validated on write.
	if record.BackendSessionID != "" && strings.TrimSpace(record.BackendSessionID) == "" {
		return fmt.Errorf("%w: backend session id cannot be whitespace", ErrInvalid)
	}
	if record.ProviderSessionID != "" && strings.TrimSpace(record.ProviderSessionID) == "" {
		return fmt.Errorf("%w: provider session id cannot be whitespace", ErrInvalid)
	}
	if !record.Cleanup.Valid() {
		return fmt.Errorf("%w: invalid cleanup %q", ErrInvalid, record.Cleanup)
	}
	if record.LogsPruned && !record.State.IsTerminal() {
		return fmt.Errorf("%w: pruned logs require a terminal job", ErrInvalid)
	}
	if record.CreatedAt.IsZero() || record.UpdatedAt.IsZero() {
		return fmt.Errorf("%w: createdAt and updatedAt are required", ErrInvalid)
	}
	if record.State.IsTerminal() && record.FinishedAt == nil {
		return fmt.Errorf("%w: terminal record requires finishedAt", ErrInvalid)
	}
	if !record.State.IsTerminal() && record.TerminalSeq != 0 {
		return fmt.Errorf("%w: non-terminal record cannot have terminalSeq", ErrInvalid)
	}
	if record.State == protocol.PublicStateFailed {
		if !record.FailureClass.Valid() {
			return fmt.Errorf("%w: failed record requires a valid failure class", ErrInvalid)
		}
	} else if record.FailureClass != "" || record.FailureReason != "" || record.FailureProviderCode != "" || record.FailureProviderMessage != "" || record.FailureStage != "" || record.FailureRetryAfter != nil {
		return fmt.Errorf("%w: failure fields require failed state", ErrInvalid)
	}
	if record.CancellationReason != "" && !record.CancellationReason.Valid() {
		return fmt.Errorf("%w: invalid cancellation reason %q", ErrInvalid, record.CancellationReason)
	}
	if record.ResultText != "" && record.State != protocol.PublicStateCompleted {
		return fmt.Errorf("%w: result text requires completed state", ErrInvalid)
	}
	seenSteers := make(map[string]struct{}, len(record.Steers))
	for _, steer := range record.Steers {
		if err := validateSteerRecord(steer); err != nil {
			return err
		}
		if _, exists := seenSteers[steer.MessageID]; exists {
			return fmt.Errorf("%w: duplicate steering message ID", ErrInvalid)
		}
		seenSteers[steer.MessageID] = struct{}{}
	}
	return nil
}

func cloneTime(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	copy := value.UTC()
	return &copy
}

func validateSteerRecord(steer protocol.SteerRecord) error {
	if steer.MessageID == "" || len(steer.MessageID) > 256 {
		return fmt.Errorf("%w: steering message ID must be 1 to 256 bytes", ErrInvalid)
	}
	if len(steer.TextSHA256) != sha256.Size*2 {
		return fmt.Errorf("%w: steering text digest is invalid", ErrInvalid)
	}
	if _, err := hex.DecodeString(steer.TextSHA256); err != nil {
		return fmt.Errorf("%w: steering text digest is invalid", ErrInvalid)
	}
	if steer.TextBytes <= 0 || steer.TextBytes > 64*1024 {
		return fmt.Errorf("%w: steering text size is invalid", ErrInvalid)
	}
	if !validSteerStatus(steer.Status) {
		return fmt.Errorf("%w: invalid steering status %q", ErrInvalid, steer.Status)
	}
	if steer.CreatedAt.IsZero() || steer.UpdatedAt.IsZero() {
		return fmt.Errorf("%w: steering timestamps are required", ErrInvalid)
	}
	return nil
}

func validSteerStatus(status protocol.SteerStatus) bool {
	switch status {
	case protocol.SteerStatusAdmitted, protocol.SteerStatusDelivered, protocol.SteerStatusRejected, protocol.SteerStatusUnknown:
		return true
	default:
		return false
	}
}

func (claim ProcessClaim) validate() error {
	if claim.PID <= 0 {
		return fmt.Errorf("%w: process PID must be positive", ErrInvalid)
	}
	if claim.PGID != claim.PID {
		return fmt.Errorf("%w: process must be its group leader", ErrInvalid)
	}
	if err := validateOpaqueIdentityPart("process start token", claim.StartToken); err != nil {
		return err
	}
	return claim.Scope.Validate()
}

// Validate checks the complete platform-specific process scope before use.
func (scope ProcessScope) Validate() error {
	for name, value := range map[string]string{"bootId": scope.BootID, "rootDevice": scope.RootDevice, "rootInode": scope.RootInode} {
		if err := validateOpaqueIdentityPart(name, value); err != nil {
			return err
		}
	}
	for name, value := range map[string]string{"rootDevice": scope.RootDevice, "rootInode": scope.RootInode} {
		n, err := strconv.ParseUint(value, 10, 64)
		if err != nil || strconv.FormatUint(n, 10) != value {
			return fmt.Errorf("%w: %s must be an unsigned decimal string", ErrInvalid, name)
		}
	}
	if runtime.GOOS == "linux" {
		if err := validateOpaqueIdentityPart("pidNamespace", scope.PIDNamespace); err != nil {
			return err
		}
	} else if runtime.GOOS == "darwin" && scope.PIDNamespace != "" {
		return fmt.Errorf("%w: pidNamespace is not applicable on macOS", ErrInvalid)
	}
	return nil
}

func validPublicState(state protocol.PublicState) bool {
	switch state {
	case protocol.PublicStateQueued,
		protocol.PublicStateRunning,
		protocol.PublicStateCompleted,
		protocol.PublicStateFailed,
		protocol.PublicStateCanceled,
		protocol.PublicStateUnknown:
		return true
	default:
		return false
	}
}

func newJobID(jobs *bolt.Bucket) (string, error) {
	for range 16 {
		bytes := make([]byte, 16)
		if _, err := rand.Read(bytes); err != nil {
			return "", err
		}
		id := "job_" + hex.EncodeToString(bytes)
		if jobs.Get([]byte(id)) == nil {
			return id, nil
		}
	}
	return "", fmt.Errorf("jobstore: could not allocate an opaque job ID")
}

func (store *Store) view(fn func(*bolt.Tx) error) (err error) {
	if store == nil || store.db == nil {
		return fmt.Errorf("%w: store is not open", ErrInvalid)
	}
	previous := debug.SetPanicOnFault(true)
	defer debug.SetPanicOnFault(previous)
	defer func() {
		if recovered := recover(); recovered != nil {
			if boltPanicIsCorruption(recovered) {
				err = newCorruptError(store.path, fmt.Errorf("bbolt read fault: %v", recovered))
				return
			}
			panic(recovered)
		}
		err = typedOperationError(store.path, err)
	}()
	return store.db.View(fn)
}

func (store *Store) update(fn func(*bolt.Tx) error) (err error) {
	if store == nil || store.db == nil {
		return fmt.Errorf("%w: store is not open", ErrInvalid)
	}
	previous := debug.SetPanicOnFault(true)
	defer debug.SetPanicOnFault(previous)
	defer func() {
		if recovered := recover(); recovered != nil {
			if boltPanicIsCorruption(recovered) {
				err = newCorruptError(store.path, fmt.Errorf("bbolt write fault: %v", recovered))
				return
			}
			panic(recovered)
		}
		err = typedOperationError(store.path, err)
	}()
	return store.db.Update(fn)
}

func typedOpenError(path string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, bolt.ErrTimeout) {
		return &BusyError{Path: path, Timeout: defaultOpenTimeout, Cause: err}
	}
	return typedOperationError(path, err)
}

func typedOperationError(path string, err error) error {
	if err == nil ||
		errors.Is(err, ErrInvalid) ||
		errors.Is(err, ErrNotFound) ||
		errors.Is(err, ErrConflict) ||
		errors.Is(err, ErrTerminal) ||
		errors.Is(err, ErrStarting) ||
		errors.Is(err, ErrBusy) ||
		errors.Is(err, ErrIncompatible) {
		return err
	}
	if errors.Is(err, ErrCorrupt) || boltErrorIsCorruption(err) {
		return newCorruptError(path, err)
	}
	if errors.Is(err, bolt.ErrTimeout) {
		return &BusyError{Path: path, Timeout: defaultOpenTimeout, Cause: err}
	}
	return err
}

func newCorruptError(path string, cause error) error {
	var existing *CorruptError
	if errors.As(cause, &existing) {
		return cause
	}
	return &CorruptError{Path: path, Cause: cause}
}

func validateJobID(jobID string) error {
	if (!strings.HasPrefix(jobID, "job_") && !strings.HasPrefix(jobID, "job-")) || len(jobID) <= len("job_") || len(jobID) > 128 {
		return fmt.Errorf("invalid job id %q", jobID)
	}
	for _, r := range jobID {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-' {
			continue
		}
		return fmt.Errorf("invalid job id %q", jobID)
	}
	return nil
}
