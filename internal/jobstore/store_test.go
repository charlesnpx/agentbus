package jobstore

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/charlesnpx/agentbus/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

func TestSubmitReplaySkipsDeletedCWD(t *testing.T) {
	store := newTestStore(t)
	defer closeTestStore(t, store)

	key := RequestKey{WorkspaceKey: "workspace-replay", RequestID: "request-replay"}
	taskSpec := testTaskSpec("same exact task spec")
	cwd := filepath.Join(t.TempDir(), "deleted-workspace")
	if err := os.Mkdir(cwd, 0o700); err != nil {
		t.Fatal(err)
	}
	original, deduplicated, err := store.SubmitTx(key, taskSpec, func(string) (Record, error) {
		return Record{Backend: "codex", CWD: cwd}, nil
	})
	if err != nil || deduplicated {
		t.Fatalf("first SubmitTx = (%+v, deduplicated=%t, %v), want new record", original, deduplicated, err)
	}
	if err := os.RemoveAll(cwd); err != nil {
		t.Fatal(err)
	}

	factoryCalled := false
	replayed, deduplicated, err := store.SubmitTx(key, taskSpec, func(string) (Record, error) {
		factoryCalled = true
		if _, err := os.Stat(cwd); err != nil {
			t.Fatalf("replay tried to stat deleted cwd: %v", err)
		}
		return Record{Backend: "must-not-be-created"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !deduplicated || replayed.JobID != original.JobID {
		t.Fatalf("replay = (%+v, deduplicated=%t), want original %q and true", replayed, deduplicated, original.JobID)
	}
	if factoryCalled {
		t.Fatal("same-hash replay invoked new-record factory")
	}
}

func TestSubmitReplayMatchesOnlyCanonicalTaskSpec(t *testing.T) {
	store := newTestStore(t)
	defer closeTestStore(t, store)

	key := RequestKey{WorkspaceKey: "workspace-conflict", RequestID: "request-conflict"}
	firstTaskSpec := testTaskSpec("one")
	expectedTaskSpec := append([]byte(nil), firstTaskSpec...)
	secondTaskSpec := testTaskSpec("two")
	original, _, err := store.SubmitTx(key, firstTaskSpec, func(string) (Record, error) {
		copy(firstTaskSpec, secondTaskSpec)
		return Record{Backend: "codex", TaskSpec: testTaskSpec("factory supplied a different task")}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(original.TaskSpec), string(expectedTaskSpec); got != want {
		t.Fatalf("stored task spec = %s, want canonical submit task %s", got, want)
	}
	stored, err := store.Get(original.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(stored.TaskSpec), string(expectedTaskSpec); got != want {
		t.Fatalf("durable task spec = %s, want canonical submit task %s", got, want)
	}
	factoryCalled := false
	_, _, err = store.SubmitTx(key, secondTaskSpec, func(string) (Record, error) {
		factoryCalled = true
		return Record{Backend: "must-not-be-created"}, nil
	})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting SubmitTx error = %v, want ErrConflict", err)
	}
	var conflict *ConflictError
	if !errors.As(err, &conflict) || conflict.ExistingJobID != original.JobID {
		t.Fatalf("conflict = %+v, want existing job %q", conflict, original.JobID)
	}
	if factoryCalled {
		t.Fatal("different-hash replay invoked new-record factory")
	}
	records, err := store.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 || records[0].JobID != original.JobID {
		t.Fatalf("records after conflict = %+v, want only %q", records, original.JobID)
	}
	replayed, deduplicated, err := store.SubmitTx(key, expectedTaskSpec, func(string) (Record, error) {
		t.Fatal("matching replay invoked new-record factory")
		return Record{}, nil
	})
	if err != nil || !deduplicated || replayed.JobID != original.JobID {
		t.Fatalf("matching replay after conflict = (%+v, %t, %v), want original replay", replayed, deduplicated, err)
	}
}

func TestListPageReturnsOrderedNonOverlappingPages(t *testing.T) {
	store := newTestStore(t)
	defer closeTestStore(t, store)
	for i := range 5 {
		requestID := "page-" + strconv.Itoa(i)
		_, _, err := store.SubmitTx(RequestKey{WorkspaceKey: "workspace-page", RequestID: requestID}, testTaskSpec(requestID), func(string) (Record, error) {
			return Record{Backend: "codex"}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	want, err := store.List()
	if err != nil {
		t.Fatal(err)
	}
	after := ""
	var got []Record
	for {
		page, next, more, err := store.ListPage(2, after)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, page...)
		if !more {
			break
		}
		if next == "" || next == after {
			t.Fatalf("page cursor did not advance: after=%q next=%q", after, next)
		}
		after = next
	}
	if len(got) != len(want) {
		t.Fatalf("paged records = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].JobID != want[i].JobID {
			t.Fatalf("paged record %d = %s, want %s", i, got[i].JobID, want[i].JobID)
		}
	}
}

func TestSubmitNewRecordForcesQueuedState(t *testing.T) {
	store := newTestStore(t)
	defer closeTestStore(t, store)

	finished := time.Now().UTC()
	record, deduplicated, err := store.SubmitTx(
		RequestKey{WorkspaceKey: "workspace-queued", RequestID: "request-queued"},
		testTaskSpec("queued admission"),
		func(string) (Record, error) {
			return Record{
				Backend:    "codex",
				State:      protocol.PublicStateCompleted,
				FinishedAt: &finished,
			}, nil
		},
	)
	if err != nil {
		t.Fatalf("SubmitTx = %v", err)
	}
	if deduplicated {
		t.Fatal("SubmitTx reported a new record as deduplicated")
	}
	if record.State != protocol.PublicStateQueued {
		t.Fatalf("submitted state = %q, want %q", record.State, protocol.PublicStateQueued)
	}
	persisted, err := store.Get(record.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if persisted.State != protocol.PublicStateQueued {
		t.Fatalf("persisted state = %q, want %q", persisted.State, protocol.PublicStateQueued)
	}
}

func TestSubmitFactoryErrorLeavesJobAndBindingAbsent(t *testing.T) {
	store := newTestStore(t)
	defer closeTestStore(t, store)

	key := RequestKey{WorkspaceKey: "workspace-factory-error", RequestID: "request-factory-error"}
	factoryErr := errors.New("backend unavailable")
	var generatedID string
	record, deduplicated, err := store.SubmitTx(key, testTaskSpec("factory validation"), func(id string) (Record, error) {
		generatedID = id
		return Record{}, factoryErr
	})
	if !errors.Is(err, factoryErr) {
		t.Fatalf("SubmitTx factory error = %v, want %v", err, factoryErr)
	}
	if deduplicated {
		t.Fatal("SubmitTx factory error reported deduplicated")
	}
	if record.JobID != "" {
		t.Fatalf("SubmitTx factory error returned job %q, want zero record", record.JobID)
	}
	if generatedID == "" {
		t.Fatal("factory did not receive generated job ID")
	}
	if err := store.view(func(tx *bolt.Tx) error {
		requests, jobs, err := requiredBuckets(tx)
		if err != nil {
			return err
		}
		if jobs.Get([]byte(generatedID)) != nil {
			t.Errorf("job %q written despite factory error", generatedID)
		}
		if requests.Get(key.storageKey()) != nil {
			t.Errorf("request binding for %q written despite factory error", key.storageKey())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestGeneratedJobIDIsOpaque(t *testing.T) {
	store := newTestStore(t)
	defer closeTestStore(t, store)

	key := RequestKey{WorkspaceKey: "workspace-opaque-sentinel", RequestID: "request-opaque-sentinel"}
	record, _, err := store.SubmitTx(key, testTaskSpec("opaque task"), func(string) (Record, error) {
		return Record{Backend: "codex", CWD: "/workspace/opaque-sentinel"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := validateJobID(record.JobID); err != nil {
		t.Fatalf("job ID %q is not valid: %v", record.JobID, err)
	}
	for _, secret := range []string{key.WorkspaceKey, key.RequestID, "opaque-sentinel", "/workspace"} {
		if strings.Contains(record.JobID, secret) {
			t.Fatalf("job ID %q embeds %q", record.JobID, secret)
		}
	}
}

func TestMarkStartingTransitionsQueuedAndRefusesTerminal(t *testing.T) {
	store := newTestStore(t)
	defer closeTestStore(t, store)

	key := RequestKey{WorkspaceKey: "workspace-starting", RequestID: "request-starting"}
	taskSpec := testTaskSpec("durable starting transition")
	record, _, err := store.SubmitTx(key, taskSpec, func(string) (Record, error) {
		return Record{Backend: "codex", CWD: "/workspace/starting"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	started, err := store.MarkStarting(record.JobID)
	if err != nil {
		t.Fatalf("MarkStarting = %v", err)
	}
	if started.State != protocol.PublicStateRunning || !started.Starting || started.StartedAt == nil {
		t.Fatalf("started record = %+v, want private starting running record", started)
	}
	if started.Backend != record.Backend || started.CWD != record.CWD || string(started.TaskSpec) != string(record.TaskSpec) {
		t.Fatalf("MarkStarting changed immutable request fields: got %+v, want backend=%q cwd=%q taskSpec=%s", started, record.Backend, record.CWD, record.TaskSpec)
	}
	if _, err := store.MarkStarting(record.JobID); !errors.Is(err, ErrStarting) {
		t.Fatalf("second MarkStarting error = %v, want ErrStarting", err)
	}

	replayed, deduplicated, err := store.SubmitTx(key, taskSpec, func(string) (Record, error) {
		t.Fatal("matching replay invoked new-record factory")
		return Record{}, nil
	})
	if err != nil || !deduplicated || replayed.JobID != record.JobID {
		t.Fatalf("matching replay after MarkStarting = (%+v, %t, %v), want original replay", replayed, deduplicated, err)
	}

	if _, err := store.MarkTerminal(record.JobID, TerminalUpdate{
		State:   protocol.PublicStateCompleted,
		Cleanup: protocol.CleanupClean,
	}); err != nil {
		t.Fatalf("MarkTerminal = %v", err)
	}
	if _, err := store.MarkStarting(record.JobID); !errors.Is(err, ErrTerminal) {
		t.Fatalf("MarkStarting terminal record error = %v, want ErrTerminal", err)
	}
}

func TestRecordProcessClaimUsesSeparateTransaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}

	key := RequestKey{WorkspaceKey: "workspace-claim", RequestID: "request-claim"}
	taskSpec := testTaskSpec("separate claim transaction")
	record, _, err := store.SubmitTx(key, taskSpec, func(string) (Record, error) {
		return Record{Backend: "codex", CWD: "/workspace/claim"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.MarkStarting(record.JobID); err != nil {
		t.Fatalf("MarkStarting = %v", err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	claim := ProcessClaim{PID: 4242, PGID: 4242, StartToken: "claim-start-token", Scope: ProcessScope{BootID: "test-boot", RootDevice: "1", RootInode: "2"}}
	if runtime.GOOS == "linux" {
		claim.Scope.PIDNamespace = "pid:[42]"
	}
	if _, err := store.RecordProcessClaim(record.JobID, claim); err == nil {
		t.Fatal("RecordProcessClaim succeeded after its database was closed")
	}

	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestStore(t, reopened)
	persisted, err := reopened.Get(record.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if persisted.State != protocol.PublicStateRunning || !persisted.Starting || persisted.ProcessClaim != nil {
		t.Fatalf("record after failed claim transaction = %+v, want intact starting record", persisted)
	}
	if persisted.Backend != record.Backend || persisted.CWD != record.CWD || string(persisted.TaskSpec) != string(record.TaskSpec) {
		t.Fatalf("failed claim changed immutable request fields: got %+v, want backend=%q cwd=%q taskSpec=%s", persisted, record.Backend, record.CWD, record.TaskSpec)
	}

	claimed, err := reopened.RecordProcessClaim(record.JobID, claim)
	if err != nil {
		t.Fatalf("RecordProcessClaim = %v", err)
	}
	if claimed.State != protocol.PublicStateRunning || claimed.Starting || claimed.ProcessClaim == nil || *claimed.ProcessClaim != claim {
		t.Fatalf("claimed record = %+v, want running record with %+v", claimed, claim)
	}
	if claimed.Backend != record.Backend || claimed.CWD != record.CWD || string(claimed.TaskSpec) != string(record.TaskSpec) {
		t.Fatalf("RecordProcessClaim changed immutable request fields: got %+v, want backend=%q cwd=%q taskSpec=%s", claimed, record.Backend, record.CWD, record.TaskSpec)
	}
	replayed, deduplicated, err := reopened.SubmitTx(key, taskSpec, func(string) (Record, error) {
		t.Fatal("matching replay invoked new-record factory")
		return Record{}, nil
	})
	if err != nil || !deduplicated || replayed.JobID != record.JobID {
		t.Fatalf("matching replay after RecordProcessClaim = (%+v, %t, %v), want original replay", replayed, deduplicated, err)
	}
}

func TestReopenRecoversTerminalRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	record, _, err := store.SubmitTx(
		RequestKey{WorkspaceKey: "workspace-reopen", RequestID: "request-reopen"},
		testTaskSpec("terminal task"),
		func(string) (Record, error) { return Record{Backend: "codex"}, nil },
	)
	if err != nil {
		t.Fatal(err)
	}
	terminal, err := store.MarkTerminal(record.JobID, TerminalUpdate{
		State:       protocol.PublicStateCompleted,
		Cleanup:     protocol.CleanupUncertain,
		Diagnostics: []string{"cleanup was uncertain"},
		Contract: protocol.ContractResult{
			Evaluated:  true,
			Compliant:  true,
			Attempts:   1,
			Violations: []string{},
		},
		ResultText: "authoritative result",
	})
	if err != nil {
		t.Fatal(err)
	}
	queued, _, err := store.SubmitTx(
		RequestKey{WorkspaceKey: "workspace-reopen", RequestID: "request-queued"},
		testTaskSpec("queued task"),
		func(string) (Record, error) { return Record{Backend: "codex"}, nil },
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestStore(t, reopened)
	got, err := reopened.Get(record.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != protocol.PublicStateCompleted || got.Cleanup != protocol.CleanupUncertain || got.ResultText != terminal.ResultText || !got.Contract.Compliant {
		t.Fatalf("reopened record = %+v, want persisted terminal record %+v", got, terminal)
	}
	records, err := reopened.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 {
		t.Fatalf("reopened records = %+v, want terminal %q and queued %q", records, record.JobID, queued.JobID)
	}
}

func TestOpenTruncatedDatabaseReturnsTypedCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, 1); err != nil {
		t.Fatal(err)
	}
	_, err = Open(path)
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open(truncated) error = %v, want ErrCorrupt", err)
	}
	var corrupt *CorruptError
	if !errors.As(err, &corrupt) {
		t.Fatalf("Open(truncated) error = %T, want *CorruptError", err)
	}
}

func TestOpenHeldDatabaseReturnsTypedBusyWithinTimeout(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")
	held, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestStore(t, held)

	started := time.Now()
	second, err := Open(path)
	elapsed := time.Since(started)
	if second != nil {
		_ = second.Close()
		t.Fatal("Open succeeded while the database was already exclusively held")
	}
	if !errors.Is(err, ErrBusy) {
		t.Fatalf("Open(held) error = %v, want ErrBusy", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("Open(held) took %s, want bounded timeout", elapsed)
	}
}

func newTestStore(t *testing.T) *Store {
	t.Helper()
	store, err := Open(filepath.Join(t.TempDir(), "jobs.db"))
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func closeTestStore(t *testing.T, store *Store) {
	t.Helper()
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
}

func testTaskSpec(value string) []byte {
	return []byte(`{"prompt":` + strconv.Quote(value) + `}`)
}

func TestSequenceAssignmentAndMonotonicity(t *testing.T) {
	store := newTestStore(t)
	defer closeTestStore(t, store)

	key1 := RequestKey{WorkspaceKey: "ws-seq", RequestID: "req-1"}
	key2 := RequestKey{WorkspaceKey: "ws-seq", RequestID: "req-2"}
	rec1, _, err := store.SubmitTx(key1, testTaskSpec("one"), func(string) (Record, error) {
		return Record{Backend: "codex"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	rec2, _, err := store.SubmitTx(key2, testTaskSpec("two"), func(string) (Record, error) {
		return Record{Backend: "codex"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if rec1.Seq == 0 || rec2.Seq <= rec1.Seq {
		t.Fatalf("seqs = (%d, %d), want strictly increasing >= 1", rec1.Seq, rec2.Seq)
	}
	if rec1.TerminalSeq != 0 || rec2.TerminalSeq != 0 {
		t.Fatalf("non-terminal terminalSeqs = (%d, %d), want (0, 0)", rec1.TerminalSeq, rec2.TerminalSeq)
	}

	replayed, dedup, err := store.SubmitTx(key1, testTaskSpec("one"), func(string) (Record, error) {
		t.Fatal("replay invoked factory")
		return Record{}, nil
	})
	if err != nil || !dedup || replayed.Seq != rec1.Seq {
		t.Fatalf("replay = (%+v, dedup=%t, err=%v), want seq=%d", replayed, dedup, err, rec1.Seq)
	}

	// Terminate in reverse submission order to verify TerminalSeq is independent of Seq.
	term2, err := store.MarkTerminal(rec2.JobID, TerminalUpdate{
		State:   protocol.PublicStateCompleted,
		Cleanup: protocol.CleanupClean,
	})
	if err != nil {
		t.Fatal(err)
	}
	term1, err := store.MarkTerminal(rec1.JobID, TerminalUpdate{
		State:   protocol.PublicStateCanceled,
		Cleanup: protocol.CleanupClean,
	})
	if err != nil {
		t.Fatal(err)
	}
	if term2.Seq != rec2.Seq || term1.Seq != rec1.Seq {
		t.Fatalf("Seq changed on terminal transition: got (%d, %d), want (%d, %d)", term1.Seq, term2.Seq, rec1.Seq, rec2.Seq)
	}
	if term2.TerminalSeq == 0 || term1.TerminalSeq <= term2.TerminalSeq {
		t.Fatalf("terminalSeqs = (job2:%d, job1:%d), want strictly increasing >= 1", term2.TerminalSeq, term1.TerminalSeq)
	}

	invalid := rec1
	invalid.State = protocol.PublicStateRunning
	invalid.TerminalSeq = 1
	if err := validateRecord(invalid); !errors.Is(err, ErrInvalid) {
		t.Fatalf("validateRecord(non-terminal with terminalSeq) = %v, want ErrInvalid", err)
	}
}

func TestOpenBackfillsLegacyRecordSequences(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}

	t0 := time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC)
	submitAt := func(reqID string) Record {
		rec, _, err := store.SubmitTx(
			RequestKey{WorkspaceKey: "ws-legacy", RequestID: reqID},
			testTaskSpec(reqID),
			func(string) (Record, error) { return Record{Backend: "codex"}, nil },
		)
		if err != nil {
			t.Fatal(err)
		}
		return rec
	}
	recOldTerm := submitAt("req-old-term")
	recNewTerm := submitAt("req-new-term")
	recQueued := submitAt("req-queued")
	recExisting := submitAt("req-existing")

	if _, err := store.MarkTerminal(recOldTerm.JobID, TerminalUpdate{
		State:      protocol.PublicStateCompleted,
		Cleanup:    protocol.CleanupClean,
		FinishedAt: t0.Add(1 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.MarkTerminal(recNewTerm.JobID, TerminalUpdate{
		State:      protocol.PublicStateCompleted,
		Cleanup:    protocol.CleanupClean,
		FinishedAt: t0.Add(2 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a pre-upgrade store where legacy records have zero sequences and
	// bucket sequences lag behind an existing seeded record.
	db, err := bolt.Open(path, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		requests := tx.Bucket(bucketRequests)
		jobs := tx.Bucket(bucketJobs)
		if err := requests.SetSequence(0); err != nil {
			return err
		}
		if err := jobs.SetSequence(0); err != nil {
			return err
		}
		rewrite := func(id string, mutate func(*Record)) error {
			var rec Record
			if err := json.Unmarshal(jobs.Get([]byte(id)), &rec); err != nil {
				return err
			}
			mutate(&rec)
			raw, err := json.Marshal(rec)
			if err != nil {
				return err
			}
			return jobs.Put([]byte(id), raw)
		}
		if err := rewrite(recOldTerm.JobID, func(r *Record) {
			r.CreatedAt = t0.Add(2 * time.Second)
			r.Seq = 0
			r.TerminalSeq = 0
		}); err != nil {
			return err
		}
		if err := rewrite(recNewTerm.JobID, func(r *Record) {
			r.CreatedAt = t0.Add(1 * time.Second)
			r.Seq = 0
			r.TerminalSeq = 0
		}); err != nil {
			return err
		}
		if err := rewrite(recQueued.JobID, func(r *Record) {
			r.CreatedAt = t0.Add(3 * time.Second)
			r.Seq = 0
			r.TerminalSeq = 0
		}); err != nil {
			return err
		}
		return rewrite(recExisting.JobID, func(r *Record) {
			r.CreatedAt = t0
			r.Seq = 10
			r.TerminalSeq = 0
		})
	})
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestStore(t, reopened)

	gotExisting, err := reopened.Get(recExisting.JobID)
	if err != nil {
		t.Fatal(err)
	}
	gotNewTerm, err := reopened.Get(recNewTerm.JobID)
	if err != nil {
		t.Fatal(err)
	}
	gotOldTerm, err := reopened.Get(recOldTerm.JobID)
	if err != nil {
		t.Fatal(err)
	}
	gotQueued, err := reopened.Get(recQueued.JobID)
	if err != nil {
		t.Fatal(err)
	}

	if gotExisting.Seq != 10 {
		t.Fatalf("existing seq = %d, want 10", gotExisting.Seq)
	}
	// Backfilled Seq follows CreatedAt ascending above maxSeq (10): recNewTerm (t0+1s)=11, recOldTerm (t0+2s)=12, recQueued (t0+3s)=13.
	if gotNewTerm.Seq != 11 || gotOldTerm.Seq != 12 || gotQueued.Seq != 13 {
		t.Fatalf("backfilled seqs = (newTerm:%d, oldTerm:%d, queued:%d), want (11, 12, 13)", gotNewTerm.Seq, gotOldTerm.Seq, gotQueued.Seq)
	}
	// Backfilled TerminalSeq follows FinishedAt ascending: recOldTerm (t0+1m)=1, recNewTerm (t0+2m)=2, queued=0.
	if gotOldTerm.TerminalSeq != 1 || gotNewTerm.TerminalSeq != 2 || gotQueued.TerminalSeq != 0 {
		t.Fatalf("backfilled terminalSeqs = (oldTerm:%d, newTerm:%d, queued:%d), want (1, 2, 0)", gotOldTerm.TerminalSeq, gotNewTerm.TerminalSeq, gotQueued.TerminalSeq)
	}

	// New operations continue strictly above backfilled sequences.
	fresh, _, err := reopened.SubmitTx(
		RequestKey{WorkspaceKey: "ws-legacy", RequestID: "req-after"},
		testTaskSpec("after"),
		func(string) (Record, error) { return Record{Backend: "codex"}, nil },
	)
	if err != nil {
		t.Fatal(err)
	}
	if fresh.Seq != 14 {
		t.Fatalf("fresh seq = %d, want 14", fresh.Seq)
	}
	freshTerm, err := reopened.MarkTerminal(fresh.JobID, TerminalUpdate{
		State:   protocol.PublicStateCompleted,
		Cleanup: protocol.CleanupClean,
	})
	if err != nil {
		t.Fatal(err)
	}
	if freshTerm.TerminalSeq != 3 {
		t.Fatalf("fresh terminalSeq = %d, want 3", freshTerm.TerminalSeq)
	}
}

func TestSnapshotReadConsistency(t *testing.T) {
	store := newTestStore(t)
	defer closeTestStore(t, store)

	rec1, _, err := store.SubmitTx(RequestKey{WorkspaceKey: "ws-snap", RequestID: "r1"}, testTaskSpec("1"), func(string) (Record, error) {
		return Record{Backend: "codex"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	rec2, _, err := store.SubmitTx(RequestKey{WorkspaceKey: "ws-snap", RequestID: "r2"}, testTaskSpec("2"), func(string) (Record, error) {
		return Record{Backend: "codex"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	term1, err := store.MarkTerminal(rec1.JobID, TerminalUpdate{
		State:   protocol.PublicStateCompleted,
		Cleanup: protocol.CleanupClean,
	})
	if err != nil {
		t.Fatal(err)
	}

	listRecords, listWatermark, err := store.ListSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(listRecords) != 2 || listWatermark != term1.TerminalSeq {
		t.Fatalf("ListSnapshot = (%d records, watermark=%d), want (2, %d)", len(listRecords), listWatermark, term1.TerminalSeq)
	}

	manyRecords, manyWatermark, missingID, err := store.GetManySnapshot([]string{rec2.JobID, rec1.JobID, rec2.JobID})
	if err != nil || missingID != "" {
		t.Fatalf("GetManySnapshot = (missing=%q, err=%v)", missingID, err)
	}
	if len(manyRecords) != 2 || manyRecords[0].JobID != rec2.JobID || manyRecords[1].JobID != rec1.JobID || manyWatermark != term1.TerminalSeq {
		t.Fatalf("GetManySnapshot = (%+v, watermark=%d), want [%s, %s] with watermark %d", manyRecords, manyWatermark, rec2.JobID, rec1.JobID, term1.TerminalSeq)
	}

	_, _, missingID, err = store.GetManySnapshot([]string{rec1.JobID, "job-absent"})
	if !errors.Is(err, ErrNotFound) || missingID != "job-absent" {
		t.Fatalf("GetManySnapshot(missing) = (missing=%q, err=%v), want (job-absent, ErrNotFound)", missingID, err)
	}

	term2, err := store.MarkTerminal(rec2.JobID, TerminalUpdate{
		State:        protocol.PublicStateFailed,
		Cleanup:      protocol.CleanupClean,
		FailureClass: protocol.FailureClassBackendError,
	})
	if err != nil {
		t.Fatal(err)
	}
	if term2.TerminalSeq <= listWatermark {
		t.Fatalf("subsequent TerminalSeq = %d, want > snapshot watermark %d", term2.TerminalSeq, listWatermark)
	}
}
