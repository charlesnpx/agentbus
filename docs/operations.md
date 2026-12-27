# Agentbus operations

This runbook covers Agentbus 0.21.0 (protocol 4 and store format 2, introduced
in 0.18.0) on macOS and Linux. Stop the previous daemon and select a fresh
state root before upgrading;
there is no migration or import of old jobs, bindings, results, or sessions.
The default root is `$XDG_STATE_HOME/agentbus/v2`, or
`~/.local/state/agentbus/v2` when XDG_STATE_HOME is unset. An explicit
`AGENTBUS_STATE_ROOT` selects the exact root.
The new default root is nested under the previous default `agentbus` root.
Follow the [fresh deployment guide](deployment-0.18.md) before archiving or
removing older state; deleting the parent after v2 is created deletes v2 too.

The root contains the owner-only token, socket, `jobs.db`, `lineage.jsonl`,
diagnostic logs, results under `artifacts`, and Codex homes under
`sessions/codex/<root-job-id>`.
The bbolt store has meta, requests, and jobs buckets. Its immutable `ownerRoot`
records the canonical root path. A copied or moved database, unsupported or
corrupt format, missing ownership metadata, or missing database alongside owned
data stops startup without rebinding or deleting the data. Do not hand-edit a
live store; inspect a stopped copy with offline tooling.

`<stateRoot>/lineage.jsonl` (mode `0600`) is a lock-free append-only JSONL log
of `started` and `terminal` job events written by the daemon. Each line records
event type, timestamp, `jobId`, `backend`, `state`, `cwd`, job timestamps,
lineage (`parentJobId`, `rootJobId`, `origin`), and provider session locators
(`providerSessionId`, `providerSessionDir`) without prompts or result bodies.
External observers can tail or scan `lineage.jsonl` without opening `jobs.db`,
and `agentbus prune` preserves it.

Agentbus unsets caller harness and Agentbus lineage environment variables at
daemon startup (`CLAUDE_CODE_SESSION_ID`, `CODEX_THREAD_ID`,
`ANTIGRAVITY_CONVERSATION_ID`, `ANTIGRAVITY_ROOT_CONVERSATION_ID`,
`ANTIGRAVITY_TRAJECTORY_ID`, `AGENTBUS_JOB_ID`, `AGENTBUS_PARENT_JOB_ID`,
`AGENTBUS_ORIGIN_HARNESS`, `AGENTBUS_ORIGIN_SESSION_ID`) so a daemon started
from an agent session does not leak the starter's identity into unrelated
workers. Each worker then receives its own `AGENTBUS_JOB_ID` (plus
`AGENTBUS_PARENT_JOB_ID` and `AGENTBUS_ORIGIN_HARNESS`/`AGENTBUS_ORIGIN_SESSION_ID`
when present) through `EnvOverlay`. Agentbus inherits ordinary environment
settings and does not create job-private build caches or temporary trees. It
uses the caller's selected workspace.
Codex homes are private conversation state. When present in the daemon's
`CODEX_HOME` or `~/.codex`, `auth.json` is symlinked and `config.toml` is
copied as a `0600` regular file with top-level `model`, `model_provider`, and
`model_reasoning_effort` stripped so operator defaults do not override per-job
selection while keeping comments, other top-level settings, and table sections.
On clean finalization (for both initial and resumed Codex jobs), Agentbus
removes transient bloat (`plugins`, `cache`, `tmp`, `logs_2.sqlite`,
`logs_2.sqlite-wal`, `logs_2.sqlite-shm`) from retained homes while preserving
resume state (`auth.json`, `config.toml`, `sessions/`, `state_*.sqlite`,
`thread_history_*.sqlite`).

Automatic pruning runs once after readiness and every 24 hours by default.
`serve --prune-interval 0` disables both automatic passes. The `agentbus prune`
command previews eligible cleanup, and `--apply` removes:

- expired diagnostic logs and transcripts (`log`, `transcript`),
- transient Codex cache entries (`plugins`, `cache`, `tmp`, `logs_2.sqlite`,
  `logs_2.sqlite-wal`, `logs_2.sqlite-shm`) inside inactive clean Codex homes
  regardless of age (`codex_cache`), and
- unretained, sessionless, discarded, or orphaned clean Codex session homes
  past their retention age (`codex_session`).

Job records, request bindings, `lineage.jsonl`, authoritative results, active or
cleanup-uncertain homes, and retained non-discarded conversation homes are
preserved. Completed-job diagnostics expire after seven days and failed,
canceled, or unknown-job diagnostics after 30 days by default. Retained sessions
and uncertain process cleanup do not protect diagnostics after local writers
have retired. Prune marks logs unavailable before unlinking, and a later pass
retries any incomplete removal.

To reclaim an inactive owned Codex conversation, run
`agentbus session discard <job-id>`. It durably revokes continuation for the entire lineage before
removing the root home. Active or cleanup-uncertain lineages are refused. Before
refusing for uncertain cleanup, the daemon rechecks whether the recorded process
group is absent in its original process scope.
Repeated calls can retry a failed removal; job history, results, and observed
provider IDs remain. Retained provider data has no automatic expiry.

## Starting and selecting backends

Use agentbus serve to start a background daemon. Use agentbus serve --foreground
when a supervisor owns the process. Both forms accept `--max-jobs`,
`--max-jobs-per-backend`, and `--max-queued`. The defaults are 48 total jobs and
64 waiting jobs. The per-backend limit defaults to the total limit. These are starting values, not
measured optima. Each value must be a positive integer; zero does not mean
unlimited. The values apply when a daemon starts and do not reconfigure an
already serving daemon.

Jobs beyond the execution limits remain queued and start in FIFO order within
their backend when a slot opens. A queued job for a saturated backend does not
block a later job for another backend with a free slot. The queue bound counts
waiting jobs; a matching deduplicated submission does not consume another
entry. When the bound is reached, a new job.submit returns the typed
`queue_full` error and CLI exit code 19. A queued cancellation removes the job
before it can start a provider. Job lookup, listing, transcript, and queued
cancellation remain available while all execution slots are occupied.
For a queued job still in the daemon's in-memory queue, `job.submit` and
`status <job-id>` report its one-based position among jobs for the same
backend, along with occupied backend and total slots and their limits. Human
status prints a line such as `queue: position 3 for backend claude (12/12
running for claude; 12/12 total)`. The projection disappears when the job
starts or is no longer in the daemon's queue.

The timeout is execution time: it begins when the daemon reserves a slot, not
when job.submit is accepted. `queuedAt` records queue entry and `startedAt`
records the start transition, so status shows both the waiting age and whether
the job is queued or running. Both intents default to two hours; explicit zero
means no deadline, and positive values are limited to four hours. Fixed and
steerable jobs with a finite effective timeout and backend steering support may
receive one best-effort warning at 90%, measured from slot acquisition. The warning uses the reserved message ID
`agentbus-deadline-warning` and is visible in the job's steer records.

There is no standalone setup command. Admission checks only that the requested
backend name is registered in the daemon's backend map; it does not probe the
executable. `agentbus backends` explicitly inspects executable paths and
versions. A registered backend that cannot run fails when the daemon starts its
session, with the applicable failure class. A hello response describes
configured backends; it does not establish that a backend can start a session.

Submitting work uses `agentbus submit` (or a Go caller using
`client.JobSubmit`), which prepares compound identity (`workspaceKey`
defaulting to `agentbus-v1-<sha256>` of canonical `--cwd`, plus an explicit or
generated `requestId`), validates the prompt, schema, and 4 MiB request frame
before connecting, sends `job.submit`, and writes one JSON receipt line to
stdout (`--json` is a no-op). `agentbus task` is a deprecated alias forwarding
to `agentbus submit` with a stderr deprecation notice on execution.

## Restart and recovery

Startup opens the job store and reconciles it before the socket becomes ready.
Recovered work is never launched again:

- A recovered queued job becomes failed with failure class internal.
- A recovered running job becomes unknown.
- A terminal outcome and result are preserved; cleanup evidence can improve.

For a recovered process claim, the daemon checks boot ID, state-root device
and inode, and Linux PID namespace before inspecting a recorded process group.
An absent group in that matching scope establishes clean cleanup even if its
leader has exited. A group that remains requires the exact live PID, start
token, and process group before signaling; these checks repeat before escalation.
Different or unreadable scopes remain uncertain. Startup, `job.get` (and so
`agentbus status <job-id>`, `agentbus result`, and `agentbus cancel`, which
read the full record via `job.get`), resume admission, and session disposal can
recheck terminal uncertainty as a group exits; this never signals a process or
changes the execution outcome, result, or request identity.

Replacing the Agentbus binary makes a stale daemon finish accepted work and
exit after active work and admission handling settle; installs do not signal it.
The next ordinary client can start its selected executable. Set
`AGENTBUS_NO_AUTOSTART=1` to prevent client autostart, including reconnects;
empty or `0` enables it. An explicit `serve` is unaffected. During drain the
endpoint returns `daemon_draining` until admitted store users retire and the
store closes, then the listener and owned socket retire. A manual SIGTERM initiates shutdown
and then cancels the service context; any jobs still running at cancellation
are interrupted and recorded as failed with
`cancellationReason: daemon_shutdown`.

## Capture and storage failures

Raw stdout and stderr logs are optional diagnostics. If a raw-log sink fails,
Agentbus stops writing that log and keeps draining provider output. `job.get`
includes a bounded `diagnostics` entry with the captured byte count and sink
error; `agentbus transcript` includes the warning and reports `gap: true`.
The missing raw-log suffix cannot be reconstructed.

During `job.submit`, Agentbus enforces a 64 MiB free-space admission floor on
the state-root filesystem: new submissions below 64 MiB are rejected with
`backend_unavailable` while exact idempotent replays of already-admitted
requests still return their original job. Before a job launches, Agentbus also
checks available space on the state-root filesystem; below 256 MiB it records a
low-space diagnostic and still attempts the job because this estimate cannot
predict the job's exact storage needs.
There is no automatic cleanup on a write failure. If Agentbus cannot persist a
final result artifact or its completed job record, the job is failed with
failure class `storage` and the operating-system error. It does not publish an
authoritative result; any captured transcript and known backend session remain
available when their writes succeeded.

## Reading jobs and results

agentbus status lists compact job summaries. With a job ID, its human-readable
projection omits result text, while `--json` emits the full job.get record.
That JSON is byte-identical to `agentbus result --json` and deliberately
includes inline result text when the record has it.

The full record contains the task intent and, after the starting transition,
an immutable `selection` of model and effort. Requested, selected, and reported
values have distinct meanings; provider observations may be absent.

agentbus result <job-id> reads the same full record. For a completed job it
writes the authoritative result to standard output. It writes failure detail or
the absence of a result to standard error for other states. When it must read a
result artifact, it verifies both its byte count and recorded digest.

agentbus cancel <job-id> sends job.cancel, then reads the full record to
choose the appropriate exit status.

## Exit codes

Successful status and transcript reads exit zero regardless of stored state.
Result and cancellation status is computed from state, failure class, and
schema compliance:

| Code | Condition |
| --- | --- |
| 0 | completed and no evaluated noncompliant schema verdict |
| 2 | queued, running, or CLI usage error |
| 3 | completed with an evaluated noncompliant schema verdict |
| 4 | failed other than timeout or interrupted, including an empty failure class |
| 5 | failed with timeout |
| 6 | failed with interrupted |
| 7 | canceled |
| 10 | unknown job id |
| 11 | daemon startup failure |
| 13 | shutdown deadline exceeded |
| 14 | unknown |
| 15 | completed but the authoritative result artifact is missing, unreadable, or disagrees with its recorded digest |
| 19 | submission rejected because the daemon's waiting queue is full |

Code 16 is observation timeout; 17 and 18 are rejected and unknown steering
receipts. Codes 8, 9, and 12 are not assigned. Exit code 10 (`unknown_job`)
applies to job read and control commands (`status`, `result`, `transcript`,
`cancel`, `wait`, `steer`, `session discard`); a missing or ineligible
`--resume` target on `agentbus submit` returns `invalid_task_spec` and exits 1.

`agentbus steer` exits 17 for a rejected receipt and 18 for an unknown-delivery receipt.

## Store failures

The daemon opens an existing database through a fault-isolated preflight before
binding its socket. A corrupt, truncated, incompatible, or busy database stops
startup rather than being repaired in place. Preserve the root for diagnosis;
use a fresh root rather than creating a replacement database alongside owned
data. Follow the [deployment guide](deployment-0.18.md) for any separately
authorized archival or removal of earlier state.

Autostart errors distinguish a busy bbolt store, an incompatible or corrupt
store, a process that exited before readiness, and a readiness timeout. The
error names the startup phase and the `startup-diagnostic.log` path in the
state root. It also includes the bounded stderr tail when available.
If the daemon process cannot be started, the error uses code
`process_start_failed` and phase `launching daemon process`.

## Footprint and residual risks

If the daemon dies mid-run, a provider process can remain orphaned. Recovery
marks recovered running work unknown and never relaunches it; the reaper signals
a recorded process group only when its boot, root and applicable PID-namespace
scope and exact live process identity match. This is the deliberate trade-off
for preventing duplicate work.

Authoritative result artifacts and retained non-discarded conversation homes
remain until deliberately discarded; pruning reclaims expired diagnostics,
transient Codex home caches, and aged unretained, discarded, or orphaned Codex
homes, not general host build or tool caches.

Downstream pins are recorded in each consumer's own go.mod and are not restated
here, because a version written into this runbook goes stale without warning.

Admission validates only backend registration. An unusable backend binary is
therefore discovered when a job runs, not when it is submitted.
