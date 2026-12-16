---
name: agentbus
description: Submit, observe, steer, and manage asynchronous backend CLI jobs with Agentbus.
---

# agentbus

Agentbus submits, observes, steers, and manages asynchronous backend CLI jobs. Use `agentbus submit` to submit work, and `agentbus` subcommands for wait, status, result, transcript, cancel, steer, and session disposal. Save the JSON admission receipt with the result.

## Submit work

```sh
RECEIPT=$(agentbus submit --backend <name> --cwd <absolute-workspace> \
  --intent inspect --timeout 15m --tag run=x \
  --prompt-file /path/to/prompt.txt --request-id <stable-request-id>)

printf '%s' "$PROMPT" | agentbus submit --backend <name> --cwd <absolute-workspace> \
  --intent edit --timeout 15m --tag run=x \
  --prompt-file - --request-id <stable-request-id>
```

Prefer writing multi-line or structured prompts to a file with a file-writing tool and passing `--prompt-file <path>`. This avoids shell quoting hazards, command-length limits, and heredoc redirections; use `--prompt-file -` only when piping stdin intentionally. `agentbus submit` validates flags, prompt bytes, `--schema-file` JSON, and the 4 MiB JSON-RPC frame limit before connecting to or autostarting the daemon. It always writes one JSON receipt line to stdout (`--json` is accepted as a no-op) and diagnostics (including any queued-position notice) to stderr. Every failure after `requestId` is resolved prints `requestId=<id>` on stderr (plus `relatedJobId=<id>` when an RPC error references an existing or resume-target job, or `jobId=<id>` if receipt output fails after admission). For DCG-safe receipt capture, avoid shell output redirection such as `> receipt.json` that DCG may block: capture stdout in a variable (`RECEIPT=$(agentbus submit ...)`) or read it directly and save it with a file-writing tool. When stdout, stderr, and exit status must be written to disk beneath configured roots without shell redirection, use the `dcg-safe` capture workflow (never to bypass a DCG denial of the underlying command).

`--workspace-key <key>` is an optional logical workspace override. When omitted, `agentbus submit` derives `agentbus-v1-<sha256>` deterministically from the canonical `--cwd` path.

Lineage is captured automatically when omitted: `parentJobId` defaults to `$AGENTBUS_JOB_ID`, and `origin` (`{harness, sessionId}`) inherits from `$AGENTBUS_ORIGIN_HARNESS` + `$AGENTBUS_ORIGIN_SESSION_ID`, then checks calling harness env vars (`CLAUDE_CODE_SESSION_ID` -> `claude-code`, `CODEX_THREAD_ID` -> `codex`, `ANTIGRAVITY_ROOT_CONVERSATION_ID` or `ANTIGRAVITY_CONVERSATION_ID` -> `agy`), and finally falls back to walking ancestor PIDs (depth 8) for `$HOME/.claude/sessions/<pid>.json`. Use `--parent-job <job-id>`, `--origin-harness <name>`, and `--origin-session <id>` (the two origin flags must be passed together) to override auto-detection. Submit receipts include optional `parentJobId`, `rootJobId`, and `origin`.

Choose `--intent inspect` for investigation or `--intent edit` for requested changes; inspect is the default. Both use host execution. Inspect is a prompt contract, not a filesystem, network, credential, or tool boundary: ordinary builds, tests, caches, temporary files, and local services may write. After either intent, inspect repository status/diff and relevant observable side effects; lack of transcript file-change events does not prove no changes. Preserve unrelated user work. Allocate separate mutable workspaces for concurrent edits that could conflict.

Choose actual supported provider model and effort IDs deliberately for the task's complexity and duration. Do not guess a model catalogue or add an automatic router. Receipt `modelRequested` and `effortRequested` describe submitted values; status separately reports requested, starting-time selected, and provider-reported values.
`agentbus backends --json` returns `{daemonRelease, daemonExecutable, protocolVersion, backends}`, where each entry reports `backend`, `executablePath`, and `version` (plus `error` on probe failure, and `defaultModel`/`defaultEffort` only when configured on the daemon; otherwise omitted). It does not list available provider models or efforts.

Omitting `--timeout` uses the two-hour execution default. Explicit `--timeout 0` or `--timeout 0s` means unlimited; positive durations require units, whole milliseconds, and at most four hours. Queue time is separate; initialization and correction consume the same execution budget. At 90% of a finite budget Agentbus attempts one best-effort deadline notice during an eligible initial turn, including fixed-input (`--no-steer`) tasks; after late initialization it attempts the notice as soon as control is accepted if time remains. The notice reports the remaining time and asks the worker to finish, without changing the deadline. Unlimited jobs and correction or retired turns receive no notice. Because `agentbus result` returns only the worker's final assistant message, instruct workers to put their complete final report in their final message (or write large evidence to an explicit permitted artifact path and cite it in the final message). Do not use `transcript --last 1` as a full-report API.

Tasks submitted through `agentbus submit` are steerable unless `--no-steer` is set; caller steering is accepted only during an eligible initial turn. Fixed-input tasks (`--no-steer`) reject caller steering with `not_steerable` in every job state, including after completion. The daemon reserves the message ID `agentbus-deadline-warning`. New instructions for a fixed-input task require a new submission; never retry with fresh message IDs to bypass fixed-input rejection. Steering receipts say `admitted`, `delivered`, `rejected`, or `unknown`; admission does not confirm provider delivery.

`--retain-session` requests continuation; `--resume <job-id>` creates a new job and fresh deadline in an eligible conversation. A completed target must have requested retention; a failed, canceled, or unknown target can be eligible without it once the whole conversation is inactive and cleanup is proven. Each resume needs a recorded provider identity and an available conversation. Retain each continuation that needs a follow-up after success. Use `agentbus session discard <job-id>` for inactive owned Codex conversations when continuation is no longer needed. Disposal permanently revokes resume eligibility across the whole conversation, including retained descendants, while preserving jobs and results.

For replay, reuse the same explicit `--request-id`, logical workspace (`--cwd` or explicit `--workspace-key`), and immutable task specification after an ambiguous submission. A matching replay returns the existing job and `deduplicated: true`. Agentbus never silently retries. A generated request ID may be lost if a process is killed before the receipt or error is visible; use a caller-owned ID when replay matters.

`agentbus submit` exit codes: `0` job admitted (new or deduplicated), `1` input/content error, unknown backend, connection/transport error, RPC error (`invalid_task_spec` including request conflicts and missing or ineligible `--resume` targets, `backend_unavailable`, `daemon_draining`), or receipt write error, `2` invalid CLI usage or flags, `11` daemon startup failure, `19` `queue_full`. Exit `10` (`unknown_job`) applies only to job read/control commands (`status`, `result`, `transcript`, `cancel`, `wait`, `steer`, `session discard`), not to `agentbus submit --resume`.

## Observe and control

```sh
agentbus wait [<job-id>...] [--workspace-key k] [--tag k=v]... [--cursor t] [--ignore-finished] [--timeout 3m] [--quiet-after 3m] [--queued-after 5m] [--first-check-after 0s] [--json]
agentbus wait --tag run=x --timeout 3m
agentbus wait --tag run=x --cursor "$CURSOR" --timeout 3m
agentbus status "$JOB_ID" --json
agentbus status "$JOB_ID" --tree
agentbus status --workspace-key "$WORKSPACE_KEY" --json
agentbus status --tag run=x --json
agentbus status --root-job "$ROOT_JOB_ID" --tree
agentbus status --parent-job "$PARENT_JOB_ID" --json
agentbus status --origin-session "$SESSION_ID" --tree
agentbus transcript "$JOB_ID" --kind message --last 10 --json
agentbus result "$JOB_ID" --wait --wait-timeout 2h
agentbus result "$JOB_ID" --json
agentbus cancel "$JOB_ID" --json
printf '%s' "$FOLLOWUP" | agentbus steer "$JOB_ID" --request-id "$MESSAGE_ID" --message-file -
agentbus session discard "$JOB_ID" --json
```

Use `agentbus wait` (requires Agentbus 0.20 or later; on older daemons, poll `agentbus status --tag run=<x> --json` instead) to watch one or more positional job IDs or jobs selected by `--workspace-key` and repeatable `--tag k=v` filters; positional job IDs cannot be combined with `--workspace-key` or `--tag`. It exits 0 both when events arrive and when `--timeout` elapses with `no event`. Each call prints `cursor=<t>` (or includes the cursor in `--json`); pass that value back with `--cursor <t>` on the next call so you resume without missing or replaying prior events. `--ignore-finished` skips jobs that are already terminal, is only for the first call, and cannot be combined with `--cursor`. `--timeout` (default `3m`), `--quiet-after` (default `3m`), `--queued-after` (default `5m`), and `--first-check-after` (default `0s`) tune the wait window and event thresholds.

Job IDs are positional and options may follow them. `status` has two distinct shapes:
- List mode (`agentbus status` without a job ID, optionally filtered by `--workspace-key`, `--tag`, `--state`, `--parent-job`, `--root-job`, `--origin-session`, and paginated with `--limit`/`--before`/`--all`) returns compact summaries (`jobs`, plus `truncated` and `nextCursor`): `jobId`, `backend`, `state`, `cleanup`, `createdAt`, `queuedAt`, `updatedAt`, plus optional `tags`, `modelReported`, `effortReported`, `failureClass`, `contract` (`evaluated`, `compliant`), `parentJobId`, `rootJobId`, `origin`, `providerSessionId`, `providerSessionDir`, and (only while this daemon has an active execution) `itemCount`, `lastItemAt`, `lastActivityAt`, and `liveness` (`alive`, `gone`, `unknown`). Watch `lastActivityAt` for stalls. List mode omits `workspaceKey`, `requestId`, `intent`, `inputMode`, `startedAt`, `finishedAt`, `timeout`, `deadline`, `remainingMs`, `queue`, `modelRequested`, `effortRequested`, `selection`, `resumable`, `sessionDiscardedAt`, `cancellationReason`, `result`, detailed `failure`, `diagnostics`, `logPaths`, and `steers`. Pass `--tree` to render an ASCII lineage forest (omitting the 50-job default limit unless `--limit` is passed; `--tree --json` emits the `JobListResult`).
- Single-job mode (`agentbus status <job-id> [--json]`) returns the full `job.get` record (`--json` is identical to `agentbus result <job-id> --json`; plain output omits result text and prints `parentJobId`, `rootJobId`, `origin`, `providerSessionId`, and `providerSessionDir` when present), including all of those detailed fields, but does not include the live list-only activity/liveness fields (`updatedAt`, `itemCount`, `lastItemAt`, `lastActivityAt`, `liveness`). Use list mode or `agentbus transcript <job-id>` for `liveness` and active progress. Passing `--tree` with a positional `<job-id>` resolves `rootJobId` (falling back to `jobId`) and renders the full unbounded tree for that root (`--tree --json` emits the `JobListResult`).
- For lock-free external inspection without opening `jobs.db`, the daemon appends mode `0600` JSON lines for `started` and `terminal` job events (IDs, timestamps, lineage, and provider session locators; no prompts or results) to `<stateRoot>/lineage.jsonl`, which `agentbus prune` preserves.

`agentbus result <job-id>` emits only the job's final assistant message (the authoritative result artifact), not earlier messages, tool outputs, or logs; use `agentbus transcript <job-id>` to inspect intermediate activity. To read or archive result bytes without shell redirection, use `result.resultPath` from `agentbus result "$JOB_ID" --json` or a DCG-safe capture workflow. Successful status and transcript reads exit zero for any stored state; gaps, truncation, or pruning remain visible. Result is outcome-bearing: 0 completed, 2 queued/running, 3 schema noncompliant, 4 failed, 5 timeout, 6 interrupted, 7 canceled, 10 unknown job, 14 unknown outcome, 15 unavailable/corrupt result, and 16 observation timeout. `--wait-timeout` requires `--wait`; it is an observation limit (default 30 minutes), not the execution deadline, and expiry neither cancels nor extends the job. Steering exits 17 for rejected and 18 for unknown.

On `failure.class = backend_error`, inspect single-job `agentbus status "$JOB_ID" --json` and read the captured stdout log at `logPaths.stdout` (as well as `logPaths.stderr` if needed, checking `stdoutTruncated`, `stderrTruncated`, and `logsPruned`). Backend CLIs often emit the actual structured error payload on stdout rather than stderr, so `failure.reason` alone may not show the underlying failure.

Recovering unknown jobs:
- `state=unknown` (result exit 14, such as a job that was running across a daemon restart) has no authoritative result and is never relaunched automatically. Inspect single-job `agentbus status "$JOB_ID" --json`, `agentbus transcript "$JOB_ID"`, `logPaths.stdout`/`stderr`, and the workspace (`git status`/`git diff` and observable side effects) to see what ran. Check `cleanup` and `resumable`: an `unknown` job does not need `--retain-session` to resume once the conversation is inactive and `cleanup=clean`, provided a provider session ID was recorded. After verifying workspace and cleanup state, either resume with `agentbus submit --resume "$JOB_ID"` or submit a new task with a fresh `--request-id` (replaying the original `--request-id` returns the existing `unknown` job with `deduplicated: true`).
- `unknown_job` (exit 10 on read/control commands such as `status`, `result`, `transcript`, `cancel`, `wait`, `steer`, and `session discard`) usually indicates a different `AGENTBUS_STATE_ROOT` or a submission that never reached the store. Verify `AGENTBUS_STATE_ROOT` and `agentbus status`, or replay with the original caller-owned `--request-id` if admission was ambiguous. Note that a missing or ineligible `--resume` target on `agentbus submit` exits 1 (`invalid_task_spec`), not 10.

The `job.cancel` RPC itself does not re-observe or clear `cleanup=uncertain` on a terminal job, so on daemons older than Agentbus 0.20 `agentbus cancel <job-id>` leaves `cleanup=uncertain` unchanged; on Agentbus 0.20 and later, the `agentbus cancel` CLI calls `job.get` after `job.cancel`, which does re-observe cleanup. Daemon startup reconciliation, resume admission (`agentbus submit --resume`), `agentbus session discard`, and (in Agentbus 0.20 and later; older daemons do not) `job.get` (used by single-job `agentbus status <job-id>`, `agentbus result <job-id>`, and the follow-up read in `agentbus cancel <job-id>`) recheck whether a recorded process group has exited in its original scope (establishing `cleanup=clean` without signaling it).

Set `AGENTBUS_NO_AUTOSTART=1` during stopped-state tests and scratch-root inspection. Empty or `0` enables autostart; other nonempty values fail configuration validation. `AGENTBUS_STATE_ROOT` selects the exact root, and a scratch root alone does not disable autostart. Agentbus defaults to `$XDG_STATE_HOME/agentbus/v2` or `~/.local/state/agentbus/v2`. Changing a client's environment does not reconfigure a daemon already running. A `daemon_draining` response does not authorize autostart or replaying a submission.

## Evidence and coordinated work

- For parallel implementation units, name the unit responsible for every requirement and a single owner for shared enums, exit codes, API fields, and cross-unit cleanup. Resolve duplicate implementations explicitly before integration.
- Record every validation command, exit status, and tests that actually ran. A focused filter matching no tests is no evidence; an unsupported worker claim that tests passed remains unverified. Inspect a check's actual conclusion and available execution/test reports. Missing step or runner metadata alone proves neither success nor a specific failure, cancellation, or capacity problem.
- Rerun relevant integrated gates after clean merges and after conflict resolution. Run memory-intensive race suites sequentially on constrained hosts. Use the repository's declared package manager and toolchain; deleting dependency directories or changing package managers requires task authorization.
- For Bash pipelines where failure propagation matters use `bash -o pipefail -c` and inspect individual pipeline statuses where needed. Do not rely on another shell's splitting rules or assume Bash `PIPESTATUS` exists there.
