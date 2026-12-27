# agentbus

Agentbus is a local generic job service for backend CLIs. It stores identified
jobs, supervises their process groups, and exposes a small JSON-RPC interface.

## Depends on / Depended on by

Agentbus depends on nothing in the delegate/convo-relay/witness set.

`delegate` is deprecated; generic task submission and the operator/agent skill
now live directly in Agentbus (starting in 0.21.0).

`convo-relay` embeds `github.com/charlesnpx/agentbus/engine` and its adapters;
changes to those packages or their APIs can break its build.

Version 0.21.0 serves protocol version 4 and uses store format 2. The published
contract is [docs/protocol.md](docs/protocol.md). See
[docs/deployment-0.18.md](docs/deployment-0.18.md) for fresh deployment and
[docs/operations.md](docs/operations.md) for ongoing operation.

## Installation

Install the `agentbus` binary and first-party `agentbus` skill (`claude`,
`codex`, and `agy`) through `mise-en-place`:

~~~sh
mise-en-place install agentbus
~~~

Or run the delegated installer directly from this repository:

~~~sh
./install-skill.sh --install --target all --json
~~~

`--target` accepts `claude`, `codex`, `agy`, `tools`, or `all`.

## CLI

~~~text
agentbus version | --version | -V [--json]
agentbus --help
agentbus backends [--json]
agentbus serve [--foreground] [--max-jobs <n>] [--max-jobs-per-backend <n>] [--max-queued <n>] [--prune-interval 24h]
agentbus submit --backend <name> --prompt-file <path|-> [--cwd <abs-path>] [--workspace-key <key>] [--intent inspect|edit] [--no-steer] [--model <id>] [--effort <level>] [--timeout <duration>] [--schema-file <path>] [--request-id <id>] [--resume <job-id>] [--retain-session] [--parent-job <job-id>] [--origin-harness <name>] [--origin-session <id>] [--tag <key=value>]... [--json]
agentbus status [<job-id>] [--workspace-key <key>] [--tag <key=value>] [--state <state>] [--parent-job <job-id>] [--root-job <job-id>] [--origin-session <session-id>] [--tree] [--limit <n>] [--before <cursor> | --all] [--json]
agentbus wait [<job-id>...] [--workspace-key <key>] [--tag <key=value>]... [--cursor <token>] [--ignore-finished] [--timeout 3m] [--quiet-after 3m] [--queued-after 5m] [--first-check-after 0s] [--json]
agentbus transcript <job-id> [--follow] [--kind <kind>] [--since <timestamp>] [--since-ordinal <n>] [--last <n>] [--limit <n>] [--json]
agentbus result <job-id> [--wait [--wait-timeout <duration>]] [--json]
agentbus cancel <job-id> [--json]
agentbus prune [--apply] [--successful-older-than 168h] [--failed-older-than 720h] [--json]
agentbus steer <job-id> --request-id <messageId> --message-file <path|-> [--json]
agentbus session discard <job-id> [--json]
~~~

Help exits successfully without starting or contacting the daemon. Use
`agentbus -h`, `agentbus help`, or `agentbus status --help` for usage.

Status without a job ID prints the 50 newest matching jobs. JSON output includes
`truncated: true` and `nextCursor` when another page exists; text output prints
the continuation cursor on stderr. Continue with that cursor, or request full
history explicitly:

~~~sh
agentbus status --limit 50 --json
agentbus status --limit 50 --before '<nextCursor>' --json
agentbus status --all
~~~

`job.list` keeps its existing unbounded behavior for client callers that omit
`limit`; the CLI sends a limit by default. `--all` explicitly omits that limit.

`agentbus status` supports structural lineage filtering (`--parent-job`,
`--root-job`, `--origin-session`) and ASCII tree rendering (`--tree`). In list
mode, `--tree` omits the 50-job default limit unless `--limit` is passed so
trees are not silently severed. With a positional `<job-id>`, `agentbus status
<job-id> --tree` resolves the job's `rootJobId` and renders its full tree (or
emits `JobListResult` with `--json`).

`agentbus wait` blocks until a watched job (selected by job IDs or by
`--workspace-key` / `--tag`) triggers an event or `--timeout` expires. It exits
0 on events or normal timeout, printing a stateless `cursor=` token for the next
wait call, or emitting the `job.wait` response with `--json`.

`result --wait` observes the job with `job.get` until it becomes terminal or
the observation timeout expires. The default timeout is 30m. Expiry exits 16;
JSON output includes the latest record when available. It does not cancel or
extend the job. Durations need explicit units: `2400` is ambiguous, so use
`2400s` or `40m`. Plain output is exactly the verified result artifact bytes,
including an empty result or any trailing newlines.

~~~sh
agentbus result "$JOB_ID" --wait --wait-timeout 30m
agentbus result "$JOB_ID" --wait --wait-timeout 2400s --json
~~~

`transcript --follow` pages by ordinal until the job is terminal and its
transcript pages are drained. `--json` prints one JSON object per item followed
by a summary object containing `gap`. Ctrl-C stops observation without
cancelling the job.

~~~sh
agentbus transcript "$JOB_ID" --follow --kind message
agentbus transcript "$JOB_ID" --follow --json
~~~

Options may appear before or after the job ID. Singleton flags cannot be repeated.
Repeatable filters such as `--tag` and `--state` keep accepting multiple values.
Successful status and transcript reads exit zero for every stored job state;
result and cancellation commands use the outcome codes in the operations guide.

### Submit

`agentbus submit` prepares a `job.submit` request, validates flags, prompt
bytes, `--schema-file` JSON, and the 4 MiB JSON-RPC frame limit before
connecting to the daemon, and always writes one JSON receipt line to stdout
(`--json` is accepted as a no-op). Diagnostics, queued-position notices, and
failure details (always including `requestId` once resolved) go to stderr.

~~~sh
agentbus submit --backend codex --cwd /abs/path/to/repo \
  --intent inspect --timeout 15m --tag run=example \
  --prompt-file /path/to/prompt.txt --request-id example-1
~~~

- `--backend <name>` and `--prompt-file <path|->` are required (`-` reads
  stdin).
- `--cwd <abs-path>` defaults to the current working directory. `--workspace-key
  <key>` is optional and defaults to `agentbus-v1-<sha256>` derived from the
  canonical `--cwd`.
- `--intent inspect|edit` defaults to `inspect`. Tasks submitted through
  `agentbus submit` are steerable unless `--no-steer` is set.
- Optional `--model`, `--effort`, `--timeout` (default 2h, `0`/`0s` unlimited,
  positive values up to 4h with explicit units), `--schema-file`,
  `--request-id`, `--resume <job-id>`, `--retain-session`, `--parent-job`,
  `--origin-harness`, `--origin-session`, and repeatable `--tag <key=value>`
  map to `TaskSpec`. When omitted, `--parent-job` defaults to `$AGENTBUS_JOB_ID`,
  and origin is auto-detected from `$AGENTBUS_ORIGIN_HARNESS` +
  `$AGENTBUS_ORIGIN_SESSION_ID`, calling harness env (`CLAUDE_CODE_SESSION_ID`,
  `CODEX_THREAD_ID`, `ANTIGRAVITY_ROOT_CONVERSATION_ID` /
  `ANTIGRAVITY_CONVERSATION_ID`), or Claude Code ancestor session files under
  `$HOME/.claude/sessions/<pid>.json`. `--origin-harness` and
  `--origin-session` must be supplied together when set explicitly.
- For idempotent replay after an ambiguous failure, reuse the same
  `--request-id`, logical workspace, and immutable task specification; a
  matching replay returns the existing job with `deduplicated: true`. `agentbus
  submit` never retries automatically.
- `agentbus task` is a deprecated alias that forwards to `agentbus submit` and
  prints a one-line deprecation notice to stderr on execution (silent on
  `--help`).

Exit codes for `agentbus submit`: `0` admitted, `1` input/content/backend/RPC/transport/receipt
error (including missing or ineligible `--resume` targets, which return
`invalid_task_spec`), `2` invalid CLI usage, `11` daemon startup failure, `19`
`queue_full`.

The daemon runs at most 48 jobs at once by default. The per-backend limit
defaults to the total limit. The daemon keeps up to 64 additional jobs waiting. These are starting values, not measured
optima. Set positive integer limits with `agentbus serve`; zero is rejected.
The values apply when a daemon starts and do not change an already serving daemon.
When the waiting queue is full, a new job.submit is rejected with
`queue_full` (CLI exit code 19). New submissions are also rejected with
`backend_unavailable` when the state-root filesystem has less than 64 MiB free.
A matching deduplicated request does not use another queue entry and still
succeeds below the free-space floor. Job execution timeouts begin when a job
gets a slot; `queuedAt` and `startedAt` show its wait and execution start.
For a queued job, `status <job-id>` prints its position among jobs for the
same backend and the current backend and total running limits. `status --json`
with a job ID includes the same optional `queue` projection as `job.get`.

TaskSpec `inputMode` is `fixed` when omitted. Set it to `steerable` only when
the running task may receive follow-up instructions. `agentbus steer` submits
one caller-identified message from a file or stdin; `status <job-id>` shows the
mode and text-free steer receipts. A steerable job retains one public job ID,
deadline, permission envelope, model, effort, and schema. Delivery may be
native or interrupt-and-continue depending on the adapter. Delivery uncertainty
is reported without automatic redelivery; a steerable task does not guarantee
that a provider follows the instruction or rolls back tools already started.
Codex uses native app-server `turn/steer`; confirmation means its correlated
JSON-RPC success response arrived before the steer context ended. No response
before that deadline is reported as unconfirmed.
`agentbus steer` exits 17 for a rejected receipt and 18 when delivery is unknown.
Claude Code uses `interrupt_continue` on its existing stream-json connection:
it waits for the interrupt acknowledgement, drains the interrupted result, and
writes the follow-up user message before reporting confirmed delivery. This is
not same-turn injection; confirmed delivery does not mean Claude followed the
instruction.
The wire details and receipt reasons are in [docs/protocol.md](docs/protocol.md).

Cursor steering uses ACP interrupt-and-continue on the same session. Its
`Confirmed` receipt means the follow-up prompt was written after the cancelled
prompt drained; ACP provides no separate acceptance acknowledgement before the
new prompt's response.

Set `AGENTBUS_STATE_ROOT` to select daemon state. Otherwise Agentbus uses
`$XDG_STATE_HOME/agentbus/v2` or `~/.local/state/agentbus/v2`. Format 2 starts
with fresh state and does not import older databases.
The new default root is nested under the old default root; see the deployment
guide before archiving or removing any earlier state.
Set `AGENTBUS_NO_AUTOSTART=1` to prevent client commands from starting a daemon;
empty or `0` enables normal autostart, and other values are invalid. An explicit
`agentbus serve` still works.

Automatic pruning runs after readiness and every 24 hours by default;
`serve --prune-interval 0` disables it. `agentbus prune` previews eligible
cleanup, and `--apply` removes expired logs and transcripts (`log`,
`transcript`), transient Codex home caches (`codex_cache`), and aged
unretained, discarded, or orphaned clean Codex homes (`codex_session`).
Completed-job diagnostics default to seven days and other terminal diagnostics
to 30 days. Prune preserves authoritative results, request bindings, job
records, active or cleanup-uncertain homes, and retained non-discarded
conversation homes.

Codex conversation homes are private to the root job and reused by its
continuations. When present in the operator Codex home, `auth.json` is
symlinked and `config.toml` is copied as a `0600` regular file with top-level
`model`, `model_provider`, and `model_reasoning_effort` stripped. Clean
finalization (including resumed Codex jobs) removes transient Codex bloat
(`plugins`, `cache`, `tmp`, `logs_2.sqlite*`) from retained homes while keeping
resume state intact. A completed job requires `retainSession` and a provider
session ID for continuation; unsuccessful jobs with a session ID are retained.
Agentbus refuses a continuation while any job in the lineage is active or has
uncertain cleanup. `agentbus session discard <job-id>` permanently revokes
continuation for the whole inactive Codex conversation, including retained
descendants, then removes its owned home. It leaves job history and results
intact. Retained non-discarded homes are never removed by age.

Every task supplies an `inspect` or `edit` intent. Inspect asks the provider
not to edit project source or configuration; it may use ordinary build and
test artifacts, caches, temporary files, and local services. Edit asks the
provider to make only the requested changes. Both use the same host execution
policy. Intent is an instruction, not a filesystem, network, credential, or
tool-permission boundary; host and provider restrictions can still apply.

Agentbus inherits the daemon environment after unsetting caller harness and
Agentbus lineage variables at daemon startup (`CLAUDE_CODE_SESSION_ID`,
`CODEX_THREAD_ID`, `ANTIGRAVITY_CONVERSATION_ID`,
`ANTIGRAVITY_ROOT_CONVERSATION_ID`, `ANTIGRAVITY_TRAJECTORY_ID`,
`AGENTBUS_JOB_ID`, `AGENTBUS_PARENT_JOB_ID`, `AGENTBUS_ORIGIN_HARNESS`,
`AGENTBUS_ORIGIN_SESSION_ID`), then applies adapter values and the session's
`EnvOverlay`, which injects each worker's own `AGENTBUS_JOB_ID` (plus
`AGENTBUS_PARENT_JOB_ID` and `AGENTBUS_ORIGIN_HARNESS`/`AGENTBUS_ORIGIN_SESSION_ID`
when present). Nested submissions from a worker inherit that lineage
automatically. The daemon also appends lock-free `started` and `terminal`
lineage events (IDs, timestamps, lineage, and provider session locators; no
prompts or results) to `<stateRoot>/lineage.jsonl` (mode `0600`), which
`agentbus prune` preserves. It does not create per-job build caches or override
normal cache, temp, or Go proxy settings. The caller selects the workspace and
must provide separate mutable workspaces when concurrent edits could conflict.

`agentbus backends` calls the read-only `backend.inspect` method. It reports
each configured backend's resolved executable path, version, and configured
default model/effort. The JSON response also reports the connected daemon's
release, executable path, and protocol version. Entries use `backend`,
`executablePath`, `version`, `defaultModel`, `defaultEffort`, and `error` when
applicable. Each version probe is one bounded `--version` call per executable
path and modification time for the daemon's lifetime; a failed backend is
reported in its own entry. It does not query accounts, billing, or model
catalogues. Use `--json` for the protocol response shape.

The daemon accepts intentional per-backend defaults through
`AGENTBUS_CODEX_DEFAULT_MODEL`, `AGENTBUS_CODEX_DEFAULT_EFFORT`,
`AGENTBUS_CLAUDE_DEFAULT_MODEL`, `AGENTBUS_CLAUDE_DEFAULT_EFFORT`,
`AGENTBUS_CURSOR_DEFAULT_MODEL`, `AGENTBUS_CURSOR_DEFAULT_EFFORT`,
`AGENTBUS_AGY_DEFAULT_MODEL`, and `AGENTBUS_AGY_DEFAULT_EFFORT`. An
explicit TaskSpec model or effort takes precedence. `modelRequested` and
`effortRequested` in job.get record only values submitted in the TaskSpec, so
they are omitted when the daemon supplied a default. `modelReported` and
`effortReported` contain the latest values the provider reported; they are not
filled from the request. `selection` is the immutable model/effort chosen at
start, and is distinct from those observations. **Requested is not executed**: provider telemetry is
the evidence of what was observed, and it may be absent.

Detailed job.get responses and `agentbus status <job-id>` expose `deadline`
and `remainingMs` for running jobs with a finite timeout, `parentJobId`,
`rootJobId`, `origin`, `providerSessionId`, and `providerSessionDir` when
present (also projected on `job.list` summaries), plus
`resumable: {eligible, reason}` derived from the existing session and retention
rules. Failed, canceled, and unknown terminal jobs keep their backend session
without `--retain-session`; completed jobs require session retention.
`providerSessionId` and `providerSessionDir` are exposed on job records and
summaries for inspection and correlation, while resume eligibility remains
governed by `resumable` and `retainSession`. The human-readable `reason` names
the retention rule that applied.
**Eligible is not guaranteed**: the provider may still reject a resume.
The default execution deadline is two hours for both intents; an explicit
`timeoutMs: 0` is unlimited. A finite job may receive one best-effort deadline
notice at 90% of its execution budget, including in fixed input mode.
`cancellationReason` records `operator`, `deadline`, `daemon_shutdown`, or
`provider_interruption` independently of the existing terminal state.

Failed job records keep their existing `failure.class` and `failure.reason` and
may add `providerCode`, bounded `providerMessage`, `stage`, and absolute
`retryAfter`. Current stages are `startup`, `turn`, and `finalize`. The failure
classes include `usage_limit` and `authentication`; Claude stream-json and
Codex app-server provide these only when their parsed provider error contains
a distinguishable signal. Cursor ACP preserves structured JSON-RPC error code
and message, but does not classify generic errors as usage or authentication
failures. Existing `provider_overloaded`, `model_unavailable`, and
`content_policy` classes remain. A transient failure may leave partial
workspace edits, so replay is the caller's decision and Agentbus does not
retry automatically. The `storage` class identifies failed result or terminal
record persistence. See [docs/protocol.md](docs/protocol.md) for field shapes,
provider signals, and the full method contract.

## Packages

The Go client package is github.com/charlesnpx/agentbus/client. The engine
package is github.com/charlesnpx/agentbus/engine. Backend adapter requirements
are documented in [docs/adapters.md](docs/adapters.md).

## Development

~~~sh
go build ./...
go test ./... -count=1
~~~
