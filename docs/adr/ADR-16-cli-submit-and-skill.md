# ADR-16: First-party CLI submission and skill

## Decision

Starting in Agentbus 0.21.0, Agentbus owns generic CLI task submission and the
first-party operator/agent skill directly, retiring the separate `delegate`
repository, CLI binary, and skill.

- **CLI submission**: `agentbus submit` is the primary CLI entry point for
  `job.submit`. It validates flags, prompt content, optional `--schema-file`
  JSON, and the 4 MiB JSON-RPC frame limit before connecting to the daemon,
  derives a default `workspaceKey` of `agentbus-v1-<sha256>` from the canonical
  `--cwd` (overridable via `--workspace-key`), always writes one JSON receipt
  line to stdout (`--json` is accepted as a no-op), and reports `requestId` on
  post-resolution stderr failures. `agentbus task` is registered as a
  deprecated alias forwarding to `submit` with a stderr deprecation notice on
  execution.
- **First-party skill and installer**: `skills/agentbus/SKILL.md` carries the
  active operational guidance for submitting, observing, steering, and managing
  jobs. `install-skill.sh` installs both the `agentbus` binary (`tools`) and
  the `agentbus` skill (`claude`, `codex`, `agy`, or `all`).
- **First-party job lineage and observability**: Starting in 0.21.0, Agentbus
  tracks first-class structural job lineage (`parentJobId`, `rootJobId`,
  `origin`), isolates caller harness/lineage env at daemon startup while
  propagating each worker's own `AGENTBUS_*` lineage variables via `EnvOverlay`,
  auto-detects caller lineage in `agentbus submit` (overridable via
  `--parent-job`, `--origin-harness`, `--origin-session`), exposes
  `providerSessionId` and `providerSessionDir` on job records and summaries,
  adds `--parent-job`/`--root-job`/`--origin-session`/`--tree` to `agentbus
  status`, and writes lock-free append-only `started`/`terminal` events to
  `<stateRoot>/lineage.jsonl`.
- **Unchanged wire, store, and embedded contracts**: Protocol version 4 (with
  additive optional lineage and provider session locator fields), bbolt store
  format 2, and `convo-relay`'s embedded `github.com/charlesnpx/agentbus/engine`
  surface remain backwards-compatible.
- **Out of scope**: `delegate review`, `delegate adversarial-review`, and
  Witness review workflows are not moved into Agentbus.

## Supersession

This decision supersedes the `delegate`/`agentbus` cross-repository boundary
split and the no-CLI-submit rule in [ADR-14](ADR-14-simplified-core.md).
[ADR-15](ADR-15-protocol4-intent.md) remains in effect for protocol 4, store
format 2, explicit intent, execution policy, and owned conversation homes.
