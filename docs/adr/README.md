# Agentbus ADR index

ADR-15 and ADR-16 record the current release decisions. Earlier ADRs are
historical, including ADR-14's conflicting protocol, sandbox, cache, retention,
deployment, and `delegate`/`agentbus` boundary rules. No additional release
decision is delegated to an earlier ADR.

## Current

| ADR | Decision |
| --- | --- |
| [ADR-15](ADR-15-protocol4-intent.md) | Protocol 4, format 2, explicit intent, one execution policy, normal caches, and owned conversation homes. |
| [ADR-16](ADR-16-cli-submit-and-skill.md) | First-party `agentbus submit` CLI (with deprecated `task` alias), `agentbus` skill, and multi-target installer. |

## Historical

These records are retained as decision history. ADR-14 superseded earlier
decisions in its time; ADR-15 and ADR-16 define the current release.

| ADR | Historical decision |
| --- | --- |
| [ADR-14](ADR-14-simplified-core.md) | Simplified core and the earlier protocol, cache, and sandbox rules. |
| [ADR-0](../history/ADR-0.md) | Reliability contract |
| [ADR-0B](../history/ADR-0B.md) | Stable replay key and fingerprint ordering |
| [ADR-1](../history/ADR-1.md) | Atomic root AdmissionStore |
| [ADR-1A](../history/ADR-1A.md) | Admission-store integrity policy |
| [ADR-1B](../history/ADR-1B.md) | External admission anchor |
| [ADR-1C](../history/ADR-1C.md) | Corrupt aggregate handling |
| [ADR-1D](../history/ADR-1D.md) | Execution command surface boundaries |
| [ADR-2](../history/ADR-2.md) | Current-boot coordinator |
| [ADR-2A](../history/ADR-2A.md) | Coordinator-obligation linearization |
| [ADR-2B](../history/ADR-2B.md) | Submission modes |
| [ADR-3](../history/ADR-3.md) | Post-acceptance response and error contract |
| [ADR-4](../history/ADR-4.md) | Read routing and state path |
| [ADR-5](../history/ADR-5.md) | Fenced attempt custodian |
| [ADR-5A](../history/ADR-5A.md) | Live supervisor-loss handling |
| [ADR-5B](../history/ADR-5B.md) | GroupRef and containment proof |
| [ADR-6](../history/ADR-6.md) | Permit and cancel linearization |
| [ADR-6A](../history/ADR-6A.md) | Execution evidence and corrective launches |
| [ADR-6B](../history/ADR-6B.md) | Supervisor retirement in terminal proof |
| [ADR-7](../history/ADR-7.md) | Startup reconciliation |
| [ADR-8](../history/ADR-8.md) | Results and terminal ordering |
| [ADR-8A](../history/ADR-8A.md) | Result-publication exclusion |
| [ADR-9](../history/ADR-9.md) | Global legacy job listing |
| [ADR-10](../history/ADR-10.md) | Coordinator ownership |
| [ADR-11](../history/ADR-11.md) | Admission boundary |
| [ADR-12](../history/ADR-12-strict-only-contract.md) | Strict-only contract |
| [ADR-13](../history/ADR-13.md) | Cleanup de-escalation |
