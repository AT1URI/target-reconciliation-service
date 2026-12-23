---
name: distributed-systems-review
description: Use for reliability reviews where behavior crosses transactions, retries, concurrent reconciliation, or external Kubernetes and PostgreSQL boundaries.
---

# Distributed-systems review

Use this skill for changes involving incident lifecycle, persistence, audit, retries, idempotency, Kubernetes writes, or concurrent service/controller operations. For a narrow local change, use the normal focused code review instead.

The repository-wide source of architecture and coding constraints is [`.github/copilot-instructions.md`](../../copilot-instructions.md). Read it first; this skill adds a review workflow, not a second set of project rules.

## Workflow

1. **Bound the review.** Identify the behavior, entry point, changed files, relevant consumers, and what the review will not cover. Do not broaden into a general audit without cause.
2. **Map the actual path.** Follow callers and interfaces from the executable or controller through `internal/httpapi`, `internal/core`, `internal/store`, and Kubernetes/API contracts as relevant. Verify whether a package is in the active call path.
3. **Mark state and commit boundaries.** Record preconditions, state transitions, audit appends, transaction begin/commit, and external I/O. The PostgreSQL aggregate row lock serializes store mutations; the Kubernetes operation occurs outside that SQL transaction.
4. **Enumerate failure/interleaving cases.** Check operation A then B and B then A when order matters. Include retry after uncertain writes, stale evidence, cancellation, duplicate requests, and rollback on persistence errors where relevant. Distinguish a possible interleaving from a demonstrated reachable defect.
5. **Compare tests to claims.** Identify the fixture and system each test uses: core/store unit tests, controller fake client, PostgreSQL integration, or envtest API server. Mocks do not prove external transaction or API-server behavior. Inspect skips and prerequisites in test output.
6. **Check compatibility.** For changed states or payloads, compare persisted JSON behavior, `api/openapi.yaml`, `web/lib/model.ts`, UI labels/filters, tests, and documentation.
7. **Write evidence-first findings.** For each finding, include severity, exact file and symbol, verified behavior, a concrete failure scenario, impact, and a targeted recommendation. Mark test gaps and design concerns separately; state what is unknown.
8. **Report validation honestly.** Give exact commands and results. Name required but unavailable integrations and their prerequisites. Never describe skipped or unrun tests as passing.

## Invariants to verify when relevant

- Incident authorization, policy, and evidence are checked at the transaction that commits a transition; terminal proposals cannot be resurrected.
- Recovery supersedes only the eligible pre-execution proposal states. In-flight execution and verification remain governed by their own key, deadline, and evidence rules.
- State and newly appended audit records commit or roll back together; old audit entries remain append-only.
- Kubernetes execution is fenced by the approved workload identity/specification and atomic API-server preconditions. Retries preserve the operation key and cannot bypass the source-image or resourceVersion check.
- A failed or unavailable live observation is not proof of health, and an uncertain external write is not treated as a definite failure or success without the workflow's evidence.

These are review questions, not permission to redesign the lifecycle. Confirm each invariant against current code before relying on it.

## Expected report

Return a scoped verdict; the traced path; severity-ranked, evidence-backed findings; explicit concurrency and transaction reasoning; test gaps and required integration runs; compatibility risks; and a prioritized remediation plan. If an area is sound, state what paths and safeguards were inspected. Remain analysis-only unless the user separately authorizes changes.
