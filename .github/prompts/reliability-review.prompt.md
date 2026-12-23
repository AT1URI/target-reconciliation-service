---
name: reliability-review
description: Run a structured, evidence-based reliability review without changing files.
agent: reliability-review
---

Review this scope: ${input:reviewScope:Describe the change, behavior, or files to review}

Follow the repository instructions and the `distributed-systems-review` skill where applicable. Do not fix findings or modify files.

1. **Establish scope.** Identify the requested behavior and relevant changed files or boundaries. State what is in and out of scope.
2. **Trace execution.** Follow the actual call path across packages, including entry points, authorization, persistence, Kubernetes interaction, and response handling as applicable.
3. **Inspect tests.** Read the behavior-specific tests and determine exactly which paths, failure cases, and external systems they exercise.
4. **Analyze concurrency and failure.** Examine commit boundaries, locks, retries, cancellation, uncertain outcomes, idempotency, and meaningful competing operation orderings.
5. **Check compatibility.** Inspect persisted JSON, public API/OpenAPI, frontend state handling, and relevant Kubernetes contracts if the review touches them.
6. **Classify findings.** Rank verified defects as Critical/High/Medium/Low. Clearly separate defects from test gaps, design concerns, and unverified risks. Cite concrete paths and symbols for each finding.
7. **Recommend tests.** Propose only focused regression tests that prove observable behavior; identify when PostgreSQL or envtest is required and unavailable.
8. **Report.** Return the verdict, scope/path, evidence-ranked findings, concurrency analysis, missing tests/integration evidence, compatibility risks, and prioritized remediation.

Never claim a skipped or unexecuted test passed. If no defect is verified, explain what was examined and why.
