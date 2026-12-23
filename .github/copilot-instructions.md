# Repository engineering guidance

## Architecture and boundaries

- The active service path is `cmd/target-reconciliation-service` → `internal/core` → `internal/store`; `internal/httpapi` exposes the management API, and `controllers` supplies trusted Kubernetes observations and executes admitted plans. `cmd/trsctl` is the small HTTP client.
- `internal/core` owns the workflow model, policy decisions, incident transitions, and audit events behind the `Store` interface. `internal/store` provides the production PostgreSQL store and a memory store for isolated tests. The executable must not fall back to memory storage.
- `controllers` is a namespace-scoped controller-runtime bridge for the `trs-demo` namespace. It reads live target and Deployment data and must not turn a missing or unavailable live observation into healthy evidence.
- `web` is the read-only Next.js/TypeScript console; `api/openapi.yaml` documents the HTTP contract; `config/crd` defines the Kubernetes resource contract. Keep these representations consistent when changing an exposed state or response.
- The repository also contains separately tested `pkg/*` packages. Verify their import/call sites before treating them as part of the executable workflow or as a runtime contract.
- Read `ARCHITECTURE.md`, relevant package documentation, and nearby code before proposing a cross-boundary change. Do not infer implemented behavior from a name or roadmap.

## Go, errors, and context

- Follow local Go style, format Go changes with `gofmt`, and preserve existing interfaces unless a demonstrated need requires a change.
- Return errors to callers; wrap underlying errors with `%w` when callers need `errors.Is`/`errors.As`. Preserve useful context and the API's existing error mapping.
- Propagate caller contexts through storage, HTTP, and Kubernetes calls. Do not hide failed reads, writes, cancellation, or uncertain outcomes behind success-shaped defaults.
- Keep store update callbacks limited to in-memory decisions. Do not perform network, Kubernetes, or other external I/O inside a store transaction callback.

## Persistence, audit, and concurrency

- PostgreSQL `Update` serializes mutations by locking the singleton `rp_state` row. State changes and appended `rp_audit` rows must commit or roll back together; committed audit entries are append-only.
- Keep audit sequence/order and state transitions in the same mutation. Never update or remove prior audit entries to make a test or migration pass.
- Treat concurrent service operations as serialized state transitions, not as independent read-then-write sequences. Revalidate authorization, policy, evidence, and state inside the transaction that commits the decision.
- Preserve idempotency keys and retry-safe behavior. A retry after an uncertain Kubernetes response must not create a second execution or bypass the existing execution marker and preconditions.

## Incident and Kubernetes invariants

- Use `Incident.IsTerminal()` for core terminal classification; do not create a competing terminal-state list.
- Recovery supersedes only pre-execution proposals in `AwaitingApproval`, `DryRun`, or `Approved`. `Executing` and `Verifying` follow their in-flight deadline, execution-key, and verification rules; do not silently redefine or skip those transitions.
- Approval and claim must continue to validate current policy and fresh target evidence. A superseded or otherwise terminal proposal must not become executable again.
- Before changing a Deployment, preserve the controller's identity and safety fences: immutable UID, approved generation/spec, opt-in, ownership, digest-pinned image, source-image check, and atomic API-server `resourceVersion`/UID/image JSON Patch preconditions. Preserve the execution annotation used for replay detection.
- Keep Kubernetes I/O outside PostgreSQL transactions. SQL and Kubernetes cannot participate in a distributed transaction; represent uncertain outcomes durably and retry using the existing safeguards.

## API and tests

- For changes to incident states or API responses, update the OpenAPI schema, TypeScript model/UI handling, focused tests, and directly related documentation together. Preserve compatibility for existing persisted JSON and clients unless a breaking change is explicitly justified.
- Add focused tests for changed behavior and relevant failure/concurrency orderings. Distinguish core or fake-client unit evidence from PostgreSQL and real API-server integration evidence.
- Do not weaken assertions, remove authorization or safety checks, bypass validation, or label skipped integration tests as passing.

## Validation commands

- Unit/repository Go tests: `go test ./...` (or `make test`).
- Race checks: `go test -race ./internal/core ./controllers` for workflow/controller changes; `make race` runs the repository-wide race suite.
- Static checks: `go vet ./...` (`make lint` also checks formatting).
- PostgreSQL integration: `make integration`, with `TEST_DATABASE_URL` set to a dedicated disposable PostgreSQL database. This may create test schema; never use production or personal data.
- Kubernetes API-server integration: `make envtest`; this obtains the pinned envtest assets and starts local kube-apiserver/etcd processes. Envtest does not run a scheduler or kubelet.
- Review the exact test output and `git diff --check`. Report missing prerequisites and skipped tests explicitly; do not claim they passed.

## Do not

- Do not silently change lifecycle semantics, API behavior, persistence format, or Kubernetes mutation guarantees.
- Do not substitute the memory store or fake Kubernetes client for a required real integration result.
- Do not add dependencies, rewrite unrelated packages, generate unsupported architecture claims, or modify unrelated user changes.
- Do not commit, push, or open a pull request unless explicitly requested.
