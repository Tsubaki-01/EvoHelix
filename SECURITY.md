# Security Policy

## Supported Versions

EvoHelix is currently in active pre-1.0 development on the `master` branch. Security fixes are applied to `master` and included in the next release tag.

| Version / Branch | Supported |
| :--- | :---: |
| `master` (latest) | Yes |
| Older snapshots | No |

## Security Scope

We particularly welcome responsible reports affecting EvoHelix's core trust boundaries:

1. **Kubernetes Code Sandbox Isolation & Tamper Guards (`internal/sandbox`, `deploy/k8s/base/sandbox-policy.yaml`, `deploy/k8s/base/access.yaml`, `deploy/k8s/sandbox/run.py`)**:
   - Container escape, privilege escalation, RBAC over-permissioning, network egress bypasses, resource-limit / TTL reaping bypasses, or bypasses of `ProtectedPaths` stripping / read-only `overlay_files` (`0444`).
2. **Replay Proxy Side-Effect Protection (`internal/proxy`)**:
   - Any bug allowing non-read-only (`read_only: false`) tool calls to leak to live downstream backends during `replay` mode, or cross-attempt `SessionOverlay` state leakage across distinct `execution_id`s.
3. **L3 Sealed Holdout Isolation (`internal/release`, `internal/eval`, `internal/benchmark`, `internal/arch_test.go`)**:
   - Any leakage of `datasets/sealed/*` payloads, sealed job IDs, per-case sealed results, or sealed MinIO artifacts through `scheduler`, `benchmark-service`, or `release-controller` HTTP endpoints.
4. **PII & Secret Redaction (`internal/benchmark`)**:
   - Failures in `maskPII` redaction (emails, IDs, phones, tokens/secrets) when mining badcases from ClickHouse into visible datasets or triage queues.
5. **Control-Plane Integrity (`internal/configcenter`, `internal/release`, `internal/workflow`, `internal/eval`, `internal/runner`)**:
   - Out-of-order route injection bypassing etcd `generation` CAS, or stale worker writes bypassing PostgreSQL `attempt_id` Fencing Token CAS / `RenewLease`.
6. **Denial of Service on the Online Hot Path & Metered Proxy (`cmd/gateway`, `cmd/inference-proxy`, `internal/collector`)**:
   - Unbounded memory allocation bypassing `COLLECTOR_BUDGET_BYTES`, HTTP body size limits (`413`), WAL disk limits, or `X-EvoHelix-Max-Cost-Micros` budget ceilings.

> **Note on local development defaults:** `deploy/docker-compose.yml` and `deploy/apps.yml` ship with hardcoded local credentials (e.g., `evohelix` / `evohelix-local`) and plaintext internal connections for zero-friction local benchmarking. Production deployments must override all credentials, enable TLS/mTLS, and place internal control-plane APIs (`scheduler`, `replay-proxy`, `inference-proxy`, `release-controller`, `benchmark-service`, `model-consumer`, `PPROF_ADDR`) behind private networks and authentication proxies.

## Reporting a Vulnerability

**Please do not report security vulnerabilities through public GitHub Issues or Pull Requests.**

Instead, please report them privately using GitHub's Private Vulnerability Reporting feature:

1. Navigate to the repository's **Security** tab on GitHub: `https://github.com/Tsubaki-01/EvoHelix/security/advisories/new`.
2. Provide:
   - Affected component(s), file paths, and commit SHA.
   - Step-by-step reproduction instructions or a minimal proof of concept.
   - Potential impact and any suggested remediation.

### Response Timeline

- **Acknowledgment**: Within 72 hours of receiving your report.
- **Triage & Assessment**: Within 7 business days, including severity classification and expected remediation plan.
- **Coordinated Disclosure**: We will work with you to verify the fix and coordinate public disclosure once a patch is merged.
