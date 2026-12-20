# Contributing to EvoHelix

Thank you for your interest in contributing to **EvoHelix**! This guide covers local development setup, testing expectations, coding conventions, and how to submit high-quality issues and pull requests.

## Prerequisites

- **Go**: `1.23+` (see `go.mod`)
- **Docker & Docker Compose v2**: Required for integration stacks and `bench/run.py`
- **Python**: `3.10+` (optional, for running `bench/run.py` and `deploy/k8s/apply.py`)
- **K3s / kubectl + KEDA** (optional, required only for `M6` sandbox & autoscaling tests)

## Repository Layout

```text
EvoHelix/
├── cmd/           # 11 service entrypoints (gateway, inference-proxy, replay-proxy, scheduler, worker, model-consumer, release-controller, benchmark-service, trace-ingester, console, testbed)
├── internal/      # Layered domain packages (benchmark, bus, collector, configcenter, eval, gateway, inference, model, platform, protocol, proxy, release, runner, sandbox, storage, workflow) + arch_test.go
├── web/           # Live bilingual React 18 Control Plane Console (served by cmd/console)
├── demo/          # Standalone zero-backend static architecture & benchmark showcase (GitHub Pages)
├── sdk/           # Zero-dependency Python adapter SDK (sdk/python/)
├── examples/      # Runnable TargetAgent and RSIOptimizer reference implementations
├── test/          # Protocol test doubles (test/fakes/*), Double-SPI, Go+Python RSI, and PG/Redis storage integration tests
├── deploy/        # Docker Compose stacks, SQL schemas, Prometheus/Grafana configs, K8s/KEDA Kustomize manifests & sandbox runtime
└── docs/          # Diataxis-aligned documentation, SPI/API references, audited benchmark summaries & ADRs
```

> **Note:** The executable `M0–M8` stress/chaos harness (`bench/`), RSI datasets (`datasets/`), and real-LLM experiment overlays live on the dedicated `benchmark` branch layered directly on top of `master`.

## Development Workflow

### 1. Fork & Branch

Create a topic branch from `master`:

```bash
git checkout -b feat/short-description
# or: fix/short-description, docs/short-description, perf/short-description
```

### 2. Run Unit Tests & Microbenchmarks

Every PR must pass the full Go test suite before review:

```bash
# Run all Go unit & Double-SPI integration tests (add -race on Linux/macOS or CGO-enabled environments)
go test -count=1 ./...

# Run Python unit tests (sandbox tamper guards, SDK, examples)
python -m unittest discover -s deploy/k8s/sandbox -p "test_*.py" -v
python -m unittest discover -s sdk/python/tests -p "test_*.py" -v
python -m unittest discover -s examples -p "test_*.py" -v

# Run core microbenchmarks (M0 targets)
go test -run=^$ -bench=. -benchmem ./internal/collector ./internal/inference ./internal/proxy
```

### 3. Run Integration / Benchmark Suites (When Touching Runtime Paths)

Start the local Compose stack:

```bash
# Linux / macOS (with local testbed doubles)
docker compose --profile testbed -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml up -d --build

# Windows (avoids WinNAT reserved ports 8080-8090)
docker compose --profile testbed -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml -f deploy/compose.windows.yml up -d --build
```

Run the relevant benchmark/chaos suite on the `benchmark` branch (use `--quick` for fast local iteration; full-scale runs are required before updating published metrics):

```bash
git checkout benchmark
python bench/run.py --suite m1 --quick
python bench/run.py --suite m3 --quick
```

See [Benchmark & Chaos Verification](./docs/benchmarks/overview.md) for the mapping between subsystems and suites `m0`–`m8`.

## Coding & Engineering Standards

1. **Standard Go Style**: Format all Go code with `gofmt` / `goimports`. Keep packages cohesive with clear interfaces and minimal external dependencies.
2. **Dependency Hygiene**: Avoid modifying `go.mod` / `go.sum` unless strictly necessary and discussed in an issue or PR description.
3. **Zero Fabricated Metrics or Weakened Assertions**: Never relax benchmark checks, timeout guardrails, or chaos assertions to make a suite pass. Fix the root cause in production code and preserve raw artifacts under `bench/results/`.
4. **Structured Logging & Observability**: Use `log/slog` with structured key-value fields. If you add or rename a Prometheus metric or HTTP endpoint, update [docs/reference/metrics.md](./docs/reference/metrics.md) or [docs/reference/api.md](./docs/reference/api.md) in the same PR.
5. **Architecture Decisions (ADRs)**: Changes that alter core concurrency, storage consistency, scheduling fairness, or security boundaries should include a new ADR under [docs/architecture/adr/](./docs/architecture/adr/README.md).

## Commit & Pull Request Guidelines

- Prefer clear, conventional commit messages:
  - `feat(proxy): add custom similarity metric option`
  - `fix(collector): bound WAL replay batch memory`
  - `perf(inference): reduce lock contention in slot scheduler`
  - `docs(adr): record sandbox pool eviction policy`
- Keep PRs focused on one logical change.
- Fill out `.github/PULL_REQUEST_TEMPLATE.md` completely, including verification commands and before/after numbers for performance fixes.

## Reporting Bugs & Requesting Features

- For bugs, use the [Bug Report template](./.github/ISSUE_TEMPLATE/bug_report.yml) and include service logs, Go/Docker versions, and reproduction steps.
- For feature proposals, use the [Feature Request template](./.github/ISSUE_TEMPLATE/feature_request.yml) and outline trade-offs and backwards compatibility.
- For security vulnerabilities, **do not open a public issue** — follow [SECURITY.md](./SECURITY.md).
