## Summary

<!-- Describe what this PR changes and why. Reference any related issue (e.g., Closes #123). -->

## Type of Change

- [ ] Bug fix (non-breaking change fixing an issue)
- [ ] Feature (non-breaking change adding functionality)
- [ ] Performance optimization (includes before/after benchmark evidence)
- [ ] Breaking change (schema, API, or configuration change)
- [ ] Documentation / ADR update

## Verification

<!-- List the exact commands executed and key results. -->

```bash
go test ./...
```

- [ ] `go test ./...` passes locally
- [ ] Relevant `benchmark` branch suites (`bench/run.py`) or integration checks verified (if runtime paths changed)
- [ ] No unintended edits to `go.mod` / `go.sum`
- [ ] No weakened assertions or synthetic/unverified metrics

## Documentation & Observability Checklist

- [ ] Updated `docs/reference/api.md` / `docs/guides/configuration.md` if HTTP APIs or env vars changed
- [ ] Updated `docs/reference/metrics.md` / Grafana dashboard if Prometheus metrics changed
- [ ] Added or updated an ADR under `docs/architecture/adr/` for significant architectural trade-offs
- [ ] Updated `CHANGELOG.md` under `[Unreleased]` for user-visible changes
