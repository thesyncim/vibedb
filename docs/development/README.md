# Developer guide

[Documentation](../README.md) / Developer guide · [Contributing](../../CONTRIBUTING.md)

1. Find the [package](repository-map.md) that owns the behavior. Check
   whether it belongs to a nested module before running tests.
2. [Build the package](build-and-test.md) and reproduce the issue with a
   focused test. For a CI failure, [keep the logs and seed](debugging.md).
3. Review the [coding conventions](conventions.md) for resource ownership,
   retry behavior and platform support.
4. Choose the [tests](testing-strategy.md) that cross the boundary you
   changed. For documentation, [check the examples and links](../STYLE.md).

## Ground rules

- Go 1.27 (`go.mod`) with `GOEXPERIMENT=simd` (default in `make` and CI; set
  explicitly for raw `go` commands).
- Use the standard Go build cache (`go env GOCACHE`); never create a per-task
  or in-worktree build cache.
- Process qualifications skip unless their `VIBEDB_*_E2E=1` gate is set, and
  most are Linux-only (always pass `-count=1` and check for skips).
- Format 0 is edited in place: breaking wire/disk changes replace the contract
  across codecs, golden fixtures, and docs ([Contributing](../../CONTRIBUTING.md#match-evidence-to-the-change)).
