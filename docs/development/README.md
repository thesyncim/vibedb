# Developer guide

[Documentation](../README.md) · [Contributing](../../CONTRIBUTING.md)

This guide covers building, testing, debugging, and navigating the VibeDB
repository. When diagnosing an incorrect query result, narrow the failure
before reading code by running the same query in memory, on disk, and again
after reopening the database file:

| Failure behavior | Starting point |
| --- | --- |
| Fails in memory, on disk, and after reopening | Parser, planner, and executor |
| Fails only after reopening the file | Storage recovery |
| Fails only through one client | Client SQL, parameter types, and returned column types |

Use the guides below for each part of the workflow:

| Task | Guide |
| --- | --- |
| Locate the package responsible for a behavior | [Repository map](repository-map.md) |
| Run a single test or reproduce a CI job locally | [Build and test](build-and-test.md) |
| Select a reference oracle or inject faults | [Testing strategy](testing-strategy.md) |
| Implement errors, retries, and bounded buffers | [Coding conventions](conventions.md) |
| Recover failing seeds and inspect process logs | [Debug distributed failures](debugging.md) |
| Update examples or reference documentation | [Documentation style](../STYLE.md) |

## Ground rules

Development requires Go 1.27 or later. Both `Makefile` targets and CI enable
`GOEXPERIMENT=simd`, whereas a bare `go test` invocation leaves it disabled
and exercises the portable fallback implementation. Set `GOEXPERIMENT=simd`
explicitly to match CI. All checkouts should share the standard build cache
reported by `go env GOCACHE` rather than creating caches inside the working
tree.

```sh
GOEXPERIMENT=simd go test ./examples/... -count=1
```

Seeing one `ok` line per example confirms that your toolchain matches the
repository requirements and that the documented example outputs still pass.

Keep in mind that a passing `go test` command can silently skip every
process-level test. Pass `-v -count=1` and verify that the target test
actually ran by name, since most process tests require Linux and an explicit
[environment variable](build-and-test.md#linux-only-and-process-qualification-gates).

Format 0 is not frozen and may change in place. Whenever a change alters a
wire or on-disk format, update the codecs, golden fixtures, and reference
pages that define the contract in the same change. See
[review evidence](../../CONTRIBUTING.md#match-evidence-to-the-change) for the
verification expected per change type.
