# Make a change to VibeDB

[Documentation](../README.md) · [Contributing](../../CONTRIBUTING.md)

If a query returns the wrong rows, first run it against an empty in-memory
database. Repeat the same steps on disk and after reopening the file. If
only the last run fails, start with recovery. If all three fail, start
with the parser, plan and executor. For a failure confined to one client,
capture its SQL, parameter types and returned column types.

| What you need | Start here |
| --- | --- |
| Find the code that handles a request | [Repository map](repository-map.md) |
| Run one test or a CI job locally | [Build and test](build-and-test.md) |
| Choose a reference result and simulate failures | [Testing strategy](testing-strategy.md) |
| Design an error, a retry or a bounded buffer | [Coding conventions](conventions.md) |
| Recover the failing seed and read process logs | [Debug distributed failures](debugging.md) |
| Publish an example or change a reference | [Documentation style](../STYLE.md) |

## Ground rules

Use Go 1.27 or later. Make and CI enable `GOEXPERIMENT=simd`. Set it
when invoking Go directly. Share the standard cache shown by
`go env GOCACHE` across checkouts. Keep build caches out of the tree.

A successful command may have skipped every process test. Use
`-v -count=1` and check for the test by name. Most process tests need
Linux and an explicit [environment setting](build-and-test.md#linux-only-and-process-qualification-gates).

Format 0 can change in place. Submit a breaking wire or disk change with
the codecs, golden fixtures and reference pages that define the new
contract. See [review evidence](../../CONTRIBUTING.md#match-evidence-to-the-change).
