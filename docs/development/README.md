# Make a change to VibeDB

[Documentation](../README.md) · [Contributing](../../CONTRIBUTING.md)

Where do you start when something is wrong? Shrink it first. If a query
returns the wrong rows, run it three ways.

| The query fails… | Start with |
| --- | --- |
| In memory, on disk and after reopening the file | The parser, plan and executor |
| Only after reopening the file | Recovery |
| Only through one client | That client's SQL, parameter types and returned column types |

Then use the table below to find the page for your next step.

| What you need | Start here |
| --- | --- |
| Find the code that handles a request | [Repository map](repository-map.md) |
| Run one test or a CI job locally | [Build and test](build-and-test.md) |
| Choose a reference result and simulate failures | [Testing strategy](testing-strategy.md) |
| Design an error, a retry or a bounded buffer | [Coding conventions](conventions.md) |
| Recover the failing seed and read process logs | [Debug distributed failures](debugging.md) |
| Publish an example or change a reference | [Documentation style](../STYLE.md) |

## Ground rules

Use Go 1.27 or later. Make and CI enable `GOEXPERIMENT=simd`. A direct
`go test` leaves it off and tests the portable code, so set it yourself
to match CI. Share the standard cache shown by `go env GOCACHE` across
checkouts. Keep build caches out of the tree.

```sh
GOEXPERIMENT=simd go test ./examples/... -count=1
```

One `ok` line per example means your toolchain works and the documented
outputs still match.

A successful command may have skipped every process test. Use
`-v -count=1` and check for the test by name. Most process tests need
Linux and an explicit [environment setting](build-and-test.md#linux-only-and-process-qualification-gates).

Format 0 can change in place. Submit a breaking wire or disk change with
the codecs, golden fixtures and reference pages that define the new
contract. See [review evidence](../../CONTRIBUTING.md#match-evidence-to-the-change).
