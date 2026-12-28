# Documentation style

[Documentation](README.md) / Contributing

Write direct, declarative systems documentation. State the operation, its
guarantee and the conditions under which the guarantee holds. Use one
technical fact per sentence.

## Engineering prose

- Use descriptive titles and stable section names. Open with the behavior
  or procedure. Omit rhetorical questions, fictional scenarios and sales
  language.
- Name the component that performs each action. Distinguish the client,
  SQL session, storage engine and Raft group.
- Specify the deployment, transaction mode and resource limits that
  affect the result. Distinguish visibility from durability.
- Document ownership and lifetime for cursors, snapshots and borrowed
  memory. State when the caller must release or copy a value.
- Describe the failure condition, observable error and recovery procedure.
  Put warnings before irreversible operations. Explain how to resolve an
  uncertain commit before retrying.
- Use tables for mode comparisons and numbered lists for ordered steps.
  Use diagrams for data flow and commit order.

## Document scope

Keep the full explanation in one place. Link to it from related pages.

| Subject | Location |
| --- | --- |
| Capabilities, prerequisites and first run | [Overview](../README.md) and [getting started](getting-started.md) |
| Client contracts and resource ownership | [API guides](api/README.md) |
| Invariants and implementation | [Design](design/README.md) and [binary formats](formats/README.md) |
| Deployment, backup and recovery | [Operations](operations/README.md) |
| Syntax, flags and limits | [Reference](reference/README.md) |
| Test coverage and measurements | [Qualification](qualification/README.md) and [benchmarks](benchmarks/README.md) |

Use one H1 and a link to the parent section. Check incoming links across
the repository before renaming a heading. Preserve linked fragments with
the original heading or an explicit HTML `id`. Use relative links to
source files and tests. Prefer symbol names to line numbers.

## Runnable examples

Keep examples small. State the prerequisites, working directory, initial
data and session requirements. Give each code block a language tag.
Label fragments and define their inputs.

Run commands in a fresh directory or catalog. Execute SQL in the stated
order on the specified client. Compile Go fragments in a scratch module.
Include an observable result such as a row, an error code or a file.
Document cleanup and any retained data.

## Quote example output exactly

The [example programs](../examples/README.md) pin their output in
`main_test.go`. Copy the command and output verbatim. Preserve spacing,
ordering, blank lines and numeric precision. Describe the operation in
the surrounding prose. Keep example data inside the code and transcript.

Run the example tests from the repository root. Update the test and every
quotation together when a program's output changes.

```sh
go test ./examples/... -count=1
```

## Evidence and limits

Link guarantees to the implementation and a test. Identify unsupported
cases and known defects. Scope compatibility claims to the tested client,
protocol and SQL subset.

Report benchmark units, revision, toolchain, hardware, workload, cache
state and warmup. Keep raw samples with the benchmark artifacts.
Distinguish measured results from configured limits. Never invent
commands, flags, output or benchmark results.

## Generated documents

Edit the generator or manifest. Regenerate the document from the
repository root. Preserve the marker comments around generated blocks.

| Page | Regeneration command |
| --- | --- |
| `docs/capabilities.md` | `go generate ./internal/conformance` |
| `docs/distributed-feature-state.md` | `go generate ./internal/featurestate` |
| `bench/competitive/COVERAGE.md` | `cd bench/competitive && go generate .` |
| `UNSAFE.md` | `go test ./internal/unsafeaudit -run TestUnsafeFileListMatchesSource -update` |

## Verify changes

Run the [documentation CI checks](../.github/workflows/docs.yml) from the
repository root.

```sh
venv=$(mktemp -d)
python3 -m venv "$venv"
"$venv/bin/python" -m pip install -q -r scripts/docs/requirements.txt
"$venv/bin/python" -m unittest discover -s scripts/docs -p 'test_*.py'
make docs-check PYTHON="$venv/bin/python"
rm -rf "$venv"
git diff --check
```

The unit tests must report `OK`. The [checker](../scripts/docs/check.py)
must report `no errors.` It validates local paths, heading fragments,
HTML anchors and source line ranges across the repository. It also checks
authored pages for a single H1 and closed code fences. Verify examples
and technical claims separately.
