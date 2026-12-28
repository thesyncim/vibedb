# Documentation style

[Documentation](README.md) / Contributing

Write clear, fluent systems-engineering prose in the style of
PostgreSQL, DuckDB, SQLite, ClickHouse, or Go standard library
documentation. State what each component does, what guarantees it
provides, and the conditions under which those guarantees hold.

## Engineering prose

- Write cohesive paragraphs with natural sentence rhythm, combining
  closely related clauses instead of chopping every thought into short,
  staccato sentences. Avoid both robotic choppiness and bloated filler.
- Use descriptive titles and stable section names that open directly
  with the behavior, contract, or procedure. Do not use rhetorical
  questions as headings or opening hooks, fictional storytelling
  scenarios in prose or tables, or sales language.
- Name the component responsible for each action, distinguishing the
  client, SQL session, storage engine, and Raft group.
- Specify the deployment mode, transaction context, and resource limits
  that affect a behavior, and keep visibility distinct from durability.
- Document ownership and lifetime for cursors, snapshots, and borrowed
  memory, stating explicitly when the caller must release or copy a
  value.
- Describe failure conditions, observable errors, and recovery steps;
  place warnings before irreversible operations and explain how to
  resolve an uncertain commit before retrying.
- Use tables for mode comparisons, numbered lists for ordered steps,
  and diagrams for data flow and commit order.

## Document scope

Keep the full explanation of each topic in one place and link to it
from related pages.

| Subject | Location |
| --- | --- |
| Capabilities, prerequisites, and first run | [Overview](../README.md) and [getting started](getting-started.md) |
| Client contracts and resource ownership | [API guides](api/README.md) |
| Invariants and implementation | [Design](design/README.md) and [binary formats](formats/README.md) |
| Deployment, backup, and recovery | [Operations](operations/README.md) |
| Syntax, flags, and limits | [Reference](reference/README.md) |
| Test coverage and measurements | [Qualification](qualification/README.md) and [benchmarks](benchmarks/README.md) |

Use one H1 per page and link back to the parent section. Before
renaming a heading, check incoming links across the repository and
preserve any linked fragment with the original heading or an explicit
HTML `id`. Link to source files and tests with relative paths,
preferring symbol names over line numbers.

## Runnable examples

Keep examples concise, stating prerequisites, working directory,
initial data, and session requirements. Tag every code block with a
language, label fragments, and define their inputs.

Execute commands in a fresh directory or catalog, run SQL in the
stated order on the specified client, and compile Go fragments in a
scratch module. Include an observable result (such as a row, error code,
or file) and note both cleanup steps and any retained data.

## Quote example output exactly

The [example programs](../examples/README.md) pin their output in
`main_test.go`. Copy each command and transcript verbatim, preserving
spacing, ordering, blank lines, and numeric precision. Describe the
operation neutrally in the surrounding prose and keep example schema
data inside the code and transcript.

When a program's output changes, update the test and every page that
quotes it together, then run the example tests from the repository root:

```sh
go test ./examples/... -count=1
```

## Evidence and limits

Link guarantees to both the implementation and a test, call out
unsupported cases and known defects, and scope compatibility claims to
the tested client, protocol, and SQL subset.

When reporting benchmarks, include units, revision, toolchain,
hardware, workload, cache state, and warmup, and keep raw samples with
the benchmark artifacts. Distinguish measured results from configured
limits, and never invent commands, flags, outputs, or benchmark
numbers.

## Generated documents

Edit the generator or manifest rather than the generated file,
regenerate from the repository root, and preserve marker comments
around generated blocks.

| Page | Regeneration command |
| --- | --- |
| `docs/capabilities.md` | `go generate ./internal/conformance` |
| `docs/distributed-feature-state.md` | `go generate ./internal/featurestate` |
| `bench/competitive/COVERAGE.md` | `cd bench/competitive && go generate .` |
| `UNSAFE.md` | `go test ./internal/unsafeaudit -run TestUnsafeFileListMatchesSource -update` |

## Verify changes

Run the [documentation CI checks](../.github/workflows/docs.yml) from
the repository root:

```sh
venv=$(mktemp -d)
python3 -m venv "$venv"
"$venv/bin/python" -m pip install -q -r scripts/docs/requirements.txt
"$venv/bin/python" -m unittest discover -s scripts/docs -p 'test_*.py'
make docs-check PYTHON="$venv/bin/python"
rm -rf "$venv"
git diff --check
```

The unit tests must report `OK`, and the
[checker](../scripts/docs/check.py) must report `no errors.` It
validates local paths, heading fragments, HTML anchors, and source line
ranges across the repository, and checks authored pages for a single H1
and closed code fences. Verify runnable examples and technical claims
separately.
