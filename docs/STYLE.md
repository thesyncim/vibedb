# Documentation style

[Documentation](README.md) / Contributing

Write for someone trying to complete one task. Open with the result they
can expect. Name the interface before describing its behavior. A statement
can parse, run in the embedded driver and still fail on a cluster.

## Where a change belongs

| Reader’s question | Update |
| --- | --- |
| What can I try in five minutes? | [Project overview](../README.md) or [first run](getting-started.md) |
| Who owns this result and when can I release it? | [API guides](api/README.md) |
| What happens after a crash? | [Design](design/README.md) for the invariant, [operations](operations/README.md) for recovery |
| Which flag, syntax or limit applies? | [Reference](reference/README.md) |
| What test supports the claim? | [Qualification](qualification/README.md) or [benchmarks](benchmarks/README.md) |

Keep the detailed answer in one place. Link to it from the other guides.
Put a safety warning immediately before the action that needs it.

## Review a page

- Give the page one title and a link back to its section. Keep existing
  anchors when other pages refer to them.
- Use language tags on code fences. Run examples with a fresh directory
  and show the expected result. If a command changes data, explain how to
  check the outcome before retrying.
- Link to the implementation and a test using relative paths. Avoid line
  numbers and counts that change whenever someone adds a test.
- For a performance result, identify the build, machine and workload.
  Keep raw evidence in the benchmark artifacts.

## Generated documents

Edit the generator or manifest for generated content. The capability and
unsafe inventories have marker comments around the generated blocks.

| Page | Regenerate command |
| --- | --- |
| `docs/capabilities.md` | `go generate ./internal/conformance` |
| `docs/distributed-feature-state.md` | `go generate ./internal/featurestate` |
| `bench/competitive/COVERAGE.md` | `cd bench/competitive && go generate .` |
| `UNSAFE.md` | `go test ./internal/unsafeaudit -run TestUnsafeFileListMatchesSource -update` |

## Verify changes

Run the link and structure checker (also enforced by `.github/workflows/docs.yml`):

```sh
python3 -m venv /tmp/vibedb-docs-venv
/tmp/vibedb-docs-venv/bin/python -m pip install -r scripts/docs/requirements.txt
/tmp/vibedb-docs-venv/bin/python -m unittest discover -s scripts/docs -p 'test_*.py'
make docs-check PYTHON=/tmp/vibedb-docs-venv/bin/python
git diff --check
```

`scripts/docs/check.py` verifies all local paths, heading/HTML anchors, source
line anchors, single-H1 titles, and closed code fences across every Markdown
file in the repository.
