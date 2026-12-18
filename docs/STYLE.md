# Documentation style

[Documentation](README.md) / Contributing

Give the reader a question they can answer by the end of the page.
“Can I reuse this cursor?” is easier to write for than “Cursor lifecycle.”
Show the step that makes reuse safe and the failure to expect if someone
skips it.

## Where a change belongs

| Reader’s question | Update |
| --- | --- |
| What can I try in five minutes? | [Project overview](../README.md) or [first run](getting-started.md) |
| Who owns this result and when can I release it? | [API guides](api/README.md) |
| What happens after a crash? | [Design](design/README.md) for the invariant, [operations](operations/README.md) for recovery |
| Which flag, syntax or limit applies? | [Reference](reference/README.md) |
| What test supports the claim? | [Qualification](qualification/README.md) or [benchmarks](benchmarks/README.md) |

Choose one home for the full explanation. Elsewhere, give the reader
enough context to choose the right link.

## Review a page

1. **Name the environment.** Specify the client and storage mode. SQL
   that parses locally may fail on a replicated session.
2. **Make the first example runnable.** State prerequisites, working
   directory and initial data. Use a language tag on every code block.
   Mark partial snippets and define their variables.
3. **Show success.** Include a result row, a file to inspect or a command
   that checks the outcome. Run the example in a fresh directory.
4. **Explain failure before risk.** Put warnings before destructive
   commands. If a reply can be lost, explain how to check for a committed
   write before retrying.
5. **Support the claim.** Link to an implementation and test with relative
   paths. For measurements, identify the build, machine, workload and
   warmup. Keep raw samples with the benchmark artifacts.
6. **Preserve navigation.** Use one title, a link to the parent section
   and stable headings. Check incoming links before renaming a heading.
   Prefer symbols over line numbers that drift.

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

Run the same checks as [docs CI](../.github/workflows/docs.yml) from the repository root.

```sh
venv=$(mktemp -d)
python3 -m venv "$venv"
"$venv/bin/python" -m pip install -r scripts/docs/requirements.txt
"$venv/bin/python" -m unittest discover -s scripts/docs -p 'test_*.py'
make docs-check PYTHON="$venv/bin/python"
git diff --check
```

[The checker](../scripts/docs/check.py) reads every Markdown file. It
checks local paths, headings, HTML and source line anchors, one H1 per
page and closed fences. A clean run still leaves example execution and
technical review to the author. Delete the temporary virtual environment
when finished.
