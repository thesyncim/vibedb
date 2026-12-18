# Documentation style

[Documentation](README.md) / Contributing

Give the reader a question they can answer by the end of the page.
“Can I reuse this cursor?” is easier to write for than “Cursor lifecycle.”
Show the step that makes reuse safe and the failure to expect if someone
skips it.

## Write for someone in the middle of a task

- **Lead with the task.** Open with the question, then a copy-and-paste
  example that works, then its output. Options and failure modes follow.
- **Use fewer words.** One idea per paragraph. Cut hedging and
  repetition. Prefer a small runnable example to a paragraph of
  description.
- **Go deep below the quick path.** Recovery, isolation, replication and
  formats deserve the mechanism, the invariant and a worked example. Put
  that depth after the part a skimmer needs.
- **Stay in one world.** The examples share trains, stations and
  bookings. Reuse them before inventing a new scenario.
- **Show only what you ran.** Never invent output, numbers or features
  to make a page read better.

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

## Quote example output exactly

Programs under [examples](../examples/README.md) each have a
`main_test.go` that pins their output. When a page quotes that output,
copy it from a run. If you change what an example prints, update its
test and every page that quotes it.

```sh
go test ./examples/... -count=1
```

For SQL shown in a page, run the literal statements on a fresh session
and paste the result. For a Go fragment, compile it in a scratch module
before you publish it.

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

Expect a line such as `Checked 106 Markdown files and 1867 local links
(0 verified archive members); no errors.` from the checker.

[The checker](../scripts/docs/check.py) reads every Markdown file. It
checks local paths, headings, HTML and source line anchors, one H1 per
page and closed fences. A clean run still leaves example execution and
technical review to the author. Delete the temporary virtual environment
when finished.
