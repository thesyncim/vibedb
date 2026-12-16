package featurestate

import (
	"bytes"
	"fmt"
	"strings"
)

const markdownWrapWidth = 96

func RenderMarkdown() []byte {
	var out bytes.Buffer
	evidenceIDs, evidence := collectEvidence()
	out.WriteString("# Distributed feature ledger\n\n")
	out.WriteString("> [!CAUTION]\n")
	writeWrapped(&out, "> ", "> ", "Use this page with the [compatibility guide](status.md) for the same commit. Check the qualification row before relying on a feature.")
	out.WriteByte('\n')
	out.WriteString("> [!NOTE]\n")
	writeWrapped(&out, "> ", "> ", "Generated from `internal/featurestate.Distributed`. Change the manifest, not this file.")
	out.WriteByte('\n')
	out.WriteString("## How to read this ledger\n\n")
	writeWrapped(&out, "", "", "Read each stage independently. Follow the evidence links to the implementation and tests for that stage.")
	out.WriteByte('\n')
	writeWrapped(&out, "- **Yes** — ", "  ", "Evidence covers the stated scope.")
	writeWrapped(&out, "- **Partial** — ", "  ", "Read the listed gaps before using the feature.")
	writeWrapped(&out, "- **No** — ", "  ", "The project makes no claim at this stage.")
	out.WriteByte('\n')
	out.WriteString("| Stage | Question answered |\n")
	out.WriteString("| --- | --- |\n")
	out.WriteString("| Primitive | Does the underlying code, codec, or protocol exist? |\n")
	out.WriteString("| Integrated | Does a repository path compose and use it? |\n")
	out.WriteString("| Development command | Does a checked-in command or CLI construct the path? |\n")
	out.WriteString("| Qualification | Has the stated contract passed the cited fault or performance gate? |\n\n")
	writeWrapped(&out, "", "", "A qualification **Yes** requires the fault or benchmark gate named by its contract; ordinary correctness tests remain **Partial**. A development-command **Yes** means a checked-in command constructs the path, not that the feature is released.")
	out.WriteByte('\n')

	out.WriteString("## Features\n\n")
	for _, feature := range Distributed {
		renderFeature(&out, feature, evidenceIDs)
	}

	out.WriteString("## Evidence index\n\n")
	writeWrapped(&out, "", "", "Evidence is deduplicated across features. Links point to source or executable tests in this repository.")
	out.WriteByte('\n')
	fmt.Fprintf(&out, "<details>\n<summary>%d unique source and test references</summary>\n\n", len(evidence))
	for index, reference := range evidence {
		fmt.Fprintf(&out, "%d. <a id=\"evidence-%d\"></a>[%s](../%s) — `%s`\n",
			index+1, index+1, escape(reference.Path), escape(reference.Path),
			escape(reference.Symbol))
	}
	out.WriteString("\n</details>\n")

	out.WriteString("\n## Regenerate\n\n")
	writeWrapped(&out, "1. ", "   ", "Change `internal/featurestate/manifest.go` and cite production code or an executable test.")
	writeWrapped(&out, "2. ", "   ", "Run `go generate ./internal/featurestate`.")
	writeWrapped(&out, "3. ", "   ", "Run `go test ./internal/featurestate`. The test rejects stale output, invalid state transitions, duplicate rows, and missing evidence files.")
	out.WriteByte('\n')
	writeWrapped(&out, "", "", "See the [embedded capability matrix](capabilities.md) for local entry points and [distributed operations](operations/distributed.md) for runtime behavior.")
	return out.Bytes()
}

func renderFeature(out *bytes.Buffer, feature Feature, evidenceIDs map[Reference]int) {
	fmt.Fprintf(out,
		"<details>\n<summary><strong>%s</strong> — Primitive:%s · Integrated:%s · Command:%s · Qualification:%s</summary>\n\n",
		escape(feature.Name), feature.Primitive.Status.label(),
		feature.Integrated.Status.label(), feature.Shipped.Status.label(),
		feature.Qualification.Status.label())
	renderStage(out, "Primitive", feature.Primitive, evidenceIDs)
	renderStage(out, "Integrated", feature.Integrated, evidenceIDs)
	renderStage(out, "Development command", feature.Shipped, evidenceIDs)
	renderStage(out, "Qualification", feature.Qualification, evidenceIDs)
	out.WriteString("\n</details>\n\n")
}

func collectEvidence() (map[Reference]int, []Reference) {
	ids := make(map[Reference]int)
	var ordered []Reference
	for _, feature := range Distributed {
		stages := [...]Stage{
			feature.Primitive,
			feature.Integrated,
			feature.Shipped,
			feature.Qualification,
		}
		for _, stage := range stages {
			for _, reference := range stage.Evidence {
				if _, exists := ids[reference]; exists {
					continue
				}
				ordered = append(ordered, reference)
				ids[reference] = len(ordered)
			}
		}
	}
	return ids, ordered
}

func renderStage(out *bytes.Buffer, title string, stage Stage, evidenceIDs map[Reference]int) {
	fmt.Fprintf(out, "**%s — %s**\n\n", title, stage.Status.label())
	writeWrapped(out, "", "", escape(stage.Contract))
	if len(stage.Evidence) != 0 {
		out.WriteString("\n_Evidence:_ ")
		for index, reference := range stage.Evidence {
			if index != 0 {
				out.WriteString(", ")
			}
			fmt.Fprintf(out, "[E%d](#evidence-%d)", evidenceIDs[reference], evidenceIDs[reference])
		}
		out.WriteByte('\n')
	}
	out.WriteByte('\n')
}

func writeWrapped(out *bytes.Buffer, prefix, continuation, value string) {
	words := strings.Fields(value)
	out.WriteString(prefix)
	column := len(prefix)
	for index, word := range words {
		separator := 0
		if index != 0 {
			separator = 1
		}
		if index != 0 && column+separator+len(word) > markdownWrapWidth {
			out.WriteByte('\n')
			out.WriteString(continuation)
			column = len(continuation)
			separator = 0
		}
		if separator != 0 {
			out.WriteByte(' ')
			column++
		}
		out.WriteString(word)
		column += len(word)
	}
	out.WriteByte('\n')
}

func escape(value string) string {
	value = strings.ReplaceAll(value, "|", "&#124;")
	value = strings.ReplaceAll(value, "\n", " ")
	return value
}
