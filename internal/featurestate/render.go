package featurestate

import (
	"bytes"
	"embed"
	"fmt"
	"io/fs"
	"strconv"
	"strings"
)

// Keep the short reader guidance separate from the full evidence contracts.
var guidance = map[string]string{
	"Static shard routing and scatter reads":          "The command lacks a process-kill or scaling benchmark.",
	"Authenticated and authorized service transport":  "Rotation and unauthorized forwarding have separate fault tests.",
	"Coherent multi-shard reads":                      "The fault tests cover selected queries. General SQL remains unverified.",
	"Snapshot reads at one timestamp across groups":   "An ordinary read_batch can see different times across groups.",
	"Bounded distributed metrics":                     "Group queries require GroupProvider. Commit counts omit quorum latency.",
	"Distributed clock model and skew resilience":     "The tests cover selected clock jumps and restarts.",
	"Byte-bounded distributed transactions":           "Static gateways cannot submit general multi-shard exec_batch requests.",
	"Fused multi-shard RF3 transaction orchestration": "The workload omits computed updates and total network traffic.",
	"RF3 transaction recovery reads":                  "Byte counts cover client requests, responses and snapshot payloads.",
	"Durable RF3 request ledger":                      "Tests include lost recovery replies and concurrent retries.",
	"Global exact index routing and maintenance":      "Computed updates still need external fault tests.",
	"Atomic multi-relation replicated apply":          "The process test replaces entire documents.",
	"RF3 proposal serving and exact retry":            "Live reload and 64-group scaling remain untested across processes.",
	"Development cluster and Kubernetes test tooling": "The Kubernetes tests omit gateway failover and cloud volumes.",
	"Automatic Raft WAL retention":                    "Crash testing covers one three-voter configuration.",
	"Bounded online storage compaction":               "RF3 compaction under load lacks a required test.",
	"Live RF3 backup export":                          "Backup during leader loss still needs a required process test.",
	"Fresh-identity RF3 restore activation":           "Cross-build schema migration remains unsupported.",
	"Raft linearizable and follower point reads":      "External tests do not measure follower staleness latency.",
	"RF3 follower SQL reads and closed timestamps":    "The tests do not measure staleness or follower offload.",
	"Learner promotion, removal, and leader transfer": "Failure recovery can keep the newly elected leader.",
	"Online snapshot artifact transfer":               "CI requires three runs without skips.",
	"Automatic split and replica-move execution":      "Range-scan routing still needs verification.",
	"Replicated catalog and distributed DDL":          "Mixed-version upgrades and DDL rollback lack fault tests.",
	"Hot-shard detection and rebalancing":             "Network counts omit traffic outside client and snapshot payloads.",
	"Shared node log persistence":                     "Restart tests exclude torn WAL writes.",
	"Seamless physical-node scale-out and scale-in":   "The benchmark covers one cluster layout.",
	"Frontend drain on node retirement":               "A client that stays connected can hold up retirement.",
	"Node migration budget and pressure feedback":     "The default rates need tuning for the target device.",
}

type manifestLocation struct {
	file string
	line int
}

//go:embed manifest_*.go
var manifestSources embed.FS

func manifestSourceIndex() map[string]manifestLocation {
	entries, err := fs.ReadDir(manifestSources, ".")
	if err != nil {
		panic("read embedded manifest sources: " + err.Error())
	}
	index := make(map[string]manifestLocation, len(Distributed))
	for _, entry := range entries {
		data, err := fs.ReadFile(manifestSources, entry.Name())
		if err != nil {
			panic("read embedded manifest " + entry.Name() + ": " + err.Error())
		}
		for i, line := range strings.Split(string(data), "\n") {
			quoted, ok := strings.CutPrefix(strings.TrimSpace(line), "Name: ")
			if !ok {
				continue
			}
			name, err := strconv.Unquote(strings.TrimSuffix(quoted, ","))
			if err != nil {
				continue
			}
			if prev, exists := index[name]; exists {
				panic(fmt.Sprintf("duplicate feature declaration %q in %s:%d and %s:%d",
					name, prev.file, prev.line, entry.Name(), i+1))
			}
			index[name] = manifestLocation{file: entry.Name(), line: i + 1}
		}
	}
	return index
}

func RenderMarkdown() []byte {
	var out bytes.Buffer
	out.WriteString(`# Distributed feature ledger

[Compatibility](status.md) · [Cluster operations](operations/distributed.md) · [Embedded writes](capabilities.md)

## How to read this ledger

**Command** tells you whether a checked-in command exposes the feature.
**Qualification** describes fault or performance testing. A partial result
covers only the conditions in the linked manifest. Check those conditions
against your deployment before relying on the feature.

## Features

| Feature | Command | Qualification | What to check | Evidence |
| --- | --- | --- | --- | --- |
`)
	locations := manifestSourceIndex()
	for _, f := range Distributed {
		loc, found := locations[f.Name]
		if !found || guidance[f.Name] == "" {
			panic("missing feature summary or declaration for " + f.Name)
		}
		id := strings.NewReplacer(",", "", " ", "-").Replace(strings.ToLower(f.Name))
		evidence := ""
		for _, ref := range f.Qualification.Evidence {
			if strings.HasSuffix(ref.Path, "_test.go") {
				evidence = fmt.Sprintf("[Test](../%s)", ref.Path)
				break
			}
		}
		fmt.Fprintf(&out, "| <a id=%q></a>[%s](../internal/featurestate/%s#L%d) | %s | %s | %s | %s |\n", id, f.Name, loc.file, loc.line, f.Shipped.Status.label(), f.Qualification.Status.label(), guidance[f.Name], evidence)
	}
	out.WriteString(`
## Evidence index

Follow a feature name to its implementation, integration, command and
qualification records. Each record lists files and symbols. The test
column links to one example where available.

## Regenerate

Update the [manifest](../internal/featurestate/manifest.go) and
[short descriptions](../internal/featurestate/render.go), then run

    go generate ./internal/featurestate
    go test ./internal/featurestate
`)
	return out.Bytes()
}
