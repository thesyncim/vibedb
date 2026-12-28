package featurestate

import (
	"bytes"
	"embed"
	"fmt"
	"io/fs"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// Keep the short reader guidance separate from the full evidence contracts.
func featureGuidance(name string) string {
	switch name {
	case "Static shard routing and scatter reads":
		return "The command lacks a process-kill or scaling benchmark."
	case "Authenticated and authorized service transport":
		return "Rotation and unauthorized forwarding have separate fault tests."
	case "Coherent multi-shard reads":
		return "The fault tests cover selected queries. General SQL remains unverified."
	case "Snapshot reads at one timestamp across groups":
		return "An ordinary read_batch can see different times across groups."
	case "Bounded distributed metrics":
		return "Group queries require GroupProvider. Commit counts omit quorum latency."
	case "Distributed clock model and skew resilience":
		return "The tests cover selected clock jumps and restarts."
	case "Byte-bounded distributed transactions":
		return "Static gateways cannot submit general multi-shard exec_batch requests."
	case "Fused multi-shard RF3 transaction orchestration":
		return "The workload omits computed updates and total network traffic."
	case "RF3 transaction recovery reads":
		return "Byte counts cover client requests, responses and snapshot payloads."
	case "Durable RF3 request ledger":
		return "Tests include lost recovery replies and concurrent retries."
	case "Global exact index routing and maintenance":
		return "Computed updates still need external fault tests."
	case "Atomic multi-relation replicated apply":
		return "The process test replaces entire documents."
	case "RF3 proposal serving and exact retry":
		return "Live reload and 64-group scaling remain untested across processes."
	case "Development cluster and Kubernetes test tooling":
		return "The Kubernetes tests omit gateway failover and cloud volumes."
	case "Automatic Raft WAL retention":
		return "Crash testing covers one three-voter configuration."
	case "Bounded online storage compaction":
		return "RF3 compaction under load lacks a required test."
	case "Live RF3 backup export":
		return "Backup during leader loss still needs a required process test."
	case "Fresh-identity RF3 restore activation":
		return "Cross-build schema migration remains unsupported."
	case "Raft linearizable and follower point reads":
		return "External tests do not measure follower staleness latency."
	case "RF3 follower SQL reads and closed timestamps":
		return "The tests do not measure staleness or follower offload."
	case "Learner promotion, removal, and leader transfer":
		return "Failure recovery can keep the newly elected leader."
	case "Online snapshot artifact transfer":
		return "CI requires three runs without skips."
	case "Automatic split and replica-move execution":
		return "Range-scan routing still needs verification."
	case "Replicated catalog and distributed DDL":
		return "Mixed-version upgrades and DDL rollback lack fault tests."
	case "Hot-shard detection and rebalancing":
		return "Network counts omit traffic outside client and snapshot payloads."
	case "Shared node log persistence":
		return "Restart tests exclude torn WAL writes."
	case "Seamless physical-node scale-out and scale-in":
		return "The benchmark covers one cluster layout."
	case "Frontend drain on node retirement":
		return "A client that stays connected can hold up retirement."
	case "Node migration budget and pressure feedback":
		return "The default rates need tuning for the target device."
	default:
		return ""
	}
}

type manifestLocation struct {
	file string
	line int
}

//go:embed manifest_*.go
var manifestSources embed.FS

func manifestSourceIndex() *bytemap.Table[manifestLocation] {
	entries, err := fs.ReadDir(manifestSources, ".")
	if err != nil {
		panic("read embedded manifest sources: " + err.Error())
	}
	index := bytemap.NewTable[manifestLocation](len(Distributed))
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
			if prev, exists := index.GetString(name); exists {
				panic(fmt.Sprintf("duplicate feature declaration %q in %s:%d and %s:%d",
					name, prev.file, prev.line, entry.Name(), i+1))
			}
			index.PutString(name, manifestLocation{file: entry.Name(), line: i + 1})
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
		loc, found := locations.GetString(f.Name)
		summary := featureGuidance(f.Name)
		if !found || summary == "" {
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
		fmt.Fprintf(&out, "| <a id=%q></a>[%s](../internal/featurestate/%s#L%d) | %s | %s | %s | %s |\n", id, f.Name, loc.file, loc.line, f.Shipped.Status.label(), f.Qualification.Status.label(), summary, evidence)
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
