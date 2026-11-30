package replication

import (
	"bytes"
	"github.com/thesyncim/vibedb/internal/splitcapture"
	"testing"
)

func testSplitCaptureCommand() Command {
	c := testSessionRetireCommand()
	c.Kind = CommandSplitCaptureActivate
	c.AuthorityClass = CommandAuthorityTopology
	nested, _ := splitcapture.AppendCommand(nil, splitcapture.Command{Operation: [32]byte{1}, PlanDigest: [32]byte{2}, PartitionerDigest: [32]byte{3}, RelationManifestDigest: [32]byte{4}, LineageDigest: [32]byte{5}, BindingDigest: [32]byte{6}, PriorEntryDigest: [32]byte{7}, PriorDataChainDigest: [32]byte{8}, PriorApplied: 8, PriorTerm: 9, SourceGeneration: 10, SchemaGeneration: 11, Spec: []byte("spec")})
	c.SplitCaptureActivation = nested
	return c
}

func TestSplitCaptureCommandRoundTrip(t *testing.T) {
	command := testSplitCaptureCommand()
	raw := encodeCommand(t, command)
	if raw[10] != 12 {
		t.Fatalf("wire kind=%d", raw[10])
	}
	view, err := OpenCommand(raw)
	if err != nil || view.Kind() != CommandSplitCaptureActivate || !bytes.Equal(view.SplitCaptureActivationBytes(), command.SplitCaptureActivation) {
		t.Fatalf("view=%+v err=%v", view, err)
	}
	if _, err := view.OpenSplitCaptureActivation(); err != nil {
		t.Fatal(err)
	}
	if got := testing.AllocsPerRun(1000, func() {
		if _, err := OpenCommand(raw); err != nil {
			panic(err)
		}
	}); got != 0 {
		t.Fatalf("allocs=%v", got)
	}
}

func TestSplitCaptureRetireCommandRoundTrip(t *testing.T) {
	command := testSessionRetireCommand()
	command.Kind = CommandSplitCaptureRetire
	command.AuthorityClass = CommandAuthorityTopology
	body, err := splitcapture.AppendRetire(nil, splitcapture.Retire{Operation: [32]byte{1}, PlanDigest: [32]byte{2}, PartitionerDigest: [32]byte{3}})
	if err != nil {
		t.Fatal(err)
	}
	command.SplitCaptureRetire = body
	raw := encodeCommand(t, command)
	if raw[10] != 13 {
		t.Fatalf("wire kind=%d", raw[10])
	}
	view, err := OpenCommand(raw)
	if err != nil || view.Kind() != CommandSplitCaptureRetire || !bytes.Equal(view.SplitCaptureRetireBytes(), body) ||
		len(view.SplitCaptureActivationBytes()) != 0 {
		t.Fatalf("view=%+v err=%v", view, err)
	}
	if retire, err := view.OpenSplitCaptureRetire(); err != nil || retire.Operation != ([32]byte{1}) {
		t.Fatalf("retire=%+v err=%v", retire, err)
	}
	if _, err := view.OpenSplitCaptureActivation(); err == nil {
		t.Fatal("retire opened as an activation")
	}
	if got := testing.AllocsPerRun(1000, func() {
		if _, err := OpenCommand(raw); err != nil {
			panic(err)
		}
	}); got != 0 {
		t.Fatalf("allocs=%v", got)
	}
	for name, mutate := range map[string]func(*Command){
		"data authority":       func(c *Command) { c.AuthorityClass = CommandAuthorityData },
		"short body":           func(c *Command) { c.SplitCaptureRetire = body[:len(body)-1] },
		"activation payload":   func(c *Command) { c.SplitCaptureActivation = testSplitCaptureCommand().SplitCaptureActivation },
		"retire as activation": func(c *Command) { c.Kind = CommandSplitCaptureActivate },
	} {
		bad := command
		mutate(&bad)
		if _, err := AppendCommand(nil, bad); err == nil {
			t.Fatalf("%s: malformed retire encoded", name)
		}
	}
}
