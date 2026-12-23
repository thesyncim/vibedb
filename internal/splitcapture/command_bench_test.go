package splitcapture

import (
	"bytes"
	"testing"
)

func benchTestCommand(specLen int) Command {
	var c Command
	for i, p := range []*[32]byte{
		&c.Operation, &c.PlanDigest, &c.PartitionerDigest, &c.RelationManifestDigest,
		&c.LineageDigest, &c.BindingDigest, &c.PriorEntryDigest, &c.PriorDataChainDigest,
	} {
		p[0] = byte(i + 1)
	}
	c.PriorApplied = 10
	c.PriorTerm = 2
	c.SourceGeneration = 3
	c.SchemaGeneration = 4
	c.Spec = bytes.Repeat([]byte("a"), specLen)
	return c
}

func TestSplitCaptureZeroAllocs(t *testing.T) {
	c := benchTestCommand(1024)
	buf := make([]byte, 0, headerBytes+len(c.Spec)+checksumBytes)
	var err error
	buf, err = AppendCommand(buf[:0], c)
	if err != nil {
		t.Fatalf("warmup AppendCommand: %v", err)
	}
	if _, err := OpenCommand(buf); err != nil {
		t.Fatalf("warmup OpenCommand: %v", err)
	}
	t.Run("append_command", func(t *testing.T) {
		allocs := testing.AllocsPerRun(100, func() {
			var err error
			buf, err = AppendCommand(buf[:0], c)
			if err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})
	t.Run("open_command", func(t *testing.T) {
		allocs := testing.AllocsPerRun(100, func() {
			if _, err := OpenCommand(buf); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})
}

func BenchmarkSplitCaptureAppendOpen_4K(b *testing.B) {
	c := benchTestCommand(4096)
	buf := make([]byte, 0, headerBytes+len(c.Spec)+checksumBytes)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		buf, err = AppendCommand(buf[:0], c)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := OpenCommand(buf); err != nil {
			b.Fatal(err)
		}
	}
}
