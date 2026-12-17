package replicatedstate

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/replication"
)

func splitReceiptFixture(t testing.TB) ([]byte, replication.CommandView, [32]byte) {
	t.Helper()
	m, cmd, manifest := directReceiptFixture(t)
	snap, err := m.SplitReceiptCut()
	if err != nil {
		t.Fatal(err)
	}
	var dst bytes.Buffer
	if err := snap.WriteSplitReceipts(&dst); err != nil {
		t.Fatal(err)
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	if dst.Len() != splitReceiptBytes {
		t.Fatalf("size=%d", dst.Len())
	}
	return dst.Bytes(), cmd, manifest
}

func TestSplitCommitReceipt(t *testing.T) {
	raw, cmd, manifest := splitReceiptFixture(t)
	lookup := func(cmd replication.CommandView) (int64, bool) {
		return SplitCommitReceipt(bytes.NewReader(raw), int64(len(raw)), cmd, manifest)
	}
	cmd.OwnershipEpoch++
	cmd.RouteGeneration++
	cmd.ReplicaSetVersion++
	if rows, ok := lookup(cmd); !ok || rows != 1 {
		t.Fatalf("split receipt=%d,%t", rows, ok)
	}
	for _, change := range []func(*replication.CommandView){
		func(c *replication.CommandView) { c.GroupID[0]++ },
		func(c *replication.CommandView) { c.TopologyRecoveryEpoch++ },
		func(c *replication.CommandView) { c.ActivePolicyGeneration++ },
		func(c *replication.CommandView) { c.SchemaGeneration++ },
		func(c *replication.CommandView) { c.ClientSequence++ },
		func(c *replication.CommandView) { c.Fingerprint[0]++ },
		func(c *replication.CommandView) { c.Tenant = []byte("foreign") },
	} {
		other := cmd
		change(&other)
		if _, ok := lookup(other); ok {
			t.Fatal("foreign receipt")
		}
	}
	for i := range raw {
		raw[i] ^= 1
		if _, ok := lookup(cmd); ok {
			t.Fatalf("corruption accepted at byte %d", i)
		}
		raw[i] ^= 1
	}
	for n := 0; n < len(raw); n++ {
		if _, ok := SplitCommitReceipt(bytes.NewReader(raw[:n]), int64(n), cmd, manifest); ok {
			t.Fatalf("truncation accepted at byte %d", n)
		}
	}
}

func BenchmarkSplitCommitReceipt(b *testing.B) {
	raw, cmd, manifest := splitReceiptFixture(b)
	r := bytes.NewReader(raw)
	b.ReportAllocs()
	for b.Loop() {
		if _, ok := SplitCommitReceipt(r, int64(len(raw)), cmd, manifest); !ok {
			b.Fatal("no proof")
		}
	}
}

func TestSplitCommitReceiptReopen(t *testing.T) {
	raw, cmd, manifest := splitReceiptFixture(t)
	path := filepath.Join(t.TempDir(), "receipts")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if rows, ok := SplitCommitReceipt(f, int64(len(raw)), cmd, manifest); !ok || rows != 1 {
		t.Fatalf("rows=%d ok=%v", rows, ok)
	}
}

func BenchmarkSplitCommitReceiptFile(b *testing.B) {
	raw, cmd, manifest := splitReceiptFixture(b)
	path := filepath.Join(b.TempDir(), "receipts")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		b.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	b.ReportAllocs()
	for b.Loop() {
		if _, ok := SplitCommitReceipt(f, int64(len(raw)), cmd, manifest); !ok {
			b.Fatal("no proof")
		}
	}
}
