package storeio

import (
	"errors"
	"io"
	"os"
	"testing"
)

func packedDeltaEntries(t testing.TB) []RecoveryBatchEntry {
	t.Helper()
	v, err := AppendRecoveryFieldDeltaValue(nil, RecoveryFieldDeltaOpSetInt64, 1<<32, []byte(`"val":`))
	if err != nil {
		t.Fatal(err)
	}
	entries := make([]RecoveryBatchEntry, 64)
	for i := range entries {
		entries[i] = RecoveryBatchEntry{Kind: RecoveryRecordKindFieldDelta, Key: AppendOrderedInt64Key(nil, int64(700+i)), Value: v}
	}
	return entries
}

func BenchmarkPackedJournalWindow(b *testing.B) {
	entries := packedDeltaEntries(b)
	h := RecoveryJournalHeader{SectorSize: RecoveryJournalPackedAlignment, BaseGeneration: 1, Capacity: 64 << 10}
	// Charge manager creation and one increasing burst together. Elide disk IO.
	b.ReportAllocs()
	for b.Loop() {
		j := newRecoveryJournalManager(os.Stdout, h)
		j.nextSequence = 1
		j.writeAt = func(p []byte, _ int64) (int, error) { return len(p), nil }
		for _, n := range [...]int{1, 8, 16, 24, 31, 32, 48, 60} {
			if _, err := j.AppendDeltaBatch(max(j.header.BaseGeneration, j.deltaEndGeneration)+uint64(n), entries[:n]); err != nil {
				b.Fatal(n, err)
			}
		}
	}
}

func TestPackedJournalWorkspace(t *testing.T) {
	entries := packedDeltaEntries(t)
	f, err := os.CreateTemp(t.TempDir(), "burst-*")
	if err != nil {
		t.Fatal(err)
	}
	h := testJournalHeader(t, 2<<20)
	h.SectorSize = RecoveryJournalPackedAlignment
	j, err := CreateRecoveryJournal(f, h)
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if j.scratch != nil {
			_ = j.Close()
		}
	})
	first := &j.scratch[0]
	cursor, seq := j.Cursor(), j.NextSequence()
	j.writeAt = func([]byte, int64) (int, error) { return 0, io.ErrClosedPipe }
	if _, err = j.AppendDeltaBatch(33, entries[:32]); !errors.Is(err, io.ErrClosedPipe) || j.Cursor() != cursor || j.NextSequence() != seq {
		t.Fatal("failed write advanced journal", err)
	}
	j.writeAt = f.WriteAt
	burst := func() {
		for _, n := range [...]int{1, 8, 16, 24, 31, 32, 48, 60} {
			if _, err := j.AppendDeltaBatch(max(j.header.BaseGeneration, j.deltaEndGeneration)+uint64(n), entries[:n]); err != nil {
				t.Fatal(n, err)
			}
		}
	}
	if n := testing.AllocsPerRun(20, burst); n != 0 {
		t.Fatalf("burst allocated %g", n)
	}
	if j.vjwCompressor != nil || j.vjwRaw != nil {
		t.Fatal("small writes acquired compressor")
	}
	for _, n := range [...]int{63, 64} {
		if _, err := j.AppendDeltaBatch(max(j.header.BaseGeneration, j.deltaEndGeneration)+uint64(n), entries[:n]); err != nil {
			t.Fatal(n, err)
		}
	}
	if first != &j.scratch[0] {
		t.Fatal("direct scratch grew during burst")
	}
	cursor, seq = j.Cursor(), j.NextSequence()
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	if j.scratch != nil || j.vjwRaw != nil || j.vjwCompressor != nil {
		t.Fatal("retained closed writer scratch")
	}
	reopened := reopenTestJournal(t, f.Name())
	defer reopened.Close()
	if reopened.Cursor() != cursor || reopened.NextSequence() != seq {
		t.Fatal("did not recover burst")
	}
}
