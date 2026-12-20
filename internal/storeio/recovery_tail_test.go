package storeio

import (
	"bytes"
	"testing"
)

func TestReadCommitGrowth(t *testing.T) {
	r, _ := createTestAdaptiveJournal(t, 64<<10, 1<<20)
	defer r.Close()
	p := r.Position()
	entries := []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("a"), Value: bytes.Repeat([]byte("v"), 70<<10)}}
	if _, err := r.AppendBatch(p.Generation+1, entries); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(false); err != nil {
		t.Fatal(err)
	}
	end := r.Position()
	if end.Header == p.Header {
		t.Fatal("expected growth")
	}
	var want ImageDelta
	if err := r.AppendImage(&want, "items", p); err != nil {
		t.Fatal(err)
	}
	var reader RecoveryReader
	read := func() {
		next, raw, err := r.ReadCommit("items", p, &reader)
		if err != nil || next != end || !bytes.Equal(raw, want) {
			t.Fatalf("growth mismatch end=%v raw=%d expected=%d err=%v", next == end, len(raw), len(want), err)
		}
	}
	read()
	if allocs := testing.AllocsPerRun(25, read); allocs != 0 {
		t.Fatalf("growth allocated %v", allocs)
	}
	stale := p
	stale.Header.BaseSequence++
	if _, _, err := r.ReadCommit("items", stale, &reader); err != ErrJournalGap {
		t.Fatal("accepted wrong base", err)
	}
	if err := r.Recycle(end.Generation, false); err != nil {
		t.Fatal(err)
	}
	if _, err := r.AppendBatch(end.Generation+1, entries); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(false); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.ReadCommit("items", p, &reader); err != ErrJournalGap {
		t.Fatal("accepted recycled history", err)
	}
}
