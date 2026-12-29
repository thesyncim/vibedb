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
	var reader ImageDelta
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
	// A recycled source can grow while its mirror still has room. Only
	// the record belongs at the mirror offset, not the source headers.
	mirror := p
	mirror.Header.Capacity = end.Header.Capacity
	mirror.Offset = 512
	next, raw, err := r.ReadCommit("items", p, &reader)
	if err != nil {
		t.Fatal(err)
	}
	translated, record, err := mirror.TranslateCommit(&reader, "items", p, next, raw)
	if err != nil || translated.Header != mirror.Header || translated.Offset != mirror.Offset+end.Offset || !bytes.Equal(record, want[len(want)-int(end.Offset):]) {
		t.Fatal(translated.Offset, len(record), err)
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

func TestTranslateStandaloneCommit(t *testing.T) {
	r, _ := createTestAdaptiveJournal(t, 64<<10, 1<<20)
	defer r.Close()
	dst := r.Position()
	dst.Offset = dst.Header.Capacity
	src := dst
	src.Offset = 0

	var d ImageDelta
	for _, kind := range []uint16{RecoveryRecordKindPut, RecoveryRecordKindDelete} {
		key := []byte("split-key")
		var value []byte
		if kind == RecoveryRecordKindPut {
			value = []byte("content")
		}
		// The source has recycled while the mirror is at its growth boundary.
		buf := make([]byte, 512)
		_, err := EncodeRecoveryRecord(buf, src.Header.SectorSize, RecoveryRecord{Kind: kind, Key: key, Value: value, Generation: src.Generation + 1, Sequence: src.Sequence})
		if err != nil {
			t.Fatal(err)
		}
		next := src
		next.Offset += uint64(len(buf))
		next.Generation++
		next.Sequence++
		read := func() (RecoveryPosition, []byte) {
			raw := append(d[:0], buf...)
			d = raw[:0]
			out, b, e := dst.TranslateCommit(&d, "items", src, next, raw)
			if e != nil {
				t.Fatal(e)
			}
			return out, b
		}
		end, raw := read()
		if end.Generation != dst.Generation+1 || end.Sequence != next.Sequence || end.Offset != dst.Offset+512 {
			t.Fatal(end)
		}
		if kind == RecoveryRecordKindPut {
			delta := ImageDelta(raw)
			_, off, size, h, e := delta.Take()
			if e != nil || off != 0 || size != recoveryJournalRegionStart+end.Header.Capacity || len(h) != recoveryJournalRegionStart || end.Header.Capacity <= dst.Header.Capacity {
				t.Fatal(e, off, size, len(h))
			}
			_, off, _, raw, e = delta.Take()
			if e != nil || off != dst.FileOffset() || len(delta) != 0 {
				t.Fatal(e, off)
			}
		}
		rec, _, err := DecodeRecoveryRecord(raw, dst.Header.SectorSize, dst.Sequence)
		if err != nil || rec.Generation != end.Generation || rec.Kind != kind || !bytes.Equal(rec.Key, key) || !bytes.Equal(rec.Value, value) {
			t.Fatal(rec, err)
		}
		if n := testing.AllocsPerRun(25, func() { read() }); n != 0 {
			t.Fatalf("translation allocated %g", n)
		}
		stale := dst
		stale.Generation--
		if _, _, err := stale.TranslateCommit(&d, "items", src, next, buf); err != ErrJournalGap {
			t.Fatal("translated stale keyed record", err)
		}
		buf[RecoveryJournalRecordPrefixSize] ^= 1
		if _, _, err := dst.TranslateCommit(&d, "items", src, next, buf); err == nil {
			t.Fatal("corrupt key passed")
		}
		src, dst = next, end
	}
}
