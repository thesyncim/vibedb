package storeio

import (
	"encoding/binary"
	"fmt"
	"os"
	"testing"
)

func imageBatchFixture(t testing.TB, count int) (*RecoveryJournal, RecoveryPosition, []byte) {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "journal")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	r, err := CreateRecoveryJournal(f, RecoveryJournalHeader{StoreID: [16]byte{1}, JournalID: [16]byte{2}, PageSize: 4096, SectorSize: RecoveryJournalMinSectorSize, BaseGeneration: 1, Capacity: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	p := r.Position()
	entries := make([]RecoveryBatchEntry, count)
	for i := range entries {
		entries[i] = RecoveryBatchEntry{Kind: RecoveryRecordKindPut, Key: []byte(fmt.Sprintf("k%06d", i)), Value: []byte("value")}
	}
	for gen := uint64(2); gen < 5; gen++ {
		if _, err := r.AppendBatch(gen, entries); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Sync(false); err != nil {
		t.Fatal(err)
	}
	var delta ImageDelta
	if err := r.AppendImage(&delta, "items", p); err != nil {
		t.Fatal(err)
	}
	_, _, _, data, err := delta.Take()
	if err != nil {
		t.Fatal(err)
	}
	return r, p, data
}

func BenchmarkJournalImageBatches(b *testing.B) {
	for _, count := range []int{1, 64, 256} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			r, p, data := imageBatchFixture(b, count)
			b.Run("publish", func(b *testing.B) {
				var d ImageDelta
				if err := r.AppendImage(&d, "items", p); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				for b.Loop() {
					d = d[:0]
					if err := r.AppendImage(&d, "items", p); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("receive", func(b *testing.B) {
				var decoder ImageDecoder
				dst := make([]RecoveryBatchEntry, 0, 3*count)
				b.ReportAllocs()
				for b.Loop() {
					rows, err := decoder.ImageRows(dst, p.Header, data, TxnMarkerHeader{}, nil)
					if err != nil || len(rows) != 3*count {
						b.Fatal(len(rows), err)
					}
					clear(rows)
				}
			})
		})
	}
}

func TestImageBatchReuse(t *testing.T) {
	r, p, data := imageBatchFixture(t, 256)
	var d ImageDelta
	var decoder ImageDecoder
	dst := make([]RecoveryBatchEntry, 1, 769)
	dst[0].Key = []byte("prefix")
	allocs := testing.AllocsPerRun(30, func() {
		d = d[:0]
		if err := r.AppendImage(&d, "items", p); err != nil {
			t.Fatal(err)
		}
		rows, err := decoder.ImageRows(dst, p.Header, data, TxnMarkerHeader{}, nil)
		if err != nil || len(rows) != 769 || string(rows[0].Key) != "prefix" || string(rows[257].Key) != "k000000" || string(rows[768].Key) != "k000255" {
			t.Fatal(len(rows), err)
		}
		clear(rows[1:])
	})
	if allocs != 0 {
		t.Fatalf("warm publish and receive: %g allocations", allocs)
	}
}

func TestImageBatchRejectsDuplicateKeyWithValidChecksum(t *testing.T) {
	r, p, data := imageBatchFixture(t, 64)
	// Corrupt the second key in the last record so rejection has to
	// release rows already decoded into the caller's backing array.
	last := data[2*(len(data)/3):]
	key := RecoveryJournalRecordPrefixSize + RecoveryBatchEntryHeaderSize
	second := key + len("k000000") + len("value") + RecoveryBatchEntryHeaderSize
	copy(last[second:], last[key:key+len("k000000")])
	end := RecoveryJournalRecordPrefixSize + int(binary.LittleEndian.Uint32(last[28:]))
	crc := PageChecksum(last[:end])
	binary.LittleEndian.PutUint32(last[end:], crc)
	binary.LittleEndian.PutUint32(last[end+4:], ^crc)
	if _, err := r.file.WriteAt(data, int64(p.FileOffset())); err != nil {
		t.Fatal(err)
	}
	var delta ImageDelta
	if err := r.AppendImage(&delta, "items", p); err == nil {
		t.Fatal("published duplicate")
	}
	var decoder ImageDecoder
	dst := make([]RecoveryBatchEntry, 192)
	if _, err := decoder.ImageRows(dst[:0], p.Header, data, TxnMarkerHeader{}, nil); err == nil {
		t.Fatal("accepted duplicate")
	}
	for i, row := range dst {
		if row.Key != nil || row.Value != nil {
			t.Fatalf("row %d retained rejected frame", i)
		}
	}
}
