package storeio

import (
	"bytes"
	"encoding/binary"
	"math/rand/v2"
	"testing"
)

func TestImagePackMixedBlocks(t *testing.T) {
	var d ImageDelta
	const size = 3*imageBlock + 17
	const start = 1<<32 + recoveryJournalRegionStart
	raw, err := d.reserve("test.vjc.rjournal", start, 0, size)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(123, 456))
	for i := imageBlock; i < len(raw); i++ {
		raw[i] = byte(rng.Uint32())
	}
	want := bytes.Clone(raw)
	if err = d.compact(); err != nil || len(d) >= size {
		t.Fatal(len(d), err)
	}
	var z ImageInflater
	for _, fault := range []string{"none", "oversize", "zero-block", "trailing", "short", "offset", "overflow"} {
		test := ImageDelta(bytes.Clone(d))
		switch fault {
		case "oversize":
			binary.LittleEndian.PutUint64(test[9:], RecoveryJournalMaxCapacityBytes+1)
		case "zero-block":
			binary.LittleEndian.PutUint32(test[21+int(test[0]):], 0)
		case "trailing":
			test = append(test, 0)
			binary.LittleEndian.PutUint32(test[17:], binary.LittleEndian.Uint32(test[17:])+1)
		case "short":
			test = test[:len(test)-1]
			binary.LittleEndian.PutUint32(test[17:], binary.LittleEndian.Uint32(test[17:])-1)
		case "overflow":
			binary.LittleEndian.PutUint64(test[1:], packedImageOffset|(recoveryJournalRegionStart+ReplicaJournalMaxBytes-size+1))
		case "offset":
			binary.LittleEndian.PutUint64(test[1:], packedImageOffset|1)
		}
		_, off, _, got, err := z.Take(&test)
		if fault == "none" {
			if err != nil || off != start || !bytes.Equal(got, want) {
				t.Fatal("wrong content", err)
			}
		} else if err == nil {
			t.Fatal("accepted", fault)
		}
	}
}

func BenchmarkImagePack(b *testing.B) {
	raw := bytes.Repeat([]byte("row-0123456789ab"), 1<<16)
	var d ImageDelta
	var z ImageInflater
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	for b.Loop() {
		d = d[:0]
		dst, err := d.reserve("test.vjc.rjournal", recoveryJournalRegionStart, 0, uint64(len(raw)))
		if err != nil {
			b.Fatal(err)
		}
		copy(dst, raw)
		if err = d.compact(); err != nil {
			b.Fatal(err)
		}
		rest := d
		if _, _, _, _, err = z.Take(&rest); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(len(d)), "wire-B/op")
}

func TestImagePackIncompressiblePrefix(t *testing.T) {
	var d ImageDelta
	data, err := d.reserve("test.vjc.rjournal", recoveryJournalRegionStart, 0, imageBlock)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(45, 99))
	for i := range data {
		data[i] = byte(rng.Uint32())
	}
	want := bytes.Clone(d)
	if _, err = d.reserve("second.vjc.rjournal", recoveryJournalRegionStart, 0, uint64(MaxImageDelta-imageBlock)); err != ErrJournalGap || !bytes.Equal(d, want) {
		t.Fatal("overflow changed raw entry", err)
	}
}

func TestImagePackPreservesDecisionAndHeader(t *testing.T) {
	var d ImageDelta
	marker, refs := imageDecisionFixture(t, 2)
	m, err := d.reserve("txn.vtm", txnMarkerRegionStart, 0, uint64(len(marker)))
	if err != nil {
		t.Fatal(err)
	}
	copy(m, marker)
	for _, name := range []string{"a", "b"} {
		hdr, err := d.reserve(name, 0, 1<<20, recoveryJournalRegionStart)
		if err != nil {
			t.Fatal(err)
		}
		hdr[0] = name[0]
		data, err := d.reserve(name, recoveryJournalRegionStart, 0, imageBlock)
		if err != nil {
			t.Fatal(err)
		}
		for i := range data {
			data[i] = name[0]
		}
	}
	if err := d.compact(); err != nil {
		t.Fatal(err)
	}
	if err := d.Finish(); err != nil {
		t.Fatal(err)
	}
	var z ImageInflater
	name, _, _, raw, err := z.Take(&d)
	if err != nil || string(name) != "txn.vtm" || !bytes.Equal(raw, marker) {
		t.Fatal("marker", err)
	}
	decision, _, err := decodeTxnMarkerRecord(raw, 1)
	if err != nil || decision.Targets[1] != refs[1] {
		t.Fatal("target", err)
	}
	for _, expected := range []string{"a", "b"} {
		name, off, size, hdr, err := z.Take(&d)
		if err != nil || string(name) != expected || off != 0 || size != 1<<20 || hdr[0] != expected[0] {
			t.Fatal("header", err)
		}
		name, off, size, data, err := z.Take(&d)
		if err != nil || string(name) != expected || off != recoveryJournalRegionStart || size != 0 || !bytes.Equal(data, bytes.Repeat([]byte{expected[0]}, imageBlock)) {
			t.Fatal("data", err)
		}
	}
	if len(d) != 0 {
		t.Fatal("trailing bytes")
	}
}

func TestImagePackLateSavings(t *testing.T) {
	var d ImageDelta
	data, err := d.reserve("test.vjc.rjournal", recoveryJournalRegionStart, 0, 6*imageBlock+31)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(45, 99))
	for i := range data {
		if i/imageBlock != 4 {
			data[i] = byte(rng.Uint32())
		}
	}
	want := bytes.Clone(data)
	if err = d.compact(); err != nil || len(d) >= len(want) {
		t.Fatal(len(d), err)
	}
	var z ImageInflater
	_, _, _, got, err := z.Take(&d)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatal("late savings damaged raw prefix", err)
	}
}

func packedStreamFixture(t testing.TB) (*RecoveryJournal, RecoveryPosition) {
	t.Helper()
	r, p, _ := imageBatchFixture(t, 1)
	for _, n := range []int{32 << 10, 96 << 10, 48 << 10, 48 << 10} {
		entry := []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("key"), Value: bytes.Repeat([]byte{7}, n)}}
		if _, err := r.AppendBatch(r.LiveEndGeneration()+1, entry); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Sync(false); err != nil {
		t.Fatal(err)
	}
	return r, p
}

func TestImagePackStreamingValidation(t *testing.T) {
	r, p := packedStreamFixture(t)
	var d ImageDelta
	if err := r.appendPacked(&d, "items", p); err != nil {
		t.Fatal(err)
	}
	var z ImageInflater
	_, _, _, data, err := z.Take(&d)
	if err != nil {
		t.Fatal(err)
	}
	raw := make([]byte, r.cursor-p.Offset)
	if _, err := r.file.ReadAt(raw, int64(p.FileOffset())); err != nil || !bytes.Equal(raw, data) {
		t.Fatal("wrong streamed bytes", err)
	}
	raw[len(raw)-1024] ^= 1
	if _, err := r.file.WriteAt(raw, int64(p.FileOffset())); err != nil {
		t.Fatal(err)
	}
	if err := r.appendPacked(&d, "items", p); err == nil || len(d) != 0 {
		t.Fatal("published partial journal", err, len(d))
	}
}

func BenchmarkJournalOverflowPack(b *testing.B) {
	r, p, _ := imageBatchFixture(b, 1)
	entry := []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("k"), Value: make([]byte, 48<<10)}}
	for range 20 {
		if _, err := r.AppendBatch(r.LiveEndGeneration()+1, entry); err != nil {
			b.Fatal(err)
		}
	}
	if err := r.Sync(false); err != nil {
		b.Fatal(err)
	}
	var d ImageDelta
	if err := r.appendPacked(&d, "items", p); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(r.cursor - p.Offset))
	for b.Loop() {
		d = d[:0]
		if err := r.appendPacked(&d, "items", p); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(len(d)), "wire-B/op")
}
