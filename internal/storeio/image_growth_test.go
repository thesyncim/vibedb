package storeio

import (
	"encoding/binary"
	"os"
	"testing"
)

func TestExtendedImageJournal(t *testing.T) {
	r, path := createTestAdaptiveJournal(t, 0, 2<<20)
	p := r.Position()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	p.Header.Capacity = RecoveryJournalMaxCapacityBytes
	p.Offset = p.Header.Capacity
	var d ImageDelta
	if err := p.growImage(&d, "items", 512); err != nil {
		t.Fatal(err)
	}
	_, off, size, raw, err := d.Take()
	if err != nil || off != 0 || size != recoveryJournalRegionStart+p.Header.Capacity || p.Header.Capacity <= RecoveryJournalMaxCapacityBytes {
		t.Fatal(off, size, err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err = f.Truncate(int64(size)); err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteAt(raw, 0); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	j := reopenTestJournal(t, path)
	defer j.Close()
	if j.capacityLimit() != RecoveryJournalMaxCapacityBytes || j.header.MaxCapacity != 2<<20 {
		t.Fatal("write profile changed")
	}
	if err = j.RecycleForClose(j.BaseGeneration(), false); err != nil {
		t.Fatal(err)
	}
	info, err := j.file.Stat()
	if err != nil || info.Size() != recoveryJournalRegionStart+4096 {
		t.Fatal(info, err)
	}
	for _, h := range []RecoveryJournalHeader{p.Header, j.header} {
		slot, err := EncodeRecoveryJournalHeader(raw[:RecoveryJournalHeaderSize], h)
		if err != nil {
			t.Fatal(err)
		}
		slot[88] ^= byte(recoveryJournalFlagExtendedImage)
		const end = RecoveryJournalHeaderSize - 8
		sum := PageChecksum(slot[:end])
		binary.LittleEndian.PutUint32(slot[end:], sum)
		binary.LittleEndian.PutUint32(slot[end+4:], ^sum)
		if _, err = DecodeRecoveryJournalHeader(slot); err == nil {
			t.Fatal("accepted inconsistent extension flag")
		}
	}
	p.Offset = ReplicaJournalMaxBytes
	p.Header.Capacity = p.Offset
	if err = p.growImage(&d, "items", 512); err != ErrJournalGap {
		t.Fatal("expected journal gap", err)
	}
}

func BenchmarkExtendedImageGrowth(b *testing.B) {
	var p RecoveryPosition
	p.Header = RecoveryJournalHeader{StoreID: [16]byte{1}, JournalID: [16]byte{2}, PageSize: 4096, SectorSize: 512, BaseGeneration: 1, AdaptiveCapacity: true, InitialCapacity: 65536, MaxCapacity: 2 << 20, Capacity: RecoveryJournalMaxCapacityBytes}
	p.Offset = p.Header.Capacity
	d := make(ImageDelta, 0, 2048)
	b.ReportAllocs()
	for b.Loop() {
		q := p
		d = d[:0]
		if err := q.growImage(&d, "items", 512); err != nil {
			b.Fatal(err)
		}
	}
}

// A sparse file exercises high offsets without writing a multi-GiB journal.
func TestExtendedImageWideOffsets(t *testing.T) {
	r, _ := createTestAdaptiveJournal(t, 0, 2<<20)
	defer r.Close()
	p := r.Position()
	const high = uint64(4 << 30)
	p.Header.Capacity = high
	p.Offset = high
	var d ImageDelta
	if err := p.growImage(&d, "items", 512); err != nil {
		t.Fatal(err)
	}
	_, _, size, slots, err := d.Take()
	if err != nil || size != high+(1<<20)+recoveryJournalRegionStart {
		t.Fatal(size, err)
	}
	h, err := DecodeRecoveryJournalHeader(slots)
	if err != nil || h != p.Header {
		t.Fatal(h, err)
	}
	if err = r.file.Truncate(int64(size)); err != nil {
		t.Fatal(err)
	}
	var sector [512]byte
	if _, err = EncodeRecoveryRecord(sector[:], 512, RecoveryRecord{Sequence: 1, Generation: 2, Kind: RecoveryRecordKindPut, Key: []byte("high"), Value: []byte("value")}); err != nil {
		t.Fatal(err)
	}
	if _, err = r.file.WriteAt(sector[:], int64(p.FileOffset())); err != nil {
		t.Fatal(err)
	}
	var stream recoveryRecordStream
	if err = stream.open(r.file, h.Capacity); err != nil {
		t.Fatal(err)
	}
	rec, n, err := stream.record(high, 512, 1)
	if err != nil || n != 512 || string(rec.Key) != "high" || string(rec.Value) != "value" || cap(stream.buffer) > recoveryReadWindowBytes {
		t.Fatal(n, cap(stream.buffer), err)
	}
	// A forged length must not expand the read window to the file size.
	binary.LittleEndian.PutUint32(sector[28:], 1<<31)
	if _, err = r.file.WriteAt(sector[:], recoveryJournalRegionStart); err != nil {
		t.Fatal(err)
	}
	if _, _, err = stream.record(0, 512, 1); err == nil || cap(stream.buffer) > recoveryReadWindowBytes {
		t.Fatal(cap(stream.buffer), err)
	}
	h.Capacity = ReplicaJournalMaxBytes + 512
	if _, err = EncodeRecoveryJournalHeader(slots, h); err == nil {
		t.Fatal("accepted file size beyond signed offsets")
	}
}
