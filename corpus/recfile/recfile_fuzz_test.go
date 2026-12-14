package recfile

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func buildFuzzSeed(cfg Config, recs [][]byte) []byte {
	body := make([]byte, 0, len(recs)*int(cfg.RecordSize))
	for _, r := range recs {
		body = append(body, r...)
	}
	hdr := Header{
		Magic:      magicBytes,
		RecordSize: cfg.RecordSize,
		KeyOffset:  cfg.KeyOffset,
		KeyLen:     cfg.KeyLen,
		Count:      uint64(len(recs)),
		SchemaTag:  cfg.SchemaTag,
		Flags:      cfg.Flags,
	}
	out := make([]byte, HeaderSize+len(body))
	encodeHeaderUnchecked(out[:HeaderSize], hdr)
	copy(out[HeaderSize:], body)
	sum := computeFileChecksum(out[:HeaderSize], body)
	binary.LittleEndian.PutUint64(out[headerChecksumOff:headerChecksumEnd], sum)
	return out
}

func FuzzDecodeHeader(f *testing.F) {
	seeds := [][]byte{
		{},
		[]byte("VREC0001"),
		buildFuzzSeed(Config{RecordSize: 16}, nil),
		buildFuzzSeed(Config{RecordSize: 16, KeyOffset: 0, KeyLen: 4, Flags: KeyOrderUint32LE}, nil),
		buildFuzzSeed(Config{RecordSize: 24, KeyOffset: 8, KeyLen: 8, Flags: KeyOrderUint64LE | FlagAllowDuplicateKeys}, nil),
		buildFuzzSeed(Config{RecordSize: 12, KeyOffset: 2, KeyLen: 6, Flags: KeyOrderBytes | FlagAllowDuplicateKeys}, nil),
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		hdr, err := DecodeHeader(data)
		if err != nil {
			return
		}
		var roundtrip [HeaderSize]byte
		if err := EncodeHeader(roundtrip[:], hdr); err != nil {
			t.Fatalf("EncodeHeader failed on decoded header %+v: %v", hdr, err)
		}
		if !bytes.Equal(roundtrip[:], data[:HeaderSize]) {
			t.Fatalf("roundtrip mismatch: got %x, want %x", roundtrip[:], data[:HeaderSize])
		}
	})
}

func FuzzOpenBytes(f *testing.F) {
	u32Seed := buildFuzzSeed(
		Config{RecordSize: 12, KeyOffset: 0, KeyLen: 4, SchemaTag: 1, Flags: KeyOrderUint32LE | FlagAllowDuplicateKeys},
		[][]byte{
			makeUint32Record(12, 0, 1, 1),
			makeUint32Record(12, 0, 1, 2),
			makeUint32Record(12, 0, 9, 3),
		},
	)
	u64Seed := buildFuzzSeed(
		Config{RecordSize: 16, KeyOffset: 4, KeyLen: 8, SchemaTag: 2, Flags: KeyOrderUint64LE},
		[][]byte{
			makeUint64Record(16, 4, 10, 1),
			makeUint64Record(16, 4, 20, 2),
		},
	)
	bytesSeed := buildFuzzSeed(
		Config{RecordSize: 10, KeyOffset: 2, KeyLen: 4, SchemaTag: 3, Flags: KeyOrderBytes | FlagAllowDuplicateKeys},
		[][]byte{
			makeBytesRecord(10, 2, []byte("aaaa"), 1),
			makeBytesRecord(10, 2, []byte("bbbb"), 2),
		},
	)
	emptySeed := buildFuzzSeed(Config{RecordSize: 8}, nil)

	f.Add(emptySeed)
	f.Add(u32Seed)
	f.Add(u64Seed)
	f.Add(bytesSeed)
	f.Add([]byte("not a recfile"))
	f.Add(u32Seed[:HeaderSize-1])
	f.Add(append([]byte(nil), u32Seed[:len(u32Seed)-1]...))

	f.Fuzz(func(t *testing.T, data []byte) {
		for _, verify := range []bool{true, false} {
			r, err := OpenBytes(data, WithVerifyChecksum(verify))
			if err != nil {
				continue
			}
			recSize := r.RecordSize()
			count := r.Count()
			dst := make([]byte, recSize)

			if count > 0 {
				if !r.At(0, dst) {
					t.Fatal("At(0) failed on non-empty reader")
				}
				if !r.At(count-1, dst) {
					t.Fatal("At(count-1) failed on non-empty reader")
				}
				sl, ok := r.AtSlice(0)
				if !ok || len(sl) != int(recSize) || cap(sl) != int(recSize) {
					t.Fatalf("AtSlice(0) invalid: len=%d cap=%d ok=%v", len(sl), cap(sl), ok)
				}
				h := r.Header()
				if h.HasKey() {
					key := sl[h.KeyOffset : h.KeyOffset+h.KeyLen]
					_ = r.FindBytes(key, dst)
					_, _ = r.RangeBytes(key)
					r.ForEachRangeBytes(key, func(rec []byte) bool {
						return len(rec) == int(recSize) && cap(rec) == int(recSize)
					})
					if h.KeyOrder() == KeyOrderUint32LE && len(key) == 4 {
						k := binary.LittleEndian.Uint32(key)
						_ = r.FindUint32(k, dst)
						_, _ = r.RangeUint32(k)
						r.ForEachRangeUint32(k, func([]byte) bool { return false })
					}
					if h.KeyOrder() == KeyOrderUint64LE && len(key) == 8 {
						k := binary.LittleEndian.Uint64(key)
						_ = r.FindUint64(k, dst)
						_, _ = r.RangeUint64(k)
						r.ForEachRangeUint64(k, func([]byte) bool { return false })
					}
				}
			}
			_ = r.VerifyOrder()
			if verify {
				if err := r.VerifyChecksum(); err != nil {
					t.Fatalf("VerifyChecksum failed after verified OpenBytes: %v", err)
				}
			}
			_ = r.Close()
		}
	})
}
