package pitr

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"
)

func TestSegmentCodecRoundTripAndReuse(t *testing.T) {
	enc := NewSegmentEncoder()
	dec := NewSegmentDecoder()

	for _, comp := range []CompressionKind{CompressionNone, CompressionFlate} {
		comp := comp
		name := "None"
		if comp == CompressionFlate {
			name = "Flate"
		}
		t.Run(name, func(t *testing.T) {
			var prevSHA [32]byte
			for seg := uint64(1); seg <= 3; seg++ {
				enc.Reset(seg, prevSHA, comp)
				want := []WALRecord{
					{LSN: (seg-1)*3 + 1, TimestampUnixNano: int64(seg)*1000 + 10, Kind: RecordPut, Key: []byte("k1"), Value: []byte("value-one-repeated-repeated-repeated")},
					{LSN: (seg-1)*3 + 2, TimestampUnixNano: int64(seg)*1000 + 20, Kind: RecordDelete, Key: []byte("k2"), Value: nil},
					{LSN: (seg-1)*3 + 3, TimestampUnixNano: int64(seg)*1000 + 30, Kind: RecordPut, Key: []byte(""), Value: []byte{}},
				}
				for _, r := range want {
					if err := enc.AppendRecord(r); err != nil {
						t.Fatalf("AppendRecord: %v", err)
					}
				}
				raw, sum, err := enc.Finalize()
				if err != nil {
					t.Fatalf("Finalize: %v", err)
				}
				rawCopy := append([]byte(nil), raw...)

				var got []WALRecord
				hdr, decSum, err := dec.Decode(rawCopy, func(rec WALRecord) error {
					got = append(got, WALRecord{
						LSN:               rec.LSN,
						TimestampUnixNano: rec.TimestampUnixNano,
						Kind:              rec.Kind,
						Key:               append([]byte(nil), rec.Key...),
						Value:             append([]byte(nil), rec.Value...),
					})
					return nil
				})
				if err != nil {
					t.Fatalf("Decode: %v", err)
				}
				if decSum != sum {
					t.Fatalf("SHA256 mismatch: got %x, want %x", decSum, sum)
				}
				if hdr.SegmentID != seg || hdr.FirstLSN != want[0].LSN || hdr.LastLSN != want[len(want)-1].LSN {
					t.Fatalf("unexpected header: %+v", hdr)
				}
				if hdr.PrevSegmentSHA256 != prevSHA {
					t.Fatalf("PrevSegmentSHA256 mismatch")
				}
				if hdr.RecordCount != uint32(len(want)) {
					t.Fatalf("RecordCount: got %d, want %d", hdr.RecordCount, len(want))
				}
				if len(got) != len(want) {
					t.Fatalf("decoded count: got %d, want %d", len(got), len(want))
				}
				for i := range want {
					if got[i].LSN != want[i].LSN ||
						got[i].TimestampUnixNano != want[i].TimestampUnixNano ||
						got[i].Kind != want[i].Kind ||
						!bytes.Equal(got[i].Key, want[i].Key) ||
						!bytes.Equal(got[i].Value, want[i].Value) {
						t.Fatalf("record %d mismatch:\n got=%+v\nwant=%+v", i, got[i], want[i])
					}
				}
				prevSHA = sum
			}
		})
	}
}

func TestSegmentCodecZeroAllocReuse(t *testing.T) {
	enc := NewSegmentEncoder()
	dec := NewSegmentDecoder()
	recs := []WALRecord{
		{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("users/1"), Value: []byte("alice")},
		{LSN: 2, TimestampUnixNano: 200, Kind: RecordPut, Key: []byte("users/2"), Value: []byte("bob")},
		{LSN: 3, TimestampUnixNano: 300, Kind: RecordDelete, Key: []byte("users/1")},
	}

	// Warm up buffers.
	enc.Reset(1, [32]byte{}, CompressionNone)
	for _, r := range recs {
		if err := enc.AppendRecord(r); err != nil {
			t.Fatal(err)
		}
	}
	encoded, _, err := enc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := dec.Decode(encoded, func(rec WALRecord) error { return nil }); err != nil {
		t.Fatal(err)
	}

	allocs := testing.AllocsPerRun(100, func() {
		enc.Reset(1, [32]byte{}, CompressionNone)
		for _, r := range recs {
			if err := enc.AppendRecord(r); err != nil {
				t.Fatal(err)
			}
		}
		buf, _, err := enc.Finalize()
		if err != nil {
			t.Fatal(err)
		}
		var count int
		_, _, err = dec.Decode(buf, func(rec WALRecord) error {
			count += len(rec.Key) + len(rec.Value)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if count == 0 {
			t.Fatal("unexpected zero count")
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op on reused uncompressed SegmentEncoder+SegmentDecoder, got %.1f", allocs)
	}
}

func TestSegmentCodecCorruptionAndValidation(t *testing.T) {
	enc := NewSegmentEncoder()
	dec := NewSegmentDecoder()

	// Empty segment rejected.
	enc.Reset(1, [32]byte{}, CompressionNone)
	if _, _, err := enc.Finalize(); !errors.Is(err, ErrEmptySegment) {
		t.Fatalf("empty segment: got %v, want ErrEmptySegment", err)
	}

	// Non-monotonic LSN rejected.
	enc.Reset(1, [32]byte{}, CompressionNone)
	if err := enc.AppendRecord(WALRecord{LSN: 5, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("a")}); err != nil {
		t.Fatal(err)
	}
	if err := enc.AppendRecord(WALRecord{LSN: 5, TimestampUnixNano: 101, Kind: RecordPut, Key: []byte("b")}); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("duplicate LSN: got %v, want ErrCorrupted", err)
	}
	if err := enc.AppendRecord(WALRecord{LSN: 7, TimestampUnixNano: 102, Kind: RecordPut, Key: []byte("c")}); !errors.Is(err, ErrLSNGap) {
		t.Fatalf("internal LSN gap: got %v, want ErrLSNGap", err)
	}

	// Valid segment for tamper tests.
	enc.Reset(1, [32]byte{}, CompressionFlate)
	if err := enc.AppendRecord(WALRecord{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("k"), Value: []byte("vvvvvvvvvv")}); err != nil {
		t.Fatal(err)
	}
	valid, _, err := enc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	valid = append([]byte(nil), valid...)

	// Bit-flip at header, payload, and checksum positions.
	for _, pos := range []int{0, 10, SegmentHeaderSize, len(valid) - 1} {
		tampered := append([]byte(nil), valid...)
		tampered[pos] ^= 0x01
		if _, _, err := dec.Decode(tampered, nil); !errors.Is(err, ErrCorrupted) {
			t.Fatalf("bit-flip at %d: got %v, want ErrCorrupted", pos, err)
		}
	}

	// Truncation.
	if _, _, err := dec.Decode(valid[:len(valid)-5], nil); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("truncated segment: got %v, want ErrCorrupted", err)
	}

	// Extra trailing byte.
	withExtra := append(append([]byte(nil), valid...), 0x42)
	if _, _, err := dec.Decode(withExtra, nil); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("trailing byte: got %v, want ErrCorrupted", err)
	}

	// Re-signed corrupted payload (invalid flate stream with valid trailing SHA-256).
	badFlate := append([]byte(nil), valid...)
	badFlate[SegmentHeaderSize] ^= 0xFF
	sum := sha256.Sum256(badFlate[:len(badFlate)-SegmentChecksumSize])
	copy(badFlate[len(badFlate)-SegmentChecksumSize:], sum[:])
	if _, _, err := dec.Decode(badFlate, nil); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("bad flate stream: got %v, want ErrCorrupted", err)
	}

	// Re-signed segment with header LSN span larger than RecordCount (internal LSN gap).
	enc.Reset(1, [32]byte{}, CompressionNone)
	if err := enc.AppendRecord(WALRecord{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("k1"), Value: []byte("v1")}); err != nil {
		t.Fatal(err)
	}
	if err := enc.AppendRecord(WALRecord{LSN: 2, TimestampUnixNano: 200, Kind: RecordPut, Key: []byte("k2"), Value: []byte("v2")}); err != nil {
		t.Fatal(err)
	}
	gapRaw, _, err := enc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	gapSeg := append([]byte(nil), gapRaw...)
	// Forge LastLSN in header from 2 -> 5 and re-sign SHA-256.
	gapSeg[24] = 5
	gapSum := sha256.Sum256(gapSeg[:len(gapSeg)-SegmentChecksumSize])
	copy(gapSeg[len(gapSeg)-SegmentChecksumSize:], gapSum[:])
	if _, _, err := dec.DecodeHeader(gapSeg); !errors.Is(err, ErrLSNGap) {
		t.Fatalf("forged internal LSN gap header: got %v, want ErrLSNGap", err)
	}
	if _, _, err := dec.Decode(gapSeg, nil); !errors.Is(err, ErrLSNGap) {
		t.Fatalf("forged internal LSN gap decode: got %v, want ErrLSNGap", err)
	}
}

func FuzzPITRSegmentCodec(f *testing.F) {
	enc := NewSegmentEncoder()
	for _, comp := range []CompressionKind{CompressionNone, CompressionFlate} {
		enc.Reset(1, [32]byte{}, comp)
		_ = enc.AppendRecord(WALRecord{LSN: 1, TimestampUnixNano: 1000, Kind: RecordPut, Key: []byte("k1"), Value: []byte("v1")})
		_ = enc.AppendRecord(WALRecord{LSN: 2, TimestampUnixNano: 2000, Kind: RecordDelete, Key: []byte("k1")})
		if raw, _, err := enc.Finalize(); err == nil {
			f.Add(append([]byte(nil), raw...))
		}
	}
	f.Add([]byte(nil))
	f.Add([]byte("VPIT"))

	f.Fuzz(func(t *testing.T, data []byte) {
		dec := NewSegmentDecoder()
		dec.MaxDecompressedSize = 1 * 1024 * 1024

		var recs []WALRecord
		hdr, sum, err := dec.Decode(data, func(rec WALRecord) error {
			recs = append(recs, WALRecord{
				LSN:               rec.LSN,
				TimestampUnixNano: rec.TimestampUnixNano,
				Kind:              rec.Kind,
				Key:               append([]byte(nil), rec.Key...),
				Value:             append([]byte(nil), rec.Value...),
			})
			return nil
		})
		if err != nil {
			return
		}
		if uint32(len(recs)) != hdr.RecordCount {
			t.Fatalf("decoded %d records, header says %d", len(recs), hdr.RecordCount)
		}

		// Re-encode and verify round-trip stability.
		reEnc := NewSegmentEncoder()
		reEnc.Reset(hdr.SegmentID, hdr.PrevSegmentSHA256, hdr.Compression)
		for _, r := range recs {
			if err := reEnc.AppendRecord(r); err != nil {
				t.Fatalf("re-AppendRecord failed: %v", err)
			}
		}
		reBytes, reSum, err := reEnc.Finalize()
		if err != nil {
			t.Fatalf("re-Finalize failed: %v", err)
		}
		if hdr.Compression == CompressionNone {
			if reSum != sum || !bytes.Equal(reBytes, data) {
				t.Fatalf("uncompressed non-canonical round-trip")
			}
		} else {
			// Flate streams from different encoders may differ in bytes, so decode again and verify records match.
			var count int
			if _, _, err := dec.Decode(reBytes, func(rec WALRecord) error {
				count++
				return nil
			}); err != nil || count != len(recs) {
				t.Fatalf("re-decode flate failed: count=%d want=%d err=%v", count, len(recs), err)
			}
		}
	})
}

func BenchmarkPITRSegmentEncodeDecode(b *testing.B) {
	records := make([]WALRecord, 256)
	for i := range records {
		records[i] = WALRecord{
			LSN:               uint64(i + 1),
			TimestampUnixNano: int64(1_700_000_000_000_000_000) + int64(i)*1000,
			Kind:              RecordPut,
			Key:               []byte(fmt.Sprintf("table/orders/row/%06d", i)),
			Value:             []byte(fmt.Sprintf(`{"order_id":%d,"status":"confirmed","amount":12345}`, i)),
		}
	}

	for _, tc := range []struct {
		name string
		comp CompressionKind
	}{
		{name: "Raw", comp: CompressionNone},
		{name: "Flate", comp: CompressionFlate},
	} {
		b.Run(tc.name, func(b *testing.B) {
			enc := NewSegmentEncoder()
			dec := NewSegmentDecoder()
			// Warm up encoder/decoder buffers.
			enc.Reset(1, [32]byte{}, tc.comp)
			for _, r := range records {
				_ = enc.AppendRecord(r)
			}
			raw, _, err := enc.Finalize()
			if err != nil {
				b.Fatal(err)
			}
			_, _, _ = dec.Decode(raw, func(WALRecord) error { return nil })

			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				enc.Reset(uint64(i+1), [32]byte{}, tc.comp)
				for _, r := range records {
					if err := enc.AppendRecord(r); err != nil {
						b.Fatal(err)
					}
				}
				segBytes, _, err := enc.Finalize()
				if err != nil {
					b.Fatal(err)
				}
				if _, _, err := dec.Decode(segBytes, func(WALRecord) error { return nil }); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
