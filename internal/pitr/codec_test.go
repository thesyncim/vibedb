package pitr

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"testing"
)

func TestSegmentCodecRoundTripAndReuse(t *testing.T) {
	enc := NewSegmentEncoder()
	dec := NewSegmentDecoder()

	for _, comp := range []CompressionKind{CompressionNone, CompressionLZ4} {
		comp := comp
		name := "None"
		if comp == CompressionLZ4 {
			name = "LZ4"
		}
		t.Run(name, func(t *testing.T) {
			var prevSHA [32]byte
			for seg := uint64(1); seg <= 3; seg++ {
				enc.Reset(seg, prevSHA, comp)
				want := []WALRecord{
					{LSN: (seg-1)*3 + 1, TimestampUnixNano: int64(seg)*1000 + 10, Kind: RecordPut, Key: []byte("k1"), Value: []byte("value-one-repeated-repeated-repeated-repeated-repeated-repeated")},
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
				if hdr.Version != segmentFormatVersion {
					t.Fatalf("Version: got %d, want %d", hdr.Version, segmentFormatVersion)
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
	recs := []WALRecord{
		{LSN: 1, TimestampUnixNano: 1_700_000_000_000_000_100, Kind: RecordPut, Key: []byte("users/1"), Value: []byte("alice-repeated-repeated-repeated-repeated")},
		{LSN: 2, TimestampUnixNano: 1_700_000_000_000_000_200, Kind: RecordPut, Key: []byte("users/2"), Value: []byte("bob-repeated-repeated-repeated-repeated")},
		{LSN: 3, TimestampUnixNano: 1_700_000_000_000_000_300, Kind: RecordDelete, Key: []byte("users/1")},
	}

	for _, tc := range []struct {
		name string
		comp CompressionKind
	}{
		{"None", CompressionNone},
		{"LZ4", CompressionLZ4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			enc := NewSegmentEncoder()
			dec := NewSegmentDecoder()

			// Warm up buffers.
			enc.Reset(1, [32]byte{}, tc.comp)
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
				enc.Reset(1, [32]byte{}, tc.comp)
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
				t.Fatalf("expected 0 allocs/op on reused %s SegmentEncoder+SegmentDecoder, got %.1f", tc.name, allocs)
			}
		})
	}
}

func TestSegmentCodecDeltaVarintAndEdgeCases(t *testing.T) {
	enc := NewSegmentEncoder()
	dec := NewSegmentDecoder()

	t.Run("CompactDeltaVarintFraming", func(t *testing.T) {
		const n = 100
		enc.Reset(1, [32]byte{}, CompressionNone)
		baseTS := int64(1_700_000_000_000_000_000)
		for i := 0; i < n; i++ {
			if err := enc.AppendRecord(WALRecord{
				LSN:               uint64(i + 1),
				TimestampUnixNano: baseTS + int64(i)*50, // small 50ns delta -> 2B zigzag varint
				Kind:              RecordPut,
				Key:               []byte("k1"),
				Value:             []byte("v1"),
			}); err != nil {
				t.Fatal(err)
			}
		}
		raw, _, err := enc.Finalize()
		if err != nil {
			t.Fatal(err)
		}
		hdr, _, err := dec.DecodeHeader(raw)
		if err != nil {
			t.Fatal(err)
		}
		// 100 records * 4B key+val = 400B data.
		// Fixed 25B header would be 2500B framing (2900B total).
		// Delta-varint should be ~6B/record (~600B framing, ~1000B total).
		framingBytes := int(hdr.UncompressedLen) - n*4
		avgFraming := float64(framingBytes) / float64(n)
		if avgFraming > 6.5 {
			t.Fatalf("expected delta-varint framing <= 6.5 B/rec, got %.2f B/rec (%d bytes total)", avgFraming, framingBytes)
		}
	})

	t.Run("ExtremeTimestampDeltas", func(t *testing.T) {
		enc.Reset(1, [32]byte{}, CompressionNone)
		want := []WALRecord{
			{LSN: 10, TimestampUnixNano: math.MaxInt64, Kind: RecordPut, Key: []byte("a"), Value: []byte("1")},
			{LSN: 11, TimestampUnixNano: math.MinInt64, Kind: RecordPut, Key: []byte("b"), Value: []byte("2")},
			{LSN: 12, TimestampUnixNano: math.MaxInt64, Kind: RecordPut, Key: []byte("c"), Value: []byte("3")},
			{LSN: 13, TimestampUnixNano: 0, Kind: RecordDelete, Key: []byte("a")},
			{LSN: 14, TimestampUnixNano: -42, Kind: RecordPut, Key: []byte("d"), Value: []byte("4")},
		}
		for _, r := range want {
			if err := enc.AppendRecord(r); err != nil {
				t.Fatal(err)
			}
		}
		raw, _, err := enc.Finalize()
		if err != nil {
			t.Fatal(err)
		}
		var got []WALRecord
		hdr, _, err := dec.Decode(raw, func(rec WALRecord) error {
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
			t.Fatalf("Decode extreme timestamps: %v", err)
		}
		if hdr.MinTimestamp != math.MinInt64 || hdr.MaxTimestamp != math.MaxInt64 {
			t.Fatalf("unexpected header ts bounds: [%d, %d]", hdr.MinTimestamp, hdr.MaxTimestamp)
		}
		for i := range want {
			if got[i].TimestampUnixNano != want[i].TimestampUnixNano || got[i].LSN != want[i].LSN {
				t.Fatalf("record %d mismatch: got %+v, want %+v", i, got[i], want[i])
			}
		}
	})

	t.Run("IncompressibleLZ4FallsBackToNone", func(t *testing.T) {
		enc.Reset(1, [32]byte{}, CompressionLZ4)
		// Tiny single record is incompressible by LZ4; encoder must fall back to CompressionNone.
		if err := enc.AppendRecord(WALRecord{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("k"), Value: []byte("v")}); err != nil {
			t.Fatal(err)
		}
		raw, _, err := enc.Finalize()
		if err != nil {
			t.Fatal(err)
		}
		hdr, _, err := dec.Decode(raw, nil)
		if err != nil {
			t.Fatalf("Decode fallback segment: %v", err)
		}
		if hdr.Compression != CompressionNone {
			t.Fatalf("expected incompressible tiny segment to fall back to CompressionNone, got %d", hdr.Compression)
		}
		if hdr.PayloadLen != hdr.UncompressedLen {
			t.Fatalf("expected PayloadLen == UncompressedLen on fallback, got %d != %d", hdr.PayloadLen, hdr.UncompressedLen)
		}
	})

	t.Run("NonCanonicalOverlongVarintRejected", func(t *testing.T) {
		// Craft a raw segment with an overlong uvarint [0x81, 0x00] for LSN=1.
		var payload []byte
		payload = append(payload, 0x81, 0x00) // non-canonical uvarint for 1
		payload = binary.AppendVarint(payload, 100)
		payload = append(payload, byte(RecordPut))
		payload = binary.AppendUvarint(payload, 1)
		payload = binary.AppendUvarint(payload, 1)
		payload = append(payload, 'k', 'v')

		seg := make([]byte, SegmentHeaderSize+len(payload)+SegmentChecksumSize)
		copy(seg[0:4], segmentMagic[:])
		seg[4] = segmentFormatVersion
		seg[5] = byte(CompressionNone)
		binary.LittleEndian.PutUint64(seg[8:16], 1)
		binary.LittleEndian.PutUint64(seg[16:24], 1)
		binary.LittleEndian.PutUint64(seg[24:32], 1)
		binary.LittleEndian.PutUint64(seg[32:40], 100)
		binary.LittleEndian.PutUint64(seg[40:48], 100)
		binary.LittleEndian.PutUint32(seg[80:84], 1)
		binary.LittleEndian.PutUint32(seg[84:88], uint32(len(payload)))
		binary.LittleEndian.PutUint32(seg[88:92], uint32(len(payload)))
		copy(seg[SegmentHeaderSize:], payload)
		sum := sha256.Sum256(seg[:len(seg)-SegmentChecksumSize])
		copy(seg[len(seg)-SegmentChecksumSize:], sum[:])

		if _, _, err := dec.Decode(seg, nil); !errors.Is(err, ErrCorrupted) {
			t.Fatalf("overlong varint: got %v, want ErrCorrupted", err)
		}
	})

	t.Run("DecompressedSizeLimitEnforced", func(t *testing.T) {
		enc.Reset(1, [32]byte{}, CompressionLZ4)
		val := bytes.Repeat([]byte("A"), 4096)
		if err := enc.AppendRecord(WALRecord{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("k"), Value: val}); err != nil {
			t.Fatal(err)
		}
		raw, _, err := enc.Finalize()
		if err != nil {
			t.Fatal(err)
		}
		smallDec := NewSegmentDecoder()
		smallDec.MaxDecompressedSize = 512
		if _, _, err := smallDec.Decode(raw, nil); !errors.Is(err, ErrCorrupted) {
			t.Fatalf("exceeded MaxDecompressedSize: got %v, want ErrCorrupted", err)
		}
	})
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

	// Valid compressible LZ4 segment for tamper tests.
	enc.Reset(1, [32]byte{}, CompressionLZ4)
	if err := enc.AppendRecord(WALRecord{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("k"), Value: bytes.Repeat([]byte("v"), 256)}); err != nil {
		t.Fatal(err)
	}
	valid, _, err := enc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	valid = append([]byte(nil), valid...)
	if CompressionKind(valid[5]) != CompressionLZ4 {
		t.Fatalf("expected LZ4-compressed segment, got compression %d", valid[5])
	}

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

	// Re-signed corrupted LZ4 payload (invalid LZ4 block with valid trailing SHA-256).
	badLZ4 := append([]byte(nil), valid...)
	badLZ4[SegmentHeaderSize] ^= 0xFF
	sum := sha256.Sum256(badLZ4[:len(badLZ4)-SegmentChecksumSize])
	copy(badLZ4[len(badLZ4)-SegmentChecksumSize:], sum[:])
	if _, _, err := dec.Decode(badLZ4, nil); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("bad lz4 block: got %v, want ErrCorrupted", err)
	}

	// Re-signed unsupported versions rejected.
	for _, unsupportedVer := range []uint8{0, segmentFormatVersion + 1} {
		badVer := append([]byte(nil), valid...)
		badVer[4] = unsupportedVer
		verSum := sha256.Sum256(badVer[:len(badVer)-SegmentChecksumSize])
		copy(badVer[len(badVer)-SegmentChecksumSize:], verSum[:])
		if _, _, err := dec.DecodeHeader(badVer); !errors.Is(err, ErrCorrupted) {
			t.Fatalf("unsupported segment version %d: got %v, want ErrCorrupted", unsupportedVer, err)
		}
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

func TestSegmentDecoderDecodeStreamChainingAndValidation(t *testing.T) {
	dec := NewSegmentDecoder()
	enc := NewSegmentEncoder()

	for _, comp := range []CompressionKind{CompressionNone, CompressionLZ4} {
		var (
			streamBuf bytes.Buffer
			prevSHA   [32]byte
			want      []WALRecord
		)
		for segID := uint64(1); segID <= 3; segID++ {
			enc.Reset(segID, prevSHA, comp)
			for j := uint64(0); j < 2; j++ {
				lsn := (segID-1)*2 + j + 1
				rec := WALRecord{
					LSN:               lsn,
					TimestampUnixNano: int64(lsn) * 1000,
					Kind:              RecordPut,
					Key:               []byte(fmt.Sprintf("k-%d", lsn)),
					Value:             bytes.Repeat([]byte(fmt.Sprintf("val-%d-", lsn)), 16),
				}
				if err := enc.AppendRecord(rec); err != nil {
					t.Fatal(err)
				}
				want = append(want, rec)
			}
			raw, sum, err := enc.Finalize()
			if err != nil {
				t.Fatal(err)
			}
			streamBuf.Write(raw)
			prevSHA = sum
		}

		var got []WALRecord
		hdrs, finalSum, err := dec.DecodeStream(bytes.NewReader(streamBuf.Bytes()), func(rec WALRecord) error {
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
			t.Fatalf("DecodeStream(comp=%d): %v", comp, err)
		}
		if len(hdrs) != 3 || finalSum != prevSHA || len(got) != len(want) {
			t.Fatalf("DecodeStream(comp=%d): hdrs=%d recs=%d sumMatch=%v", comp, len(hdrs), len(got), finalSum == prevSHA)
		}
		for i := range want {
			if got[i].LSN != want[i].LSN || !bytes.Equal(got[i].Key, want[i].Key) || !bytes.Equal(got[i].Value, want[i].Value) {
				t.Fatalf("record %d mismatch", i)
			}
		}

		// Trailing garbage byte after a valid stream must fail closed.
		withGarbage := append(append([]byte(nil), streamBuf.Bytes()...), 0xFF)
		if _, _, err := dec.DecodeStream(bytes.NewReader(withGarbage), nil); !errors.Is(err, ErrCorrupted) {
			t.Fatalf("trailing garbage err = %v, want ErrCorrupted", err)
		}
		// Truncated payload must fail closed.
		truncated := streamBuf.Bytes()[:streamBuf.Len()-5]
		if _, _, err := dec.DecodeStream(bytes.NewReader(truncated), nil); !errors.Is(err, ErrCorrupted) {
			t.Fatalf("truncated stream err = %v, want ErrCorrupted", err)
		}
	}

	// Empty stream must fail closed.
	if _, _, err := dec.DecodeStream(bytes.NewReader(nil), nil); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("empty stream err = %v, want ErrCorrupted", err)
	}

	// Broken PrevSegmentSHA256 chain across segments must return ErrChainBroken.
	enc.Reset(1, [32]byte{}, CompressionNone)
	_ = enc.AppendRecord(WALRecord{LSN: 1, TimestampUnixNano: 10, Kind: RecordPut, Key: []byte("a"), Value: []byte("1")})
	seg1, sum1, err := enc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	seg1Copy := append([]byte(nil), seg1...)

	var wrongPrev [32]byte
	wrongPrev[0] = 0xAA
	enc.Reset(2, wrongPrev, CompressionNone)
	_ = enc.AppendRecord(WALRecord{LSN: 2, TimestampUnixNano: 20, Kind: RecordPut, Key: []byte("b"), Value: []byte("2")})
	seg2Broken, _, err := enc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	brokenStream := append(append([]byte(nil), seg1Copy...), seg2Broken...)
	if _, _, err := dec.DecodeStream(bytes.NewReader(brokenStream), nil); !errors.Is(err, ErrChainBroken) {
		t.Fatalf("broken chain err = %v, want ErrChainBroken", err)
	}

	// LSN gap across segments must return ErrLSNGap.
	enc.Reset(2, sum1, CompressionNone)
	_ = enc.AppendRecord(WALRecord{LSN: 5, TimestampUnixNano: 50, Kind: RecordPut, Key: []byte("c"), Value: []byte("5")})
	seg2Gap, _, err := enc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	gapStream := append(append([]byte(nil), seg1Copy...), seg2Gap...)
	if _, _, err := dec.DecodeStream(bytes.NewReader(gapStream), nil); !errors.Is(err, ErrLSNGap) {
		t.Fatalf("LSN gap across stream err = %v, want ErrLSNGap", err)
	}

	// Exceeding MaxDecompressedSize in a stream segment must fail closed.
	enc.Reset(1, [32]byte{}, CompressionLZ4)
	_ = enc.AppendRecord(WALRecord{LSN: 1, TimestampUnixNano: 10, Kind: RecordPut, Key: []byte("big"), Value: bytes.Repeat([]byte("Z"), 4096)})
	bigSeg, _, err := enc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	smallDec := NewSegmentDecoder()
	smallDec.MaxDecompressedSize = 512
	if _, _, err := smallDec.DecodeStream(bytes.NewReader(bigSeg), nil); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("oversized stream segment err = %v, want ErrCorrupted", err)
	}
}

func FuzzPITRSegmentCodec(f *testing.F) {
	enc := NewSegmentEncoder()
	for _, comp := range []CompressionKind{CompressionNone, CompressionLZ4} {
		enc.Reset(1, [32]byte{}, comp)
		_ = enc.AppendRecord(WALRecord{LSN: 1, TimestampUnixNano: 1000, Kind: RecordPut, Key: []byte("k1"), Value: bytes.Repeat([]byte("v1-"), 32)})
		_ = enc.AppendRecord(WALRecord{LSN: 2, TimestampUnixNano: 2000, Kind: RecordDelete, Key: []byte("k1")})
		if raw, _, err := enc.Finalize(); err == nil {
			f.Add(append([]byte(nil), raw...))
		}
	}
	enc.Reset(2, [32]byte{0xAA}, CompressionNone)
	_ = enc.AppendRecord(WALRecord{LSN: 1, TimestampUnixNano: math.MaxInt64, Kind: RecordPut, Key: []byte("x"), Value: []byte("y")})
	_ = enc.AppendRecord(WALRecord{LSN: 2, TimestampUnixNano: math.MinInt64, Kind: RecordDelete, Key: []byte("x")})
	if raw, _, err := enc.Finalize(); err == nil {
		f.Add(append([]byte(nil), raw...))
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
			// LZ4 streams from different encoders may differ in bytes, so decode again and verify records match.
			var count int
			if _, _, err := dec.Decode(reBytes, func(rec WALRecord) error {
				if rec.LSN != recs[count].LSN ||
					rec.TimestampUnixNano != recs[count].TimestampUnixNano ||
					rec.Kind != recs[count].Kind ||
					!bytes.Equal(rec.Key, recs[count].Key) ||
					!bytes.Equal(rec.Value, recs[count].Value) {
					return fmt.Errorf("record %d mismatch on lz4 re-decode", count)
				}
				count++
				return nil
			}); err != nil || count != len(recs) {
				t.Fatalf("re-decode lz4 failed: count=%d want=%d err=%v", count, len(recs), err)
			}
		}
	})
}

func BenchmarkPITRSegmentEncodeDecode(b *testing.B) {
	records := make([]WALRecord, 256)
	var logicalBytes int64
	for i := range records {
		key := []byte(fmt.Sprintf("table/orders/row/%06d", i))
		val := []byte(fmt.Sprintf(`{"order_id":%d,"status":"confirmed","amount":12345}`, i))
		records[i] = WALRecord{
			LSN:               uint64(i + 1),
			TimestampUnixNano: int64(1_700_000_000_000_000_000) + int64(i)*1000,
			Kind:              RecordPut,
			Key:               key,
			Value:             val,
		}
		logicalBytes += int64(len(key) + len(val) + 25) // compare against v1 25B fixed framing
	}

	for _, tc := range []struct {
		name string
		comp CompressionKind
	}{
		{name: "Raw", comp: CompressionNone},
		{name: "LZ4", comp: CompressionLZ4},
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
			hdr, _, err := dec.Decode(raw, func(WALRecord) error { return nil })
			if err != nil {
				b.Fatal(err)
			}

			b.SetBytes(logicalBytes)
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
			b.ReportMetric(float64(hdr.UncompressedLen)/float64(hdr.PayloadLen), "lz4_ratio")
			b.ReportMetric(float64(logicalBytes)/float64(len(raw)), "total_ratio")
		})
	}
}
