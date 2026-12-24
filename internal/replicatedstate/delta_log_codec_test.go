package replicatedstate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand"
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

func makeVRL1TestRow(id, seq int, padLen int) []byte {
	pad := bytes.Repeat([]byte("x"), padLen)
	return fmt.Appendf(nil, `{"id":%08d,"seq":%08d,"status":"active","payload":"%s"}`, id, seq, pad)
}

func vrl1WriteDigits8(dst []byte, off int, v uint64) {
	for i := 7; i >= 0; i-- {
		dst[off+i] = byte('0' + v%10)
		v /= 10
	}
}

func TestVRL1DeltaLogCodecDeterministicReplay(t *testing.T) {
	leader := make(map[string][]byte)
	follower := make(map[string][]byte)
	var enc VRL1Encoder
	var dec VRL1Decoder
	var applyBuf []byte
	var frame []byte

	rng := rand.New(rand.NewSource(99))
	keys := []string{"row-a", "row-b", "row-c", "row-d", "row-e"}

	var sawInsert, sawDelete, sawRaw, sawXOR, sawResize bool
	for batch := range 20 {
		var muts []VRL1Mutation
		for j := range 5 {
			k := keys[j]
			oldRow, hasOld := leader[k]
			switch {
			case !hasOld:
				newRow := makeVRL1TestRow(j+1, batch, 512)
				muts = append(muts, VRL1Mutation{Op: VRL1OpInsert, Key: []byte(k), New: newRow})
				leader[k] = newRow
				sawInsert = true
			case (batch+j)%7 == 0:
				muts = append(muts, VRL1Mutation{Op: VRL1OpDelete, HasOld: true, Key: []byte(k), Old: oldRow})
				delete(leader, k)
				sawDelete = true
			case (batch+j)%5 == 0:
				// Variable-length grow/shrink (exercises ResizeDiff).
				newLen := 512 + ((batch*13 + j*7) % 60)
				newRow := makeVRL1TestRow(j+1, batch*1000+j, newLen)
				muts = append(muts, VRL1Mutation{Op: VRL1OpRaw, HasOld: true, Key: []byte(k), Old: oldRow, New: newRow})
				leader[k] = newRow
			case (batch+j)%6 == 0:
				// Incompressible random replacement (falls back to Raw).
				newRow := make([]byte, 128)
				rng.Read(newRow)
				muts = append(muts, VRL1Mutation{Op: VRL1OpRaw, HasOld: true, Key: []byte(k), Old: oldRow, New: newRow})
				leader[k] = newRow
			default:
				// Partial same-length multi-span update (exercises SpanXOR).
				newRow := bytes.Clone(oldRow)
				vrl1WriteDigits8(newRow, 21, uint64(batch*10+j))
				if len(newRow) > 40 {
					newRow[len(newRow)-10] = byte('A' + (batch+j)%26)
				}
				muts = append(muts, VRL1Mutation{Op: VRL1OpRaw, HasOld: true, Key: []byte(k), Old: oldRow, New: newRow})
				leader[k] = newRow
			}
		}

		var stats VRL1BatchStats
		var err error
		frame, stats, err = enc.AppendBatch(frame[:0], muts)
		if err != nil {
			t.Fatalf("batch %d encode: %v", batch, err)
		}
		if stats.Entries != len(muts) {
			t.Fatalf("batch %d entries=%d want=%d", batch, stats.Entries, len(muts))
		}
		if stats.SpanXORCount > 0 {
			sawXOR = true
		}
		if stats.ResizeDiffCount > 0 {
			sawResize = true
		}
		if stats.RawCount > 0 {
			sawRaw = true
		}

		hdr, err := dec.Open(frame)
		if err != nil {
			t.Fatalf("batch %d open: %v", batch, err)
		}
		if int(hdr.EntryCount) != len(muts) {
			t.Fatalf("batch %d hdr entryCount=%d want=%d", batch, hdr.EntryCount, len(muts))
		}
		var entry VRL1DecodedEntry
		for {
			ok, err := dec.Next(&entry)
			if err != nil {
				t.Fatalf("batch %d next: %v", batch, err)
			}
			if !ok {
				break
			}
			oldRow, hasOld := follower[string(entry.Key)]
			var present bool
			applyBuf, present, err = ApplyVRL1Entry(applyBuf, entry, oldRow, hasOld)
			if err != nil {
				t.Fatalf("batch %d apply op=%d key=%q: %v", batch, entry.Op, entry.Key, err)
			}
			if present {
				follower[string(entry.Key)] = bytes.Clone(applyBuf)
			} else {
				delete(follower, string(entry.Key))
			}
		}

		// Verify byte-for-byte state equivalence between leader and follower after every batch.
		if len(follower) != len(leader) {
			t.Fatalf("batch %d map len mismatch follower=%d leader=%d", batch, len(follower), len(leader))
		}
		for k, lv := range leader {
			fv, ok := follower[k]
			if !ok || !bytes.Equal(fv, lv) {
				t.Fatalf("batch %d key=%s mismatch ok=%v", batch, k, ok)
			}
		}
	}

	if !sawInsert || !sawDelete || !sawRaw || !sawXOR || !sawResize {
		t.Fatalf("expected all ops exercised: insert=%v delete=%v raw=%v xor=%v resize=%v",
			sawInsert, sawDelete, sawRaw, sawXOR, sawResize)
	}
}

func TestVRL1FailClosedValidation(t *testing.T) {
	var enc VRL1Encoder
	var dec VRL1Decoder

	oldRow := makeVRL1TestRow(1, 1, 1024)
	newRow := bytes.Clone(oldRow)
	vrl1WriteDigits8(newRow, 21, 2)
	frame, _, err := enc.AppendBatch(nil, []VRL1Mutation{{
		Op:     VRL1OpRaw,
		HasOld: true,
		Key:    []byte("acct-1"),
		Old:    oldRow,
		New:    newRow,
	}})
	if err != nil {
		t.Fatal(err)
	}

	// Truncated frame
	if _, err := dec.Open(frame[:len(frame)-1]); !errors.Is(err, ErrVRL1Corrupt) {
		t.Fatalf("truncated: got %v, want ErrVRL1Corrupt", err)
	}
	// Bad magic
	badMagic := bytes.Clone(frame)
	badMagic[0] ^= 0xff
	if _, err := dec.Open(badMagic); !errors.Is(err, ErrVRL1BadMagic) {
		t.Fatalf("bad magic: got %v, want ErrVRL1BadMagic", err)
	}
	// Unsupported version
	badVer := bytes.Clone(frame)
	badVer[4] = 99
	if _, err := dec.Open(badVer); !errors.Is(err, ErrVRL1UnsupportedVersion) {
		t.Fatalf("bad version: got %v, want ErrVRL1UnsupportedVersion", err)
	}
	// Bit flip anywhere in frame payload/header/trailer triggers CRC mismatch.
	for _, off := range []int{5, 7, 12, 16, len(frame) / 2, len(frame) - 1} {
		corrupt := bytes.Clone(frame)
		corrupt[off] ^= 0x01
		if off == 5 {
			// offset 5 is flags, checked before CRC.
			if _, err := dec.Open(corrupt); !errors.Is(err, ErrVRL1Corrupt) {
				t.Fatalf("flags bit flip: got %v, want ErrVRL1Corrupt", err)
			}
			continue
		}
		if _, err := dec.Open(corrupt); !errors.Is(err, ErrVRL1ChecksumMismatch) {
			t.Fatalf("bit flip at %d: got %v, want ErrVRL1ChecksumMismatch", off, err)
		}
	}
	// Wrong base row on follower triggers ErrVRL1BaseMismatch.
	if _, err := dec.Open(frame); err != nil {
		t.Fatal(err)
	}
	var entry VRL1DecodedEntry
	if ok, err := dec.Next(&entry); err != nil || !ok {
		t.Fatalf("next: ok=%v err=%v", ok, err)
	}
	wrongBase := bytes.Clone(oldRow)
	wrongBase[len(wrongBase)-5] ^= 0x01
	var dst []byte
	if _, _, err := ApplyVRL1Entry(dst, entry, wrongBase, true); !errors.Is(err, ErrVRL1BaseMismatch) {
		t.Fatalf("wrong base: got %v, want ErrVRL1BaseMismatch", err)
	}
	if _, _, err := ApplyVRL1Entry(dst, entry, nil, false); !errors.Is(err, ErrVRL1BaseMismatch) {
		t.Fatalf("missing base: got %v, want ErrVRL1BaseMismatch", err)
	}
	// Invalid delete with non-empty payload (even with valid frame CRC).
	badDel := make([]byte, vrl1HeaderBytes+vrl1EntryHeaderBytes+2+1+vrl1TrailerBytes)
	binary.LittleEndian.PutUint32(badDel[0:4], vrl1Magic)
	badDel[4] = vrl1Version
	binary.LittleEndian.PutUint16(badDel[6:8], 1)
	binary.LittleEndian.PutUint32(badDel[8:12], vrl1EntryHeaderBytes+2+1)
	badDel[vrl1HeaderBytes] = byte(VRL1OpDelete)
	binary.LittleEndian.PutUint16(badDel[vrl1HeaderBytes+1:], 2)
	binary.LittleEndian.PutUint32(badDel[vrl1HeaderBytes+3:], 1)
	copy(badDel[vrl1HeaderBytes+7:], "k1!")
	binary.LittleEndian.PutUint32(badDel[len(badDel)-4:], crc32.Checksum(badDel[:len(badDel)-4], crc32c.Table))
	if _, err := dec.Open(badDel); !errors.Is(err, ErrVRL1Corrupt) {
		t.Fatalf("delete with payload: got %v, want ErrVRL1Corrupt", err)
	}
}

func TestVRL1CompressionRatioAndZeroAllocs(t *testing.T) {
	const batchSize = 16
	key := make([]byte, 8)
	copy(key, "acct-001")
	oldRow := makeVRL1TestRow(1, 100, 1024)
	newRow := bytes.Clone(oldRow)
	vrl1WriteDigits8(newRow, 21, 101)

	muts := make([]VRL1Mutation, batchSize)
	for i := range muts {
		muts[i] = VRL1Mutation{
			Op:     VRL1OpRaw,
			HasOld: true,
			Key:    key,
			Old:    oldRow,
			New:    newRow,
		}
	}

	var enc VRL1Encoder
	var dec VRL1Decoder
	frame := make([]byte, 0, 4096)
	var stats VRL1BatchStats
	var err error
	frame, stats, err = enc.AppendBatch(frame[:0], muts)
	if err != nil {
		t.Fatal(err)
	}
	ratio := float64(stats.RawBytes) / float64(stats.EncodedBytes)
	if ratio < 5.0 {
		t.Fatalf("expected >=5x compression ratio, got %.2fx (raw=%d encoded=%d)", ratio, stats.RawBytes, stats.EncodedBytes)
	}
	t.Logf("batch=%d rows x %dB: raw=%dB vrl1=%dB ratio=%.2fx (xor=%d)",
		batchSize, len(newRow), stats.RawBytes, stats.EncodedBytes, ratio, stats.SpanXORCount)

	// Warm zero-alloc checks under GOMAXPROCS(1).
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)

	encAllocs := testing.AllocsPerRun(50, func() {
		var err error
		frame, _, err = enc.AppendBatch(frame[:0], muts)
		if err != nil {
			t.Fatal(err)
		}
	})
	if encAllocs != 0 {
		t.Fatalf("AppendBatch warm allocs/run = %.2f, want 0", encAllocs)
	}

	applyBuf := make([]byte, 0, len(newRow)+64)
	decAllocs := testing.AllocsPerRun(50, func() {
		if _, err := dec.Open(frame); err != nil {
			t.Fatal(err)
		}
		var entry VRL1DecodedEntry
		for {
			ok, err := dec.Next(&entry)
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				break
			}
			var present bool
			applyBuf, present, err = ApplyVRL1Entry(applyBuf, entry, oldRow, true)
			if err != nil || !present {
				t.Fatal(err)
			}
		}
	})
	if decAllocs != 0 {
		t.Fatalf("Open+Next+Apply warm allocs/run = %.2f, want 0", decAllocs)
	}
}

func BenchmarkVRL1DeltaLogCodec(b *testing.B) {
	const batchSize = 16
	key := []byte("acct-001")
	oldRow := makeVRL1TestRow(1, 100, 1024)
	newRow := bytes.Clone(oldRow)
	vrl1WriteDigits8(newRow, 21, 101)

	mutsRaw := make([]VRL1Mutation, batchSize)
	mutsDelta := make([]VRL1Mutation, batchSize)
	for i := range batchSize {
		mutsRaw[i] = VRL1Mutation{Op: VRL1OpRaw, HasOld: false, Key: key, New: newRow}
		mutsDelta[i] = VRL1Mutation{Op: VRL1OpRaw, HasOld: true, Key: key, Old: oldRow, New: newRow}
	}

	b.Run("EncodeRaw/16x1KB", func(b *testing.B) {
		var enc VRL1Encoder
		buf := make([]byte, 0, 32<<10)
		var st VRL1BatchStats
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var err error
			buf, st, err = enc.AppendBatch(buf[:0], mutsRaw)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(st.EncodedBytes), "wire_B/batch")
	})

	b.Run("EncodeDelta/16x1KB", func(b *testing.B) {
		var enc VRL1Encoder
		buf := make([]byte, 0, 32<<10)
		var st VRL1BatchStats
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var err error
			buf, st, err = enc.AppendBatch(buf[:0], mutsDelta)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(st.EncodedBytes), "wire_B/batch")
	})

	b.Run("DecodeApplyDelta/16x1KB", func(b *testing.B) {
		var enc VRL1Encoder
		var dec VRL1Decoder
		frame, _, err := enc.AppendBatch(nil, mutsDelta)
		if err != nil {
			b.Fatal(err)
		}
		applyBuf := make([]byte, 0, len(newRow)+64)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := dec.Open(frame); err != nil {
				b.Fatal(err)
			}
			var entry VRL1DecodedEntry
			for {
				ok, err := dec.Next(&entry)
				if err != nil {
					b.Fatal(err)
				}
				if !ok {
					break
				}
				var present bool
				applyBuf, present, err = ApplyVRL1Entry(applyBuf, entry, oldRow, true)
				if err != nil || !present {
					b.Fatal(err)
				}
			}
		}
	})

	b.Run("DecodeApplyRaw/16x1KB", func(b *testing.B) {
		var enc VRL1Encoder
		var dec VRL1Decoder
		frame, _, err := enc.AppendBatch(nil, mutsRaw)
		if err != nil {
			b.Fatal(err)
		}
		applyBuf := make([]byte, 0, len(newRow)+64)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := dec.Open(frame); err != nil {
				b.Fatal(err)
			}
			var entry VRL1DecodedEntry
			for {
				ok, err := dec.Next(&entry)
				if err != nil {
					b.Fatal(err)
				}
				if !ok {
					break
				}
				var present bool
				applyBuf, present, err = ApplyVRL1Entry(applyBuf, entry, oldRow, true)
				if err != nil || !present {
					b.Fatal(err)
				}
			}
		}
	})
}
