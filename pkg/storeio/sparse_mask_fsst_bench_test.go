package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"
)

func buildBenchDeltaPackData(count, width int, seed uint64) []byte {
	var out []byte
	blocks := (count + compactStreamRestart - 1) / compactStreamRestart
	hdr := make([]byte, blocks*4)
	out = append(out, hdr...)
	state := seed
	for b := range blocks {
		binary.LittleEndian.PutUint32(out[b*4:], uint32(len(out)))
		start := b * compactStreamRestart
		end := min(start+compactStreamRestart, count)
		var baseBuf [8]byte
		binary.LittleEndian.PutUint64(baseBuf[:], uint64(int64(b*10000)))
		out = append(out, baseBuf[:]...)
		out = append(out, byte(width))
		rows := end - start - 1
		if rows <= 0 || width == 0 {
			continue
		}
		packBytes := (rows*width + 7) / 8
		pack := make([]byte, packBytes)
		mask := uint64(1)<<uint(width) - 1
		if width == 64 {
			mask = ^uint64(0)
		}
		for i := range rows {
			state = state*6364136223846793005 + 1442695040888963407
			u := (state >> 16) & mask
			compactPutBits(pack, i*width, width, u)
		}
		out = append(out, pack...)
	}
	return out
}

func makeBenchFSSTSamples() (jsonRows [][]byte, textRows [][]byte) {
	jsonRows = make([][]byte, 128)
	textRows = make([][]byte, 128)
	regions := [4]string{"eu-west-1", "us-east-1", "ap-south-1", "us-west-2"}
	cats := [4]string{"ops", "alert", "system", "release"}
	for i := range 128 {
		jsonRows[i] = fmt.Appendf(nil,
			`{"priority":"normal","category":%q,"region":%q,"source":"worker","batch":%d,"trace_id":"tr-%012d","flags":{"audited":true,"archived":false}}`,
			cats[i%4], regions[i%4], i%64, i*31+7)
		textRows[i] = fmt.Appendf(nil,
			"deployment rollout report #%d confirms multi-region failover verification passed across primary and secondary availability zones with WAL replay lag remaining below five milliseconds partition-%d",
			i, i%16)
	}
	return jsonRows, textRows
}

func TestTrainFSSTIntoBitExactAndPackedDeltaParity(t *testing.T) {
	// 1. Verify packedDeltaIntegerAt == vccPackedDeltaIntAt == seek across widths 0..64.
	for _, width := range []int{0, 1, 3, 5, 7, 8, 9, 12, 16, 17, 24, 31, 32, 33, 48, 63} {
		data := buildBenchDeltaPackData(256, width, uint64(width*997+13))
		v := compactStreamView{kind: compactStreamDeltaPack, count: 256, data: data}
		for _, row := range []int{0, 1, 2, 7, 15, 31, 32, 62, 63, 64, 65, 95, 127, 128, 191, 254, 255} {
			a, okA := v.packedDeltaIntegerAt(row, 0)
			b, okB := v.vccPackedDeltaIntAt(row)
			var st compactStreamSequentialState
			st.seek(&v, row)
			wantSeek := a
			if row%compactStreamRestart != 0 {
				wantSeek, _ = v.packedDeltaIntegerAt(row-1, 0)
			}
			if !okA || !okB || a != b || st.inner.Next() != row || (row%compactStreamRestart != 0 && st.inner.Value() != wantSeek) {
				t.Fatalf("width=%d row=%d mismatch: packed=(%d,%v) vcc=(%d,%v) seek=(next=%d,val=%d)",
					width, row, a, okA, b, okB, st.inner.Next(), st.inner.Value())
			}
		}
	}
	// 2. Verify compactReadBits across tail offsets.
	src := make([]byte, 19)
	for i := range src {
		src[i] = byte(i*37 + 11)
	}
	for bit := 0; bit < len(src)*8; bit++ {
		for width := 1; width <= 64 && bit+width <= len(src)*8; width++ {
			got := compactReadBits(src, bit, width)
			var want uint64
			w := width
			b := bit
			written := 0
			for w > 0 {
				bi := b >> 3
				sh := b & 7
				take := min(w, 8-sh)
				mask := byte((1 << take) - 1)
				want |= uint64((src[bi]>>sh)&mask) << written
				written += take
				b += take
				w -= take
			}
			if got != want {
				t.Fatalf("compactReadBits bit=%d width=%d got=%x want=%x", bit, width, got, want)
			}
		}
	}
	// 3. Verify FSST train + encode + decode round-trip parity.
	jsonRows, textRows := makeBenchFSSTSamples()
	for name, sample := range map[string][][]byte{"json": jsonRows, "text": textRows} {
		var sc fsstScratch
		tbl := trainFSSTInto(sample, &sc)
		if tbl.count == 0 {
			t.Fatalf("%s: expected non-empty FSST table", name)
		}
		var enc, dec []byte
		rawBytes, encBytes := 0, 0
		for i, row := range sample {
			rawBytes += len(row)
			enc = tbl.encodeRow(enc[:0], row)
			encBytes += len(enc)
			dec = dec[:0]
			for j := 0; j < len(enc); {
				code := enc[j]
				j++
				if code == fsstEscapeCode {
					dec = append(dec, enc[j])
					j++
					continue
				}
				v := tbl.vals[code]
				for range tbl.lens[code] {
					dec = append(dec, byte(v))
					v >>= 8
				}
			}
			if !bytes.Equal(dec, row) {
				t.Fatalf("%s row %d round-trip mismatch", name, i)
			}
		}
		t.Logf("FSST %s: syms=%d raw=%d enc=%d ratio=%.4f", name, tbl.count, rawBytes, encBytes, float64(encBytes)/float64(rawBytes))
	}
}

func BenchmarkRW1BSparseMaskAndFSST(b *testing.B) {
	b.Run("CompactReadBits_Interior", func(b *testing.B) {
		src := make([]byte, 128)
		for i := range src {
			src[i] = byte(i*13 + 7)
		}
		var sink uint64
		b.ReportAllocs()
		for i := range b.N {
			sink += compactReadBits(src, (i*11)&511, 11)
		}
		_ = sink
	})
	b.Run("CompactReadBits_Tail", func(b *testing.B) {
		src := make([]byte, 12)
		for i := range src {
			src[i] = byte(i*13 + 7)
		}
		var sink uint64
		b.ReportAllocs()
		for i := range b.N {
			sink += compactReadBits(src, 48+(i&7)*3, 13)
		}
		_ = sink
	})
	for _, width := range []int{7, 13, 21} {
		data := buildBenchDeltaPackData(256, width, 42)
		v := compactStreamView{kind: compactStreamDeltaPack, count: 256, data: data}
		b.Run(fmt.Sprintf("PackedDeltaIntAt_w%d", width), func(b *testing.B) {
			var sink int64
			b.ReportAllocs()
			for i := range b.N {
				val, _ := v.packedDeltaIntegerAt((i*37)&255, 0)
				sink += val
			}
			_ = sink
		})
		b.Run(fmt.Sprintf("VCCPackedDeltaIntAt_w%d", width), func(b *testing.B) {
			var sink int64
			b.ReportAllocs()
			for i := range b.N {
				val, _ := v.vccPackedDeltaIntAt((i * 37) & 255)
				sink += val
			}
			_ = sink
		})
		b.Run(fmt.Sprintf("SeekDeltaPack_w%d", width), func(b *testing.B) {
			var st compactStreamSequentialState
			b.ReportAllocs()
			for i := range b.N {
				st.seek(&v, (i*37)&255)
			}
			_ = st.inner.Value()
		})
	}
	jsonRows, textRows := makeBenchFSSTSamples()
	for name, sample := range map[string][][]byte{"JSON": jsonRows, "Text": textRows} {
		b.Run("TrainFSST_"+name, func(b *testing.B) {
			var sc fsstScratch
			var tbl *fsstTable
			// Warm scratch once.
			tbl = trainFSSTInto(sample, &sc)
			rawBytes, encBytes := 0, 0
			var enc []byte
			for _, r := range sample {
				rawBytes += len(r)
				enc = tbl.encodeRow(enc[:0], r)
				encBytes += len(enc)
			}
			b.ReportMetric(float64(encBytes)/float64(rawBytes), "ratio")
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				tbl = trainFSSTInto(sample, &sc)
			}
			_ = tbl.count
		})
	}
}
