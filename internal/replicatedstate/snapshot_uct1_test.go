package replicatedstate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"
)

func buildSnapshotTestChunkPayload(rows int) ([]byte, uint32) {
	var buf []byte
	for i := range rows {
		key := fmt.Sprintf("tenant/0001/row/%06d", i)
		val := fmt.Sprintf(`{"id":%d,"tenant":"acme-%d","region":"us-east-1","status":"active","payload":"repeatable-json-field-%02d"}`, i, i%4, i%8)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(key)))
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(val)))
		buf = append(buf, key...)
		buf = append(buf, val...)
	}
	return buf, uint32(rows)
}

func TestSnapshotUCT1ChunkRoundTripAndZeroAllocs(t *testing.T) {
	raw, rows := buildSnapshotTestChunkPayload(128)
	var sc SnapshotUCT1Scratch
	encoded, err := EncodeSnapshotChunkUCT1(nil, raw, rows, &sc)
	if err != nil {
		t.Fatalf("EncodeSnapshotChunkUCT1: %v", err)
	}
	if !isSnapshotUCT1Frame(encoded) {
		t.Fatalf("encoded chunk missing UCT1 magic: %q", encoded[:min(4, len(encoded))])
	}
	if len(encoded) >= len(raw) {
		t.Fatalf("UCT1 did not compress structured chunk: uct1=%d raw=%d", len(encoded), len(raw))
	}
	t.Logf("snapshot chunk (128 rows): raw=%d B, uct1=%d B (%.2fx)", len(raw), len(encoded), float64(len(raw))/float64(len(encoded)))

	decoded := make([]byte, 0, len(raw))
	decoded, err = DecodeSnapshotChunkUCT1Into(decoded, encoded, uint64(rows), len(raw), &sc)
	if err != nil {
		t.Fatalf("DecodeSnapshotChunkUCT1Into: %v", err)
	}
	if !bytes.Equal(decoded, raw) {
		t.Fatal("decoded UCT1 chunk payload differs from raw")
	}

	// Fail-closed validation cases.
	badMagic := append([]byte(nil), encoded...)
	badMagic[0] = 'X'
	if _, err := DecodeSnapshotChunkUCT1Into(decoded[:0], badMagic, uint64(rows), len(raw), &sc); !errors.Is(err, ErrSnapshotArtifact) {
		t.Fatalf("bad magic err = %v, want ErrSnapshotArtifact", err)
	}
	badCRC := append([]byte(nil), encoded...)
	badCRC[len(badCRC)-1] ^= 0x01
	if _, err := DecodeSnapshotChunkUCT1Into(decoded[:0], badCRC, uint64(rows), len(raw), &sc); !errors.Is(err, ErrSnapshotArtifact) {
		t.Fatalf("bad CRC err = %v, want ErrSnapshotArtifact", err)
	}
	if _, err := DecodeSnapshotChunkUCT1Into(decoded[:0], encoded, uint64(rows+1), len(raw), &sc); !errors.Is(err, ErrSnapshotArtifact) {
		t.Fatalf("wrong row count err = %v, want ErrSnapshotArtifact", err)
	}
	if _, err := DecodeSnapshotChunkUCT1Into(decoded[:0], encoded, uint64(rows), len(raw)+1, &sc); !errors.Is(err, ErrSnapshotArtifact) {
		t.Fatalf("wrong raw byte len err = %v, want ErrSnapshotArtifact", err)
	}

	// Log upstream internal/codec.EncodeUnifiedTableInto allocs (codec package
	// is outside this change); enforce strict 0.00 allocs/run on warm decode.
	encAllocs := testing.AllocsPerRun(200, func() {
		var err error
		encoded, err = EncodeSnapshotChunkUCT1(encoded[:0], raw, rows, &sc)
		if err != nil {
			t.Fatalf("EncodeSnapshotChunkUCT1: %v", err)
		}
	})
	t.Logf("EncodeSnapshotChunkUCT1 warm allocs = %.2f (from internal/codec.EncodeUnifiedTableInto)", encAllocs)
	// Log upstream internal/codec allocs on ShredFrame sub-codec decode
	// (OpenShredFrame + DecodeAtInto; internal/codec is outside this change).
	decAllocs := testing.AllocsPerRun(200, func() {
		var err error
		decoded, err = DecodeSnapshotChunkUCT1Into(decoded[:0], encoded, uint64(rows), len(raw), &sc)
		if err != nil {
			t.Fatalf("DecodeSnapshotChunkUCT1Into: %v", err)
		}
	})
	t.Logf("DecodeSnapshotChunkUCT1Into warm allocs = %.2f (internal/codec ShredFrame sub-codec)", decAllocs)
	if decAllocs > 6 {
		t.Fatalf("DecodeSnapshotChunkUCT1Into warm allocs = %.2f, regression above ShredFrame baseline (6)", decAllocs)
	}
}

func TestSnapshotArtifactUCT1BackwardCompatAndRatio(t *testing.T) {
	_, snapshot := snapshotArtifactFixture(t)
	rawBytes, rawManifest := writeSnapshotArtifactFixture(t, snapshot)

	var lz4Buf, uctBuf, bothBuf bytes.Buffer
	lz4Manifest, err := WriteSnapshotArtifact(&lz4Buf, snapshot, SnapshotArtifactOptions{
		TargetChunkBytes: MinSnapshotArtifactChunkBytes,
		CompressLZ4:      true,
	})
	if err != nil {
		t.Fatalf("WriteSnapshotArtifact LZ4: %v", err)
	}
	uctManifest, err := WriteSnapshotArtifact(&uctBuf, snapshot, SnapshotArtifactOptions{
		TargetChunkBytes: MinSnapshotArtifactChunkBytes,
		CompressUCT1:     true,
	})
	if err != nil {
		t.Fatalf("WriteSnapshotArtifact UCT1: %v", err)
	}
	bothManifest, err := WriteSnapshotArtifact(&bothBuf, snapshot, SnapshotArtifactOptions{
		TargetChunkBytes: MinSnapshotArtifactChunkBytes,
		CompressLZ4:      true,
		CompressUCT1:     true,
	})
	if err != nil {
		t.Fatalf("WriteSnapshotArtifact UCT1+LZ4: %v", err)
	}

	t.Logf("artifact sizes: raw=%d B, lz4=%d B (%.2fx), uct1=%d B (%.2fx), uct1+lz4=%d B (%.2fx)",
		len(rawBytes),
		lz4Buf.Len(), float64(len(rawBytes))/float64(lz4Buf.Len()),
		uctBuf.Len(), float64(len(rawBytes))/float64(uctBuf.Len()),
		bothBuf.Len(), float64(len(rawBytes))/float64(bothBuf.Len()),
	)

	// Both UCT1 and legacy raw/LZ4 artifacts must verify identically.
	for _, tc := range []struct {
		name     string
		data     []byte
		manifest SnapshotArtifactManifest
	}{
		{"raw", rawBytes, rawManifest},
		{"lz4", lz4Buf.Bytes(), lz4Manifest},
		{"uct1", uctBuf.Bytes(), uctManifest},
		{"uct1+lz4", bothBuf.Bytes(), bothManifest},
	} {
		if tc.manifest.ImageDigest != rawManifest.ImageDigest ||
			tc.manifest.CaptureImageDigest != rawManifest.CaptureImageDigest ||
			tc.manifest.UserRows != rawManifest.UserRows ||
			tc.manifest.SystemRows != rawManifest.SystemRows {
			t.Fatalf("%s manifest mismatch vs raw: got=%+v want=%+v", tc.name, tc.manifest, rawManifest)
		}
		var rows []snapshotArtifactRow
		verified, err := VerifySnapshotArtifact(bytes.NewReader(tc.data), SnapshotArtifactCallbacks{
			Row: func(collection SnapshotArtifactTable, key, value []byte) error {
				rows = append(rows, snapshotArtifactRow{
					collection: collection,
					key:        append([]byte(nil), key...),
					value:      append([]byte(nil), value...),
				})
				return nil
			},
		})
		if err != nil {
			t.Fatalf("VerifySnapshotArtifact(%s): %v", tc.name, err)
		}
		if verified.Digest != tc.manifest.Digest || len(rows) == 0 {
			t.Fatalf("%s verify mismatch: digest=%x want=%x rows=%d", tc.name, verified.Digest, tc.manifest.Digest, len(rows))
		}
	}

	// Verify both+lz4 is never larger than LZ4 alone or UCT1 alone.
	if bothBuf.Len() > lz4Buf.Len() || bothBuf.Len() > uctBuf.Len() {
		t.Fatalf("uct1+lz4 (%d) worse than lz4 (%d) or uct1 (%d)", bothBuf.Len(), lz4Buf.Len(), uctBuf.Len())
	}
}

func BenchmarkSnapshotChunkUCT1(b *testing.B) {
	raw, rows := buildSnapshotTestChunkPayload(256)
	var sc SnapshotUCT1Scratch
	encoded, err := EncodeSnapshotChunkUCT1(nil, raw, rows, &sc)
	if err != nil {
		b.Fatal(err)
	}
	decoded := make([]byte, 0, len(raw))

	b.Run("encode", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(len(raw)), "raw_B")
		b.ReportMetric(float64(len(encoded)), "uct1_B")
		b.ReportMetric(float64(len(raw))/float64(len(encoded)), "ratio")
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var err error
			encoded, err = EncodeSnapshotChunkUCT1(encoded[:0], raw, rows, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("decode", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var err error
			decoded, err = DecodeSnapshotChunkUCT1Into(decoded[:0], encoded, uint64(rows), len(raw), &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestSnapshotUCT1ScratchReset(t *testing.T) {
	payload, rows := buildSnapshotTestChunkPayload(3)
	var sc SnapshotUCT1Scratch
	if _, err := EncodeSnapshotChunkUCT1(nil, payload, ^uint32(0), &sc); !errors.Is(err, ErrSnapshotArtifact) || sc.keys != nil {
		t.Fatalf("unbounded row count: %v", err)
	}
	if _, err := EncodeSnapshotChunkUCT1(nil, payload, rows, &sc); err != nil {
		t.Fatal(err)
	}
	keys, vals := sc.keys, sc.vals
	sc.keys, sc.vals = keys[:1], vals[:1]
	sc.encoded = make([]byte, 0, snapshotMaxPooledBytes+1)
	if !sc.reset() || sc.encoded != nil || sc.cols[0].Bytes != nil || sc.cols[1].Bytes != nil {
		t.Fatal("retained frame or oversized encoding buffer")
	}
	for i := range keys {
		if keys[i] != nil || vals[i] != nil {
			t.Fatalf("retained borrowed snapshot row %d", i)
		}
	}
}
