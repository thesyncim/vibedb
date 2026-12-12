package hnsw

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"testing"
)

func TestPersistRoundTrip(t *testing.T) {
	const (
		dim     = 128
		numVecs = 400
		k       = 10
	)
	ids, vecs, queries := makeDatasetWithQueries(numVecs, 10, dim, 10, 0.30, 31415)

	cases := []struct {
		name  string
		cfg   Config
		opts  SaveOptions
		empty bool
		del   bool
	}{
		{
			name:  "Empty_Raw",
			cfg:   Config{Dim: dim, Metric: MetricCosine},
			empty: true,
		},
		{
			name:  "Empty_LZ4",
			cfg:   Config{Dim: dim, Metric: MetricL2},
			opts:  SaveOptions{CompressLZ4: true},
			empty: true,
		},
		{
			name: "F32_Cosine_Raw",
			cfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantNone, M: 16, EfConstruction: 64, EfSearch: 48},
		},
		{
			name: "F32_L2_LZ4",
			cfg:  Config{Dim: dim, Metric: MetricL2, Quantization: QuantNone, M: 16, EfConstruction: 64, EfSearch: 48},
			opts: SaveOptions{CompressLZ4: true},
		},
		{
			name: "SQ8_Rerank_Cosine_Raw_WithTombstones",
			cfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 64, EfSearch: 48},
			del:  true,
		},
		{
			name: "SQ8_Pure_IP_LZ4_WithTombstones",
			cfg:  Config{Dim: dim, Metric: MetricInnerProduct, Quantization: QuantSQ8, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: 48},
			opts: SaveOptions{CompressLZ4: true},
			del:  true,
		},
		{
			name: "SQ4_Pure_Cosine_Raw_WithTombstones",
			cfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: 48},
			del:  true,
		},
		{
			name: "SQ4_Pure_Cosine_LZ4_WithTombstones",
			cfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: 48},
			opts: SaveOptions{CompressLZ4: true},
			del:  true,
		},
		{
			name: "SQ4_Rerank_L2_Raw_WithTombstones",
			cfg:  Config{Dim: dim, Metric: MetricL2, Quantization: QuantSQ4, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 64, EfSearch: 48},
			del:  true,
		},
		{
			name: "SQ4_Pure_IP_LZ4",
			cfg:  Config{Dim: dim, Metric: MetricInnerProduct, Quantization: QuantSQ4, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: 48},
			opts: SaveOptions{CompressLZ4: true},
		},
	}

	dir := t.TempDir()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx, err := New(tc.cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if !tc.empty {
				if err := idx.InsertBatch(ids, vecs); err != nil {
					t.Fatalf("InsertBatch: %v", err)
				}
				if tc.del {
					for i := 0; i < numVecs; i += 5 {
						idx.Delete(ids[i])
					}
					// Also upsert one live docID.
					if err := idx.Insert(ids[1], queries[0]); err != nil {
						t.Fatalf("upsert: %v", err)
					}
				}
			}

			path := filepath.Join(dir, tc.name+".vhnsw")
			if err := idx.SaveToFileWithOptions(path, tc.opts); err != nil {
				t.Fatalf("SaveToFile: %v", err)
			}

			info, err := os.Stat(path)
			if err != nil {
				t.Fatalf("Stat: %v", err)
			}
			if perm := info.Mode().Perm(); perm != 0o600 {
				t.Fatalf("file perm = %#o, want 0600", perm)
			}

			if err := VerifyFile(path); err != nil {
				t.Fatalf("VerifyFile: %v", err)
			}

			loaded, err := LoadFromFile(path)
			if err != nil {
				t.Fatalf("LoadFromFile: %v", err)
			}

			origStats := idx.Stats()
			loadStats := loaded.Stats()
			if origStats.LiveNodes != loadStats.LiveNodes ||
				origStats.TotalNodes != loadStats.TotalNodes ||
				origStats.DeletedNodes != loadStats.DeletedNodes ||
				origStats.MaxLevel != loadStats.MaxLevel ||
				origStats.VectorBytes != loadStats.VectorBytes {
				t.Fatalf("stats mismatch:\norig=%+v\nload=%+v", origStats, loadStats)
			}

			// Exact search parity between original and reloaded index.
			for qi, q := range queries {
				want, err := idx.Search(q, k, 48)
				if err != nil {
					t.Fatalf("orig Search[%d]: %v", qi, err)
				}
				got, err := loaded.Search(q, k, 48)
				if err != nil {
					t.Fatalf("loaded Search[%d]: %v", qi, err)
				}
				if len(got) != len(want) {
					t.Fatalf("query %d len=%d want=%d", qi, len(got), len(want))
				}
				for i := range want {
					if got[i].ID != want[i].ID || absF32(got[i].Distance-want[i].Distance) > 1e-6 {
						t.Fatalf("query %d result[%d] got=%+v want=%+v", qi, i, got[i], want[i])
					}
				}
			}

			// Verify loaded index accepts continued writes and atomic overwrite.
			if err := loaded.Insert(999999, queries[0]); err != nil {
				t.Fatalf("continued Insert after load: %v", err)
			}
			if !loaded.Contains(999999) {
				t.Fatalf("continued Insert docID not found")
			}
			if err := loaded.SaveToFile(path); err != nil {
				t.Fatalf("atomic overwrite SaveToFile: %v", err)
			}
			if err := VerifyFile(path); err != nil {
				t.Fatalf("VerifyFile after overwrite: %v", err)
			}
		})
	}
}

func TestPersistBitflipAndTruncationFailClosed(t *testing.T) {
	const dim = 64
	ids, vecs, _ := makeDatasetWithQueries(120, 1, dim, 6, 0.3, 101)

	for _, compress := range []bool{false, true} {
		idx, err := New(Config{
			Dim:            dim,
			Metric:         MetricCosine,
			Quantization:   QuantSQ8,
			KeepFloat32:    true,
			M:              12,
			EfConstruction: 48,
			EfSearch:       32,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := idx.InsertBatch(ids, vecs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		idx.Delete(ids[3])

		var raw bytes.Buffer
		if _, err := idx.WriteToWithOptions(&raw, SaveOptions{CompressLZ4: compress}); err != nil {
			t.Fatalf("WriteTo(compress=%v): %v", compress, err)
		}
		good := raw.Bytes()

		// 1. Single-bit flips across header, body, and footer.
		offsets := []int{
			0, 7, 8, 12, 16, 20, 44, 64, // header + header CRC
			fileHeaderSize,
			fileHeaderSize + 16,
			len(good) / 4,
			len(good) / 2,
			(len(good) * 3) / 4,
			len(good) - fileFooterSize - 1,
			len(good) - fileFooterSize,     // CRC32C
			len(good) - fileFooterSize + 4, // SHA-256
			len(good) - 1,                  // footer magic
		}
		for _, off := range offsets {
			mut := append([]byte(nil), good...)
			mut[off] ^= 0x01
			if _, err := ReadFrom(bytes.NewReader(mut)); err == nil {
				t.Fatalf("compress=%v bitflip at offset %d (len=%d) unexpectedly succeeded", compress, off, len(good))
			}
		}

		// 2. Truncations at every structural region.
		truncs := []int{0, 4, 32, fileHeaderSize - 1, fileHeaderSize, len(good) / 2, len(good) - fileFooterSize, len(good) - 1}
		for _, n := range truncs {
			if _, err := ReadFrom(bytes.NewReader(good[:n])); err == nil {
				t.Fatalf("compress=%v truncation to %d bytes unexpectedly succeeded", compress, n)
			}
		}

		// 3. Trailing garbage bytes rejected.
		trailing := append(append([]byte(nil), good...), 0x00)
		if _, err := ReadFrom(bytes.NewReader(trailing)); err == nil {
			t.Fatalf("compress=%v trailing byte unexpectedly succeeded", compress)
		}
	}
}

func TestPersistStructuralCorruptionWithValidChecksums(t *testing.T) {
	// Helper that resigns HeaderCRC32C and trailing CRC32C+SHA256 so we test
	// structural fail-closed guards even when checksums are recomputed.
	resign := func(data []byte) []byte {
		out := append([]byte(nil), data...)
		hdrCRC := crc32.Checksum(out[0:64], crc32cTable)
		binary.LittleEndian.PutUint32(out[64:68], hdrCRC)
		payload := out[:len(out)-fileFooterSize]
		footer := out[len(out)-fileFooterSize:]
		binary.LittleEndian.PutUint32(footer[0:4], crc32.Checksum(payload, crc32cTable))
		sum := sha256.Sum256(payload)
		copy(footer[4:36], sum[:])
		copy(footer[36:44], fileFooterMagic[:])
		return out
	}

	idx, err := New(Config{Dim: 8, Metric: MetricL2, M: 4, EfConstruction: 16, EfSearch: 16})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ids, vecs, _ := makeDatasetWithQueries(20, 1, 8, 2, 0.2, 42)
	if err := idx.InsertBatch(ids, vecs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	var baseBuf bytes.Buffer
	if _, err := idx.WriteTo(&baseBuf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	base := baseBuf.Bytes()

	// Bad magic.
	badMagic := resign(base)
	badMagic[0] = 'X'
	if _, err := ReadFrom(bytes.NewReader(badMagic)); !errors.Is(err, ErrBadMagic) {
		t.Fatalf("bad magic err = %v, want ErrBadMagic", err)
	}

	// Bad version.
	badVer := append([]byte(nil), base...)
	binary.LittleEndian.PutUint32(badVer[8:12], 99)
	badVer = resign(badVer)
	if _, err := ReadFrom(bytes.NewReader(badVer)); !errors.Is(err, ErrBadVersion) {
		t.Fatalf("bad version err = %v, want ErrBadVersion", err)
	}

	// Unknown flags.
	badFlags := append([]byte(nil), base...)
	binary.LittleEndian.PutUint32(badFlags[12:16], flagHasFloat32|(1<<30))
	badFlags = resign(badFlags)
	if _, err := ReadFrom(bytes.NewReader(badFlags)); !errors.Is(err, ErrUnsupportedFlags) {
		t.Fatalf("unknown flags err = %v, want ErrUnsupportedFlags", err)
	}

	// Out-of-bounds dim (0 and > maxAllowedDim).
	for _, badDim := range []uint32{0, maxAllowedDim + 1} {
		mut := append([]byte(nil), base...)
		binary.LittleEndian.PutUint32(mut[16:20], badDim)
		mut = resign(mut)
		if _, err := ReadFrom(bytes.NewReader(mut)); !errors.Is(err, ErrCorruptFile) {
			t.Fatalf("dim=%d err = %v, want ErrCorruptFile", badDim, err)
		}
	}

	// Corrupt neighbor ID >= nodeCount (inject directly into raw serialized graph).
	corruptNb := append([]byte(nil), base...)
	// Offset to Layer-0 graph: header(72) + docIDs(20*8=160) + deletedCount(4) + words(8) + nodeLevels(20) = 264.
	l0Off := fileHeaderSize + 20*8 + 4 + 8 + 20
	// Node 0 degree byte is at l0Off, first neighbor delta is at l0Off+1.
	// Set first neighbor ID to 100 (>= nodeCount=20).
	corruptNb[l0Off+1] = 100
	corruptNb = resign(corruptNb)
	if _, err := ReadFrom(bytes.NewReader(corruptNb)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("out-of-range neighbor err = %v, want ErrCorruptFile", err)
	}

	// Corrupt self-loop neighbor (node 0 points to node 0).
	selfLoop := append([]byte(nil), base...)
	selfLoop[l0Off+1] = 0
	selfLoop = resign(selfLoop)
	if _, err := ReadFrom(bytes.NewReader(selfLoop)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("self-loop neighbor err = %v, want ErrCorruptFile", err)
	}

	// Corrupt float32 NaN injected in vector section (last 4 bytes before footer).
	nanVec := append([]byte(nil), base...)
	vecLast := len(nanVec) - fileFooterSize - 4
	binary.LittleEndian.PutUint32(nanVec[vecLast:vecLast+4], math.Float32bits(float32(math.NaN())))
	nanVec = resign(nanVec)
	if _, err := ReadFrom(bytes.NewReader(nanVec)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("NaN vector err = %v, want ErrCorruptFile", err)
	}

	// Corrupt duplicate live docID (make docID[1] == docID[0]).
	dupDoc := append([]byte(nil), base...)
	copy(dupDoc[fileHeaderSize+8:fileHeaderSize+16], dupDoc[fileHeaderSize:fileHeaderSize+8])
	dupDoc = resign(dupDoc)
	if _, err := ReadFrom(bytes.NewReader(dupDoc)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("duplicate live docID err = %v, want ErrCorruptFile", err)
	}

	// VerifyFile also rejects corrupt files on disk.
	badPath := filepath.Join(t.TempDir(), "corrupt.vhnsw")
	if err := os.WriteFile(badPath, corruptNb, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := VerifyFile(badPath); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("VerifyFile on corrupt file = %v, want ErrCorruptFile", err)
	}
}

func TestPersistSQ4OddDimAndFailClosed(t *testing.T) {
	// Odd dimension (17) round-trip + fail-closed corruption checks for SQ4 metadata and padding nibbles.
	const dim = 17
	ids, vecs, queries := makeDatasetWithQueries(60, 5, dim, 5, 0.25, 4242)

	idx, err := New(Config{
		Dim:            dim,
		Metric:         MetricCosine,
		Quantization:   QuantSQ4,
		KeepFloat32:    false,
		M:              8,
		EfConstruction: 32,
		EfSearch:       24,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := idx.InsertBatch(ids, vecs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	var buf bytes.Buffer
	if _, err := idx.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	good := buf.Bytes()

	loaded, err := ReadFrom(bytes.NewReader(good))
	if err != nil {
		t.Fatalf("ReadFrom SQ4 odd dim: %v", err)
	}
	for qi, q := range queries {
		want, _ := idx.Search(q, 5, 24)
		got, _ := loaded.Search(q, 5, 24)
		if len(got) != len(want) {
			t.Fatalf("q=%d len=%d want=%d", qi, len(got), len(want))
		}
		for i := range want {
			if got[i].ID != want[i].ID || absF32(got[i].Distance-want[i].Distance) > 1e-6 {
				t.Fatalf("q=%d res[%d] got=%+v want=%+v", qi, i, got[i], want[i])
			}
		}
	}

	resign := func(data []byte) []byte {
		out := append([]byte(nil), data...)
		hdrCRC := crc32.Checksum(out[0:64], crc32cTable)
		binary.LittleEndian.PutUint32(out[64:68], hdrCRC)
		payload := out[:len(out)-fileFooterSize]
		footer := out[len(out)-fileFooterSize:]
		binary.LittleEndian.PutUint32(footer[0:4], crc32.Checksum(payload, crc32cTable))
		sum := sha256.Sum256(payload)
		copy(footer[4:36], sum[:])
		copy(footer[36:44], fileFooterMagic[:])
		return out
	}

	// Non-zero high padding nibble on last packed byte of last node must be rejected.
	badPad := append([]byte(nil), good...)
	badPad[len(badPad)-fileFooterSize-1] |= 0x10
	badPad = resign(badPad)
	if _, err := ReadFrom(bytes.NewReader(badPad)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("non-zero SQ4 padding nibble err = %v, want ErrCorruptFile", err)
	}

	// Negative SQ4 scale in metadata must be rejected.
	// SQ4 packed payload is nodeCount * sq4PackedLen(17) = 60 * 9 = 540 bytes right before footer.
	// SQ4 metadata is 60 * 8 = 480 bytes immediately before packed payload.
	badScale := append([]byte(nil), good...)
	scaleOff := len(badScale) - fileFooterSize - 60*sq4PackedLen(dim) - 4 // last node's scale float32
	binary.LittleEndian.PutUint32(badScale[scaleOff:scaleOff+4], math.Float32bits(-0.5))
	badScale = resign(badScale)
	if _, err := ReadFrom(bytes.NewReader(badScale)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("negative SQ4 scale err = %v, want ErrCorruptFile", err)
	}

	// Inconsistent flags (QuantSQ4 with flagHasSQ8 instead of flagHasSQ4) must be rejected.
	badFlags := append([]byte(nil), good...)
	binary.LittleEndian.PutUint32(badFlags[12:16], flagHasSQ8)
	badFlags = resign(badFlags)
	if _, err := ReadFrom(bytes.NewReader(badFlags)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("inconsistent SQ4 flags err = %v, want ErrCorruptFile", err)
	}
}
