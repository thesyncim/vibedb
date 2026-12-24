package clusterbackup

import (
	"crypto/sha256"
	"testing"

	"github.com/pierrec/lz4/v4"
)

func makeBenchRecipe(nChunks int) ChunkRecipe {
	var artHash [sha256.Size]byte
	artHash[0] = 0xab
	chunks := make([]ChunkRecipeEntry, nChunks)
	var total uint64
	for i := range chunks {
		var h [sha256.Size]byte
		h[0] = byte(i + 1)
		h[1] = byte((i + 1) >> 8)
		chunks[i] = ChunkRecipeEntry{
			ChunkHash:   h,
			RawBytes:    DefaultDedupChunkBytes,
			StoredBytes: chunkBlobHeaderBytes + DefaultDedupChunkBytes + chunkBlobTrailerBytes,
		}
		total += DefaultDedupChunkBytes
	}
	return ChunkRecipe{
		ArtifactBytes: total,
		ArtifactHash:  artHash,
		Chunks:        chunks,
	}
}

func TestClusterBackupHotPathsZeroAllocs(t *testing.T) {
	// 1. encodeChunkBlob + decodeChunkBlob (both raw and LZ4).
	raw := make([]byte, DefaultDedupChunkBytes)
	for i := range raw {
		raw[i] = byte(i % 29) // compressible for LZ4
	}
	rawHash := sha256.Sum256(raw)
	var comp lz4.Compressor
	var encBuf, compBuf, decBuf []byte

	encBuf, compressed, compBuf, err := encodeChunkBlob(encBuf, raw, rawHash, true, &comp, compBuf)
	if err != nil || !compressed {
		t.Fatalf("warmup lz4 encode: compressed=%v err=%v", compressed, err)
	}
	if _, _, err := decodeChunkBlob(encBuf, rawHash, decBuf); err != nil {
		t.Fatalf("warmup lz4 decode: %v", err)
	}
	// Pre-size decBuf once for steady-state zero allocs.
	decBuf = make([]byte, len(raw))
	if allocs := testing.AllocsPerRun(100, func() {
		var err error
		encBuf, _, compBuf, err = encodeChunkBlob(encBuf, raw, rawHash, true, &comp, compBuf)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err = decodeChunkBlob(encBuf, rawHash, decBuf); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("warm LZ4 encode+decodeChunkBlob allocs = %v, want 0", allocs)
	}

	// Raw (uncompressed) chunk round-trip.
	encBuf, _, compBuf, err = encodeChunkBlob(encBuf, raw, rawHash, false, nil, compBuf)
	if err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		var err error
		encBuf, _, compBuf, err = encodeChunkBlob(encBuf, raw, rawHash, false, nil, compBuf)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err = decodeChunkBlob(encBuf, rawHash, decBuf); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("warm raw encode+decodeChunkBlob allocs = %v, want 0", allocs)
	}

	// 2. AppendChunkRecipe into caller-owned buffer.
	recipe := makeBenchRecipe(64)
	var recBuf []byte
	recBuf, err = AppendChunkRecipe(recBuf[:0], recipe)
	if err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		var err error
		recBuf, err = AppendChunkRecipe(recBuf[:0], recipe)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("warm AppendChunkRecipe allocs = %v, want 0", allocs)
	}

	// 3. parseDigestName & parseArtifactName zero-alloc parsing.
	name := artifactName(rawHash, 17)
	cname := chunkName(rawHash)
	if allocs := testing.AllocsPerRun(200, func() {
		if d, ok := parseDigestName(cname, "k-"); !ok || d != rawHash {
			t.Fatal(d, ok)
		}
		if d, idx, ok := parseArtifactName(name, "a-"); !ok || d != rawHash || idx != 17 {
			t.Fatal(d, idx, ok)
		}
	}); allocs != 0 {
		t.Fatalf("parseDigestName/parseArtifactName allocs = %v, want 0", allocs)
	}
}

func BenchmarkOpenChunkRecipe64(b *testing.B) {
	recipe := makeBenchRecipe(64)
	raw, err := AppendChunkRecipe(nil, recipe)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := OpenChunkRecipe(raw); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAppendChunkRecipe64(b *testing.B) {
	recipe := makeBenchRecipe(64)
	buf := make([]byte, 0, chunkRecipeHeaderBytes+64*chunkRecipeEntryBytes+chunkRecipeTrailerBytes)
	b.ReportAllocs()
	for b.Loop() {
		var err error
		buf, err = AppendChunkRecipe(buf[:0], recipe)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParseAndFormatArtifactName(b *testing.B) {
	var h [sha256.Size]byte
	h[0], h[15], h[31] = 0x12, 0xab, 0xef
	b.Run("format", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = artifactName(h, 42)
		}
	})
	name := artifactName(h, 42)
	b.Run("parse", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, _, ok := parseArtifactName(name, "a-"); !ok {
				b.Fatal("bad parse")
			}
		}
	})
}

func BenchmarkEncodeDecodeChunkLZ4_64K(b *testing.B) {
	raw := make([]byte, DefaultDedupChunkBytes)
	for i := range raw {
		raw[i] = byte(i % 29)
	}
	rawHash := sha256.Sum256(raw)
	var comp lz4.Compressor
	var encBuf, compBuf []byte
	decBuf := make([]byte, len(raw))
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	for b.Loop() {
		var err error
		encBuf, _, compBuf, err = encodeChunkBlob(encBuf, raw, rawHash, true, &comp, compBuf)
		if err != nil {
			b.Fatal(err)
		}
		if _, _, err = decodeChunkBlob(encBuf, rawHash, decBuf); err != nil {
			b.Fatal(err)
		}
	}
}
