package raftstore

import (
	"bytes"
	"crypto/sha256"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
)

func TestAppendGenerationSealZeroAllocAndDirtyDst(t *testing.T) {
	seal := generationSeal{
		familyID:                 [16]byte{1, 2, 3},
		generation:               FirstWALGeneration,
		identityDigest:           [sha256.Size]byte{4},
		sourceFileID:             [16]byte{5},
		sourceHeaderDigest:       [sha256.Size]byte{6},
		sourceCurrentGeneration:  2,
		sourceWALEnd:             HeaderBytes + recordDamageGranule,
		sourceRecordSequence:     3,
		sourceChainDigest:        [sha256.Size]byte{7},
		sourceCurrentIncarnation: 1,
		topologyRecoveryEpoch:    1,
		baseIndex:                10,
		baseTerm:                 2,
		bootstrapDigest:          [sha256.Size]byte{8},
		snapshotBaseDigest:       [sha256.Size]byte{9},
		confDigest:               [sha256.Size]byte{10},
		retentionCommitment:      [sha256.Size]byte{11},
		hard:                     newHardState(2, 1, 10),
		suffixFirst:              11,
		suffixLast:               12,
		suffixCount:              2,
		suffixBytes:              68,
		suffixDigest:             [sha256.Size]byte{12},
		sourceFirst:              11,
		sourceLast:               12,
		sourceReadyID:            4,
	}
	seal.bindingDigest = generationBindingDigest(seal)

	want, err := marshalGenerationSeal(seal)
	if err != nil {
		t.Fatal(err)
	}

	prefix := []byte("hdr:")
	dst := make([]byte, len(prefix)+generationSealPayloadBytes)
	for i := range dst {
		dst[i] = 0xFF
	}
	copy(dst, prefix)

	got, err := appendGenerationSeal(dst[:len(prefix)], seal)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got[:len(prefix)], prefix) || !bytes.Equal(got[len(prefix):], want) {
		t.Fatalf("appendGenerationSeal mismatch")
	}

	decoded, err := unmarshalGenerationSeal(got[len(prefix):])
	if err != nil {
		t.Fatal(err)
	}
	if decoded.bindingDigest != seal.bindingDigest {
		t.Fatalf("bindingDigest mismatch")
	}

	var buf [generationSealPayloadBytes]byte
	allocs := testing.AllocsPerRun(100, func() {
		out, encErr := appendGenerationSeal(buf[:0], seal)
		if encErr != nil || len(out) != generationSealPayloadBytes {
			t.Fatalf("unexpected error=%v len=%d", encErr, len(out))
		}
	})
	if allocs != 0 {
		t.Fatalf("appendGenerationSeal allocs = %v, want 0", allocs)
	}
}

func TestRetainedEntryBatchCodecRoundTripAndReuse(t *testing.T) {
	options := testRetainedOptions()
	var protoEntries []*pb.Entry
	var batch retainedEntryBatch
	for i := range 32 {
		payload := bytes.Repeat([]byte{byte(i + 1)}, (i%5)*7)
		entryType := pb.EntryNormal
		if i == 3 {
			entryType = pb.EntryConfChangeV2
		}
		index := uint64(100 + i)
		term := uint64(3 + i/8)
		protoEntries = append(protoEntries, newEntrySlab(term, index, entryType, payload))
		if err := batch.appendRaw(entryType, term, index, payload); err != nil {
			t.Fatal(err)
		}
	}

	want, err := marshalRetainedEntries(protoEntries)
	if err != nil {
		t.Fatal(err)
	}

	// Dirty destination buffer must yield byte-identical canonical encoding.
	prefix := []byte("pre")
	dst := make([]byte, len(prefix)+len(want)+64)
	for i := range dst {
		dst[i] = 0xAA
	}
	copy(dst, prefix)
	encoded, err := appendRetainedEntryBatch(dst[:len(prefix)], &batch)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(encoded[:len(prefix)], prefix) || !bytes.Equal(encoded[len(prefix):], want) {
		t.Fatalf("appendRetainedEntryBatch output differs from marshalRetainedEntries")
	}

	// Decode view (borrowed), then switch to detach on the same batch without corrupting wire bytes.
	wireCopy := append([]byte(nil), want...)
	var decoded retainedEntryBatch
	if err := unmarshalRetainedEntryBatchInto(&decoded, wireCopy, options, false); err != nil {
		t.Fatal(err)
	}
	if !decoded.borrowed || decoded.len() != batch.len() {
		t.Fatalf("unexpected borrowed decode state: borrowed=%v len=%d", decoded.borrowed, decoded.len())
	}
	for i := range batch.len() {
		if !decoded.entrySemanticallyEqual(i, batch.entries[i], batch.dataOf(i)) {
			t.Fatalf("entry %d mismatch after view decode", i)
		}
	}

	if err := unmarshalRetainedEntryBatchInto(&decoded, wireCopy, options, true); err != nil {
		t.Fatal(err)
	}
	if decoded.borrowed {
		t.Fatalf("expected detached batch")
	}
	if !bytes.Equal(wireCopy, want) {
		t.Fatalf("wire buffer mutated across view->detach reuse")
	}

	// Truncate and verify footprint + subsequent appendRaw do not alias wireCopy.
	decoded.truncate(4)
	if decoded.len() != 4 || decoded.footprint() != batch.footprint()-batch.footprintFrom(4) {
		t.Fatalf("unexpected truncate state: len=%d footprint=%d", decoded.len(), decoded.footprint())
	}
	if err := decoded.appendRaw(pb.EntryNormal, 9, 104, []byte("tail")); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(wireCopy, want) {
		t.Fatalf("wire buffer mutated after appendRaw")
	}

	// Warm round-trip must allocate zero bytes.
	encodeBuf := make([]byte, 0, len(want))
	if err := unmarshalRetainedEntryBatchInto(&decoded, want, options, true); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		out, encErr := appendRetainedEntryBatch(encodeBuf[:0], &batch)
		if encErr != nil {
			t.Fatal(encErr)
		}
		if decErr := unmarshalRetainedEntryBatchInto(&decoded, out, options, false); decErr != nil {
			t.Fatal(decErr)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm retained batch round-trip allocs = %v, want 0", allocs)
	}
}

func testRetainedOptions() normalizedOptions {
	return normalizedOptions{
		maxEntries:     DefaultMaxEntries,
		maxLiveBytes:   DefaultMaxLiveBytes,
		maxRecordBytes: DefaultMaxRecordBytes,
		maxFileBytes:   DefaultMaxFileBytes,
	}
}

func BenchmarkRetainedEntryBatch256(b *testing.B) {
	options := testRetainedOptions()
	var batch retainedEntryBatch
	payload := bytes.Repeat([]byte{0x5A}, 21)
	for i := range 256 {
		if err := batch.appendRaw(pb.EntryNormal, 3, uint64(i+1), payload); err != nil {
			b.Fatal(err)
		}
	}
	raw, err := appendRetainedEntryBatch(nil, &batch)
	if err != nil {
		b.Fatal(err)
	}
	dst := make([]byte, 0, len(raw))
	var decoded retainedEntryBatch

	b.Run("append", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			out, encErr := appendRetainedEntryBatch(dst[:0], &batch)
			if encErr != nil || len(out) != len(raw) {
				b.Fatalf("append failed: err=%v len=%d", encErr, len(out))
			}
		}
	})
	b.Run("unmarshal_view", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if decErr := unmarshalRetainedEntryBatchInto(&decoded, raw, options, false); decErr != nil {
				b.Fatal(decErr)
			}
		}
	})
	b.Run("unmarshal_detach", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if decErr := unmarshalRetainedEntryBatchInto(&decoded, raw, options, true); decErr != nil {
				b.Fatal(decErr)
			}
		}
	})
}

func BenchmarkAppendGenerationSeal(b *testing.B) {
	seal := generationSeal{
		familyID:                 [16]byte{1, 2, 3},
		generation:               FirstWALGeneration,
		identityDigest:           [sha256.Size]byte{4},
		sourceFileID:             [16]byte{5},
		sourceHeaderDigest:       [sha256.Size]byte{6},
		sourceCurrentGeneration:  2,
		sourceWALEnd:             HeaderBytes + recordDamageGranule,
		sourceRecordSequence:     3,
		sourceChainDigest:        [sha256.Size]byte{7},
		sourceCurrentIncarnation: 1,
		topologyRecoveryEpoch:    1,
		baseIndex:                10,
		baseTerm:                 2,
		bootstrapDigest:          [sha256.Size]byte{8},
		snapshotBaseDigest:       [sha256.Size]byte{9},
		confDigest:               [sha256.Size]byte{10},
		retentionCommitment:      [sha256.Size]byte{11},
		hard:                     newHardState(2, 1, 10),
		suffixFirst:              11,
		suffixLast:               12,
		suffixCount:              2,
		suffixBytes:              68,
		suffixDigest:             [sha256.Size]byte{12},
		sourceFirst:              11,
		sourceLast:               12,
		sourceReadyID:            4,
	}
	seal.bindingDigest = generationBindingDigest(seal)
	var buf [generationSealPayloadBytes]byte
	b.ReportAllocs()
	for range b.N {
		out, err := appendGenerationSeal(buf[:0], seal)
		if err != nil || len(out) != generationSealPayloadBytes {
			b.Fatalf("appendGenerationSeal failed: err=%v len=%d", err, len(out))
		}
	}
}
