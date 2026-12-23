package raftstore

import (
	"crypto/sha256"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
)

func testSOTAIdentity() Identity {
	return Identity{
		ClusterID:            [16]byte{1},
		ClusterIncarnation:   [16]byte{2},
		Distribution:         "dist-1",
		Shard:                "shard-1",
		AllocationGeneration: 1,
		ShardIncarnation:     [16]byte{3},
		GroupID:              [16]byte{4},
		MemberID:             1,
		StoreID:              [16]byte{5},
	}
}

func testSOTASeal() generationSeal {
	term, vote, commit := uint64(3), uint64(1), uint64(42)
	s := generationSeal{
		familyID:                 [16]byte{1},
		generation:               2,
		parentBindingDigest:      [sha256.Size]byte{2},
		identityDigest:           [sha256.Size]byte{3},
		sourceFileID:             [16]byte{4},
		sourceHeaderDigest:       [sha256.Size]byte{5},
		sourceCurrentGeneration:  10,
		sourceWALEnd:             HeaderBytes + recordDamageGranule,
		sourceRecordSequence:     9,
		sourceChainDigest:        [sha256.Size]byte{6},
		sourceCurrentIncarnation: 2,
		topologyRecoveryEpoch:    1,
		baseIndex:                42,
		baseTerm:                 3,
		bootstrapDigest:          [sha256.Size]byte{7},
		snapshotBaseDigest:       [sha256.Size]byte{8},
		confDigest:               [sha256.Size]byte{9},
		retentionCommitment:      [sha256.Size]byte{10},
		hard:                     &pb.HardState{Term: &term, Vote: &vote, Commit: &commit},
		suffixFirst:              43,
		suffixLast:               43,
		suffixCount:              1,
		suffixBytes:              16,
		suffixDigest:             [sha256.Size]byte{11},
		sourceFirst:              1,
		sourceLast:               43,
		sourceReadyID:            10,
	}
	s.bindingDigest = generationBindingDigest(s)
	return s
}

func testSOTACurrentState() currentState {
	term, vote, commit := uint64(3), uint64(1), uint64(42)
	return currentState{
		activeSlot:            0,
		generation:            1,
		walEnd:                HeaderBytes + 512,
		recordSequence:        7,
		currentIncarnation:    1,
		hard:                  &pb.HardState{Term: &term, Vote: &vote, Commit: &commit},
		first:                 1,
		last:                  42,
		snapshotID:            [16]byte{9},
		snapshotIndex:         1,
		snapshotTerm:          1,
		snapshotSize:          128,
		snapshotChunks:        1,
		topologyRecoveryEpoch: 1,
	}
}

func TestRaftstoreCodecSOTAZeroAllocs(t *testing.T) {
	id := testSOTAIdentity()
	if allocs := testing.AllocsPerRun(500, func() {
		if err := validateIdentity(id); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("validateIdentity allocs=%v, want 0", allocs)
	}

	seal := testSOTASeal()
	if allocs := testing.AllocsPerRun(500, func() {
		d := generationBindingDigest(seal)
		if d != seal.bindingDigest {
			panic("digest mismatch")
		}
	}); allocs != 0 {
		t.Fatalf("generationBindingDigest allocs=%v, want 0", allocs)
	}

	var buf [256]byte
	st := testSOTACurrentState()
	if allocs := testing.AllocsPerRun(500, func() {
		out, err := appendCurrentPayload(buf[:0], st)
		if err != nil || len(out) != 236 {
			panic("appendCurrentPayload failed")
		}
	}); allocs != 0 {
		t.Fatalf("appendCurrentPayload allocs=%v, want 0", allocs)
	}

	var fid [16]byte
	fid[0] = 7
	if allocs := testing.AllocsPerRun(500, func() {
		ctx := currentTagContextArray(1, fid)
		if ctx[0] != 1 || ctx[1] != 7 {
			panic("bad tag context")
		}
	}); allocs != 0 {
		t.Fatalf("currentTagContext allocs=%v, want 0", allocs)
	}

	var zeros [CurrentSlotBytes]byte
	if allocs := testing.AllocsPerRun(500, func() {
		if !allZero(zeros[:]) {
			panic("expected zero")
		}
	}); allocs != 0 {
		t.Fatalf("allZero allocs=%v, want 0", allocs)
	}
}

func TestUnmarshalRetainedEntriesRejectsInflatedWantDataBytes(t *testing.T) {
	opts, err := normalizeOptions(Options{})
	if err != nil {
		t.Fatal(err)
	}
	entries := make([]*pb.Entry, 4)
	for i := range entries {
		entries[i] = newEntrySlab(1, uint64(i+1), pb.EntryNormal, []byte("hello"))
	}
	raw, err := marshalRetainedEntries(entries)
	if err != nil {
		t.Fatal(err)
	}
	// Verify round-trip matches exactly.
	got, err := unmarshalRetainedEntries(raw, opts)
	if err != nil || len(got) != 4 || string(got[3].GetData()) != "hello" || got[3].GetIndex() != 4 {
		t.Fatalf("round-trip: len=%d err=%v", len(got), err)
	}
	// Inflate wantDataBytes beyond remaining frame bytes; must fail closed without OOM.
	raw[16] = 0xff
	raw[17] = 0xff
	raw[18] = 0x10
	if _, err := unmarshalRetainedEntries(raw, opts); err == nil {
		t.Fatal("expected corrupt error for inflated wantDataBytes")
	}
}

func BenchmarkValidateIdentity(b *testing.B) {
	id := testSOTAIdentity()
	b.ReportAllocs()
	for b.Loop() {
		if err := validateIdentity(id); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGenerationBindingDigest(b *testing.B) {
	seal := testSOTASeal()
	b.ReportAllocs()
	for b.Loop() {
		if generationBindingDigest(seal) != seal.bindingDigest {
			b.Fatal("mismatch")
		}
	}
}

func BenchmarkAllZero4K(b *testing.B) {
	var zeros [CurrentSlotBytes]byte
	b.ReportAllocs()
	for b.Loop() {
		if !allZero(zeros[:]) {
			b.Fatal("expected zero")
		}
	}
}

func BenchmarkRetainedEntries256(b *testing.B) {
	opts, err := normalizeOptions(Options{})
	if err != nil {
		b.Fatal(err)
	}
	entries := make([]*pb.Entry, 256)
	payload := []byte("0123456789abcdef")
	for i := range entries {
		entries[i] = newEntrySlab(2, uint64(i+1), pb.EntryNormal, payload)
	}
	raw, err := marshalRetainedEntries(entries)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.Run("marshal", func(b *testing.B) {
		for b.Loop() {
			out, err := marshalRetainedEntries(entries)
			if err != nil || len(out) != len(raw) {
				b.Fatal(err)
			}
		}
	})
	b.Run("unmarshal_detach", func(b *testing.B) {
		for b.Loop() {
			got, err := unmarshalRetainedEntries(raw, opts)
			if err != nil || len(got) != 256 {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkMarshalCurrentPayload(b *testing.B) {
	st := testSOTACurrentState()
	var buf [256]byte
	b.ReportAllocs()
	for b.Loop() {
		out, err := appendCurrentPayload(buf[:0], st)
		if err != nil || len(out) != 236 {
			b.Fatal(err)
		}
	}
}
