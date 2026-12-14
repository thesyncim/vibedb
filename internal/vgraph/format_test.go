package vgraph

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func buildCanonicalFixture(t testing.TB) []byte {
	t.Helper()
	b := NewBuilder(7)
	if err := b.SetHashSeed(0x123456789abcdef0); err != nil {
		t.Fatal(err)
	}
	var normHash [32]byte
	for i := range normHash {
		normHash[i] = byte(0xa0 + i)
	}
	if err := b.SetNormalizerHash(normHash); err != nil {
		t.Fatal(err)
	}

	sp0, err := b.AddSpan(ProvenanceSpan{DocOrd: 10, StartByte: 4, EndByte: 40, Flags: 1})
	if err != nil {
		t.Fatal(err)
	}
	sp1, err := b.AddSpan(ProvenanceSpan{DocOrd: 11, StartByte: 0, EndByte: 128, Flags: 2})
	if err != nil {
		t.Fatal(err)
	}

	seed := uint64(0x123456789abcdef0)
	k0 := HashKey(seed, []byte("node:root"))
	k1 := HashKey(seed, []byte("node:child-a"))
	k2 := HashKey(seed, []byte("node:child-b"))
	k3 := HashKey(seed, []byte("node:entity-x"))
	k4 := HashKey(seed, []byte("node:entity-y"))

	// Deliberately pick a key whose initial linear-probe slot collides with k0 modulo 16.
	k5 := uint64(0x7777666655554440)
	targetSlot := hashSlotStart(seed, k0, 15)
	for hashSlotStart(seed, k5, 15) != targetSlot || k5 == k0 {
		k5++
	}

	n0, err := b.AddNode(NodeMeta{
		KeyHash:   k0,
		Kind:      1,
		ScopeMask: 0x0f,
		FromDay:   -30000, // 1887
		ToDay:     UnknownDay,
		Flags:     0x11,
		Tree:      TreeLink{Parent: InvalidNodeID, SubtreeEnd: 2, DocSpanStart: 0, DocSpanCount: 3},
	})
	if err != nil {
		t.Fatal(err)
	}
	n1, err := b.AddNode(NodeMeta{
		KeyHash:   k1,
		Kind:      2,
		ScopeMask: 0x03,
		FromDay:   -29900, // 1888
		ToDay:     -3287,  // 1961
		Flags:     0x22,
		Tree:      TreeLink{Parent: n0, SubtreeEnd: 1, DocSpanStart: 0, DocSpanCount: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	n2, err := b.AddNode(NodeMeta{
		KeyHash:   k2,
		Kind:      2,
		ScopeMask: 0x0c,
		FromDay:   -1461, // 1966
		ToDay:     0,     // 1970-01-01
		Flags:     0x33,
		Tree:      TreeLink{Parent: n0, SubtreeEnd: 2, DocSpanStart: 1, DocSpanCount: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	n3, err := b.AddNode(NodeMeta{
		KeyHash: k3,
		Kind:    5,
		FromDay: 0,
		ToDay:   20000,
		Flags:   0x44,
	})
	if err != nil {
		t.Fatal(err)
	}
	n4, err := b.AddNode(NodeMeta{
		KeyHash: k4,
		Kind:    5,
		FromDay: UnknownDay,
		ToDay:   UnknownDay,
		Flags:   0x55,
	})
	if err != nil {
		t.Fatal(err)
	}
	n5, err := b.AddNode(NodeMeta{
		KeyHash: k5,
		Kind:    6,
		FromDay: MinFiniteDay,
		ToDay:   MaxFiniteDay,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Node with zero KeyHash (no external hash key).
	n6, err := b.AddNode(NodeMeta{
		KeyHash: 0,
		Kind:    7,
		FromDay: 19500,
		ToDay:   UnknownDay,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := b.SetDocSpans([]uint32{100, 101, 102}); err != nil {
		t.Fatal(err)
	}
	if err := b.SetColdRecord(n0, []byte("cold-root-payload")); err != nil {
		t.Fatal(err)
	}
	if err := b.SetColdRecord(n3, []byte("cold-entity-x")); err != nil {
		t.Fatal(err)
	}

	edges := []struct {
		src uint32
		e   CSREdge
	}{
		{n0, CSREdge{Target: n1, Span: sp0, FromDay: -30000, Type: 1, Conf: 250, Cond: 1}},
		{n0, CSREdge{Target: n2, Span: sp1, FromDay: -29900, Type: 1, Conf: 200, Cond: 2}},
		{n3, CSREdge{Target: n1, Span: sp0, FromDay: -3287, Type: 2, Conf: 180, Cond: 0}},
		{n3, CSREdge{Target: n4, Span: InvalidSpanID, FromDay: -1461, Type: 2, Conf: 150, Cond: 3}},
		{n4, CSREdge{Target: n2, Span: sp1, FromDay: 0, Type: 3, Conf: 100, Cond: 0}},
		{n5, CSREdge{Target: n6, Span: InvalidSpanID, FromDay: UnknownDay, Type: 4, Conf: 255, Cond: 9}},
	}
	for _, ed := range edges {
		if err := b.AddEdge(ed.src, ed.e); err != nil {
			t.Fatal(err)
		}
	}

	if err := b.AddHyper(HyperTuple{
		Context: n0, Subject: n3, Object: n1, Span: sp0,
		FromDay: -3287, Type: 9, Role: 1, Flags: 0x05,
	}); err != nil {
		t.Fatal(err)
	}
	if err := b.AddHyper(HyperTuple{
		Context: n0, Subject: n4, Object: n2, Span: sp1,
		FromDay: 0, Type: 10, Role: 2, Flags: 0x06,
	}); err != nil {
		t.Fatal(err)
	}

	data, err := b.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestSealOpenFileAndNegativeHistoricalDays(t *testing.T) {
	raw := buildCanonicalFixture(t)
	if uint64(len(raw))%FileAlign != 0 {
		t.Fatalf("sealed size %d is not 64 KB aligned", len(raw))
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "fixture.vgraph")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	r, err := OpenFile(path)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	defer r.Close()

	if err := r.VerifyFullSHA256(); err != nil {
		t.Fatalf("VerifyFullSHA256: %v", err)
	}

	hdr := r.Header()
	if string(hdr.Magic[:]) != Magic || hdr.Version != FormatVersion {
		t.Fatalf("unexpected header magic/version: %q v%d", hdr.Magic, hdr.Version)
	}
	if hdr.RandomRegionOff%FileAlign != 0 || hdr.RandomRegionLen%FileAlign != 0 {
		t.Fatalf("random region [%d,+%d) not 64KB aligned", hdr.RandomRegionOff, hdr.RandomRegionLen)
	}
	if hdr.SeqRegionOff%FileAlign != 0 || hdr.SeqRegionLen%FileAlign != 0 {
		t.Fatalf("seq region [%d,+%d) not 64KB aligned", hdr.SeqRegionOff, hdr.SeqRegionLen)
	}
	for i := range SectionCount {
		s := hdr.Sections[i]
		if s.Length > 0 && s.Offset%ArrayAlign != 0 {
			t.Fatalf("section %d offset %d not 128B aligned", i, s.Offset)
		}
	}

	// Verify historical negative days, epoch 0, positive days, and UnknownDay.
	m0, ok := r.NodeMeta(0)
	if !ok || m0.FromDay != -30000 || m0.ToDay != UnknownDay {
		t.Fatalf("NodeMeta(0) = (%+v, %v)", m0, ok)
	}
	m1, ok := r.NodeMeta(1)
	if !ok || m1.FromDay != -29900 || m1.ToDay != -3287 {
		t.Fatalf("NodeMeta(1) = (%+v, %v)", m1, ok)
	}
	m2, ok := r.NodeMeta(2)
	if !ok || m2.FromDay != -1461 || m2.ToDay != 0 {
		t.Fatalf("NodeMeta(2) = (%+v, %v)", m2, ok)
	}
	m4, ok := r.NodeMeta(4)
	if !ok || m4.FromDay != UnknownDay || m4.ToDay != UnknownDay {
		t.Fatalf("NodeMeta(4) = (%+v, %v)", m4, ok)
	}
	m5, ok := r.NodeMeta(5)
	if !ok || m5.FromDay != MinFiniteDay || m5.ToDay != MaxFiniteDay {
		t.Fatalf("NodeMeta(5) = (%+v, %v)", m5, ok)
	}

	// Verify temporal edge filtering across historical negative dates and UnknownDay.
	out3 := r.OutEdgesInto(3, EdgeFilter{HasMaxFromDay: true, MaxFromDay: -2000}, nil)
	if len(out3) != 1 || out3[0].Target != 1 || out3[0].FromDay != -3287 {
		t.Fatalf("OutEdgesInto(3, <=-2000) = %+v", out3)
	}
	out5 := r.OutEdgesInto(5, EdgeFilter{HasMaxFromDay: true, MaxFromDay: -30000}, nil)
	if len(out5) != 1 || out5[0].FromDay != UnknownDay {
		t.Fatalf("UnknownDay edge must remain visible under MaxFromDay, got %+v", out5)
	}

	// Verify bidirectional CSR parity.
	in1 := r.InEdgesInto(1, EdgeFilter{}, nil)
	if len(in1) != 2 || in1[0].Target != 0 || in1[1].Target != 3 {
		t.Fatalf("InEdgesInto(1) = %+v", in1)
	}

	// Verify ColdRecord zero-copy 3-index slice (cap == len so append never writes mmap).
	cold0, ok := r.ColdRecord(0)
	if !ok || string(cold0) != "cold-root-payload" {
		t.Fatalf("ColdRecord(0) = (%q, %v)", cold0, ok)
	}
	if cap(cold0) != len(cold0) {
		t.Fatalf("ColdRecord cap=%d != len=%d (must be 3-index)", cap(cold0), len(cold0))
	}
	// Appending to cold0 must allocate a new backing array and NOT SIGBUS!
	appended := append(cold0, '!')
	if string(appended) != "cold-root-payload!" {
		t.Fatalf("append(cold0) = %q", appended)
	}
	if _, ok := r.ColdRecord(1); ok {
		t.Fatal("ColdRecord(1) unexpectedly present")
	}

	// Verify DocSpans & DocOrds.
	docOrds := r.DocOrdsInto(0, nil)
	if len(docOrds) != 3 || docOrds[0] != 100 || docOrds[1] != 101 || docOrds[2] != 102 {
		t.Fatalf("DocOrdsInto(0) = %v, want [100 101 102]", docOrds)
	}

	// Verify HyperByContextInto & Span.
	hypers := r.HyperByContextInto(0, HyperFilter{HasMaxFromDay: true, MaxFromDay: -1000}, nil)
	if len(hypers) != 1 || hypers[0].Subject != 3 || hypers[0].Object != 1 {
		t.Fatalf("filtered hypers = %+v", hypers)
	}
	sp, ok := r.Span(0)
	if !ok || sp.DocOrd != 10 || sp.StartByte != 4 || sp.EndByte != 40 {
		t.Fatalf("Span(0) = (%+v, %v)", sp, ok)
	}

	// Verify misaligned OpenBytes falls back cleanly to portable decoder (checkptr-safe).
	shifted := make([]byte, len(raw)+3)
	copy(shifted[3:], raw)
	rUnaligned, err := OpenBytes(shifted[3:])
	if err != nil {
		t.Fatalf("OpenBytes unaligned: %v", err)
	}
	defer rUnaligned.Close()
	if id, ok := rUnaligned.LookupByHash(m0.KeyHash); !ok || id != 0 {
		t.Fatalf("unaligned LookupByHash = (%d, %v), want (0, true)", id, ok)
	}

	// Verify concurrent reads + idempotent Close.
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			var edges []CSREdge
			for range 100 {
				if id, ok := r.LookupByHash(m0.KeyHash); !ok || id != 0 {
					t.Errorf("goroutine %d lookup failed", gid)
				}
				edges = r.OutEdgesInto(0, EdgeFilter{}, edges[:0])
				if len(edges) != 2 {
					t.Errorf("goroutine %d out edges len=%d", gid, len(edges))
				}
			}
		}(g)
	}
	wg.Wait()

	if err := r.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if !r.Closed() {
		t.Fatal("Closed() = false after Close")
	}
}

func TestSealToFileAndEmptyGraph(t *testing.T) {
	b := NewBuilder(1)
	path := filepath.Join(t.TempDir(), "empty.vgraph")
	sha, err := b.SealToFile(path)
	if err != nil {
		t.Fatalf("SealToFile empty: %v", err)
	}
	r, err := OpenFile(path)
	if err != nil {
		t.Fatalf("OpenFile empty: %v", err)
	}
	defer r.Close()
	if r.BaseContentSHA256() != sha {
		t.Fatal("BaseContentSHA256 mismatch")
	}
	if r.NodeCount() != 0 || r.EdgeCount() != 0 {
		t.Fatalf("empty counts = (%d, %d)", r.NodeCount(), r.EdgeCount())
	}
	if id, ok := r.LookupByHash(123); ok || id != InvalidNodeID {
		t.Fatalf("empty LookupByHash = (%d, %v)", id, ok)
	}
	if err := r.VerifyFullSHA256(); err != nil {
		t.Fatalf("VerifyFullSHA256 empty: %v", err)
	}
}

// TestGoldenHashFixtureArm64To386 verifies exact byte-for-byte deterministic
// serialization and identical open-addressing HashTable layout and lookups
// across 64-bit (arm64/amd64) and 32-bit (386) architectures.
func TestGoldenHashFixtureArm64To386(t *testing.T) {
	raw1 := buildCanonicalFixture(t)
	raw2 := buildCanonicalFixture(t)
	if !bytes.Equal(raw1, raw2) {
		t.Fatal("SealBytes is non-deterministic across identical builds")
	}

	r, err := OpenBytes(raw1)
	if err != nil {
		t.Fatalf("OpenBytes: %v", err)
	}
	defer r.Close()

	// Golden expected values anchored for arm64 <-> 386 cross-architecture parity.
	// Every bit of the sealed file, HashSeed probe sequence, and 16-byte HashSlot
	// layout must match identically on both 32-bit and 64-bit targets.
	seed := uint64(0x123456789abcdef0)
	k0 := HashKey(seed, []byte("node:root"))
	k5 := uint64(0x7777666655554440)
	targetSlot := hashSlotStart(seed, k0, 15)
	for hashSlotStart(seed, k5, 15) != targetSlot || k5 == k0 {
		k5++
	}
	wantKeys := []struct {
		key  uint64
		want uint32
	}{
		{k0, 0},
		{HashKey(seed, []byte("node:child-a")), 1},
		{HashKey(seed, []byte("node:child-b")), 2},
		{HashKey(seed, []byte("node:entity-x")), 3},
		{HashKey(seed, []byte("node:entity-y")), 4},
		{k5, 5},
	}

	// Verify deliberate collision actually landed on the same initial probe bucket.
	if hashSlotStart(seed, k0, r.hashMask) != hashSlotStart(seed, k5, r.hashMask) {
		t.Fatalf("expected k0 and k5 to share initial probe slot")
	}

	gotHashHex := hex.EncodeToString(r.sectionBytes(SecHashTable))
	sha := r.BaseContentSHA256()
	gotSHAHex := hex.EncodeToString(sha[:])

	const (
		wantK0      uint64 = 0x64da6d8c6744d827
		wantK5      uint64 = 0x7777666655554456
		wantBaseSHA        = "1af758187f6f66c959ba1c91c92d73ff8615bbfdaf754ab29a62d31a564052ed"
		wantHashHex        = "00000000000000000000000000000000" +
			"00000000000000000000000000000000" +
			"00000000000000000000000000000000" +
			"f6a05f4c12de26660400000000000000" +
			"00000000000000000000000000000000" +
			"00000000000000000000000000000000" +
			"00000000000000000000000000000000" +
			"00000000000000000000000000000000" +
			"00000000000000000000000000000000" +
			"e3321aa374fc816d0200000000000000" +
			"27d844678c6dda640000000000000000" +
			"4e38a95c61b1f6560300000000000000" +
			"56445555666677770500000000000000" +
			"00000000000000000000000000000000" +
			"00000000000000000000000000000000" +
			"6566dd645fd053090100000000000000"
	)
	if k0 != wantK0 || k5 != wantK5 {
		t.Fatalf("golden keys = (0x%016x, 0x%016x), want (0x%016x, 0x%016x)", k0, k5, wantK0, wantK5)
	}
	if gotSHAHex != wantBaseSHA {
		t.Fatalf("golden BaseContentSHA256 mismatch:\ngot:  %s\nwant: %s", gotSHAHex, wantBaseSHA)
	}
	if gotHashHex != wantHashHex {
		t.Fatalf("golden HashTable section mismatch:\ngot:  %s\nwant: %s", gotHashHex, wantHashHex)
	}

	for _, tc := range wantKeys {
		id, ok := r.LookupByHash(tc.key)
		if !ok || id != tc.want {
			t.Fatalf("LookupByHash(0x%016x) = (%d, %v), want (%d, true)", tc.key, id, ok, tc.want)
		}
	}
	if id, ok := r.LookupByHash(0); ok || id != InvalidNodeID {
		t.Fatalf("LookupByHash(0) = (%d, %v), want (InvalidNodeID, false)", id, ok)
	}
	if id, ok := r.LookupByHash(HashKey(seed, []byte("node:absent"))); ok || id != InvalidNodeID {
		t.Fatalf("LookupByHash(absent) = (%d, %v), want (InvalidNodeID, false)", id, ok)
	}

	// Verify every non-empty HashSlot has zero Pad bytes (32-bit/64-bit parity).
	for i, sl := range r.hashTable {
		if sl.Pad != 0 {
			t.Fatalf("slot %d non-zero pad %d", i, sl.Pad)
		}
	}
}

func TestMmap32BitTooLargeGuard(t *testing.T) {
	if _, err := checkMmapSizeLimit(int64(math.MaxInt32)+1, math.MaxInt32); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("MaxInt32+1 on 32-bit limit err = %v, want ErrTooLarge", err)
	}
	if n, err := checkMmapSizeLimit(int64(math.MaxInt32), math.MaxInt32); err != nil || n != math.MaxInt32 {
		t.Fatalf("MaxInt32 on 32-bit limit = (%d, %v), want (%d, nil)", n, err, math.MaxInt32)
	}
	if _, err := checkMmapSizeLimit(-1, math.MaxInt32); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("negative size err = %v, want ErrCorrupt", err)
	}
}

func TestCorruptImagesRejected(t *testing.T) {
	base := buildCanonicalFixture(t)

	t.Run("TooShort", func(t *testing.T) {
		if _, err := OpenBytes(base[:1024]); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v, want ErrCorrupt", err)
		}
	})

	t.Run("BadMagic", func(t *testing.T) {
		cp := append([]byte(nil), base...)
		cp[0] = 'X'
		if _, err := OpenBytes(cp); !errors.Is(err, ErrBadMagic) {
			t.Fatalf("got %v, want ErrBadMagic", err)
		}
	})

	t.Run("UnsupportedVersion", func(t *testing.T) {
		cp := append([]byte(nil), base...)
		binary.LittleEndian.PutUint32(cp[8:12], 99)
		if _, err := OpenBytes(cp); !errors.Is(err, ErrUnsupportedVersion) {
			t.Fatalf("got %v, want ErrUnsupportedVersion", err)
		}
	})

	t.Run("HeaderCRCMismatch", func(t *testing.T) {
		cp := append([]byte(nil), base...)
		cp[20] ^= 0xff
		if _, err := OpenBytes(cp); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("got %v, want ErrChecksumMismatch", err)
		}
	})

	t.Run("SectionChecksumMismatch", func(t *testing.T) {
		cp := append([]byte(nil), base...)
		hdr := decodeHeader(cp[:HeaderSize])
		off := hdr.Sections[SecOutEdges].Offset
		cp[off] ^= 0x01
		if _, err := OpenBytes(cp); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("got %v, want ErrChecksumMismatch", err)
		}
	})

	t.Run("StructuralCorruptionEvenWithRecomputedChecksums", func(t *testing.T) {
		repairChecksums := func(cp []byte, secIdx int) {
			hdr := decodeHeader(cp[:HeaderSize])
			if secIdx >= 0 {
				s := &hdr.Sections[secIdx]
				s.CRC32C, s.XXH64 = sectionChecksums(cp[s.Offset : s.Offset+s.Length])
			}
			encodeHeader(cp[:HeaderSize], &hdr)
			hdr.HeaderCRC32C = crc32.Checksum(cp[:headerCRC32COff], crc32cTable)
			binary.LittleEndian.PutUint32(cp[headerCRC32COff:HeaderSize], hdr.HeaderCRC32C)
		}

		// 1. Out-of-range edge target.
		cp := append([]byte(nil), base...)
		hdr := decodeHeader(cp[:HeaderSize])
		binary.LittleEndian.PutUint32(cp[hdr.Sections[SecOutEdges].Offset:hdr.Sections[SecOutEdges].Offset+4], 99999)
		repairChecksums(cp, SecOutEdges)
		if _, err := OpenBytes(cp); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("bad edge target: got %v, want ErrCorrupt", err)
		}

		// 2. Non-zero byte in authenticated header padding [HeaderSize, FileAlign).
		cp = append([]byte(nil), base...)
		cp[HeaderSize+17] = 0x42
		if _, err := OpenBytes(cp); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("non-zero header padding: got %v, want ErrCorrupt", err)
		}

		// 3. Non-zero byte in inter-section alignment gap.
		cp = append([]byte(nil), base...)
		hdr = decodeHeader(cp[:HeaderSize])
		gapOff := hdr.Sections[SecKinds].Offset + hdr.Sections[SecKinds].Length
		if gapOff < hdr.Sections[SecScopeMasks].Offset {
			cp[gapOff] = 0x7f
			if _, err := OpenBytes(cp); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("non-zero inter-section gap: got %v, want ErrCorrupt", err)
			}
		}

		// 4. Non-zero byte in region tail padding.
		cp = append([]byte(nil), base...)
		cp[len(cp)-1] = 0x01
		if _, err := OpenBytes(cp); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("non-zero tail padding: got %v, want ErrCorrupt", err)
		}

		// 5. Inverted ProvenanceSpan (StartByte > EndByte).
		cp = append([]byte(nil), base...)
		hdr = decodeHeader(cp[:HeaderSize])
		spOff := hdr.Sections[SecSpans].Offset
		binary.LittleEndian.PutUint32(cp[spOff+4:spOff+8], 999)
		binary.LittleEndian.PutUint32(cp[spOff+8:spOff+12], 10)
		repairChecksums(cp, SecSpans)
		if _, err := OpenBytes(cp); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("inverted span: got %v, want ErrCorrupt", err)
		}

		// 6. HyperTuple Context disagrees with its CSR bucket.
		cp = append([]byte(nil), base...)
		hdr = decodeHeader(cp[:HeaderSize])
		hOff := hdr.Sections[SecHyperTuples].Offset
		binary.LittleEndian.PutUint32(cp[hOff:hOff+4], 1) // bucket 0, claims Context=1
		repairChecksums(cp, SecHyperTuples)
		if _, err := OpenBytes(cp); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("hyper context mismatch: got %v, want ErrCorrupt", err)
		}

		// 7. Out/In CSR mirror mismatch (mutate InEdges[0].Conf without changing OutEdges).
		cp = append([]byte(nil), base...)
		hdr = decodeHeader(cp[:HeaderSize])
		inOff := hdr.Sections[SecInEdges].Offset
		cp[inOff+13] ^= 0x01
		repairChecksums(cp, SecInEdges)
		if _, err := OpenBytes(cp); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("out/in mirror mismatch: got %v, want ErrCorrupt", err)
		}

		// 8. HashTable slot KeyHash disagrees with KeyHashes[slot.NodeID].
		cp = append([]byte(nil), base...)
		hdr = decodeHeader(cp[:HeaderSize])
		khOff := hdr.Sections[SecKeyHashes].Offset
		binary.LittleEndian.PutUint64(cp[khOff:khOff+8], 0xdeadbeefdeadbeef)
		repairChecksums(cp, SecKeyHashes)
		if _, err := OpenBytes(cp); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("hash/keyHash mismatch: got %v, want ErrCorrupt", err)
		}

		// 9. ColdOffsets final offset < len(ColdBlob).
		cp = append([]byte(nil), base...)
		hdr = decodeHeader(cp[:HeaderSize])
		co := hdr.Sections[SecColdOffsets]
		lastOff := co.Offset + co.Length - 8
		binary.LittleEndian.PutUint64(cp[lastOff:lastOff+8], hdr.Sections[SecColdBlob].Length-1)
		repairChecksums(cp, SecColdOffsets)
		if _, err := OpenBytes(cp); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("cold offsets short final: got %v, want ErrCorrupt", err)
		}
	})
}

func TestStrictPreOrderTreeValidationAndImplicitDocSpanBounds(t *testing.T) {
	t.Run("OverlappingSiblingSkippedParent", func(t *testing.T) {
		// 0:[0,5], 1:{parent 0, end 3}, 2:{parent 0, end 5} must be rejected:
		// node 2 lies inside node 1's subtree [1,3] so its parent cannot be 0.
		b := NewBuilder(1)
		_, _ = b.AddNode(NodeMeta{Tree: TreeLink{Parent: InvalidNodeID, SubtreeEnd: 5}})
		_, _ = b.AddNode(NodeMeta{Tree: TreeLink{Parent: 0, SubtreeEnd: 3}})
		_, _ = b.AddNode(NodeMeta{Tree: TreeLink{Parent: 0, SubtreeEnd: 5}})
		_, _ = b.AddNode(NodeMeta{Tree: TreeLink{Parent: 2, SubtreeEnd: 3}})
		_, _ = b.AddNode(NodeMeta{Tree: TreeLink{Parent: 2, SubtreeEnd: 4}})
		_, _ = b.AddNode(NodeMeta{Tree: TreeLink{Parent: 2, SubtreeEnd: 5}})
		if _, err := b.SealBytes(); !errors.Is(err, ErrInvalidTree) {
			t.Fatalf("SealBytes err = %v, want ErrInvalidTree", err)
		}
	})

	t.Run("NestedRootInsideParentSubtree", func(t *testing.T) {
		// 0:[0,3], 1:{parent InvalidNodeID, end 1} must be rejected.
		b := NewBuilder(1)
		_, _ = b.AddNode(NodeMeta{Tree: TreeLink{Parent: InvalidNodeID, SubtreeEnd: 3}})
		_, _ = b.AddNode(NodeMeta{Tree: TreeLink{Parent: InvalidNodeID, SubtreeEnd: 1}})
		_, _ = b.AddNode(NodeMeta{Tree: TreeLink{Parent: 0, SubtreeEnd: 2}})
		_, _ = b.AddNode(NodeMeta{Tree: TreeLink{Parent: 0, SubtreeEnd: 3}})
		if _, err := b.SealBytes(); !errors.Is(err, ErrInvalidTree) {
			t.Fatalf("SealBytes nested root err = %v, want ErrInvalidTree", err)
		}
	})

	t.Run("CraftedImplicitDocSpanOOMRejected", func(t *testing.T) {
		b := NewBuilder(1)
		_, _ = b.AddNode(NodeMeta{Tree: TreeLink{
			Parent:       InvalidNodeID,
			SubtreeEnd:   0,
			DocSpanStart: 10,
			DocSpanCount: MaxImplicitDocSpanCount + 1,
		}})
		if _, err := b.SealBytes(); !errors.Is(err, ErrInvalidTree) {
			t.Fatalf("SealBytes huge implicit doc span err = %v, want ErrInvalidTree", err)
		}
	})
}

func TestConcurrentCloseVsReadsNoRace(t *testing.T) {
	raw := buildCanonicalFixture(t)
	path := filepath.Join(t.TempDir(), "close_race.vgraph")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	for iter := range 10 {
		r, err := OpenFile(path)
		if err != nil {
			t.Fatalf("iter %d OpenFile: %v", iter, err)
		}
		m0, _ := r.NodeMeta(0)
		key0 := m0.KeyHash

		start := make(chan struct{})
		var wg sync.WaitGroup
		for range 12 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				var eBuf []CSREdge
				var hBuf []HyperTuple
				var nBuf []uint32
				var pBuf []PPRScore
				var is IntersectScratch
				var ps PPRScratch
				var ts TraverseScratch
				for range 60 {
					_, _ = r.LookupByHash(key0)
					_, _ = r.NodeMeta(0)
					eBuf = r.OutEdgesInto(0, EdgeFilter{}, eBuf[:0])
					eBuf = r.InEdgesInto(1, EdgeFilter{}, eBuf[:0])
					hBuf = r.HyperByContextInto(0, HyperFilter{}, hBuf[:0])
					nBuf = r.SubtreeUnionIntersectInto(3, 0, EdgeFilter{}, &is, nBuf[:0])
					pBuf = r.PPRInto([]uint32{3}, PPRConfig{TopK: 4}, &ps, pBuf[:0])
					nBuf = r.TraverseTypedInto([]uint32{3}, 2, DirBoth, EdgeFilter{}, &ts, nBuf[:0])
					_ = r.VerifyFullSHA256()
				}
			}()
		}

		// Close concurrently while readers are actively exercising the mmap.
		closeDone := make(chan error, 1)
		go func() {
			<-start
			closeDone <- r.Close()
		}()
		close(start)
		wg.Wait()
		if err := <-closeDone; err != nil {
			t.Fatalf("iter %d Close: %v", iter, err)
		}
		if !r.Closed() {
			t.Fatalf("iter %d Closed() = false after Close", iter)
		}
		// Post-close reads must return empty/false without touching unmapped memory.
		if _, ok := r.LookupByHash(key0); ok {
			t.Fatalf("iter %d LookupByHash succeeded after Close", iter)
		}
		if _, ok := r.NodeMeta(0); ok {
			t.Fatalf("iter %d NodeMeta succeeded after Close", iter)
		}
		if len(r.OutEdgesInto(0, EdgeFilter{}, nil)) != 0 {
			t.Fatalf("iter %d OutEdgesInto non-empty after Close", iter)
		}
	}
}

func FuzzOpenBytes(f *testing.F) {
	valid := buildCanonicalFixture(f)
	f.Add(valid)
	validV2, _ := buildPayloadFixture(f)
	f.Add(validV2)
	emptyB := NewBuilder(0)
	if emptyImg, err := emptyB.SealBytes(); err == nil {
		f.Add(emptyImg)
	}
	f.Add([]byte("VGRAPH01"))
	f.Add(make([]byte, 128))

	f.Fuzz(func(t *testing.T, data []byte) {
		r, err := OpenBytes(data)
		if err != nil {
			return
		}
		defer r.Close()

		// Any image accepted by OpenBytes must never panic on any query.
		n := r.NodeCount()
		_, _ = r.LookupByHash(0)
		_, _ = r.LookupByHash(1)
		if n > 0 {
			_, _ = r.NodeMeta(0)
			_, _ = r.NodeMeta(n - 1)
			_ = r.OutEdgesInto(0, EdgeFilter{}, nil)
			_ = r.InEdgesInto(0, EdgeFilter{}, nil)
			_ = r.HyperByContextInto(0, HyperFilter{}, nil)
			_, _ = r.ColdRecord(0)
			_ = r.DocOrdsInto(0, nil)
			_ = r.SubtreeContains(0, n-1)
			_ = r.PayloadWidth(0)
			var pBuf [MaxEdgePayloadWidth]byte
			_ = r.OutEdgePayloadCopy(0, pBuf[:])
			_ = r.InEdgePayloadCopy(0, pBuf[:])
			r.ForEachOutWithPayload(0, AllEdgeTypesMask(), UnknownDay, func(_ CSREdge, _ []byte) bool { return false })
			r.ForEachInWithPayload(0, AllEdgeTypesMask(), UnknownDay, func(_ CSREdge, _ []byte) bool { return false })
			var is IntersectScratch
			_ = r.SubtreeUnionIntersectInto(0, 0, EdgeFilter{}, &is, nil)
			var ps PPRScratch
			_ = r.PPRInto([]uint32{0}, PPRConfig{MaxPushes: 64, TopK: 8}, &ps, nil)
			var ts TraverseScratch
			_ = r.TraverseTypedInto([]uint32{0}, 2, DirBoth, EdgeFilter{}, &ts, nil)
		}
		_, _ = r.Span(0)
		_, _ = r.Span(InvalidSpanID)
	})
}
