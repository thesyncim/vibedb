package storeio

import (
	"bytes"
	"crypto/sha256"
	"math"
	"slices"
	"testing"
)

func rootVectorTestMember(t *testing.T, rank byte, generation uint64) RootVectorMember {
	t.Helper()
	storeID := [16]byte{rank, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77}
	journalID := [16]byte{rank, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x01}
	root := testInlineSuperblock(generation)
	root.StoreID = storeID
	root.State.StoreID = storeID
	root.State.Generation = generation
	root.State.JournalID = journalID
	return RootVectorMember{
		NameDigest: sha256.Sum256([]byte{rank}),
		StoreID:    storeID,
		JournalID:  journalID,
		Root:       root,
	}
}

func rootVectorTestFixture(t *testing.T, generationA, generationB uint64) RootVector {
	t.Helper()
	groupID := [32]byte{0x41}
	lineage := [32]byte{0x52}
	return RootVector{
		Sequence: 1,
		Cut: RootVectorCut{
			Applied:     7,
			Term:        3,
			EntryDigest: [32]byte{0x63},
			Lineage:     lineage,
			GroupID:     groupID,
		},
		Members: []RootVectorMember{
			rootVectorTestMember(t, 1, generationA),
			rootVectorTestMember(t, 2, generationB),
		},
	}
}

func TestRootVectorBankRoundTripAndTornFallback(t *testing.T) {
	vector := rootVectorTestFixture(t, 4, 5)
	bankBytes, err := RootVectorBankBytes(len(vector.Members))
	if err != nil {
		t.Fatal(err)
	}
	first := make([]byte, bankBytes)
	if _, err := EncodeRootVectorBank(first, vector); err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeRootVectorBank(first)
	if err != nil {
		t.Fatal(err)
	}
	if !RootVectorSameContent(vector, decoded) {
		t.Fatal("decoded vector changed content")
	}
	newer := vector
	newer.Sequence = 2
	newer.Members = append([]RootVectorMember(nil), vector.Members...)
	newer.Members[0].Root.Generation = 9
	newer.Members[0].Root.State.Generation = 9
	second := make([]byte, bankBytes)
	if _, err := EncodeRootVectorBank(second, newer); err != nil {
		t.Fatal(err)
	}
	for slot, bank := range [][]byte{first, second} {
		bank[RootVectorBankHeaderBytes+RootVectorMemberBytes] ^= 0x40
		surviving, floors, picked, converged, err := new(RootVectorScratch).Inspect(first, second)
		if err != nil || picked != 1-slot || converged || len(floors) != len(vector.Members) {
			t.Fatalf("torn slot %d picked=%d converged=%t: %v", slot, picked, converged, err)
		}
		for i, m := range surviving.Members {
			if floors[i].Generation != m.Root.Generation || floors[i].MaxFileEnd != m.Root.FileEnd {
				t.Fatal("torn bank influenced retention")
			}
		}
		bank[RootVectorBankHeaderBytes+RootVectorMemberBytes] ^= 0x40
	}
	second[RootVectorBankHeaderBytes+RootVectorMemberBytes] ^= 0x40
	selected, slot, err := SelectRootVectorBanks(first, second)
	if err != nil {
		t.Fatal(err)
	}
	if slot != 0 || !RootVectorSameContent(selected, vector) {
		t.Fatalf("torn newest selected slot=%d vector=%+v", slot, selected)
	}
}

func TestRootVectorBothBanksAdvanceAndRetainFloors(t *testing.T) {
	old := rootVectorTestFixture(t, 2, 3)
	old.Sequence = 3
	newer := rootVectorTestFixture(t, 8, 9)
	newer.Sequence = 4
	bankBytes, err := RootVectorBankBytes(len(old.Members))
	if err != nil {
		t.Fatal(err)
	}
	first := make([]byte, bankBytes)
	second := make([]byte, bankBytes)
	if _, err := EncodeRootVectorBank(first, old); err != nil {
		t.Fatal(err)
	}
	if _, err := EncodeRootVectorBank(second, newer); err != nil {
		t.Fatal(err)
	}
	selected, slot, err := SelectRootVectorBanks(first, second)
	if err != nil {
		t.Fatal(err)
	}
	if slot != 1 || selected.Members[0].Root.Generation != 8 {
		t.Fatalf("selected slot=%d generation=%d", slot, selected.Members[0].Root.Generation)
	}
	_, floors, picked, converged, err := new(RootVectorScratch).Inspect(first, second)
	if picked != slot || converged {
		t.Fatalf("picked %d converged %t", picked, converged)
	}
	if err != nil {
		t.Fatal(err)
	}
	if len(floors) != 2 || floors[0].Generation != 2 || floors[1].Generation != 3 {
		t.Fatalf("floors=%+v", floors)
	}
	// A pair at the same sequence must be byte-equivalent in all root images.
	mismatched := old
	mismatched.Members = append([]RootVectorMember(nil), old.Members...)
	mismatched.Members[0].Root.Generation++
	mismatched.Members[0].Root.State.Generation++
	second = bytes.Clone(first)
	if _, err := EncodeRootVectorBank(second, mismatched); err != nil {
		t.Fatal(err)
	}
	if _, _, err := SelectRootVectorBanks(first, second); err == nil {
		t.Fatal("accepted mismatched same-sequence banks")
	}
}

func TestRootVectorKeepsLeafOverflowAndFreeMetadata(t *testing.T) {
	member := rootVectorTestMember(t, 7, 12)
	layout, err := MutableStoreLayout(4096)
	if err != nil {
		t.Fatal(err)
	}
	fileEnd := layout.DataStart + GlobalTabletCatalogRootBytes + 4096
	member.Root = testInlineFreeSuperblock(12, fileEnd/4096)
	member.Root.StoreID = member.StoreID
	member.Root.FileEnd = fileEnd
	member.Root.State.StoreID = member.StoreID
	member.Root.State.Generation = 12
	member.Root.State.PageSize = 4096
	member.Root.State.JournalID = member.JournalID
	member.Root.State.MaxPageSize = GlobalTabletCatalogRootBytes
	member.Root.State.NextLogicalID = PrimaryFirstDynamicLogicalID
	member.Root.State.DocumentCount = 1
	member.Root.State.MaxKeyBytes = 128
	member.Root.State.InlineValueBytes = 512
	member.Root.State.MaxDocumentBytes = 8192
	member.Root.State.PrimaryRoot = PageRef{
		Offset:     layout.DataStart,
		LogicalID:  PrimaryCatalogRootLogicalID,
		Generation: 12,
		Length:     GlobalTabletCatalogRootBytes,
		Kind:       PagePrimaryCatalog,
	}
	member.Root.FreeDelta = NewInlineFreeDelta(PageRef{}, PageRef{})
	if err := member.Root.FreeDelta.Append([]FreeDelta{{
		Op: FreeOpSet,
		Extent: FreeExtent{
			Offset:            layout.DataStart + GlobalTabletCatalogRootBytes,
			Length:            4096,
			RetiredGeneration: 11,
		},
	}}, 4096, fileEnd); err != nil {
		t.Fatal(err)
	}
	vector := RootVector{
		Sequence: 1,
		Cut: RootVectorCut{
			Applied:     12,
			Term:        5,
			EntryDigest: [32]byte{0x69},
			Lineage:     [32]byte{0x7a},
			GroupID:     [32]byte{0x7b},
		},
		Members: []RootVectorMember{member},
	}
	bankBytes, err := RootVectorBankBytes(1)
	if err != nil {
		t.Fatal(err)
	}
	encoded := make([]byte, bankBytes)
	if _, err := EncodeRootVectorBank(encoded, vector); err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeRootVectorBank(encoded)
	if err != nil {
		t.Fatal(err)
	}
	got := decoded.Members[0].Root
	if got.State.PrimaryRoot != member.Root.State.PrimaryRoot ||
		got.State.MaxDocumentBytes != 8192 || got.FreeDelta.Len() != 1 {
		t.Fatalf("complete root metadata lost: primary=%+v maxdoc=%d free=%d",
			got.State.PrimaryRoot, got.State.MaxDocumentBytes, got.FreeDelta.Len())
	}
	delta, ok := got.FreeDelta.Latest(layout.DataStart + GlobalTabletCatalogRootBytes)
	if !ok || delta.Op != FreeOpSet {
		t.Fatal("free metadata lookup changed")
	}
}

func TestRootVectorWideBankKeepsFinalRoot(t *testing.T) {
	// 300 members: well past the old fixed bank of 60, and wide enough that
	// the member count needs more than one byte.
	const members = 300
	vector := rootVectorTestFixture(t, 1, 2)
	vector.Members = make([]RootVectorMember, members)
	for index := range vector.Members {
		member := rootVectorTestMember(t, byte(index%250+1), uint64(index+1))
		member.StoreID[15] = byte(index / 250)
		member.JournalID[15] = byte(index / 250)
		member.NameDigest = sha256.Sum256(member.StoreID[:])
		member.Root.StoreID = member.StoreID
		member.Root.State.StoreID = member.StoreID
		member.Root.State.JournalID = member.JournalID
		vector.Members[index] = member
	}
	slices.SortFunc(vector.Members, compareRootVectorMembers)
	bankBytes, err := RootVectorBankBytes(len(vector.Members))
	if err != nil {
		t.Fatal(err)
	}
	encoded := make([]byte, bankBytes)
	if _, err := EncodeRootVectorBank(encoded, vector); err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeRootVectorBank(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded.Members) != members {
		t.Fatalf("decoded %d members, want %d", len(decoded.Members), members)
	}
	last := len(vector.Members) - 1
	if decoded.Members[last].Root.Generation != vector.Members[last].Root.Generation ||
		decoded.Members[last].Root.State != vector.Members[last].Root.State {
		t.Fatal("wide bank checksum damaged final complete root")
	}
}

func TestRootVectorMemberBoundIsTheBankSizeField(t *testing.T) {
	bank, err := RootVectorBankBytes(RootVectorMaxMembers)
	if err != nil || bank <= 0 || uint64(bank) > math.MaxUint32 {
		t.Fatalf("largest bank = %d, %v", bank, err)
	}
	if _, err := RootVectorBankBytes(RootVectorMaxMembers + 1); err == nil {
		t.Fatal("bank past the 32-bit size field accepted")
	}
}

func TestRootVectorEncodeReusesBank(t *testing.T) {
	v := rootVectorTestFixture(t, 4, 5)
	size, err := RootVectorBankBytes(len(v.Members))
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, size)
	if got := testing.AllocsPerRun(100, func() {
		v.Sequence++
		if _, err := EncodeRootVectorBank(buf, v); err != nil {
			t.Fatal(err)
		}
	}); got != 0 {
		t.Fatalf("root vector encode: %g allocations", got)
	}
	out, err := DecodeRootVectorBank(buf)
	if err != nil || out.Sequence != v.Sequence {
		t.Fatalf("decode sequence %d: %v", out.Sequence, err)
	}
	v.Members[0], v.Members[1] = v.Members[1], v.Members[0]
	if _, err := EncodeRootVectorBank(buf, v); err == nil {
		t.Fatal("accepted out-of-order roots")
	}
}

func TestRootVectorSeedFormatRoundTripAndValidation(t *testing.T) {
	vector := rootVectorTestFixture(t, 4, 5)
	vector.Cut.Applied = 9
	vector.Seed = RootVectorSeed{
		Applied: 9,
		State:   sha256.Sum256([]byte("seed-state")),
		Member:  sha256.Sum256([]byte("system")),
		Txn:     1,
	}
	bankBytes, err := RootVectorBankBytesForVector(vector)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, bankBytes)
	encoded, err := EncodeRootVectorBank(buf, vector)
	if err != nil {
		t.Fatal(err)
	}
	if encoded[8] != byte(RootVectorFormatSeed) || encoded[9] != 0 {
		t.Fatalf("format = %d, want %d", uint16(encoded[8])|uint16(encoded[9])<<8, RootVectorFormatSeed)
	}
	decoded, err := DecodeRootVectorBank(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if !decoded.HasSeed() || decoded.Seed != vector.Seed || !RootVectorSameContent(vector, decoded) {
		t.Fatalf("decoded seed mismatch: got=%+v want=%+v", decoded.Seed, vector.Seed)
	}

	// Non-zero seed reserved byte must fail decode even after recomputing checksum.
	tampered := slices.Clone(encoded)
	tampered[rootVectorSeedReservedOffset] = 1
	cs := rootVectorChecksum(tampered)
	copy(tampered[rootVectorChecksumOffset:rootVectorReservedOffset], cs[:])
	if _, err := DecodeRootVectorBank(tampered); err == nil {
		t.Fatal("accepted non-zero reserved seed header byte")
	}

	// Successor cannot change seed identity or regress Seed.Txn.
	changed := vector
	changed.Sequence = 2
	changed.Seed.State = sha256.Sum256([]byte("other-state"))
	if err := ValidateRootVectorSuccessor(vector, changed); err == nil {
		t.Fatal("accepted seed state change across successor")
	}
	regressed := vector
	regressed.Sequence = 2
	regressed.Seed.Txn = 2
	if err := ValidateRootVectorSuccessor(regressed, vector); err == nil {
		t.Fatal("accepted Seed.Txn regression across successor")
	}

	// Invalid cut/txn combinations fail validation.
	badCut := vector
	badCut.Cut.Applied = 8
	if _, err := EncodeRootVectorBank(buf, badCut); err == nil {
		t.Fatal("accepted cut below Seed.Applied")
	}
	badPost := vector
	badPost.Cut.Applied = 10
	badPost.Seed.Txn = 1
	if _, err := EncodeRootVectorBank(buf, badPost); err == nil {
		t.Fatal("accepted post-seed cut with Seed.Txn < 2")
	}

	// Unseeded vectors stay on format 1.
	plain := rootVectorTestFixture(t, 4, 5)
	plainSize, err := RootVectorBankBytesForVector(plain)
	if err != nil {
		t.Fatal(err)
	}
	plainBuf := make([]byte, plainSize)
	plainEncoded, err := EncodeRootVectorBank(plainBuf, plain)
	if err != nil {
		t.Fatal(err)
	}
	if plainEncoded[8] != byte(RootVectorFormat) {
		t.Fatalf("unseeded format = %d, want %d", plainEncoded[8], RootVectorFormat)
	}
}
