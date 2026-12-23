package distributedtxn

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"testing"
)

func TestCompareAndCommonPrefixParity(t *testing.T) {
	cases := [][2]string{
		{"", ""},
		{"", "a"},
		{"a", ""},
		{"docs", "docs"},
		{"docs", "docu"},
		{"0000000000000001", "0000000000000002"},
		{"0000000000000000aaaaaaaa", "0000000000000000aaaaaaab"},
		{"0123456789abcdef0123456789abcdef", "0123456789abcdef0123456789abcdeg"},
		{"0123456789abcdef", "0123456789abcdefX"},
		{"\x00\x01\x02\x03\x04\x05\x06\x07\x80", "\x00\x01\x02\x03\x04\x05\x06\x07\xff"},
	}
	for _, tc := range cases {
		a, b := []byte(tc[0]), []byte(tc[1])
		wantCmp := bytes.Compare(a, b)
		wantPre := 0
		for wantPre < len(a) && wantPre < len(b) && a[wantPre] == b[wantPre] {
			wantPre++
		}
		gotCmp, gotPre := compareAndCommonPrefix(a, b)
		if gotCmp != wantCmp || gotPre != wantPre {
			t.Fatalf("compareAndCommonPrefix(%q, %q) = (%d, %d), want (%d, %d)",
				tc[0], tc[1], gotCmp, gotPre, wantCmp, wantPre)
		}
		if cp := commonPrefix(a, b); cp != wantPre {
			t.Fatalf("commonPrefix(%q, %q) = %d, want %d", tc[0], tc[1], cp, wantPre)
		}
		revCmp, revPre := compareAndCommonPrefix(b, a)
		if revCmp != -wantCmp || revPre != wantPre {
			t.Fatalf("compareAndCommonPrefix(%q, %q) = (%d, %d), want (%d, %d)",
				tc[1], tc[0], revCmp, revPre, -wantCmp, wantPre)
		}
	}
}

func TestTargetDigestAndInteractiveDigestParity(t *testing.T) {
	scopes := []IntentScope{{Start: 17, End: 18}, {Start: 91, End: 92}, {Start: 700, End: 702}}
	for _, size := range []int{0, 1, 64, 512, 1024, 1249, 1250, 2048} {
		mutation := make([]byte, size)
		for i := range mutation {
			mutation[i] = byte(i*13 + 7)
		}
		got := TargetDigest(20, scopes, mutation)
		h := sha256.New()
		h.Write([]byte{'V', 'P', 'D', '1', 20})
		var cnt [2]byte
		binary.LittleEndian.PutUint16(cnt[:], uint16(len(scopes)))
		h.Write(cnt[:])
		var enc [8]byte
		for _, s := range scopes {
			binary.LittleEndian.PutUint32(enc[:4], s.Start)
			binary.LittleEndian.PutUint32(enc[4:8], s.End)
			h.Write(enc[:])
		}
		h.Write(mutation)
		var want Digest
		h.Sum(want[:0])
		if got != want {
			t.Fatalf("TargetDigest(size=%d) mismatch", size)
		}
	}

	for _, participants := range []int{1, 4, 32, 64, 128} {
		groups := make([]uint64, participants)
		for i := range groups {
			groups[i] = uint64(i*7 + 1)
		}
		raw, err := AppendInteractiveCoordinator(nil, InteractiveCoordinatorRecord{
			ID: testID(), LeaseNanos: 1_000_000, ExpiryWall: 999, Participants: groups,
		})
		if err != nil {
			t.Fatalf("AppendInteractiveCoordinator(%d): %v", participants, err)
		}
		view, err := OpenInteractiveCoordinator(raw)
		if err != nil {
			t.Fatalf("OpenInteractiveCoordinator(%d): %v", participants, err)
		}
		h := sha256.New()
		h.Write(interactiveCoordinatorDigestDomain)
		h.Write(raw[:interactiveCoordinatorExpiryAt])
		h.Write(raw[interactiveCoordinatorExpiryAt+8 : len(raw)-4])
		var want Digest
		h.Sum(want[:0])
		if got := view.Digest(); got != want {
			t.Fatalf("InteractiveCoordinatorView.Digest(%d) mismatch", participants)
		}
	}
}

func TestDirtyBufferAppendZeroBytesParity(t *testing.T) {
	dirty := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = 0xff
		}
		return b[:0]
	}

	coordRec := CoordinatorRecord{
		ID: testID(), State: CoordinatorStaging, Revision: 1, CatalogGeneration: 2,
		Targets: []TransactionTargetRef{manifestTarget(1), manifestTarget(2)},
	}
	wantCoord, err := AppendCoordinator(nil, coordRec)
	if err != nil {
		t.Fatal(err)
	}
	gotCoord, err := AppendCoordinator(dirty(1024), coordRec)
	if err != nil || !bytes.Equal(gotCoord, wantCoord) {
		t.Fatalf("AppendCoordinator dirty mismatch: err=%v", err)
	}

	mutation := []byte("payload-bytes")
	targetRec := TargetRecord{
		ID: testID(), State: TargetStaged, Revision: 1, RoutingVersion: 3,
		AllocationGeneration: 4, OwnershipEpoch: 5,
		CoordinatorDistribution: []byte("docs"), CoordinatorShard: []byte("-80"),
		CoordinatorAllocation: 1, CoordinatorRoutingVersion: 3, CoordinatorOwnershipEpoch: 5,
		BucketBits: 16, IntentScopes: []IntentScope{{Start: 1, End: 2}},
		MutationDigest: sha256.Sum256(mutation), Mutation: mutation,
	}
	wantTarget, err := AppendTarget(nil, targetRec)
	if err != nil {
		t.Fatal(err)
	}
	gotTarget, err := AppendTarget(dirty(1024), targetRec)
	if err != nil || !bytes.Equal(gotTarget, wantTarget) {
		t.Fatalf("AppendTarget dirty mismatch: err=%v", err)
	}

	icRec := InteractiveCoordinatorRecord{ID: testID(), LeaseNanos: 123, ExpiryWall: 456, Participants: []uint64{1, 2, 3}}
	wantIC, err := AppendInteractiveCoordinator(nil, icRec)
	if err != nil {
		t.Fatal(err)
	}
	gotIC, err := AppendInteractiveCoordinator(dirty(256), icRec)
	if err != nil || !bytes.Equal(gotIC, wantIC) {
		t.Fatalf("AppendInteractiveCoordinator dirty mismatch: err=%v", err)
	}

	desc, pages := buildManifest(t, 5)
	mcRec := ManifestCoordinatorRecord{ID: testID(), State: CoordinatorStaging, Revision: 1, CatalogGeneration: 7, Manifest: desc}
	wantMC, err := AppendManifestCoordinator(nil, mcRec)
	if err != nil {
		t.Fatal(err)
	}
	gotMC, err := AppendManifestCoordinator(dirty(256), mcRec)
	if err != nil || !bytes.Equal(gotMC, wantMC) {
		t.Fatalf("AppendManifestCoordinator dirty mismatch: err=%v", err)
	}

	var descBuf [manifestDescriptorBytes]byte
	appendManifestDescriptorTo(descBuf[:], desc)
	wantDesc, err := appendManifestDescriptor(nil, desc)
	if err != nil || !bytes.Equal(descBuf[:], wantDesc) {
		t.Fatalf("appendManifestDescriptorTo mismatch: err=%v", err)
	}
	for _, p := range pages {
		if !manifestSegmentMatchesDigestOnly(p, 2, manifestTarget(2).MutationDigest) {
			t.Fatal("manifestSegmentMatchesDigestOnly failed for valid target")
		}
		if manifestSegmentMatchesDigestOnly(p, 2, Digest{0xaa}) {
			t.Fatal("manifestSegmentMatchesDigestOnly accepted wrong digest")
		}
	}

	retRec := ReplicatedRetirementSummary{AffectedRows: 0, AffectedRowsValid: false}
	wantRet, err := AppendReplicatedRetirementSummary(nil, retRec)
	if err != nil {
		t.Fatal(err)
	}
	gotRet, err := AppendReplicatedRetirementSummary(dirty(32), retRec)
	if err != nil || !bytes.Equal(gotRet, wantRet) {
		t.Fatalf("AppendReplicatedRetirementSummary dirty mismatch: err=%v", err)
	}

	var cmdDst [1024]byte
	for i := range cmdDst {
		cmdDst[i] = 0xff
	}
	cmd := fencedReplicatedTestCommand(ReplicatedCommand{
		Role: ReplicatedRoleCoordinator, Operation: ReplicatedBeginPrepareCoordinator,
		ID: testID(), PayloadKind: ReplicatedPayloadCoordinator,
		Payload: wantCoord,
		Target:  fusedTargetStage(ReplicatedBeginPrepareCoordinator, 0, manifestTarget(1).MutationDigest),
	})
	wantCmd, err := AppendReplicatedCommand(nil, cmd)
	if err != nil {
		t.Fatal(err)
	}
	gotCmd, err := AppendReplicatedCommand(cmdDst[:0], cmd)
	if err != nil || !bytes.Equal(gotCmd, wantCmd) {
		t.Fatalf("AppendReplicatedCommand dirty mismatch: err=%v", err)
	}
}

func TestJournalCodecSOTAZeroAllocs(t *testing.T) {
	scopes := []IntentScope{{Start: 17, End: 18}, {Start: 91, End: 92}, {Start: 700, End: 702}}
	mutation := make([]byte, 1024)
	if n := testing.AllocsPerRun(50, func() {
		if TargetDigest(20, scopes, mutation) == (Digest{}) {
			t.Fatal("zero digest")
		}
	}); n != 0 {
		t.Fatalf("TargetDigest allocs/run = %.2f, want 0", n)
	}

	icRaw, err := AppendInteractiveCoordinator(nil, InteractiveCoordinatorRecord{
		ID: testID(), LeaseNanos: 1000, ExpiryWall: 2000, Participants: []uint64{1, 2, 3, 4},
	})
	if err != nil {
		t.Fatal(err)
	}
	icView, err := OpenInteractiveCoordinator(icRaw)
	if err != nil {
		t.Fatal(err)
	}
	if n := testing.AllocsPerRun(50, func() {
		if icView.Digest() == (Digest{}) {
			t.Fatal("zero digest")
		}
	}); n != 0 {
		t.Fatalf("InteractiveCoordinatorView.Digest allocs/run = %.2f, want 0", n)
	}

	_, pages := buildManifest(t, 17_000)
	raw := appendManifestPages(nil, pages[:MaxManifestSegmentsPerCommand])
	seq, err := OpenManifestSegmentSequence(raw)
	if err != nil {
		t.Fatal(err)
	}
	if n := testing.AllocsPerRun(20, func() {
		if err := seq.ValidateAuthorityWitnesses(); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("ValidateAuthorityWitnesses allocs/run = %.2f, want 0", n)
	}

	want := manifestTarget(64)
	if n := testing.AllocsPerRun(20, func() {
		present, matches, err := ManifestSegmentMatchesTarget(pages[0], 64, want)
		if err != nil || !present || !matches {
			t.Fatalf("ManifestSegmentMatchesTarget = %v, %v, %v", present, matches, err)
		}
	}); n != 0 {
		t.Fatalf("ManifestSegmentMatchesTarget allocs/run = %.2f, want 0", n)
	}
}
