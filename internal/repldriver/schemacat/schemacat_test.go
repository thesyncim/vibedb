package schemacat

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
)

var (
	testErrCatalogImage = errors.New("test: catalog image")
	testErrDDLConflict  = errors.New("test: ddl conflict")
)

func testStageMarker() StageMarker {
	return StageMarker{
		SchemaGeneration: 2,
		SourceApplied:    10,
		Membership: durable.CheckpointMembershipWitness{
			Sequence: 1,
			Source:   [32]byte{1},
			Target:   [32]byte{2},
		},
		CatalogDigest:   [32]byte{3},
		RelationWitness: [32]byte{4},
		PlacementDigest: [32]byte{5},
		ApplyContract:   [32]byte{6},
		Authorization:   [32]byte{7},
		TargetWitness:   [32]byte{8},
		Storages:        [][32]byte{{9}},
		SourceStorages:  [][32]byte{{10}},
	}
}

func TestStageMarkerRoundTripAndRejectCorrupt(t *testing.T) {
	m := testStageMarker()
	raw, err := EncodeStageMarker(m, testErrCatalogImage)
	if err != nil {
		t.Fatalf("EncodeStageMarker: %v", err)
	}
	got, err := DecodeStageMarker(raw, testErrCatalogImage)
	if err != nil {
		t.Fatalf("DecodeStageMarker: %v", err)
	}
	if got.SchemaGeneration != m.SchemaGeneration || got.SourceApplied != m.SourceApplied ||
		got.CatalogDigest != m.CatalogDigest || got.Membership != m.Membership {
		t.Fatalf("round-trip mismatch: got=%+v want=%+v", got, m)
	}

	corrupt := bytes.Clone(raw)
	corrupt[len(corrupt)-1] ^= 0xff
	if _, err := DecodeStageMarker(corrupt, testErrCatalogImage); !errors.Is(err, testErrCatalogImage) {
		t.Fatalf("expected catalog image error on corrupt checksum, got %v", err)
	}

	bad := m
	bad.SchemaGeneration = 0
	if _, err := EncodeStageMarker(bad, testErrCatalogImage); !errors.Is(err, testErrCatalogImage) {
		t.Fatalf("expected catalog image error on zero generation, got %v", err)
	}
}

func TestCatalogCASDigestDeterminismAndSensitivity(t *testing.T) {
	a, b, c, d := [32]byte{1}, [32]byte{2}, [32]byte{3}, [32]byte{4}
	got1 := CatalogCASDigest(a, b, c, d)
	got2 := CatalogCASDigest(a, b, c, d)
	if got1 != got2 || got1 == ([32]byte{}) {
		t.Fatalf("expected non-zero deterministic digest: %x vs %x", got1, got2)
	}
	if CatalogCASDigest(b, a, c, d) == got1 {
		t.Fatal("expected input-order sensitivity")
	}
}

func TestDiscardEncodeAndRead(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	if _, found, err := ReadDiscard(root, testErrDDLConflict); err != nil || found {
		t.Fatalf("expected absent discard, got found=%t err=%v", found, err)
	}

	want := DiscardRecord{
		Operation:  sha256.Sum256([]byte("op")),
		Header:     sha256.Sum256([]byte("hdr")),
		Generation: 42,
	}
	buf := EncodeDiscard(want)
	if err := os.WriteFile(filepath.Join(dir, DiscardName), buf[:], 0o600); err != nil {
		t.Fatal(err)
	}
	got, found, err := ReadDiscard(root, testErrDDLConflict)
	if err != nil || !found || got != want {
		t.Fatalf("ReadDiscard mismatch: got=%+v found=%t err=%v", got, found, err)
	}

	buf[0] ^= 1
	if err := os.WriteFile(filepath.Join(dir, DiscardName), buf[:], 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadDiscard(root, testErrDDLConflict); !errors.Is(err, testErrDDLConflict) {
		t.Fatalf("expected conflict error on tampered discard, got %v", err)
	}
}

func TestTransitionMembershipAndMarkerMatch(t *testing.T) {
	m := testStageMarker()
	proof := TargetProof{
		Catalog: CatalogImage{
			SchemaGeneration: m.SchemaGeneration,
			Digest:           m.CatalogDigest,
		},
		SourceApplied: m.SourceApplied,
		Membership:    m.Membership,
		ApplyContract: m.ApplyContract,
	}
	proof.Relations.Witness = m.RelationWitness
	proof.Relations.PlacementDigest = m.PlacementDigest

	if !MatchesStageMarkerBase(m, proof, m.Authorization) {
		t.Fatal("expected marker to match proof")
	}
	if MatchesStageMarkerBase(m, proof, [32]byte{99}) {
		t.Fatal("expected marker mismatch on different request digest")
	}

	seq, src, dst, err := ResolveTransitionMembership(proof, TransitionAuthority{}, testErrCatalogImage)
	if err != nil || seq != m.Membership.Sequence || src != m.Membership.Source || dst != m.Membership.Target {
		t.Fatalf("unexpected fallback membership: seq=%d err=%v", seq, err)
	}

	seq, src, dst, err = ResolveTransitionMembership(proof, TransitionAuthority{
		CoordinationSequence: 7,
		CoordinationSource:   [32]byte{11},
		CoordinationTarget:   [32]byte{12},
	}, testErrCatalogImage)
	if err != nil || seq != 7 || src != ([32]byte{11}) || dst != ([32]byte{12}) {
		t.Fatalf("unexpected coordination membership: seq=%d err=%v", seq, err)
	}

	if _, _, _, err := ResolveTransitionMembership(proof, TransitionAuthority{
		CoordinationSequence: 7,
		CoordinationSource:   [32]byte{11},
		CoordinationTarget:   [32]byte{11},
	}, testErrCatalogImage); !errors.Is(err, testErrCatalogImage) {
		t.Fatalf("expected error on identical coordination source/target, got %v", err)
	}
}

func TestOpenRegularRejectsSymlinkAndReadWriteRecord(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "real")
	if err := os.WriteFile(target, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if _, err := OpenRegular(root, "link", os.O_RDONLY, testErrDDLConflict); !errors.Is(err, testErrDDLConflict) {
		t.Fatalf("expected conflict on symlink, got %v", err)
	}

	type sample struct {
		Name string
		N    int
	}
	domain := []byte("test-domain/1\x00")
	want := sample{Name: "ok", N: 9}
	validate := func(s sample) error {
		if s.N <= 0 {
			return testErrDDLConflict
		}
		return nil
	}
	if err := WriteRecord(root, "rec", domain, want, testErrDDLConflict, validate); err != nil {
		t.Fatalf("WriteRecord: %v", err)
	}
	got, found, err := ReadRecord(root, "rec", domain, testErrDDLConflict, validate)
	if err != nil || !found || got != want {
		t.Fatalf("ReadRecord mismatch: got=%+v found=%t err=%v", got, found, err)
	}
}

func TestParseStorageIDsAndValidateDDLTarget(t *testing.T) {
	idHex := "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20"
	ids, err := ParseStorageIDs([]string{idHex}, testErrCatalogImage)
	if err != nil || len(ids) != 1 || ids[0][0] != 0x01 || ids[0][31] != 0x20 {
		t.Fatalf("ParseStorageIDs failed: ids=%x err=%v", ids, err)
	}
	if _, err := ParseStorageIDs([]string{"not-hex"}, testErrCatalogImage); !errors.Is(err, testErrCatalogImage) {
		t.Fatalf("expected catalog image error on bad hex, got %v", err)
	}
	if err := ValidateDDLTarget(DDLTarget{NoOp: true}, 1, 1, nil, testErrCatalogImage); err != nil {
		t.Fatalf("expected valid noop target, got %v", err)
	}
	if err := ValidateDDLTarget(DDLTarget{NoOp: true, Catalog: []byte("x")}, 1, 1, nil, testErrCatalogImage); !errors.Is(err, testErrCatalogImage) {
		t.Fatalf("expected error on noop target with catalog bytes, got %v", err)
	}
}

func TestFenceFilesAndTargetDirectory(t *testing.T) {
	dir := t.TempDir()
	targetDir, err := EnsureTargetDirectory(dir, testErrCatalogImage)
	if err != nil {
		t.Fatalf("EnsureTargetDirectory: %v", err)
	}
	if filepath.Base(targetDir) != TargetsDirectory {
		t.Fatalf("unexpected target dir: %s", targetDir)
	}
	if err := os.WriteFile(filepath.Join(dir, "f"), []byte("ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	var synced []string
	syncDir := func(p string) error { synced = append(synced, p); return nil }
	if err := FenceFiles(dir, testErrCatalogImage, syncDir, nil, "f"); err != nil {
		t.Fatalf("FenceFiles: %v", err)
	}
	if len(synced) != 1 || synced[0] != dir {
		t.Fatalf("expected directory sync on %q, got %v", dir, synced)
	}
}
