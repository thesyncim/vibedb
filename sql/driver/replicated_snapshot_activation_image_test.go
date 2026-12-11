package driver

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

func TestReplicatedActivatedSnapshotImageAccountsForSeedStateRow(t *testing.T) {
	seed := replicatedstate.SnapshotArtifactManifest{
		Seeded: true, UserCollection: []byte("docs"), UserRows: 3,
		ImageDigest: [32]byte{1}, CaptureImageDigest: [32]byte{2},
	}
	current := seed.Clone()
	current.Seeded, current.SystemRows = false, 1
	if !equalReplicatedActivatedSnapshotImage(current, seed, false) || seed.SystemRows != 0 {
		t.Fatal("exact activated seed rejected or authenticated manifest mutated")
	}
	for _, test := range []struct {
		name   string
		change func(*replicatedstate.SnapshotArtifactManifest)
	}{
		{"missing state", func(m *replicatedstate.SnapshotArtifactManifest) { m.SystemRows = 0 }},
		{"extra hidden row", func(m *replicatedstate.SnapshotArtifactManifest) { m.SystemRows = 2 }},
		{"not streamed", func(m *replicatedstate.SnapshotArtifactManifest) { m.Seeded = true }},
		{"bundle", func(m *replicatedstate.SnapshotArtifactManifest) { m.Bundle = true }},
		{"user rows", func(m *replicatedstate.SnapshotArtifactManifest) { m.UserRows++ }},
		{"user image", func(m *replicatedstate.SnapshotArtifactManifest) { m.ImageDigest[0]++ }},
		{"capture rows", func(m *replicatedstate.SnapshotArtifactManifest) { m.CaptureRows++ }},
		{"capture image", func(m *replicatedstate.SnapshotArtifactManifest) { m.CaptureImageDigest[0]++ }},
		{"name", func(m *replicatedstate.SnapshotArtifactManifest) { m.UserCollection = []byte("foreign") }},
		{"relation digest", func(m *replicatedstate.SnapshotArtifactManifest) { m.RelationManifestDigest[0]++ }},
	} {
		t.Run(test.name, func(t *testing.T) {
			bad := current.Clone()
			test.change(&bad)
			if equalReplicatedActivatedSnapshotImage(bad, seed, false) {
				t.Fatal("different activated image accepted")
			}
		})
	}
	badSeed := seed.Clone()
	badSeed.SystemRows = 1
	if equalReplicatedActivatedSnapshotImage(current, badSeed, false) {
		t.Fatal("noncanonical seeded row count accepted")
	}
	streamed := current.Clone()
	streamed.SystemRows = 4
	if !equalReplicatedActivatedSnapshotImage(streamed, streamed, false) ||
		equalReplicatedActivatedSnapshotImage(current, streamed, false) {
		t.Fatal("streamed row counts no longer compared exactly")
	}
}

func TestReplicatedActivatedSnapshotImageNonStreamedBundleLazyCapture(t *testing.T) {
	emptyCapture := replicatedstate.EmptyCaptureImageDigest()
	certified := replicatedstate.SnapshotArtifactManifest{
		Bundle: true, RelationManifestDigest: [32]byte{9},
		UserCollection: []byte("docs"), SystemRows: 1, UserRows: 2,
		ImageDigest: [32]byte{1},
		Relations: []replicatedstate.SnapshotArtifactRelation{
			{Relation: 1, Kind: replicatedstate.RelationJSON, Collection: []byte("docs"), Rows: 1, ImageDigest: [32]byte{3}},
			{Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Collection: []byte("idx"), Rows: 1, ImageDigest: [32]byte{4}},
		},
	}
	current := certified.Clone()
	current.TargetChunkBytes = replicatedstate.DefaultSnapshotArtifactChunkBytes
	current.CaptureImageDigest = emptyCapture

	// Absent capture: non-streamed bundle zero CaptureImageDigest matches streamed EmptyCaptureImageDigest.
	if !equalReplicatedActivatedSnapshotImage(current, certified, false) {
		t.Fatal("non-streamed bundle with absent capture rejected")
	}
	// Present capture: zero certified CaptureImageDigest MUST be rejected.
	if equalReplicatedActivatedSnapshotImage(current, certified, true) {
		t.Fatal("non-streamed bundle with present capture accepted zero CaptureImageDigest")
	}
	// Absent capture: forged non-zero certified CaptureImageDigest MUST be rejected.
	forgedPresent := certified.Clone()
	forgedPresent.CaptureImageDigest = emptyCapture
	if equalReplicatedActivatedSnapshotImage(current, forgedPresent, false) {
		t.Fatal("non-streamed bundle with absent capture accepted non-zero CaptureImageDigest")
	}
	// Present capture: matching EmptyCaptureImageDigest accepted.
	if !equalReplicatedActivatedSnapshotImage(current, forgedPresent, true) {
		t.Fatal("non-streamed bundle with present empty capture rejected")
	}
	// Absent capture: non-empty streamed capture MUST be rejected.
	nonEmptyCurrent := current.Clone()
	nonEmptyCurrent.CaptureRows = 1
	nonEmptyCurrent.CaptureImageDigest[0] ^= 1
	if equalReplicatedActivatedSnapshotImage(nonEmptyCurrent, certified, false) {
		t.Fatal("non-empty streamed capture matched absent-capture bundle certificate")
	}
	// Streamed certified bundle MUST NOT accept zero CaptureImageDigest even without capture.
	streamedZero := certified.Clone()
	streamedZero.TargetChunkBytes = replicatedstate.DefaultSnapshotArtifactChunkBytes
	if equalReplicatedActivatedSnapshotImage(current, streamedZero, false) {
		t.Fatal("streamed bundle accepted zero CaptureImageDigest")
	}
}
