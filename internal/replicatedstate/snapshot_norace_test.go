//go:build !race

package replicatedstate

import (
	"encoding/binary"
	"testing"
)

func TestSnapshotArtifactDigestZeroAllocs(t *testing.T) {
	domain := snapshotArtifactChunkDomain
	a := []byte("header-bytes-0123456789")
	b := []byte("payload-bytes-0123456789abcdef")
	prev := snapshotArtifactEmptyCaptureImageDigest()

	_ = snapshotArtifactDigest(domain, a)
	_ = snapshotArtifactDigestParts(domain, a, b)
	_ = snapshotArtifactCaptureImageNext(prev, a, b)

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"digest", func() { _ = snapshotArtifactDigest(domain, a) }},
		{"digest_parts", func() { _ = snapshotArtifactDigestParts(domain, a, b) }},
		{"capture_next", func() { _ = snapshotArtifactCaptureImageNext(prev, a, b) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if n := testing.AllocsPerRun(100, tc.fn); n != 0 {
				t.Fatalf("%s allocated %.2f times per run, want 0", tc.name, n)
			}
		})
	}
}

// A caller that verifies rows without retaining chunk cursors needs no
// heap allocation per chunk. Exercise the candidate and the borrowed key.
func TestSnapshotArtifactAcceptChunkZeroAllocs(t *testing.T) {
	chunk := snapshotArtifactChunk{Table: SnapshotArtifactUser, Rows: 1}
	var payload [snapshotArtifactRowHeaderBytes + 2]byte
	binary.LittleEndian.PutUint32(payload[:4], 1)
	binary.LittleEndian.PutUint32(payload[4:8], 1)
	payload[8], payload[9] = 'k', 'v'
	var current SnapshotArtifactCursor
	var scratch transactionManifestScratch
	if n := testing.AllocsPerRun(100, func() {
		current = SnapshotArtifactCursor{stateRowSeen: true, currentTable: SnapshotArtifactSystem}
		if err := current.acceptChunk(chunk, len(payload), [32]byte{1}, payload[:],
			SnapshotArtifactCallbacks{}, &scratch, nil); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("accepted chunk allocated %.2f times per run", n)
	}
	if current.manifest.UserRows != 1 || current.previousKeyBytes != 1 || current.previousKey[0] != 'k' {
		t.Fatal("verified chunk lost progress")
	}
}
