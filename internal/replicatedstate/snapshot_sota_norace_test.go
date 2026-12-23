//go:build !race

package replicatedstate

import "testing"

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
