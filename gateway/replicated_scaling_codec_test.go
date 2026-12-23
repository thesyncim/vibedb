package gateway

import (
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"github.com/thesyncim/vibedb/internal/replication"
)

func makeTestScalingIDEntries(n int) []scalingIDDirectoryEntry {
	entries := make([]scalingIDDirectoryEntry, n)
	for i := range entries {
		var id [32]byte
		binary.BigEndian.PutUint32(id[28:32], uint32(i+1))
		d := sha256.Sum256(id[:])
		entries[i] = scalingIDDirectoryEntry{
			ID:       append([]byte(nil), id[:]...),
			Revision: uint64(i + 1),
			Digest:   append([]byte(nil), d[:]...),
		}
	}
	return entries
}

func TestScalingDirectoryBinarySearchAndZeroCheck(t *testing.T) {
	if !allZeroBytes(nil) || !allZeroBytes(make([]byte, 32)) {
		t.Fatal("allZeroBytes rejected zero slice")
	}
	nz := make([]byte, 32)
	nz[31] = 1
	if allZeroBytes(nz) {
		t.Fatal("allZeroBytes accepted non-zero slice")
	}

	var entries []scalingIDDirectoryEntry
	for _, k := range []uint32{50, 10, 30, 20, 40, 30} {
		var id [32]byte
		binary.BigEndian.PutUint32(id[28:32], k)
		d := sha256.Sum256(id[:])
		insertScalingDirectoryEntry(&entries, id, uint64(k), replication.Digest(d))
	}
	if len(entries) != 5 {
		t.Fatalf("len(entries) = %d, want 5", len(entries))
	}
	var wantID [32]byte
	binary.BigEndian.PutUint32(wantID[28:32], 30)
	if got, ok := findScalingDirectoryEntry(entries, wantID); !ok || got.Revision != 30 {
		t.Fatalf("find(30) = (%+v, %v)", got, ok)
	}
	removeScalingDirectoryEntry(&entries, wantID)
	if _, ok := findScalingDirectoryEntry(entries, wantID); ok {
		t.Fatal("find(30) succeeded after removal")
	}
	if len(entries) != 4 {
		t.Fatalf("len(entries) after remove = %d, want 4", len(entries))
	}

	// Warm zero-alloc gate on findScalingDirectoryEntry and allZeroBytes.
	var target [32]byte
	binary.BigEndian.PutUint32(target[28:32], 40)
	if a := testing.AllocsPerRun(100, func() {
		if _, ok := findScalingDirectoryEntry(entries, target); !ok {
			t.Fatal("missing target")
		}
		if allZeroBytes(target[:]) {
			t.Fatal("unexpected zero")
		}
	}); a != 0 {
		t.Fatalf("findScalingDirectoryEntry allocs/run = %.2f, want 0", a)
	}
}

func BenchmarkScalingDirectoryCodec256(b *testing.B) {
	entries := makeTestScalingIDEntries(256)
	raw, err := appendScalingIDDirectory(nil, enrollmentDirectoryDocumentID[:], entries, maxEnrollmentDirectoryBytes)
	if err != nil {
		b.Fatal(err)
	}
	var target [32]byte
	binary.BigEndian.PutUint32(target[28:32], 250)

	b.Run("AppendIDDirectory_256", func(b *testing.B) {
		b.ReportAllocs()
		var dst []byte
		for range b.N {
			dst, err = appendScalingIDDirectory(dst[:0], enrollmentDirectoryDocumentID[:], entries, maxEnrollmentDirectoryBytes)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("OpenIDDirectory_256", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := openScalingIDDirectory(raw, enrollmentDirectoryDocumentID[:], maxEnrollmentDirectoryBytes, MaxEnrollmentIntents); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("FindDirectoryEntry_256", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, ok := findScalingDirectoryEntry(entries, target); !ok {
				b.Fatal("missing")
			}
		}
	})
}
