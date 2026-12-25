//go:build (linux || darwin) && (amd64 || arm64)

package durable

import (
	"bytes"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestRootVectorReadIntoAllocations(t *testing.T) {
	var scratch ExactRootVectorScratch
	// 200: past the old 60-member bank.
	for _, count := range []int{2, 200, 1} {
		path := filepath.Join(t.TempDir(), ExactRootVectorFilename)
		c, err := OpenExactRootVectorCheckpoint(path, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		v := exactRootVectorTestVector(t, 4)
		v.Members = make([]RootVectorMember, count)
		for i := range v.Members {
			v.Members[i] = exactRootVectorTestMember(t, byte(i+1), uint64(i+1))
		}
		slices.SortFunc(v.Members, func(a, b RootVectorMember) int { return bytes.Compare(a.NameDigest[:], b.NameDigest[:]) })
		if err := c.Publish(v); err != nil {
			t.Fatal(err)
		}
		if len(c.path) >= 1024 {
			t.Skip("long paths use portable stat")
		}
		if n := alloctest.PerRun(30, func() {
			got, floors, err := c.ReadInto(&scratch)
			if err != nil || len(floors) != count || len(got.Members) != count || floors[count-1].Generation != v.Members[count-1].Root.Generation {
				t.Fatalf("membership %d: %v", count, err)
			}
		}); n != 0 {
			t.Fatalf("membership %d: %v allocations", count, n)
		}
	}
}
