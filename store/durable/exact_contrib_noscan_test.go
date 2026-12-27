package durable

import (
	"bytes"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestExactBucketIndexContributionZeroAllocs(t *testing.T) {
	var c exactBucketIndexContribution
	terms := make([][]byte, 64)
	for i := range terms {
		terms[i] = fmt.Appendf(nil, "tenant-key-%04d", i)
		id := c.intern(terms[i], 64, i+1)
		if id != uint16(i) {
			t.Fatalf("intern(%d) = %d", i, id)
		}
		c.masks[id][i&3] |= uint64(1) << uint(i&63)
	}
	miss := []byte("missing-term-xyz")

	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if a := alloctest.PerRun(100, fn); a != 0 {
			t.Errorf("%s: %v allocs/run, want 0", name, a)
		}
	}
	check("internHit", func() {
		if id := c.intern(terms[17], 64, 64); id != 17 {
			t.Fatalf("id=%d want 17", id)
		}
	})
	check("lookupBytesHit", func() {
		if _, ok := c.lookupBytes(terms[31]); !ok {
			t.Fatal("expected hit")
		}
	})
	check("lookupBytesMiss", func() {
		if _, ok := c.lookupBytes(miss); ok {
			t.Fatal("expected miss")
		}
	})
	check("termBytes", func() {
		if !bytes.Equal(c.termBytes(12), terms[12]) {
			t.Fatal("termBytes mismatch")
		}
	})
	// Verify unionSortedExactDiffTermRefs sorts deterministically and matches byte order.
	var base exactBucketIndexContribution
	base.intern([]byte("z-only"), 8, 1)
	base.intern(terms[0], 8, 2)
	var refs [16]uint32
	union := unionSortedExactDiffTermRefs(refs[:0], c, base)
	if len(union) != len(terms)+1 {
		t.Fatalf("union len=%d want %d", len(union), len(terms)+1)
	}
	for i := 1; i < len(union); i++ {
		get := func(ref uint32) []byte {
			if ref&(1<<16) == 0 {
				return c.termBytes(uint16(ref))
			}
			return base.termBytes(uint16(ref))
		}
		if bytes.Compare(get(union[i-1]), get(union[i])) >= 0 {
			t.Fatalf("union not strictly sorted at %d", i)
		}
	}
}

func TestExactBucketIndexContributionGCPauseReport(t *testing.T) {
	const (
		buckets        = 1024
		termsPerBucket = 64
	)
	terms := make([][]byte, termsPerBucket)
	for i := range terms {
		terms[i] = fmt.Appendf(nil, "acct-term-value-%04d", i)
	}
	measureGC := func(label string, build func() any) time.Duration {
		runtime.GC()
		keep := build()
		// Warm GC once, then measure median of 3 mark cycles.
		var best time.Duration
		for i := range 3 {
			start := time.Now()
			runtime.GC()
			d := time.Since(start)
			if i == 0 || d < best {
				best = d
			}
		}
		runtime.KeepAlive(keep)
		t.Logf("%-12s | entries=%d | best runtime.GC()=%v", label, buckets*termsPerBucket, best)
		return best
	}
	type legacyContrib struct {
		index    map[string]uint16
		masks    [][4]uint64
		keyArena []byte
	}
	measureGC("map[string]", func() any {
		list := make([]legacyContrib, buckets)
		for b := range list {
			c := &list[b]
			c.index = make(map[string]uint16, termsPerBucket)
			c.masks = make([][4]uint64, 0, termsPerBucket)
			for i, term := range terms {
				start := len(c.keyArena)
				c.keyArena = append(c.keyArena, term...)
				c.index[string(c.keyArena[start:])] = uint16(i)
				c.masks = append(c.masks, [4]uint64{uint64(i)})
			}
		}
		return list
	})
	measureGC("noscan-slab", func() any {
		list := make([]exactBucketIndexContribution, buckets)
		for b := range list {
			c := &list[b]
			for i, term := range terms {
				id := c.intern(term, termsPerBucket, i+1)
				c.masks[id][0] = uint64(i + 1)
			}
		}
		return list
	})
}

func BenchmarkExactBucketIndexContribution(b *testing.B) {
	const nTerms = 64
	terms := make([][]byte, nTerms)
	for i := range terms {
		terms[i] = fmt.Appendf(nil, "acct-term-value-%04d", i)
	}
	b.Run("LegacyMap/Lookup", func(b *testing.B) {
		m := make(map[string]uint16, nTerms)
		masks := make([][4]uint64, nTerms)
		for i, term := range terms {
			m[string(term)] = uint16(i)
			masks[i][0] = uint64(i + 1)
		}
		b.ReportAllocs()
		b.ResetTimer()
		var sink uint64
		for i := range b.N {
			if id, ok := m[string(terms[i&(nTerms-1)])]; ok {
				sink += masks[id][0]
			}
		}
		if sink == 0 {
			b.Fatal("empty sink")
		}
	})
	b.Run("NoscanSlab/Lookup", func(b *testing.B) {
		var c exactBucketIndexContribution
		for i, term := range terms {
			id := c.intern(term, nTerms, i+1)
			c.masks[id][0] = uint64(i + 1)
		}
		b.ReportAllocs()
		b.ResetTimer()
		var sink uint64
		for i := range b.N {
			if m, ok := c.lookupBytes(terms[i&(nTerms-1)]); ok {
				sink += m[0]
			}
		}
		if sink == 0 {
			b.Fatal("empty sink")
		}
	})
	b.Run("LegacyMap/Build64", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			m := make(map[string]uint16, 16)
			masks := make([][4]uint64, 0, 16)
			var arena []byte
			for i, term := range terms {
				start := len(arena)
				arena = append(arena, term...)
				m[string(arena[start:])] = uint16(i)
				masks = append(masks, [4]uint64{uint64(i)})
			}
			if len(m) != nTerms || len(masks) != nTerms {
				b.Fatal("bad len")
			}
		}
	})
	b.Run("NoscanSlab/Build64", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			var c exactBucketIndexContribution
			for i, term := range terms {
				id := c.intern(term, nTerms, i+1)
				c.masks[id][0] = uint64(i + 1)
			}
			if len(c.masks) != nTerms {
				b.Fatal("bad len")
			}
		}
	})
}
