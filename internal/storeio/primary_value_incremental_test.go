package storeio

import (
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
)

// leafPrefixRecords returns rows of one of several shapes of leaf: regular
// rows, rows whose size jumps, many document shapes, and rows that stop
// compressing partway.
func leafPrefixRecords(kind string, rows int) []CommonPrimaryLeafRecord {
	r := rand.New(rand.NewPCG(1, uint64(rows)))
	records := make([]CommonPrimaryLeafRecord, rows)
	hex := func(n int) string {
		var b strings.Builder
		for b.Len() < n {
			fmt.Fprintf(&b, "%016x", r.Uint64())
		}
		return b.String()[:n]
	}
	for i := range records {
		var doc string
		switch kind {
		case "regular":
			doc = fmt.Sprintf(`{"id":%d,"status":"%s","took":%d}`, i, []string{"ok", "slow", "failed"}[r.IntN(3)], r.IntN(5000))
		case "text":
			doc = fmt.Sprintf(`{"id":%d,"note":"%s"}`, i, hex(40+r.IntN(400)))
		case "jumps":
			n := 8
			if i%97 == 96 {
				n = 6000
			}
			doc = fmt.Sprintf(`{"id":%d,"note":"%s"}`, i, hex(n))
		case "shapes":
			doc = fmt.Sprintf(`{"id":%d,"k%d":%d,"m%d":"%s"}`, i, r.IntN(24), i, r.IntN(24), hex(12))
		case "turns":
			n := 0
			if i > rows/3 {
				n = 200
			}
			doc = fmt.Sprintf(`{"id":%d,"note":"%s"}`, i, hex(n))
		}
		records[i] = CommonPrimaryLeafRecord{
			Key: fmt.Appendf(nil, "k%08d", i), Value: CommonPrimaryLeafValue{Inline: []byte(doc)},
		}
	}
	return records
}

// TestPlanFillsLeaf checks that a planned prefix fits its extent and wastes
// at most the search's slack of it, whatever the rows look like.
func TestPlanFillsLeaf(t *testing.T) {
	for _, kind := range []string{"regular", "text", "jumps", "shapes", "turns"} {
		for _, extent := range []int{8 << 10, CommonPrimaryLeafMaxExtentBytes} {
			records := leafPrefixRecords(kind, CompactPrimaryStripeMaxRows)
			planner, err := NewPrimaryValueLeafWindowPlannerOptions(nil, false)
			if err != nil {
				t.Fatal(err)
			}
			count, got, payload, err := planner.PlanUnplaced(records, extent)
			if err != nil {
				t.Fatalf("%s %d: %v", kind, extent, err)
			}
			size := PageHeaderSize + len(payload) + PageTrailerSize
			if got > extent || size > got {
				t.Fatalf("%s %d: %d rows, extent %d, image %d", kind, extent, count, got, size)
			}
			alone, _, again, err := planner.PlanUnplaced(records[:count], extent)
			if err != nil || alone != count || len(again)+PageHeaderSize+PageTrailerSize != size {
				t.Fatalf("%s %d: %d rows planned alone as %d (%d bytes, want %d), %v", kind, extent, count, alone, len(again), size, err)
			}
			if count == len(records) || size+CommonPrimaryLeafWideSlots >= extent-extent/128 {
				continue
			}
			if more, _, _, err := planner.PlanUnplaced(records[:count+1], extent); err != nil || more > count {
				t.Fatalf("%s %d: planned %d rows in %d bytes, %d fit (%v)", kind, extent, count, size, more, err)
			}
		}
	}
}

// TestLeafPrefixSearchMeasuresFew bounds the prefixes a split encodes. A tail
// leaf that just overflowed takes one or two; no size curve takes more than
// about twice a binary search.
func TestLeafPrefixSearchMeasuresFew(t *testing.T) {
	const limit = CommonPrimaryLeafMaxExtentBytes
	for _, tc := range []struct {
		name string
		rows int
		most int
		size func(n int) int
	}{
		{"tail", 1100, 2, func(n int) int { return 900 + 62*n }},
		{"uneven tail", 700, 3, func(n int) int { return 3000 + 95*n + 400*(n/64%2) }},
		{"far over", 4096, 3, func(n int) int { return 500 + 110*n }},
		{"concave", 4096, 7, func(n int) int { return 20000 + 700*int(math.Sqrt(float64(n))) + 30*n }},
		{"jump", 4096, 24, func(n int) int {
			if n > 1777 {
				return leafSizeUnknown
			}
			return 300 + n
		}},
		{"nothing fits", 4096, 24, func(n int) int { return limit + n }},
	} {
		search := leafPrefixSearch{high: tc.rows, highSize: tc.size(tc.rows), limit: limit, slack: limit / 128}
		tries := 0
		for {
			n, ok := search.next()
			if !ok {
				break
			}
			if n <= search.low || n >= search.high {
				t.Fatalf("%s: measuring %d outside (%d, %d)", tc.name, n, search.low, search.high)
			}
			tries++
			search.add(n, tc.size(n))
		}
		if tries > tc.most {
			t.Errorf("%s: %d prefixes measured, want at most %d", tc.name, tries, tc.most)
		}
		if search.low > 0 && tc.size(search.low) > limit ||
			search.high-search.low > 1 && limit-tc.size(search.low) > limit/128 {
			t.Errorf("%s: stopped at %d of %d", tc.name, search.low, search.high)
		}
	}
}

// TestPlanUnplacedZeroAlloc pins that warm size-guided leaf planning allocates
// nothing on the caller's reusable planner.
func TestPlanUnplacedZeroAlloc(t *testing.T) {
	records := leafPrefixRecords("regular", CompactPrimaryStripeMaxRows)
	planner, err := NewPrimaryValueLeafWindowPlannerOptions(nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := planner.PlanUnplaced(records, CommonPrimaryLeafMaxExtentBytes); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(50, func() {
		if _, _, _, err := planner.PlanUnplaced(records, CommonPrimaryLeafMaxExtentBytes); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("PlanUnplaced warm allocs = %v, want 0", allocs)
	}
}
