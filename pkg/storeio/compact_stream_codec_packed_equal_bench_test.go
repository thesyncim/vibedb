package storeio

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibecodec/compactstream"
	"github.com/thesyncim/vibedb/internal/benchcorpus"
)

// Use the production FOR counter with a zero base so packed lanes of every
// width reach the same equality kernel without dictionary lookup.
func packedLanes(width, count int) (compactStreamView, int, uint64, uint64) {
	data := make([]byte, 8+(count*width+7)/8)
	mask := uint64(1<<width) - 1
	lo, hi := mask, uint64(0)
	matches := 0
	for row := range count {
		// Put both extrema at the end to catch a skipped scalar tail.
		v := 1 + uint64(row*32749)%(mask-1)
		if row == count-2 {
			v = 0
		}
		if row == count-1 {
			v = mask
		}
		compactPutBits(data[8:], row*width, width, v)
		lo, hi = min(lo, v), max(hi, v)
		if v == 1 {
			matches++
		}
	}
	return compactStreamView{kind: compactStreamFOR, width: uint8(width), count: int32(count), data: data}, matches, lo, hi
}

func checkPackedExtrema(t *testing.T) {
	t.Helper()
	for _, width := range []int{7, 8, 10, 16} {
		for _, count := range []int{31, 4096, 4103} {
			s, _, lo, hi := packedLanes(width, count)
			gotMin, gotMax, found, ok := compactstream.CountCompactPackedExtrema(s.data[8:], count, width)
			if !ok || !found || gotMin != lo || gotMax != hi {
				t.Fatalf("width=%d count=%d extrema=(%d,%d,%t,%t), want (%d,%d,true,true)", width, count, gotMin, gotMax, found, ok, lo, hi)
			}
		}
	}
}

func TestCompactPackedExtremaParity(t *testing.T) { checkPackedExtrema(t) }

func benchmarkPackedLanes(b *testing.B, width int) {
	s, want, _, _ := packedLanes(width, 4096)
	const needle = 1
	b.ReportAllocs()
	for b.Loop() {
		if n, ok := s.countIntegerEqual(needle); !ok || n != want {
			b.Fatalf("got (%d,%t), want %d", n, ok, want)
		}
	}
}

type packedEqualityColumn struct {
	view     CompactPrimaryStripeView
	resolver UnifiedHoleResolver
	stream   compactStreamView
	spelling []byte
	number   int64
	want     int
}

// Use the production encoder and check its choice even in ordinary test runs.
func newPackedEqualityColumn(tb testing.TB, width int) *packedEqualityColumn {
	tb.Helper()
	const rows = 4096
	values := func(row int) (string, int64) {
		if width == 7 || width == 10 {
			return benchcorpus.PackedLabel(row, 7), int64((row*73)&1023) - 512
		}
		return benchcorpus.PackedLabel(row, 8), int64((row*32749)&65535) - 32768
	}
	label, number := values(17)
	c := &packedEqualityColumn{spelling: fmt.Appendf(nil, `"%s"`, label), number: number}
	records := make([]CommonPrimaryLeafRecord, rows)
	for row := range records {
		id, n := values(row)
		if (width <= 8 && id == label) || (width > 8 && n == number) {
			c.want++
		}
		records[row] = CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "row-%07d", row),
			Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"label":"%s","n":%d}`, id, n)},
		}
	}
	c.view = compactProjectionTestView(tb, records)
	path, kind := "/n", uint8(compactStreamFOR)
	if width <= 8 {
		path, kind = "/label", compactStreamDictionary
	}
	if err := c.resolver.SetPath([]byte(path)); err != nil {
		tb.Fatal(err)
	}
	_, s, absent, ok := c.view.resolveShapeHoleStream(0, &c.resolver)
	if !ok || absent || s.kind != kind || int(s.width) != width || s.count != rows {
		tb.Fatalf("%s got kind=%d width=%d rows=%d, want %d/%d/%d", path, s.kind, s.width, s.count, kind, width, rows)
	}
	if kind == compactStreamDictionary && s.dictCount != 1<<width {
		tb.Fatalf("%s got %d dictionary entries, want %d", path, s.dictCount, 1<<width)
	}
	c.stream = s
	return c
}

func TestCompactPackedEqualityColumns(t *testing.T) {
	for _, width := range []int{7, 8, 10, 16} {
		c := newPackedEqualityColumn(t, width)
		var got int
		var ok bool
		if width <= 8 {
			got, _, ok = c.view.CountResolvedSpellingEqual(&c.resolver, c.spelling, nil)
		} else {
			got, ok = c.view.CountResolvedIntegerEqual(&c.resolver, c.number)
		}
		if !ok || got != c.want {
			t.Fatalf("width=%d got (%d,%t), want %d", width, got, ok, c.want)
		}
	}
}

func benchmarkPackedColumn(b *testing.B, width int, stripe bool) {
	c := newPackedEqualityColumn(b, width)
	scratch := make([]byte, 0, len(c.spelling))
	b.ReportAllocs()
	for b.Loop() {
		var got int
		var ok bool
		switch {
		case stripe && width <= 8:
			got, scratch, ok = c.view.CountResolvedSpellingEqual(&c.resolver, c.spelling, scratch)
		case stripe:
			got, ok = c.view.CountResolvedIntegerEqual(&c.resolver, c.number)
		case width <= 8:
			got, scratch, ok = c.stream.countSpellingEqual(c.spelling, scratch)
		default:
			got, ok = c.stream.countIntegerEqual(c.number)
		}
		if !ok || got != c.want {
			b.Fatalf("got (%d,%t), want %d", got, ok, c.want)
		}
	}
}

func BenchmarkCompactStreamPackedEquality7(b *testing.B)        { benchmarkPackedLanes(b, 7) }
func BenchmarkCompactStreamSpellingEquality7(b *testing.B)      { benchmarkPackedColumn(b, 7, false) }
func BenchmarkCompactPrimaryStripePackedEquality7(b *testing.B) { benchmarkPackedColumn(b, 7, true) }

func BenchmarkCompactStreamPackedEquality8(b *testing.B)        { benchmarkPackedLanes(b, 8) }
func BenchmarkCompactStreamSpellingEquality8(b *testing.B)      { benchmarkPackedColumn(b, 8, false) }
func BenchmarkCompactPrimaryStripePackedEquality8(b *testing.B) { benchmarkPackedColumn(b, 8, true) }

func BenchmarkCompactStreamPackedEquality10(b *testing.B)        { benchmarkPackedLanes(b, 10) }
func BenchmarkCompactStreamIntegerEquality10(b *testing.B)       { benchmarkPackedColumn(b, 10, false) }
func BenchmarkCompactPrimaryStripePackedEquality10(b *testing.B) { benchmarkPackedColumn(b, 10, true) }

func BenchmarkCompactStreamPackedEquality16(b *testing.B)        { benchmarkPackedLanes(b, 16) }
func BenchmarkCompactStreamIntegerEquality16(b *testing.B)       { benchmarkPackedColumn(b, 16, false) }
func BenchmarkCompactPrimaryStripePackedEquality16(b *testing.B) { benchmarkPackedColumn(b, 16, true) }
