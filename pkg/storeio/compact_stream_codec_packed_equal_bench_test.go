package storeio

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibecodec/compactstream"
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

// Build and admit one real stripe. Fail if the encoder selects a different
// representation so a codec change cannot silently invalidate the comparison.
func benchmarkPackedColumn(b *testing.B, width int, stripe bool) {
	const rows = 4096
	const salt = uint64(0x9e3779b97f4a7c15)
	values := func(row int) (uint64, int64) {
		if width == 7 || width == 10 {
			return uint64((row*73)&127+1) * salt, int64((row*73)&1023) - 512
		}
		return uint64((row*73)&255+1) * salt, int64((row*32749)&65535) - 32768
	}
	label, number := values(17)
	spelling := fmt.Appendf(nil, `"c%016x"`, label)
	want := 0
	records := make([]CommonPrimaryLeafRecord, rows)
	for row := range records {
		id, n := values(row)
		if (width <= 8 && id == label) || (width > 8 && n == number) {
			want++
		}
		records[row] = CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "row-%07d", row),
			Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"label":"c%016x","n":%d}`, id, n)},
		}
	}
	view := compactProjectionTestView(b, records)
	path, kind := "/n", uint8(compactStreamFOR)
	if width <= 8 {
		path, kind = "/label", compactStreamDictionary
	}
	var resolver UnifiedHoleResolver
	if err := resolver.SetPath([]byte(path)); err != nil {
		b.Fatal(err)
	}
	_, s, absent, ok := view.resolveShapeHoleStream(0, &resolver)
	if !ok || absent || s.kind != kind || int(s.width) != width || s.count != rows {
		b.Fatalf("%s got kind=%d width=%d rows=%d, want %d/%d/%d", path, s.kind, s.width, s.count, kind, width, rows)
	}
	scratch := make([]byte, 0, len(spelling))
	b.ReportAllocs()
	for b.Loop() {
		var got int
		switch {
		case stripe && width <= 8:
			got, scratch, ok = view.CountResolvedSpellingEqual(&resolver, spelling, scratch)
		case stripe:
			got, ok = view.CountResolvedIntegerEqual(&resolver, number)
		case width <= 8:
			got, scratch, ok = s.countSpellingEqual(spelling, scratch)
		default:
			got, ok = s.countIntegerEqual(number)
		}
		if !ok || got != want {
			b.Fatalf("got (%d,%t), want %d", got, ok, want)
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
