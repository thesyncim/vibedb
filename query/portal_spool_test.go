package query

import (
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
)

func TestPortalSpoolRoundTrip(t *testing.T) {
	_, text, err := AppendTextCell(nil, strings.Repeat("escaped\n", 6000))
	if err != nil {
		t.Fatal(err)
	}
	row := []Cell{NullCell(), text}
	for _, raw := range []string{"true", "1.2300e+02", "922337203685477580799", "null", `{"values":[1,2]}`} {
		c, err := ParseJSONCell([]byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		row = append(row, c)
	}
	spool, err := NewPortalSpool(len(row))
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	if err = spool.Append(row); err != nil {
		t.Fatal(err)
	}
	clearRow := make([]Cell, len(row))
	if err = spool.Append(clearRow); err != nil {
		t.Fatal(err)
	}
	if err = spool.Seal(); err != nil {
		t.Fatal(err)
	}
	for _, i := range []int{1, 0, 1, 0} {
		got, e := spool.Row(i)
		want := row
		if i == 1 {
			want = clearRow
		}
		if e != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("row %d roundtrip failed: %v", i, e)
		}
	}
	if _, err := spool.data.f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if _, err := spool.data.f.Write([]byte{0xff}); err != nil {
		t.Fatal(err)
	}
	spool.data.buf = spool.data.buf[:0]
	if _, err = spool.Row(0); !errors.Is(err, ErrSpillCorrupt) {
		t.Fatalf("expected corruption error, got %v", err)
	}
	if err = spool.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = spool.Row(1); err == nil {
		t.Fatal("closed spool usable")
	}
}

func TestBufferedPortalSpoolBlocks(t *testing.T) {
	for _, spill := range []bool{false, true} {
		s, err := NewBufferedPortalSpool(1)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		var buf [32]byte
		const n = 9500
		for i := range n {
			if spill && i == n-25 {
				if err := s.Spill(); err != nil {
					t.Fatal(err)
				}
			}
			// Seven digits give a 20-byte encoding. Rows and index entries
			// cross the same boundary, exercising shared scratch on both reads.
			_, cell := AppendInt64Cell(buf[:0], int64(i+1000000))
			cell.flag |= cellNumberRaw // exercise variable rows
			if err := s.Append([]Cell{cell}); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Seal(); err != nil {
			t.Fatal(err)
		}
		if s.Spilled() != spill {
			t.Fatal("unexpected backing")
		}
		for i := n - 1; i >= 0; i-- {
			row, err := s.Row(i)
			if err != nil {
				t.Fatal(i, err)
			}
			if got, ok := row[0].Int64(); !ok || got != int64(i+1000000) {
				t.Fatalf("row %d got %d", i, got)
			}
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPortalSpoolReuseAfterClose(t *testing.T) {
	var s PortalSpool
	defer s.Close()
	for _, width := range []int{1, 3, 2} {
		if err := s.Init(width); err != nil {
			t.Fatal(err)
		}
		if err := s.Init(1); err == nil {
			t.Fatal("reinitialized an active snapshot")
		}
		if width == 3 {
			if err := s.Spill(); err != nil {
				t.Fatal(err)
			}
		}
		_, last := AppendInt64Cell(nil, int64(width))
		row := make([]Cell, width)
		row[width-1] = last
		if err := s.Append(row); err != nil {
			t.Fatal(err)
		}
		if err := s.Seal(); err != nil {
			t.Fatal(err)
		}
		if got, err := s.Row(0); err != nil || !reflect.DeepEqual(got, row) {
			t.Fatalf("width %d: %v, %v", width, got, err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Row(0); err == nil {
			t.Fatal("closed snapshot is readable")
		}
	}
}

// Force more concurrent spills than the handle cache can hold. A later
// snapshot must start at offset zero with no trace of the larger one.
func TestPortalSpoolEmptyOnReuse(t *testing.T) {
	var spools [maxIdlePortalFiles/2 + 1]PortalSpool
	for i := range spools {
		s := &spools[i]
		defer s.Close()
		if err := s.Init(1); err != nil {
			t.Fatal(err)
		}
		if err := s.Spill(); err != nil {
			t.Fatal(err)
		}
		if err := s.Append([]Cell{NullCell()}); err != nil {
			t.Fatal(err)
		}
		if err := s.Seal(); err != nil {
			t.Fatal(err)
		}
	}
	for i := range spools {
		if err := spools[i].Close(); err != nil {
			t.Fatal(err)
		}
	}
	s := &spools[0]
	if err := s.Init(1); err != nil {
		t.Fatal(err)
	}
	if err := s.Spill(); err != nil {
		t.Fatal(err)
	}
	for _, f := range []*portalFile{&s.data, &s.index} {
		pos, err := f.f.Seek(0, io.SeekCurrent)
		if err != nil {
			t.Fatal(err)
		}
		size, err := f.f.Seek(0, io.SeekEnd)
		if err != nil || size != 0 || pos != 0 {
			t.Fatalf("reopened spill size=%d offset=%d err=%v", size, pos, err)
		}
	}
}

// Include OS creation and final close on every iteration. Unlike the
// end-to-end cursor benchmark, this measures only the file lifecycle.
func BenchmarkPortalSpoolFreshFiles(b *testing.B) {
	drain := func() {
		for len(idlePortalFiles) > 0 {
			if err := (<-idlePortalFiles).file.Close(); err != nil {
				b.Fatal(err)
			}
		}
	}
	drain()
	var s PortalSpool
	b.ReportAllocs()
	for b.Loop() {
		if err := s.Init(1); err != nil {
			b.Fatal(err)
		}
		if err := s.Spill(); err != nil {
			b.Fatal(err)
		}
		if err := s.Close(); err != nil {
			b.Fatal(err)
		}
		drain()
	}
}

func TestPortalSpoolIntegerPrefix(t *testing.T) {
	for _, spill := range []bool{false, true} {
		var s PortalSpool
		if err := s.Init(2); err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		var raw [20]byte
		const n = 9000
		for i := range n {
			_, c := AppendInt64Cell(raw[:0], int64(-i))
			if err := s.Append([]Cell{c, {kind: TypeNumber, flag: cellInteger, word: uint64(i)}}); err != nil {
				t.Fatal(err)
			}
		}
		if s.fixed != n || s.index.window != nil {
			t.Fatal("unexpected variable prefix")
		}
		if spill {
			if err := s.Spill(); err != nil {
				t.Fatal(err)
			}
			if s.index.f != nil {
				t.Fatal("extra file")
			}
		}
		tail := []Cell{{kind: TypeNumber, flag: cellInteger, raw: []byte("-0")}, NullCell()}
		if err := s.Append(tail); err != nil {
			t.Fatal(err)
		}
		if s.fixed != n || spill && s.index.f == nil {
			t.Fatal("missing variable tail")
		}
		if err := s.Seal(); err != nil {
			t.Fatal(err)
		}
		for i := n - 1; i >= 0; i-- {
			row, err := s.Row(i)
			if err != nil {
				t.Fatal(err)
			}
			_, c := AppendInt64Cell(raw[:0], int64(-i))
			if !reflect.DeepEqual(row, []Cell{c, {kind: TypeNumber, flag: cellInteger, word: uint64(i)}}) {
				t.Fatalf("bad row %d %v", i, row)
			}
		}
		if got, err := s.Row(n); err != nil || !reflect.DeepEqual(got, tail) {
			t.Fatal(got, err)
		}
		if spill {
			if _, err := s.data.f.Seek(0, io.SeekStart); err != nil {
				t.Fatal(err)
			}
			if _, err := s.data.f.Write([]byte{0xff}); err != nil {
				t.Fatal(err)
			}
			s.data.buf = s.data.buf[:0]
			if _, err := s.Row(0); !errors.Is(err, ErrSpillCorrupt) {
				t.Fatal(err)
			}
		}
	}
}

func TestPortalSpoolIntegerWidth(t *testing.T) {
	for _, start := range []int64{0, -1 << 63} {
		var s PortalSpool
		if err := s.Init(1); err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		var raw [20]byte
		values := []int64{start, -1 << 31, 1<<31 - 1, 1 << 31, -1 << 63, 1<<63 - 1}
		for _, n := range values {
			_, c := AppendInt64Cell(raw[:0], n)
			if err := s.Append([]Cell{c}); err != nil {
				t.Fatal(err)
			}
		}
		if start == 0 && s.fixed != 3 || start != 0 && s.fixed != len(values) {
			t.Fatal(s.fixed)
		}
		if err := s.Seal(); err != nil {
			t.Fatal(err)
		}
		for i, n := range values {
			_, want := AppendInt64Cell(raw[:0], n)
			row, err := s.Row(i)
			if err != nil || !reflect.DeepEqual(row[0], want) {
				t.Fatal(i, row, err)
			}
		}
	}
}
