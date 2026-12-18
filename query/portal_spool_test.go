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
	if _, err := spool.data.f.WriteAt([]byte{0xff}, 0); err != nil {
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
	var spools [4]PortalSpool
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
		info, err := f.f.Stat()
		if err != nil {
			t.Fatal(err)
		}
		pos, err := f.f.Seek(0, io.SeekCurrent)
		if err != nil || info.Size() != 0 || pos != 0 {
			t.Fatalf("reopened spill size=%d offset=%d err=%v", info.Size(), pos, err)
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
