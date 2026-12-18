package query

import (
	"errors"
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
