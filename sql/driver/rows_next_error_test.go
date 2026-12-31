package driver

import (
	sqldriver "database/sql/driver"
	"io"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestRowsNextClosesMoreOnError(t *testing.T) {
	qs, err := query.PrepareStatement(`SELECT 1 / 0`)
	if err != nil {
		t.Fatal(err)
	}
	more := &insertReturning{stmt: qs}
	more.spool.Reset(1024)
	if err := more.spool.Add([]byte(`{"id":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := more.spool.Rewind(); err != nil {
		t.Fatal(err)
	}
	r := &rows{more: more}
	var dest [1]sqldriver.Value
	if err := r.Next(dest[:]); err == nil {
		t.Fatal("expected error from failing insertReturning.next")
	}
	if r.more != nil {
		t.Fatal("expected r.more to be nil after error")
	}
	if err := r.Next(dest[:]); err != io.EOF {
		t.Fatalf("subsequent Next after error = %v, want io.EOF", err)
	}
}
