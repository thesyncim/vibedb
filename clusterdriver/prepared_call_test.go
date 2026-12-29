package clusterdriver

import (
	"errors"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"testing"
)

func TestReplicatedPagesRejectBusySession(t *testing.T) {
	p, _ := partialCursorInput(t, "SELECT id FROM docs")
	var active Cursor
	if err := p.QueryInto(t.Context(), nil, &active); err != nil {
		t.Fatal(err)
	}
	defer active.Close()
	var pages sqldriver.ReplicatedPages
	if err := p.OpenPages(t.Context(), nil, &pages); !errors.Is(err, sqldriver.ErrCursorOpen) {
		t.Fatal(err)
	}
}
