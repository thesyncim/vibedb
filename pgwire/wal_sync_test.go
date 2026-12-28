package pgwire

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/pageio"
)

func TestShowWalSyncMethod(t *testing.T) {
	prev := pageio.EffectiveWALSyncMethod()
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	s := &session{}
	for _, m := range []pageio.WALSyncMethod{pageio.WALSyncFsync, pageio.WALSyncFdatasync, pageio.WALSyncFsyncWritethrough} {
		if err := pageio.SetDefaultWALSyncMethod(m); err != nil {
			t.Fatal(err)
		}
		res, err := s.showResult("wal_sync_method")
		if err != nil {
			t.Fatalf("showResult(wal_sync_method) [%s]: %v", m, err)
		}
		if res.rows.nrows != 1 || res.rows.ncols != 1 || !res.rows.at(0, 0).valid {
			t.Fatalf("unexpected SHOW wal_sync_method result: %+v", res.rows)
		}
		if got := res.rows.at(0, 0).val; got != m.String() {
			t.Fatalf("SHOW wal_sync_method = %q, want %q", got, m.String())
		}
		all, err := s.showResult("ALL")
		if err != nil {
			t.Fatalf("showResult(ALL): %v", err)
		}
		found := false
		for r := range all.rows.nrows {
			if all.rows.ncols >= 2 && all.rows.at(r, 0).valid && all.rows.at(r, 0).val == "wal_sync_method" {
				found = true
				if c := all.rows.at(r, 1); !c.valid || c.val != m.String() {
					t.Fatalf("SHOW ALL wal_sync_method = %v, want %q", c, m.String())
				}
			}
		}
		if !found {
			t.Fatal("wal_sync_method missing from SHOW ALL")
		}
	}
}
