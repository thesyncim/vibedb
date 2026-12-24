package pgwire

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/pageio"
)

func TestShowWalSyncMethod(t *testing.T) {
	prev := pageio.EffectiveWALSyncMethod()
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	s := &session{params: make(map[string]string)}
	for _, m := range []pageio.WALSyncMethod{pageio.WALSyncFsync, pageio.WALSyncFdatasync, pageio.WALSyncFsyncWritethrough} {
		if err := pageio.SetDefaultWALSyncMethod(m); err != nil {
			t.Fatal(err)
		}
		res, err := s.showResult("wal_sync_method")
		if err != nil {
			t.Fatalf("showResult(wal_sync_method) [%s]: %v", m, err)
		}
		if len(res.rows) != 1 || len(res.rows[0]) != 1 || res.rows[0][0] == nil {
			t.Fatalf("unexpected SHOW wal_sync_method result: %+v", res.rows)
		}
		if got := *res.rows[0][0]; got != m.String() {
			t.Fatalf("SHOW wal_sync_method = %q, want %q", got, m.String())
		}
		all, err := s.showResult("ALL")
		if err != nil {
			t.Fatalf("showResult(ALL): %v", err)
		}
		found := false
		for _, row := range all.rows {
			if len(row) >= 2 && row[0] != nil && *row[0] == "wal_sync_method" {
				found = true
				if row[1] == nil || *row[1] != m.String() {
					t.Fatalf("SHOW ALL wal_sync_method = %v, want %q", row[1], m.String())
				}
			}
		}
		if !found {
			t.Fatal("wal_sync_method missing from SHOW ALL")
		}
	}
}
