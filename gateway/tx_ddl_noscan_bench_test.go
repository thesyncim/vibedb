package gateway

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/sql/driver"
)

func BenchmarkSessionDDLStateLifecycle(b *testing.B) {
	b.Run("init_empty", func(b *testing.B) {
		var s postgresSession
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			s.txDDL = nil
			st := s.ensureTxDDLState()
			if st == nil {
				b.Fatal("nil state")
			}
		}
	})

	b.Run("clone_empty", func(b *testing.B) {
		st := &sessionDDLState{epoch: 1}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			cp := st.clone()
			if cp == nil {
				b.Fatal("nil clone")
			}
		}
	})

	b.Run("populate_clone_lookup_8_tables", func(b *testing.B) {
		names := make([]string, 8)
		for i := range names {
			names[i] = fmt.Sprintf("tbl_%02d", i)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			st := &sessionDDLState{epoch: 1}
			for _, name := range names {
				e := st.ensureTableEntry(name)
				e.flags |= ddlTblShadow | ddlTblCreated | ddlTblBaseRecorded
				e.shadowInfo = driver.TableInfo{Name: name, PrimaryKey: "/id"}
			}
			cp := st.clone()
			for _, name := range names {
				if _, ok := cp.shadowTable(name); !ok {
					b.Fatalf("missing table %s", name)
				}
			}
		}
	})
}

func BenchmarkEphemeralClusterTable(b *testing.B) {
	keys := make([][]byte, 64)
	docs := make([][]byte, 64)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "\x00k_%04d", i)
		docs[i] = fmt.Appendf(nil, `{"id":%d,"name":"row_%04d","val":%d}`, i, i, i*3)
	}
	b.Run("put_get_clone_delete_64", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			tbl := &ephemeralClusterTable{name: "t"}
			for i := range keys {
				tbl.putDoc(keys[i], docs[i])
			}
			cp := tbl.clone()
			for i := range keys {
				if _, ok := cp.getDoc(keys[i]); !ok {
					b.Fatalf("missing key %d", i)
				}
			}
			cp.deleteDoc(keys[0])
			if cp.rowCount() != 63 {
				b.Fatalf("rowCount=%d, want 63", cp.rowCount())
			}
		}
	})
}
