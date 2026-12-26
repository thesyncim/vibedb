package pgdump

import (
	"fmt"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestColumnInfoIndexCaseFoldAndOverwrite(t *testing.T) {
	var idx columnInfoIndex
	idx.put("UserID", sqldriver.ColumnInfo{Path: "/UserID", Types: sqlast.TypeInteger})
	idx.put("Üser", sqldriver.ColumnInfo{Path: "/Üser", Types: sqlast.TypeString})
	idx.put("userid", sqldriver.ColumnInfo{Path: "/userid", Types: sqlast.TypeNumber})

	if len(idx.infos) != 2 {
		t.Fatalf("expected overwrite in place (len=2), got %d", len(idx.infos))
	}
	ci, ok := idx.get("USERID")
	if !ok || ci.Path != "/userid" || ci.Types != sqlast.TypeNumber {
		t.Fatalf("get(USERID) = (%+v, %v)", ci, ok)
	}
	ci, ok = idx.get("üser")
	if !ok || ci.Path != "/Üser" {
		t.Fatalf("get(üser) = (%+v, %v)", ci, ok)
	}
	if _, ok := idx.get("absent"); ok {
		t.Fatal("expected absent lookup to fail")
	}
}

func BenchmarkColumnInfoIndex(b *testing.B) {
	const count = 64
	names := make([]string, count)
	infos := make([]sqldriver.ColumnInfo, count)
	for i := range count {
		names[i] = fmt.Sprintf("Column_%02d_Name", i)
		infos[i] = sqldriver.ColumnInfo{Path: "/" + names[i], Types: sqlast.TypeString}
	}

	b.Run("columnInfoIndex", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var idx columnInfoIndex
			idx.idx.Reserve(count)
			idx.infos = make([]sqldriver.ColumnInfo, 0, count)
			for i := range count {
				idx.put(names[i], infos[i])
			}
			for i := range count {
				if _, ok := idx.get(names[i]); !ok {
					b.Fatal("missing column")
				}
			}
		}
	})
	b.Run("gomap_tolower", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			m := make(map[string]sqldriver.ColumnInfo, count)
			for i := range count {
				m[strings.ToLower(names[i])] = infos[i]
			}
			for i := range count {
				if _, ok := m[strings.ToLower(names[i])]; !ok {
					b.Fatal("missing column")
				}
			}
		}
	})
}
