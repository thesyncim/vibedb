package snapshot

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestJournalChangesMultiTableResume(t *testing.T) {
	db := twoTableDB(t)
	p, m, _ := streamPair(t, db)
	from := p.Position()
	var changes JournalChanges
	defer changes.Close()
	for round := 0; round < 3; round++ {
		for i := 2; i <= 5; i++ {
			txPair(t, db, i+4*round)
		}
		execSQL(t, db, "UPDATE items SET kind='b' WHERE id=2")
		execSQL(t, db, "DELETE FROM other WHERE id=2")
		if ok, e := p.advance(t.Context(), false, true); !ok || e != nil {
			t.Fatal(ok, e)
		}
		to := step(t, m)
		if round == 2 {
			if err := changes.Close(); err != nil {
				t.Fatal(err)
			}
		}
		puts, deletes := 0, 0
		e := changes.Visit(m.root, from, to, func(_ string, rows []storeio.RecoveryBatchEntry) error {
			for _, row := range rows {
				switch row.Kind {
				case storeio.RecoveryRecordKindPut:
					puts++
				case storeio.RecoveryRecordKindDelete:
					deletes++
				default:
					t.Fatal(row.Kind)
				}
			}
			return nil
		})
		if e != nil || round == 0 && (puts != 7 || deletes != 1) || round > 0 && puts < 8 {
			t.Fatal(round, puts, deletes, e)
		}
		bad := to
		bad.Digest[0] ^= 1
		if e := changes.Visit(m.root, from, bad, func(_ string, _ []storeio.RecoveryBatchEntry) error { return nil }); e == nil {
			t.Fatal("accepted incorrect cut")
		}
		from = to
	}
}

func BenchmarkJournalChanges(b *testing.B) {
	db := twoTableDB(b)
	p, m, _ := streamPair(b, db)
	var changes JournalChanges
	defer changes.Close()
	read := func(i int) {
		from := p.Position()
		txPair(b, db, i)
		step(b, p)
		to := step(b, m)
		b.StartTimer()
		count := 0
		err := changes.Visit(m.root, from, to, func(_ string, rows []storeio.RecoveryBatchEntry) error { count += len(rows); return nil })
		if err != nil || count != 2 {
			b.Fatal(count, err)
		}
		b.StopTimer()
	}
	b.StopTimer()
	read(2)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		read(i + 3)
	}
}

func TestColumnarSplitResumeChanges(t *testing.T) {
	for _, consumed := range []int{2048, 4096} {
		t.Run(fmt.Sprint(consumed), func(t *testing.T) {
			db := openSource(t, "local")
			execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
			p, m, src := streamPair(t, db)
			execSQL(t, db, columnarValues(0, consumed))
			from := step(t, p)
			if step(t, m) != from {
				t.Fatal("initial sync")
			}
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
			execSQL(t, db, columnarValues(consumed, 4097-consumed))
			to := step(t, p)
			if to.Base != from.Base || to.End <= from.End {
				t.Fatal("split lost journal continuity")
			}
			resumed, err := src.OpenCursor(t.Context(), m.root)
			if err != nil {
				t.Fatal(err)
			}
			defer resumed.Close()
			if resumed.Position() != from || step(t, resumed) != to {
				t.Fatal("failed to resume across split")
			}
			var changes JournalChanges
			defer changes.Close()
			count := 0
			err = changes.Visit(m.root, from, to, func(_ string, rows []storeio.RecoveryBatchEntry) error {
				for _, row := range rows {
					if row.Kind != storeio.RecoveryRecordKindPut {
						t.Fatal("unexpected operation")
					}
					count++
				}
				return nil
			})
			if err != nil || count != 4097-consumed {
				t.Fatal(count, err)
			}
			checkRows(t, m.root, from.String(), consumed)
			checkRows(t, m.root, to.String(), 4097)
		})
	}
}
