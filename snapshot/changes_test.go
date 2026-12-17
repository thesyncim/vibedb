package snapshot

import (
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
