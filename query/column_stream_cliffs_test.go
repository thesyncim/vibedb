package query

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

type captureFilteredSink struct {
	called   bool
	rows     int
	lastLQ   storeio.LeafQuery
	predCopy []storeio.LeafPredicate
	orCopy   []storeio.LeafPredicate
}

func (s *captureFilteredSink) AppendBlocks(int, []storeio.ColumnBlock, []int) error { return nil }
func (s *captureFilteredSink) AppendSpellings([][]byte, []int) error                { return nil }
func (s *captureFilteredSink) SplitShapes() bool                                    { return false }

func (s *captureFilteredSink) TryStreamRawFiltered(
	snap *durable.Snapshot,
	filter *durable.ProjectionFilter,
	lower, upper []byte,
	lowerExclusive bool,
	leafQuery *storeio.LeafQuery,
	sqlLimit, rowLimit int,
	cancel *CancelFlag,
) (int, bool, error) {
	s.called = true
	s.predCopy = append(s.predCopy[:0], leafQuery.Preds...)
	s.orCopy = append(s.orCopy[:0], leafQuery.OrPreds...)
	s.lastLQ = storeio.LeafQuery{Preds: s.predCopy, OrPreds: s.orCopy}
	var raw durable.RawStreamScratch
	defer raw.Close()
	res, err := snap.VisitRawColumnStreamsFiltered(filter, lower, upper, lowerExclusive, leafQuery, nil, &raw, func(f durable.RawStreamFrame) error {
		s.rows += f.Take
		return nil
	})
	if err != nil {
		return 0, false, err
	}
	if !res.Handled {
		s.rows = -1
		return 0, false, nil
	}
	return res.Rows, true, nil
}

func openCliffTestTable(t *testing.T) *durable.Table {
	t.Helper()
	path := filepath.Join(t.TempDir(), "orders.vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := durable.Create(f, durable.Options{Durability: durable.DurabilityBufferedVisible})
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	tenants := []string{"acme", "ACME", "Acme", "globex", "stark", "wayne"}
	statuses := []string{"ok", "warn", "err"}
	for base := 0; base < 240; base += 64 {
		end := min(base+64, 240)
		if err := tbl.Update(func(b *durable.WriteBatch) error {
			for i := base; i < end; i++ {
				var doc string
				tenant := tenants[i%len(tenants)]
				status := statuses[i%len(statuses)]
				price := fmt.Sprintf("%d.%02d", (i*7)%100, (i*13)%100)
				switch i % 6 {
				case 0:
					doc = fmt.Sprintf(`{"id":%d,"tenant":"%s","status":"%s","price":%s,"note":null}`, i+1, tenant, status, price)
				case 1:
					doc = fmt.Sprintf(`{"id":%d,"tenant":"%s","status":"%s","price":%s,"note":null}`, i+1, tenant, status, price)
				case 2:
					doc = fmt.Sprintf(`{"id":%d,"tenant":"%s","status":"%s","price":%s,"note":"none"}`, i+1, tenant, status, price)
				default:
					doc = fmt.Sprintf(`{"id":%d,"tenant":"%s","status":"%s","price":%s,"note":"n%d"}`, i+1, tenant, status, price, i)
				}
				if err := b.Put(fmt.Appendf(nil, "k%06d", i), []byte(doc)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	return tbl
}

func TestColumnStreamFallbackCliffsExactParity(t *testing.T) {
	tbl := openCliffTestTable(t)
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	cases := []struct {
		name       string
		sql        string
		wantPush   bool
		wantZeroOK bool
	}{
		{"ne_string", `SELECT id, tenant, status FROM orders WHERE status != 'ok'`, true, false},
		{"ne_string_diamond", `SELECT id, tenant, status FROM orders WHERE status <> 'warn'`, true, false},
		{"ne_int", `SELECT id, tenant FROM orders WHERE id != 5`, true, false},
		{"ne_decimal", `SELECT id, price FROM orders WHERE price != 14.26`, true, false},
		{"ne_and_eq", `SELECT id, tenant FROM orders WHERE status != 'ok' AND tenant = 'ACME'`, true, false},
		{"coalesce_eq_default", `SELECT id, note FROM orders WHERE COALESCE(note, 'none') = 'none'`, true, false},
		{"coalesce_eq_other", `SELECT id, note FROM orders WHERE COALESCE(note, 'none') = 'n3'`, true, false},
		{"coalesce_ne_default", `SELECT id, note FROM orders WHERE COALESCE(note, 'none') != 'none'`, true, false},
		{"coalesce_ne_other", `SELECT id, note FROM orders WHERE COALESCE(note, 'none') != 'n3'`, true, false},
		{"coalesce_dec_ge_match", `SELECT id, price FROM orders WHERE COALESCE(price, 10.00) >= 10.0`, true, false},
		{"coalesce_dec_ge_nomatch", `SELECT id, price FROM orders WHERE COALESCE(price, 5.00) >= 50.0`, true, false},
		{"coalesce_dec_lt_match", `SELECT id, price FROM orders WHERE COALESCE(price, 5.00) < 20.0`, true, false},
		{"coalesce_flipped", `SELECT id, note FROM orders WHERE 'none' = COALESCE(note, 'none')`, true, false},
		{"lower_eq_ascii", `SELECT id, tenant FROM orders WHERE LOWER(tenant) = 'acme'`, true, false},
		{"lower_eq_flipped", `SELECT id, tenant FROM orders WHERE 'acme' = LOWER(tenant)`, true, false},
		{"lower_eq_upper_empty", `SELECT id, tenant FROM orders WHERE LOWER(tenant) = 'ACME'`, true, true},
		{"lower_eq_empty_str", `SELECT id, tenant FROM orders WHERE LOWER(tenant) = ''`, true, true},
		{"lower_eq_too_long_fallback", `SELECT id, tenant FROM orders WHERE LOWER(tenant) = 'verylongname'`, false, true},
		{"lower_eq_non_ascii_fallback", `SELECT id, tenant FROM orders WHERE LOWER(tenant) = 'café'`, false, true},
		{"coalesce_not_fallback", `SELECT id, note FROM orders WHERE NOT (COALESCE(note, 'none') = 'none')`, false, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement(%q): %v", tc.sql, err)
			}
			var execRef Exec
			if _, err := stmt.RunInto(&execRef, FromFile(snap), nil); err != nil {
				t.Fatalf("RunInto(%q): %v", tc.sql, err)
			}
			wantRows := execRef.Result.RowCount
			if !tc.wantZeroOK && wantRows == 0 {
				t.Fatalf("test query %q matched 0 rows unexpectedly", tc.sql)
			}

			var execStream Exec
			var sink captureFilteredSink
			ok, err := stmt.StreamColumns(&execStream, FromFile(snap), nil, &sink)
			if err != nil {
				t.Fatalf("StreamColumns(%q): %v", tc.sql, err)
			}
			if ok != tc.wantPush {
				hasScalar := stmt.nested != nil && stmt.nested.scalar != nil
				p, _ := stmt.q.compiled()
				t.Fatalf("StreamColumns(%q) pushed=%v, want %v (called=%v sinkRows=%d hasScalar=%v scalarWhere=%v pcols=%d sout=%d elig=%v)",
					tc.sql, ok, tc.wantPush, sink.called, sink.rows, hasScalar, stmt.onlyScalarWhere(), len(p.columns), stmt.outputs, p.columnStreamEligible(nil, &sink, stmt.onlyScalarWhere()))
			}
			if tc.wantPush && sink.rows != wantRows {
				t.Fatalf("StreamColumns(%q) rows=%d, want RunInto=%d (preds=%+v or=%+v)",
					tc.sql, sink.rows, wantRows, sink.predCopy, sink.orCopy)
			}
		})
	}
}

func TestColumnStreamFallbackCliffsZeroAllocs(t *testing.T) {
	queries := []string{
		`SELECT id, status FROM orders WHERE status != 'ok'`,
		`SELECT id, note FROM orders WHERE COALESCE(note, 'none') = 'none'`,
		`SELECT id, tenant FROM orders WHERE LOWER(tenant) = 'acme'`,
	}
	for _, sqlText := range queries {
		stmt, err := PrepareStatement(sqlText)
		if err != nil {
			t.Fatal(err)
		}
		p, err := stmt.q.compiled()
		if err != nil {
			t.Fatal(err)
		}
		var exec Exec
		if !exec.columns.prepare(p) {
			t.Fatalf("prepare failed for %q", sqlText)
		}
		var lq storeio.LeafQuery
		fn := func() {
			if !exec.columns.compileLeafQueryForStmt(stmt, p, nil, &lq) {
				panic("compileLeafQueryForStmt failed: " + sqlText)
			}
		}
		for range 10 {
			fn()
		}
		if allocs := alloctest.PerRun(50, fn); allocs != 0 {
			t.Fatalf("%q compileLeafQueryForStmt allocs = %.2f, want 0", sqlText, allocs)
		}
	}
}
