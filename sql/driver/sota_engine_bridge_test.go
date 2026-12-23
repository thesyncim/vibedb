package driver

import (
	stdsql "database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

func bridgeTestSchema() storeio.VPK1Schema {
	return storeio.VPK1Schema{
		Cols: []storeio.VPK1ColSchema{
			{Name: "id", Kind: storeio.VPK1Int64},
			{Name: "region", Kind: storeio.VPK1Int64},
			{Name: "amount", Kind: storeio.VPK1Int64},
			{Name: "score", Kind: storeio.VPK1Float64},
			{Name: "active", Kind: storeio.VPK1Bool},
			{Name: "status", Kind: storeio.VPK1String},
		},
	}
}

var bridgeStatuses = [][]byte{[]byte("ok"), []byte("pending"), []byte("retry"), []byte("done")}

func fillBridgeRow(r *durable.SOTARow, pk int64) {
	r.Reset()
	r.SetInt64(0, pk)
	r.SetInt64(1, pk%16)
	r.SetInt64(2, (pk*37)%10000)
	r.SetFloat64(3, float64(pk%1000)*0.25)
	r.SetBool(4, pk%2 == 0)
	r.SetString(5, bridgeStatuses[int(pk&3)])
}

func sotaBridgeDirBytes(dir string) int64 {
	var total int64
	_ = filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	return total
}

func TestSOTAEngineSQLBridgeCRUDCheckpointAndCrashReopen(t *testing.T) {
	dir := t.TempDir()
	opts := SOTAEngineSQLOptions{
		Dir:         dir,
		TableName:   "orders",
		Schema:      bridgeTestSchema(),
		SyncMode:    durable.SOTASyncBuffered,
		MaxLeafRows: 500,
	}

	db, br, err := OpenSOTAEngineSQL(opts)
	if err != nil {
		t.Fatalf("OpenSOTAEngineSQL: %v", err)
	}

	// 1. Live SQL INSERT (single + multi-row batch + NULL).
	if _, err := db.Exec(`INSERT INTO orders (id, region, amount, score, active, status) VALUES ($1, $2, $3, $4, $5, $6)`,
		int64(1), int64(3), int64(100), float64(1.5), true, "ok"); err != nil {
		t.Fatalf("INSERT 1: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO orders (id, region, amount, score, active, status) VALUES (2, 4, 200, 2.5, false, 'pending'), (3, 5, 300, 3.5, true, NULL)`); err != nil {
		t.Fatalf("INSERT batch: %v", err)
	}
	for pk := int64(4); pk <= 1200; pk++ {
		if _, err := db.Exec(`INSERT INTO orders (id, region, amount, score, active, status) VALUES ($1, $2, $3, $4, $5, $6)`,
			pk, pk%16, (pk*37)%10000, float64(pk%100)*0.5, pk%2 == 0, string(bridgeStatuses[int(pk&3)])); err != nil {
			t.Fatalf("INSERT %d: %v", pk, err)
		}
	}

	// 2. Live SQL UPDATE + DELETE.
	res, err := db.Exec(`UPDATE orders SET amount = $1, status = $2 WHERE id = $3`, int64(99999), "updated", int64(2))
	if err != nil {
		t.Fatalf("UPDATE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("UPDATE rows affected=%d, want 1", n)
	}
	res, err = db.Exec(`DELETE FROM orders WHERE id = $1`, int64(1))
	if err != nil {
		t.Fatalf("DELETE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("DELETE rows affected=%d, want 1", n)
	}

	// 3. Live SQL PK SELECT (deleted row -> ErrNoRows; updated row keeps untouched cols; NULL string).
	var id, reg, amt int64
	var score float64
	var active bool
	var status stdsql.NullString
	if err := db.QueryRow(`SELECT id, region, amount, score, active, status FROM orders WHERE id = $1`, int64(1)).
		Scan(&id, &reg, &amt, &score, &active, &status); err != stdsql.ErrNoRows {
		t.Fatalf("deleted PK expected ErrNoRows, got %v", err)
	}
	if err := db.QueryRow(`SELECT id, region, amount, score, active, status FROM orders WHERE id = $1`, int64(2)).
		Scan(&id, &reg, &amt, &score, &active, &status); err != nil {
		t.Fatalf("PK SELECT 2: %v", err)
	}
	if id != 2 || reg != 4 || amt != 99999 || score != 2.5 || active != false || !status.Valid || status.String != "updated" {
		t.Fatalf("PK 2 unexpected values: (%d,%d,%d,%g,%v,%+v)", id, reg, amt, score, active, status)
	}
	if err := db.QueryRow(`SELECT status FROM orders WHERE id = $1`, int64(3)).Scan(&status); err != nil {
		t.Fatalf("PK SELECT 3: %v", err)
	}
	if status.Valid {
		t.Fatalf("PK 3 status expected NULL, got %q", status.String)
	}

	// 4. Live SQL CHECKPOINT.
	if _, err := db.Exec(`CHECKPOINT`); err != nil {
		t.Fatalf("CHECKPOINT: %v", err)
	}
	if st := br.Stats(); st.ColdLeaves < 2 || st.WALBytes != 0 {
		t.Fatalf("post-checkpoint unexpected stats: %+v", st)
	}

	// 5. Post-checkpoint writes without checkpoint (tests crash-recovery WAL replay).
	if _, err := db.Exec(`INSERT INTO orders (id, region, amount, score, active, status) VALUES ($1, $2, $3, $4, $5, $6)`,
		int64(2000), int64(4), int64(5000), float64(9.0), true, "after-ckpt"); err != nil {
		t.Fatalf("post-ckpt INSERT: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM orders WHERE id = $1`, int64(3)); err != nil {
		t.Fatalf("post-ckpt DELETE: %v", err)
	}
	if _, err := db.Exec(`FLUSH`); err != nil {
		t.Fatalf("FLUSH: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate torn trailing WAL frame after crash.
	walPath := filepath.Join(dir, "wal.vjw2")
	f, err := os.OpenFile(walPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{'V', 'J', 'W', '2', 1, 1, 0, 0, 0x05}); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	// 6. Crash-recovery reopen via OpenSOTAEngineSQL.
	db2, br2, err := OpenSOTAEngineSQL(opts)
	if err != nil {
		t.Fatalf("reopen OpenSOTAEngineSQL: %v", err)
	}
	defer func() { _ = db2.Close() }()

	if err := db2.QueryRow(`SELECT id, region, amount, status FROM orders WHERE id = $1`, int64(2000)).
		Scan(&id, &reg, &amt, &status); err != nil || amt != 5000 || status.String != "after-ckpt" {
		t.Fatalf("replayed row 2000 mismatch: err=%v amt=%d status=%+v", err, amt, status)
	}
	if err := db2.QueryRow(`SELECT id FROM orders WHERE id = $1`, int64(3)).Scan(&id); err != stdsql.ErrNoRows {
		t.Fatalf("replayed delete 3 expected ErrNoRows, got %v", err)
	}

	// 7. Range SELECT (PK and non-PK).
	rows, err := db2.Query(`SELECT id, amount FROM orders WHERE id BETWEEN $1 AND $2 LIMIT 5`, int64(2), int64(10))
	if err != nil {
		t.Fatalf("PK range SELECT: %v", err)
	}
	var gotIDs []int64
	for rows.Next() {
		var rid, ramt int64
		if err := rows.Scan(&rid, &ramt); err != nil {
			t.Fatal(err)
		}
		gotIDs = append(gotIDs, rid)
	}
	_ = rows.Close()
	if len(gotIDs) != 5 || gotIDs[0] != 2 || gotIDs[4] != 7 { // id=3 was deleted
		t.Fatalf("PK range SELECT got IDs=%v, want [2 4 5 6 7]", gotIDs)
	}

	// 8. SUM/COUNT filter scan parity against ground truth.
	var gotCnt, gotSum int64
	if err := db2.QueryRow(`SELECT COUNT(*), SUM(amount) FROM orders WHERE region BETWEEN $1 AND $2`, int64(2), int64(6)).
		Scan(&gotCnt, &gotSum); err != nil {
		t.Fatalf("FilterSum SELECT: %v", err)
	}
	var wantCnt, wantSum int64
	for pk := int64(2); pk <= 1200; pk++ {
		if pk == 3 {
			continue
		}
		r := pk % 16
		a := (pk * 37) % 10000
		if pk == 2 {
			r, a = 4, 99999
		}
		if r >= 2 && r <= 6 {
			wantCnt++
			wantSum += a
		}
	}
	// Plus row 2000 (region=4, amount=5000).
	wantCnt++
	wantSum += 5000
	if gotCnt != wantCnt || gotSum != wantSum {
		t.Fatalf("FilterSum mismatch: got=(%d,%d) want=(%d,%d)", gotCnt, gotSum, wantCnt, wantSum)
	}

	// Empty range returns COUNT=0, SUM=NULL.
	var emptySum stdsql.NullInt64
	if err := db2.QueryRow(`SELECT COUNT(*), SUM(amount) FROM orders WHERE region BETWEEN 99 AND 100`).Scan(&gotCnt, &emptySum); err != nil {
		t.Fatalf("empty FilterSum: %v", err)
	}
	if gotCnt != 0 || emptySum.Valid {
		t.Fatalf("empty FilterSum got (%d,%+v), want (0,NULL)", gotCnt, emptySum)
	}

	// 9. Strict 0.00 allocs/run warm on typed bridge reads/scans (after checkpoint).
	if _, err := db2.Exec(`CHECKPOINT`); err != nil {
		t.Fatal(err)
	}
	var rowScratch durable.SOTARow
	rowScratch.StrBuf = make([]byte, 0, 64)
	dstPKs := make([]int64, 0, 128)
	_, _ = br2.GetInt64(500, 2)
	_ = br2.GetRowInto(500, &rowScratch)
	_, _ = br2.FilterSumInt64(1, 2, 6, 2)
	dstPKs = br2.RangeScanInt64(0, 100, 150, dstPKs[:0])
	_ = br2.RangeScanRowsInto(0, 100, 150, 0, func(*durable.SOTARow) bool { return true }, &rowScratch)

	if a := testing.AllocsPerRun(200, func() {
		if _, ok := br2.GetInt64(500, 2); !ok {
			panic("missing")
		}
	}); a != 0 {
		t.Errorf("GetInt64 allocated %.2f allocs/run, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		if !br2.GetRowInto(500, &rowScratch) {
			panic("missing")
		}
	}); a != 0 {
		t.Errorf("GetRowInto allocated %.2f allocs/run, want 0", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		c, _ := br2.FilterSumInt64(1, 2, 6, 2)
		if c == 0 {
			panic("empty")
		}
	}); a != 0 {
		t.Errorf("FilterSumInt64 allocated %.2f allocs/run, want 0", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		dstPKs = br2.RangeScanInt64(0, 100, 150, dstPKs[:0])
		if len(dstPKs) == 0 {
			panic("empty")
		}
	}); a != 0 {
		t.Errorf("RangeScanInt64 allocated %.2f allocs/run, want 0", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		if n := br2.RangeScanRowsInto(0, 100, 150, 0, func(*durable.SOTARow) bool { return true }, &rowScratch); n == 0 {
			panic("empty")
		}
	}); a != 0 {
		t.Errorf("RangeScanRowsInto allocated %.2f allocs/run, want 0", a)
	}
}

func TestSOTAEngineSQLBridgeDiskFootprintComparison(t *testing.T) {
	const rows = 5_000
	sotaDir := t.TempDir()
	stdDir := t.TempDir()

	sotaDB, br, err := OpenSOTAEngineSQL(SOTAEngineSQLOptions{
		Dir:       sotaDir,
		TableName: "orders",
		Schema:    bridgeTestSchema(),
		SyncMode:  durable.SOTASyncBuffered,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sotaDB.Close() }()

	stdDB, err := stdsql.Open("vibedb", filepath.Join(stdDir, "orders.vibedb"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stdDB.Close() }()
	if _, err := stdDB.Exec(`CREATE TABLE orders (id INT PRIMARY KEY, region INT NOT NULL, amount INT NOT NULL, score DOUBLE PRECISION NOT NULL, active BOOLEAN NOT NULL, status TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}

	var r durable.SOTARow
	for pk := int64(1); pk <= rows; pk++ {
		fillBridgeRow(&r, pk)
		if _, err := br.Insert(&r); err != nil {
			t.Fatal(err)
		}
	}
	if err := br.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	const batch = 250
	for start := int64(1); start <= rows; start += batch {
		end := min(start+batch-1, int64(rows))
		q := "INSERT INTO orders (id, region, amount, score, active, status) VALUES "
		for pk := start; pk <= end; pk++ {
			if pk > start {
				q += ","
			}
			q += fmt.Sprintf("(%d,%d,%d,%.2f,%v,'%s')", pk, pk%16, (pk*37)%10000, float64(pk%1000)*0.25, pk%2 == 0, string(bridgeStatuses[int(pk&3)]))
		}
		if _, err := stdDB.Exec(q); err != nil {
			t.Fatal(err)
		}
	}

	sotaBytes := sotaBridgeDirBytes(sotaDir)
	stdBytes := sotaBridgeDirBytes(stdDir)
	t.Logf("Disk footprint (%d rows): SOTAEngineBridge=%.2f B/row (%d B) vs standard durable vibedb=%.2f B/row (%d B) (%.1fx smaller)",
		rows, float64(sotaBytes)/rows, sotaBytes, float64(stdBytes)/rows, stdBytes, float64(stdBytes)/float64(sotaBytes))
}

func BenchmarkSOTAEngineBridge_VsStandardDurable(b *testing.B) {
	const seedRows = 16_384
	schema := bridgeTestSchema()

	b.Run("buffered_write_sota_bridge", func(b *testing.B) {
		dir := b.TempDir()
		db, br, err := OpenSOTAEngineSQL(SOTAEngineSQLOptions{Dir: dir, TableName: "orders", Schema: schema, SyncMode: durable.SOTASyncBuffered})
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		var r durable.SOTARow
		fillBridgeRow(&r, 1)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			r.Ints[0] = int64(i + 1)
			if _, err := br.Insert(&r); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		if sec := b.Elapsed().Seconds(); sec > 0 {
			b.ReportMetric(float64(b.N)/sec, "ops/s")
		}
	})

	b.Run("write_std_durable_sql", func(b *testing.B) {
		dir := b.TempDir()
		db, err := stdsql.Open("vibedb", filepath.Join(dir, "orders.vibedb"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		if _, err := db.Exec(`CREATE TABLE orders (id INT PRIMARY KEY, region INT NOT NULL, amount INT NOT NULL, score DOUBLE PRECISION NOT NULL, active BOOLEAN NOT NULL, status TEXT NOT NULL)`); err != nil {
			b.Fatal(err)
		}
		stmt, err := db.Prepare(`INSERT INTO orders (id, region, amount, score, active, status) VALUES ($1,$2,$3,$4,$5,$6)`)
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = stmt.Close() }()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			pk := int64(i + 1)
			if _, err := stmt.Exec(pk, pk%16, (pk*37)%10000, float64(pk%1000)*0.25, pk%2 == 0, "ok"); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		if sec := b.Elapsed().Seconds(); sec > 0 {
			b.ReportMetric(float64(b.N)/sec, "ops/s")
		}
	})

	b.Run("strict_fsync_64w_sota_bridge", func(b *testing.B) {
		dir := b.TempDir()
		db, br, err := OpenSOTAEngineSQL(SOTAEngineSQLOptions{Dir: dir, TableName: "orders", Schema: schema, SyncMode: durable.SOTASyncStrict})
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		const writers = 64
		var counter atomic.Int64
		perG := max(1, b.N/writers)
		total := writers * perG
		b.ReportAllocs()
		b.ResetTimer()
		var wg sync.WaitGroup
		for range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var r durable.SOTARow
				for range perG {
					pk := counter.Add(1)
					fillBridgeRow(&r, pk)
					if _, err := br.Insert(&r); err != nil {
						panic(err)
					}
				}
			}()
		}
		wg.Wait()
		b.StopTimer()
		if sec := b.Elapsed().Seconds(); sec > 0 {
			b.ReportMetric(float64(total)/sec, "tps")
		}
	})

	// Prepare seeded databases for read/scan comparisons.
	sotaDir := b.TempDir()
	sotaDB, br, err := OpenSOTAEngineSQL(SOTAEngineSQLOptions{Dir: sotaDir, TableName: "orders", Schema: schema, SyncMode: durable.SOTASyncBuffered})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = sotaDB.Close() }()
	var r durable.SOTARow
	for pk := int64(1); pk <= seedRows; pk++ {
		fillBridgeRow(&r, pk)
		if _, err := br.Insert(&r); err != nil {
			b.Fatal(err)
		}
	}
	if err := br.Checkpoint(); err != nil {
		b.Fatal(err)
	}

	stdDir := b.TempDir()
	stdDB, err := stdsql.Open("vibedb", filepath.Join(stdDir, "orders.vibedb"))
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = stdDB.Close() }()
	if _, err := stdDB.Exec(`CREATE TABLE orders (id INT PRIMARY KEY, region INT NOT NULL, amount INT NOT NULL, score DOUBLE PRECISION NOT NULL, active BOOLEAN NOT NULL, status TEXT NOT NULL)`); err != nil {
		b.Fatal(err)
	}
	for start := int64(1); start <= seedRows; start += 250 {
		end := min(start+249, int64(seedRows))
		q := "INSERT INTO orders (id, region, amount, score, active, status) VALUES "
		for pk := start; pk <= end; pk++ {
			if pk > start {
				q += ","
			}
			q += fmt.Sprintf("(%d,%d,%d,%.2f,%v,'%s')", pk, pk%16, (pk*37)%10000, float64(pk%1000)*0.25, pk%2 == 0, string(bridgeStatuses[int(pk&3)]))
		}
		if _, err := stdDB.Exec(q); err != nil {
			b.Fatal(err)
		}
	}

	b.Run("pk_read_sota_bridge", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for i := 0; i < b.N; i++ {
			v, _ := br.GetInt64(int64((i&(seedRows-1))+1), 2)
			sink += v
		}
		if sink == -1 {
			b.Fatal("impossible")
		}
	})

	b.Run("pk_read_std_durable_sql", func(b *testing.B) {
		stmt, err := stdDB.Prepare(`SELECT amount FROM orders WHERE id = $1`)
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = stmt.Close() }()
		b.ReportAllocs()
		var amt int64
		for i := 0; i < b.N; i++ {
			if err := stmt.QueryRow(int64((i & (seedRows - 1)) + 1)).Scan(&amt); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("filter_sum_sota_bridge", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for i := 0; i < b.N; i++ {
			c, s := br.FilterSumInt64(1, 2, 6, 2)
			sink += c + s
		}
		b.StopTimer()
		if sink == -1 {
			b.Fatal("impossible")
		}
		if sec := b.Elapsed().Seconds(); sec > 0 {
			b.ReportMetric(float64(b.N)*float64(seedRows)/sec/1e9, "Grows/s")
		}
	})

	b.Run("filter_sum_std_durable_sql", func(b *testing.B) {
		stmt, err := stdDB.Prepare(`SELECT COUNT(*), SUM(amount) FROM orders WHERE region BETWEEN 2 AND 6`)
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = stmt.Close() }()
		b.ReportAllocs()
		var cnt, sum int64
		for i := 0; i < b.N; i++ {
			if err := stmt.QueryRow().Scan(&cnt, &sum); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		if sec := b.Elapsed().Seconds(); sec > 0 {
			b.ReportMetric(float64(b.N)*float64(seedRows)/sec/1e9, "Grows/s")
		}
	})
}
