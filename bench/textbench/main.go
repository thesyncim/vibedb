// Command textbench benchmarks VibeDB document and columnar text workloads
// (point equality, range, LIKE, ORDER BY, GROUP BY, COUNT(DISTINCT), JOIN,
// filtered unbounded ORDER BY, bulk insert, and bulk update).
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"strings"
	"time"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type querySpec struct {
	name string
	sql  string
}

type benchResult struct {
	mode     string
	name     string
	medianMS float64
	allocsOp float64
	bytesOp  float64
	rows     int
	checksum int64
}

func main() {
	rows := flag.Int("rows", 200000, "number of rows to load per table")
	iters := flag.Int("iters", 5, "timed iterations per query")
	warmup := flag.Int("warmup", 2, "warmup iterations per query")
	mode := flag.String("mode", "both", "storage mode: both, document, columnar")
	profWorkload := flag.String("profile-workload", "", "optional workload name to profile allocations")
	memProfile := flag.String("memprofile", "", "optional path to write heap alloc profile")
	flag.Parse()

	if *rows < 100 {
		fmt.Fprintf(os.Stderr, "rows must be >= 100, got %d\n", *rows)
		os.Exit(2)
	}
	if *iters < 1 {
		*iters = 1
	}

	var modes []string
	switch *mode {
	case "both":
		modes = []string{"document", "columnar"}
	case "document", "columnar":
		modes = []string{*mode}
	default:
		fmt.Fprintf(os.Stderr, "unknown mode %q (want both, document, columnar)\n", *mode)
		os.Exit(2)
	}

	fmt.Printf("textbench: rows=%d iters=%d warmup=%d go=%s os=%s arch=%s gomaxprocs=%d\n",
		*rows, *iters, *warmup, runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.GOMAXPROCS(0))

	tmpDir, err := os.MkdirTemp("", "vibedb-textbench-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "mkdtemp: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	dimHosts := makeHosts()
	targetHost := dimHosts[7]
	targetSKU := "SKU-000042"
	targetURL := fmt.Sprintf("https://api.example.com/v2/items/%06d/detail?tab=overview", *rows/2)
	targetUUID := makeUUID(int64(*rows / 2))
	queries := []querySpec{
		{name: "url_eq_count", sql: fmt.Sprintf(`SELECT COUNT(*) FROM items WHERE url = '%s'`, targetURL)},
		{name: "url_eq_proj", sql: fmt.Sprintf(`SELECT id, url, sku FROM items WHERE url = '%s'`, targetURL)},
		{name: "host_eq_proj", sql: fmt.Sprintf(`SELECT id, host, sku FROM items WHERE host = '%s'`, targetHost)},
		{name: "sku_eq_limit", sql: fmt.Sprintf(`SELECT id, sku FROM items WHERE sku = '%s' LIMIT 20`, targetSKU)},
		{name: "uuid_eq_proj", sql: fmt.Sprintf(`SELECT id, uuid FROM items WHERE uuid = '%s'`, targetUUID)},
		{name: "host_gt_count", sql: `SELECT COUNT(*) FROM items WHERE host > 'svc-05.edge.example.net'`},
		{name: "url_like_prefix", sql: `SELECT COUNT(*) FROM items WHERE url LIKE 'https://api.example.com/v2/items/001%'`},
		{name: "url_like_contains", sql: `SELECT COUNT(*) FROM items WHERE url LIKE '%widget-42%'`},
		{name: "order_by_host_limit", sql: `SELECT id, host FROM items ORDER BY host LIMIT 50`},
		{name: "group_by_host", sql: `SELECT host, COUNT(*), SUM(amount) FROM items GROUP BY host`},
		{name: "count_distinct_sku", sql: `SELECT COUNT(DISTINCT sku) FROM items`},
		{name: "join_dim_host", sql: fmt.Sprintf(`SELECT COUNT(*) FROM items i JOIN dims d ON i.other_id = d.id WHERE d.host = '%s'`, dimHosts[3])},
		{name: "filtered_order_by_id", sql: fmt.Sprintf(`SELECT id, url, host FROM items WHERE host = '%s' ORDER BY id`, targetHost)},
		{name: "order_by_url_full", sql: `SELECT id, url FROM items ORDER BY url`},
		{name: "order_by_url_limit5", sql: `SELECT id, url FROM items ORDER BY url DESC LIMIT 5`},
		{name: "group_by_url", sql: `SELECT url, COUNT(*) FROM items GROUP BY url`},
		{name: "count_distinct_url", sql: `SELECT COUNT(DISTINCT url) FROM items`},
		{name: "minmax_url", sql: `SELECT MIN(url), MAX(url) FROM items`},
		{name: "text_join_sku", sql: `SELECT COUNT(*) FROM items i JOIN dims d ON i.host = d.host`},
	}

	var allResults []benchResult
	var sizeLines []string
	for _, m := range modes {
		res, sizes, err := runMode(filepath.Join(tmpDir, m+".vdb"), m, *rows, *iters, *warmup, dimHosts, queries, *profWorkload, *memProfile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "mode %s failed: %v\n", m, err)
			os.Exit(1)
		}
		allResults = append(allResults, res...)
		sizeLines = append(sizeLines, sizes...)
	}

	fmt.Println()
	for _, s := range sizeLines {
		fmt.Println(s)
	}
	fmt.Println()
	fmt.Printf("%-10s %-22s %12s %12s %14s %8s %14s\n",
		"MODE", "WORKLOAD", "MEDIAN_MS", "ALLOCS/OP", "BYTES/OP", "ROWS", "CHECKSUM")
	for _, r := range allResults {
		fmt.Printf("%-10s %-22s %12.3f %12.1f %14.0f %8d %14d\n",
			r.mode, r.name, r.medianMS, r.allocsOp, r.bytesOp, r.rows, r.checksum)
	}
}

func makeHosts() []string {
	hosts := make([]string, 64)
	prefixes := []string{"api", "svc", "web", "edge"}
	domains := []string{"prod.example.com", "edge.example.net", "internal.example.org", "cdn.example.io"}
	for i := range hosts {
		hosts[i] = fmt.Sprintf("%s-%02d.%s", prefixes[i%len(prefixes)], i, domains[(i/4)%len(domains)])
	}
	return hosts
}

func makeUUID(id int64) string {
	h := uint64(id)*0x9e3779b97f4a7c15 ^ 0x517cc1b727220a95
	l := uint64(id)*0xbf58476d1ce4e5b9 ^ 0x94d049bb133111eb
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		uint32(h>>32), uint16(h>>16), uint16(h), uint16(l>>48), l&0xffffffffffff)
}

func pathTotalBytes(path string) (int64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	var total int64
	if info.IsDir() {
		err = filepath.WalkDir(path, func(_ string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() {
				return nil
			}
			fi, fiErr := d.Info()
			if fiErr != nil {
				return fiErr
			}
			total += fi.Size()
			return nil
		})
		return total, err
	}
	dir := filepath.Dir(path)
	base := filepath.Base(path)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	for _, e := range entries {
		name := e.Name()
		if name != base && !strings.HasPrefix(name, base+".") && !strings.HasPrefix(name, base+"-") {
			continue
		}
		if e.IsDir() {
			sub, subErr := pathTotalBytes(filepath.Join(dir, name))
			if subErr != nil {
				return 0, subErr
			}
			total += sub
			continue
		}
		fi, fiErr := e.Info()
		if fiErr != nil {
			return 0, fiErr
		}
		total += fi.Size()
	}
	return total, nil
}

func formatSizeLine(mode, stage string, bytes int64) string {
	return fmt.Sprintf("SIZE_BYTES mode=%s stage=%s bytes=%d mb=%.2f", mode, stage, bytes, float64(bytes)/(1024*1024))
}

func runMode(path, mode string, rows, iters, warmup int, hosts []string, queries []querySpec, profWorkload, memProfile string) ([]benchResult, []string, error) {
	ctx := context.Background()
	db, err := sql.Open("vibedb", path)
	if err != nil {
		return nil, nil, err
	}

	using := ""
	if mode == "columnar" {
		using = " USING columnar"
	}
	if _, err := db.Exec(`CREATE TABLE dims (id BIGINT PRIMARY KEY, host TEXT, label TEXT)` + using); err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("create dims: %w", err)
	}
	if _, err := db.Exec(`CREATE TABLE items (id BIGINT PRIMARY KEY, url TEXT, host TEXT, sku TEXT, uuid TEXT, amount BIGINT, other_id BIGINT)` + using); err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("create items: %w", err)
	}

	var dimSB strings.Builder
	dimSB.WriteString(`INSERT INTO dims (id, host, label) VALUES `)
	for i, h := range hosts {
		if i > 0 {
			dimSB.WriteByte(',')
		}
		fmt.Fprintf(&dimSB, "(%d, '%s', 'dim-label-%02d')", i, h, i)
	}
	if _, err := db.Exec(dimSB.String()); err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("insert dims: %w", err)
	}

	rng := rand.New(rand.NewSource(42))
	insertStart := time.Now()
	const chunk = 512
	var sb strings.Builder
	for start := 1; start <= rows; start += chunk {
		end := min(start+chunk-1, rows)
		sb.Reset()
		sb.WriteString(`INSERT INTO items (id, url, host, sku, uuid, amount, other_id) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				sb.WriteByte(',')
			}
			var urlSQL, hostSQL, skuSQL, uuidSQL string
			if id%29 == 0 {
				urlSQL = "NULL"
			} else if id == rows/2 {
				urlSQL = fmt.Sprintf(`'https://api.example.com/v2/items/%06d/detail?tab=overview'`, id)
			} else if id%11 == 0 {
				urlSQL = fmt.Sprintf(`'https://cdn.example.net/assets/widget-%d/img.webp'`, id%200)
			} else {
				urlSQL = fmt.Sprintf(`'https://api.example.com/v2/items/%06d/detail?tab=overview'`, id)
			}
			if id%23 == 0 {
				hostSQL = "NULL"
			} else {
				hostSQL = fmt.Sprintf(`'%s'`, hosts[rng.Intn(len(hosts))])
			}
			if id%19 == 0 {
				skuSQL = "NULL"
			} else {
				skuSQL = fmt.Sprintf(`'SKU-%06d'`, id%2500)
			}
			u := makeUUID(int64(id))
			if id%97 == 0 {
				u = strings.ToUpper(u)
			}
			uuidSQL = `'` + u + `'`
			amount := int64(id%1000) * 10
			otherID := int64(id % len(hosts))
			fmt.Fprintf(&sb, "(%d,%s,%s,%s,%s,%d,%d)", id, urlSQL, hostSQL, skuSQL, uuidSQL, amount, otherID)
		}
		if _, err := db.Exec(sb.String()); err != nil {
			_ = db.Close()
			return nil, nil, fmt.Errorf("insert chunk %d..%d: %w", start, end, err)
		}
	}
	insertDur := time.Since(insertStart)
	if err := db.Close(); err != nil {
		return nil, nil, fmt.Errorf("close after load: %w", err)
	}
	ingestBytes, err := pathTotalBytes(path)
	if err != nil {
		return nil, nil, fmt.Errorf("stat after ingest: %w", err)
	}
	sizes := []string{formatSizeLine(mode, "after_ingest", ingestBytes)}

	var results []benchResult
	results = append(results, benchResult{
		mode:     mode,
		name:     "bulk_insert",
		medianMS: float64(insertDur.Microseconds()) / 1000.0,
		rows:     rows,
	})

	rt, err := sqldriver.Open(path)
	if err != nil {
		return nil, nil, err
	}
	rtClosed := false
	defer func() {
		if !rtClosed {
			_ = rt.Close()
		}
	}()
	sess, err := rt.NewSession(ctx)
	if err != nil {
		return nil, nil, err
	}
	sessClosed := false
	defer func() {
		if !sessClosed {
			_ = sess.Close()
		}
	}()

	var cursor sqldriver.Cursor
	for _, q := range queries {
		ps, err := sess.Prepare(ctx, q.sql)
		if err != nil {
			return nil, nil, fmt.Errorf("prepare %s: %w", q.name, err)
		}
		for range warmup {
			if _, _, err := drainPrepared(ctx, ps, &cursor); err != nil {
				_ = ps.Close()
				return nil, nil, fmt.Errorf("warmup %s: %w", q.name, err)
			}
		}
		profiling := profWorkload != "" && q.name == profWorkload && memProfile != ""
		oldRate := runtime.MemProfileRate
		if profiling {
			runtime.MemProfileRate = 1
		}
		runtime.GC()
		var msBefore, msAfter runtime.MemStats
		samples := make([]float64, 0, iters)
		var outRows int
		var sumCheck int64
		runtime.ReadMemStats(&msBefore)
		for range iters {
			t0 := time.Now()
			rc, cs, err := drainPrepared(ctx, ps, &cursor)
			if err != nil {
				if profiling {
					runtime.MemProfileRate = oldRate
				}
				_ = ps.Close()
				return nil, nil, fmt.Errorf("exec %s: %w", q.name, err)
			}
			samples = append(samples, float64(time.Since(t0).Nanoseconds())/1e6)
			outRows = rc
			sumCheck = cs
		}
		runtime.ReadMemStats(&msAfter)
		if profiling {
			runtime.GC()
			if f, err := os.Create(memProfile); err == nil {
				_ = pprof.WriteHeapProfile(f)
				_ = f.Close()
			}
			runtime.MemProfileRate = oldRate
		}
		_ = ps.Close()
		slices.Sort(samples)
		med := samples[len(samples)/2]
		allocs := float64(msAfter.Mallocs-msBefore.Mallocs) / float64(iters)
		bytesAlloc := float64(msAfter.TotalAlloc-msBefore.TotalAlloc) / float64(iters)
		results = append(results, benchResult{
			mode:     mode,
			name:     q.name,
			medianMS: med,
			allocsOp: allocs,
			bytesOp:  bytesAlloc,
			rows:     outRows,
			checksum: sumCheck,
		})
	}

	updStart := time.Now()
	var updRows int
	const updIDWindow = 500000
	if rows <= updIDWindow {
		res, err := sess.Exec(ctx, `UPDATE items SET host = 'updated.prod.example.com' WHERE sku = 'SKU-000042'`)
		if err != nil {
			return nil, nil, fmt.Errorf("bulk_update: %w", err)
		}
		updRows = int(res.RowsAffected)
	} else {
		for lo := 1; lo <= rows; lo += updIDWindow {
			hi := min(lo+updIDWindow-1, rows)
			q := fmt.Sprintf(`UPDATE items SET host = 'updated.prod.example.com' WHERE sku = 'SKU-000042' AND id >= %d AND id <= %d`, lo, hi)
			res, err := sess.Exec(ctx, q)
			if err != nil {
				return nil, nil, fmt.Errorf("bulk_update [%d..%d]: %w", lo, hi, err)
			}
			updRows += int(res.RowsAffected)
		}
	}
	updDur := time.Since(updStart)
	results = append(results, benchResult{
		mode:     mode,
		name:     "bulk_update",
		medianMS: float64(updDur.Microseconds()) / 1000.0,
		rows:     updRows,
	})

	sessClosed = true
	if err := sess.Close(); err != nil {
		return nil, nil, fmt.Errorf("close session after update: %w", err)
	}
	rtClosed = true
	if err := rt.Close(); err != nil {
		return nil, nil, fmt.Errorf("close runtime after update: %w", err)
	}
	updBytes, err := pathTotalBytes(path)
	if err != nil {
		return nil, nil, fmt.Errorf("stat after update: %w", err)
	}
	sizes = append(sizes, formatSizeLine(mode, "after_update", updBytes))

	return results, sizes, nil
}

func drainPrepared(ctx context.Context, ps *sqldriver.Prepared, rs *sqldriver.Cursor) (int, int64, error) {
	if err := ps.QueryInto(ctx, nil, rs); err != nil {
		return 0, 0, err
	}
	defer func() { _ = rs.Close() }()
	nCols := len(rs.Columns())
	rowCount := 0
	var check int64
	for rs.Next() {
		rowCount++
		check += int64(rowCount)
		for ci := range nCols {
			cell := rs.Cell(ci)
			if cell.IsNull() {
				continue
			}
			if iv, ok := cell.Int64(); ok {
				check ^= iv*31 + int64(ci+1)
			} else if fv, ok := cell.Float64(); ok {
				check ^= int64(fv)*31 + int64(ci+1)
			} else if tb, ok := cell.TextBytes(); ok {
				check ^= int64(len(tb))*131 + int64(ci+1)
			}
		}
	}
	return rowCount, check, nil
}
