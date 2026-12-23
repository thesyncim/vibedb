package pgcompare

import (
	"fmt"
	"strings"
	"time"
)

// Config controls dataset size and timed iteration counts for RunComparison.
type Config struct {
	Items     int
	Groups    int
	Orders    int
	OLTPIters int
	OLAPIters int
	FTSIters  int
	WriteOps  int
}

// DefaultConfig returns a balanced live benchmark configuration that runs
// cleanly in ~15-30 seconds on local developer hardware.
func DefaultConfig() Config {
	return Config{
		Items:     10_000,
		Groups:    200,
		Orders:    20_000,
		OLTPIters: 500,
		OLAPIters: 30,
		FTSIters:  50,
		WriteOps:  100,
	}
}

// Metric holds one benchmark measurement.
type Metric struct {
	Name   string
	Unit   string // "us/op", "ops/s", "KiB", "MiB"
	Value  float64
	Rows   int64
	Higher bool // true when larger values are better (throughput)
}

// EngineReport holds all measurements collected from one engine run.
type EngineReport struct {
	Engine    string
	Metrics   []Metric
	DataDirKB int64
	PeakRSSKB int64
	LoadNote  string
}

var ftsDocs = []string{
	"distributed consensus raft linearizable transaction log replication quorum leader",
	"columnar compression bitpacking simd neon avx2 zero allocation cache line",
	"hybrid vector search rabitq quantization bm25 roaring bitmap filter topk",
	"postgres wire protocol prepared statement streaming cursor execution batch",
	"secondary index postings delta encoding prefix dictionary lookup btree",
	"full text ranking inverted list block max wand topk fusion scoring",
	"sparse lexical retrieval learned weights inverted posting list query",
	"memory pool slab allocator pointer free garbage collection pause latency",
}

// SeedAndBenchmark populates the schema on a connected engine, executes all
// OLTP, OLAP, and FTS workloads, and returns the collected metrics.
func SeedAndBenchmark(engine string, c *PGClient, cfg Config) ([]Metric, error) {
	if err := createSchema(c); err != nil {
		return nil, fmt.Errorf("%s schema: %w", engine, err)
	}
	if err := seedData(c, cfg); err != nil {
		return nil, fmt.Errorf("%s seed: %w", engine, err)
	}
	if _, err := c.ExecSimple("ANALYZE"); err != nil {
		return nil, fmt.Errorf("%s ANALYZE: %w", engine, err)
	}

	var metrics []Metric
	addLat := func(name string, iters int, fn func(i int) (int64, error)) error {
		// Warmup.
		rows, err := fn(0)
		if err != nil {
			return fmt.Errorf("%s %s warmup: %w", engine, name, err)
		}
		start := time.Now()
		for i := range iters {
			r, err := fn(i)
			if err != nil {
				return fmt.Errorf("%s %s iter %d: %w", engine, name, i, err)
			}
			rows = r
		}
		us := float64(time.Since(start).Microseconds()) / float64(iters)
		metrics = append(metrics, Metric{Name: name, Unit: "us/op", Value: us, Rows: rows})
		return nil
	}
	addRate := func(name string, ops int, fn func(i int) error) error {
		start := time.Now()
		for i := range ops {
			if err := fn(i); err != nil {
				return fmt.Errorf("%s %s op %d: %w", engine, name, i, err)
			}
		}
		sec := time.Since(start).Seconds()
		rate := float64(ops) / sec
		metrics = append(metrics, Metric{Name: name, Unit: "ops/s", Value: rate, Rows: int64(ops), Higher: true})
		return nil
	}

	// Prepare OLTP statements.
	if err := c.Prepare("pt_sel", "SELECT id, grp, val, body FROM items WHERE id = $1"); err != nil {
		return nil, fmt.Errorf("%s prepare pt_sel: %w", engine, err)
	}
	if err := c.Prepare("rng_sel", "SELECT id, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id"); err != nil {
		return nil, fmt.Errorf("%s prepare rng_sel: %w", engine, err)
	}
	if err := c.Prepare("upd_one", "UPDATE items SET val = val + 1 WHERE id = $1"); err != nil {
		return nil, fmt.Errorf("%s prepare upd_one: %w", engine, err)
	}

	// OLTP workloads.
	if err := addLat("OLTP: Point SELECT (id=$1)", cfg.OLTPIters, func(i int) (int64, error) {
		return c.QueryPreparedInt("pt_sel", int64(i%cfg.Items)+1)
	}); err != nil {
		return nil, err
	}
	if err := addLat("OLTP: Range BETWEEN (64 rows)", cfg.OLTPIters, func(i int) (int64, error) {
		lo := int64(i%(cfg.Items-64)) + 1
		hi := lo + 63
		var b1, b2 [24]byte
		return c.QueryPreparedBytes("rng_sel", appendInt(b1[:0], lo), appendInt(b2[:0], hi))
	}); err != nil {
		return nil, err
	}
	if err := addLat("OLTP: SELECT COUNT(*)", cfg.OLAPIters, func(int) (int64, error) {
		return c.QuerySimpleCount("SELECT COUNT(*) FROM items")
	}); err != nil {
		return nil, err
	}
	if cfg.WriteOps > 0 {
		baseID := int64(cfg.Items + 1)
		if err := addRate("OLTP: Durable INSERT (autocommit)", cfg.WriteOps, func(i int) error {
			id := baseID + int64(i)
			doc := ftsDocs[i%len(ftsDocs)]
			q := fmt.Sprintf("INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, '%s')",
				id, (i%cfg.Groups)+1, i*7, doc)
			_, err := c.ExecSimple(q)
			return err
		}); err != nil {
			return nil, err
		}
		if err := addRate("OLTP: Durable UPDATE (autocommit)", cfg.WriteOps, func(i int) error {
			_, err := c.QueryPreparedInt("upd_one", int64(i%cfg.Items)+1)
			return err
		}); err != nil {
			return nil, err
		}
	}

	// OLAP workloads.
	if err := addLat("OLAP: SUM/AVG/GROUP BY grp", cfg.OLAPIters, func(int) (int64, error) {
		return c.ExecSimple("SELECT grp, SUM(val), AVG(val) FROM items GROUP BY grp ORDER BY grp")
	}); err != nil {
		return nil, err
	}
	if err := addLat("OLAP: 3-Way JOIN (items/categories/orders)", cfg.OLAPIters, func(int) (int64, error) {
		return c.ExecSimple("SELECT c.region, SUM(o.qty) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.grp = c.id GROUP BY c.region ORDER BY c.region")
	}); err != nil {
		return nil, err
	}
	if err := addLat("OLAP: Correlated Scalar Agg Subquery", cfg.OLAPIters, func(int) (int64, error) {
		return c.ExecSimple("SELECT c.id, (SELECT SUM(i.val) FROM items i WHERE i.grp = c.id) AS total FROM categories c ORDER BY c.id")
	}); err != nil {
		return nil, err
	}
	if err := addLat("OLAP: ORDER BY val DESC LIMIT 20", cfg.OLAPIters, func(int) (int64, error) {
		return c.ExecSimple("SELECT id, grp, val FROM items ORDER BY val DESC LIMIT 20")
	}); err != nil {
		return nil, err
	}

	// FTS workload.
	if err := addLat("FTS: consensus & raft (GIN/BP128)", cfg.FTSIters, func(int) (int64, error) {
		return c.QuerySimpleCount("SELECT COUNT(*) FROM items WHERE tsv @@ to_tsquery('english', 'consensus & raft')")
	}); err != nil {
		return nil, err
	}
	return metrics, nil
}

// QuerySimpleCount runs a single-row COUNT(*) query and returns the parsed int64.
func (c *PGClient) QuerySimpleCount(sql string) (int64, error) {
	rows, first, err := c.QuerySimpleFirstRow(sql)
	if err != nil {
		return 0, err
	}
	if rows != 1 || len(first) == 0 {
		return rows, nil
	}
	var n int64
	_, err = fmt.Sscanf(first[0], "%d", &n)
	if err != nil {
		return rows, nil
	}
	return n, nil
}

func appendInt(dst []byte, v int64) []byte {
	if v == 0 {
		return append(dst, '0')
	}
	var tmp [20]byte
	i := len(tmp)
	for v > 0 {
		i--
		tmp[i] = byte('0' + v%10)
		v /= 10
	}
	return append(dst, tmp[i:]...)
}

func createSchema(c *PGClient) error {
	ddl := []string{
		`CREATE TABLE categories (id INT PRIMARY KEY, name TEXT NOT NULL, region INT NOT NULL)`,
		`CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL, tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED)`,
		`CREATE INDEX items_grp_idx ON items (grp)`,
		`CREATE INDEX items_tsv_gin ON items USING gin (tsv)`,
		`CREATE TABLE orders (id INT PRIMARY KEY, item_id INT NOT NULL, qty INT NOT NULL, status TEXT NOT NULL)`,
	}
	for _, q := range ddl {
		if _, err := c.ExecSimple(q); err != nil {
			return fmt.Errorf("DDL %q: %w", q, err)
		}
	}
	return nil
}

func seedData(c *PGClient, cfg Config) error {
	const batch = 500
	var sb strings.Builder

	// categories
	if _, err := c.ExecSimple("BEGIN"); err != nil {
		return err
	}
	sb.Reset()
	sb.WriteString("INSERT INTO categories (id, name, region) VALUES ")
	for g := 1; g <= cfg.Groups; g++ {
		if g > 1 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "(%d,'group_%d',%d)", g, g, g%8)
	}
	if _, err := c.ExecSimple(sb.String()); err != nil {
		return err
	}
	if _, err := c.ExecSimple("COMMIT"); err != nil {
		return err
	}

	// items
	for start := 1; start <= cfg.Items; start += batch {
		end := start + batch - 1
		if end > cfg.Items {
			end = cfg.Items
		}
		if _, err := c.ExecSimple("BEGIN"); err != nil {
			return err
		}
		sb.Reset()
		sb.WriteString("INSERT INTO items (id, grp, val, body) VALUES ")
		for id := start; id <= end; id++ {
			if id > start {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d,%d,%d,'%s doc%d')",
				id, (id%cfg.Groups)+1, (id*37)%100000, ftsDocs[id%len(ftsDocs)], id%53)
		}
		if _, err := c.ExecSimple(sb.String()); err != nil {
			return err
		}
		if _, err := c.ExecSimple("COMMIT"); err != nil {
			return err
		}
	}

	// orders
	for start := 1; start <= cfg.Orders; start += batch {
		end := start + batch - 1
		if end > cfg.Orders {
			end = cfg.Orders
		}
		if _, err := c.ExecSimple("BEGIN"); err != nil {
			return err
		}
		sb.Reset()
		sb.WriteString("INSERT INTO orders (id, item_id, qty, status) VALUES ")
		for id := start; id <= end; id++ {
			if id > start {
				sb.WriteByte(',')
			}
			st := "paid"
			if id%3 == 0 {
				st = "open"
			}
			fmt.Fprintf(&sb, "(%d,%d,%d,'%s')", id, (id%cfg.Items)+1, (id%9)+1, st)
		}
		if _, err := c.ExecSimple(sb.String()); err != nil {
			return err
		}
		if _, err := c.ExecSimple("COMMIT"); err != nil {
			return err
		}
	}
	return nil
}

// FormatComparisonTable renders a Markdown side-by-side comparison table.
func FormatComparisonTable(vibe, pg EngineReport) string {
	var sb strings.Builder
	pgHeader := pg.Engine
	if pgHeader == "" || pgHeader == "postgres" {
		pgHeader = "PG 18.6"
	}
	fmt.Fprintf(&sb, "| Workload | VibeDB | %s | Ratio | Rows |\n", pgHeader)
	sb.WriteString("|---|---:|---:|---:|---:|\n")
	for i := range vibe.Metrics {
		vm := vibe.Metrics[i]
		if i >= len(pg.Metrics) {
			break
		}
		pm := pg.Metrics[i]
		fmt.Fprintf(&sb, "| %s | %.1f %s | %.1f %s | %s | %d |\n",
			vm.Name, vm.Value, vm.Unit, pm.Value, pm.Unit, formatMetricRatio(vm, pm), vm.Rows)
	}
	if vibe.DataDirKB > 0 || pg.DataDirKB > 0 {
		ratio := ""
		if vibe.DataDirKB > 0 {
			ratio = fmt.Sprintf("%.2fx smaller", float64(pg.DataDirKB)/float64(vibe.DataDirKB))
		}
		fmt.Fprintf(&sb, "| Storage: Data dir (`du -sk`) | %.2f MiB | %.2f MiB | %s | - |\n",
			float64(vibe.DataDirKB)/1024.0, float64(pg.DataDirKB)/1024.0, ratio)
	}
	if vibe.PeakRSSKB > 0 || pg.PeakRSSKB > 0 {
		ratio := ""
		if vibe.PeakRSSKB > 0 {
			ratio = fmt.Sprintf("%.2fx smaller", float64(pg.PeakRSSKB)/float64(vibe.PeakRSSKB))
		}
		fmt.Fprintf(&sb, "| Memory: Server peak RSS | %.2f MiB | %.2f MiB | %s | - |\n",
			float64(vibe.PeakRSSKB)/1024.0, float64(pg.PeakRSSKB)/1024.0, ratio)
	}
	return sb.String()
}

// FormatMatchedComparisonTable renders a Markdown 3-way comparison table
// placing VibeDB alongside default PostgreSQL (fsync) and matched-durability
// PostgreSQL (fsync_writethrough).
func FormatMatchedComparisonTable(vibe, pgDefault, pgFullSync EngineReport) string {
	var sb strings.Builder
	sb.WriteString("| Workload | VibeDB | PG (fsync) | Ratio vs fsync | PG (fsync_writethrough) | Ratio vs writethrough | Rows |\n")
	sb.WriteString("|---|---:|---:|---:|---:|---:|---:|\n")
	for i := range vibe.Metrics {
		vm := vibe.Metrics[i]
		if i >= len(pgDefault.Metrics) || i >= len(pgFullSync.Metrics) {
			break
		}
		dm := pgDefault.Metrics[i]
		fm := pgFullSync.Metrics[i]
		fmt.Fprintf(&sb, "| %s | %.1f %s | %.1f %s | %s | %.1f %s | %s | %d |\n",
			vm.Name,
			vm.Value, vm.Unit,
			dm.Value, dm.Unit, formatMetricRatio(vm, dm),
			fm.Value, fm.Unit, formatMetricRatio(vm, fm),
			vm.Rows)
	}
	if vibe.DataDirKB > 0 || pgDefault.DataDirKB > 0 || pgFullSync.DataDirKB > 0 {
		rDef, rFull := "", ""
		if vibe.DataDirKB > 0 {
			rDef = fmt.Sprintf("%.2fx smaller", float64(pgDefault.DataDirKB)/float64(vibe.DataDirKB))
			rFull = fmt.Sprintf("%.2fx smaller", float64(pgFullSync.DataDirKB)/float64(vibe.DataDirKB))
		}
		fmt.Fprintf(&sb, "| Storage: Data dir (`du -sk`) | %.2f MiB | %.2f MiB | %s | %.2f MiB | %s | - |\n",
			float64(vibe.DataDirKB)/1024.0,
			float64(pgDefault.DataDirKB)/1024.0, rDef,
			float64(pgFullSync.DataDirKB)/1024.0, rFull)
	}
	if vibe.PeakRSSKB > 0 || pgDefault.PeakRSSKB > 0 || pgFullSync.PeakRSSKB > 0 {
		rDef, rFull := "", ""
		if vibe.PeakRSSKB > 0 {
			rDef = fmt.Sprintf("%.2fx smaller", float64(pgDefault.PeakRSSKB)/float64(vibe.PeakRSSKB))
			rFull = fmt.Sprintf("%.2fx smaller", float64(pgFullSync.PeakRSSKB)/float64(vibe.PeakRSSKB))
		}
		fmt.Fprintf(&sb, "| Memory: Server peak RSS | %.2f MiB | %.2f MiB | %s | %.2f MiB | %s | - |\n",
			float64(vibe.PeakRSSKB)/1024.0,
			float64(pgDefault.PeakRSSKB)/1024.0, rDef,
			float64(pgFullSync.PeakRSSKB)/1024.0, rFull)
	}
	return sb.String()
}

func formatMetricRatio(vibe, pg Metric) string {
	if vibe.Value <= 0 || pg.Value <= 0 {
		return ""
	}
	if vibe.Higher {
		return fmt.Sprintf("%.2fx", vibe.Value/pg.Value)
	}
	return fmt.Sprintf("%.2fx", pg.Value/vibe.Value)
}
