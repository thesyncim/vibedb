package pgcompare

import (
	"encoding/binary"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/pgwire"
)

// Config controls dataset size and timed iteration counts for RunComparison.
type Config struct {
	Items        int
	Groups       int
	Orders       int
	OLTPIters    int
	OLAPIters    int
	FTSIters     int
	WriteOps     int
	Conns        int
	ConcOps      int
	Pipe         int
	VDB1         bool
	IsPostgres   bool
	PGVacuumFull bool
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
		Conns:     16,
		Pipe:      16,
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
	Engine              string
	Metrics             []Metric
	DataDirKB           int64
	DataDirPostVacuumKB int64
	PGVacuumDur         time.Duration
	PeakMemoryKB        int64
	LoadNote            string
}

// VacuumFullAnalyzeStatements returns the PostgreSQL-only compaction and
// statistics maintenance sequence covering every table in createSchema plus a
// trailing CHECKPOINT. VibeDB never runs VACUUM.
func VacuumFullAnalyzeStatements() []string {
	return []string{
		"VACUUM (FULL, ANALYZE) categories",
		"VACUUM (FULL, ANALYZE) items",
		"VACUUM (FULL, ANALYZE) orders",
		"CHECKPOINT",
	}
}

// VacuumFullAnalyzePG executes VacuumFullAnalyzeStatements on PostgreSQL and
// returns the elapsed wall time.
func VacuumFullAnalyzePG(c *PGClient) (time.Duration, error) {
	t0 := time.Now()
	for _, stmt := range VacuumFullAnalyzeStatements() {
		if _, err := c.ExecSimple(stmt); err != nil {
			return time.Since(t0), fmt.Errorf("%s: %w", stmt, err)
		}
	}
	return time.Since(t0), nil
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
	if cfg.IsPostgres && cfg.PGVacuumFull {
		if _, err := VacuumFullAnalyzePG(c); err != nil {
			return nil, fmt.Errorf("%s post-seed VACUUM (FULL, ANALYZE) + CHECKPOINT: %w", engine, err)
		}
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

// RunConcurrentBenchmarks executes multi-connection PGv3 TCP OLTP benchmarks
// (Point SELECT, Durable INSERT, Durable UPDATE) across cfg.Conns parallel
// clients synchronized at a common start barrier. It reuses primary as worker
// 0 so total open connections equals cfg.Conns (respecting PostgreSQL's
// max_connections=16 default in StartNativePostgres).
func RunConcurrentBenchmarks(engine, addr, user, database string, primary *PGClient, cfg Config) ([]Metric, error) {
	if cfg.Conns <= 0 || cfg.ConcOps <= 0 {
		return nil, nil
	}
	if primary == nil {
		return nil, fmt.Errorf("%s concurrent: nil primary client", engine)
	}
	conns := cfg.Conns
	totalOps := cfg.ConcOps
	if cfg.Items < conns {
		return nil, fmt.Errorf("%s concurrent: items=%d must be >= conns=%d", engine, cfg.Items, conns)
	}

	clients := make([]*PGClient, conns)
	clients[0] = primary
	defer func() {
		for i := 1; i < conns; i++ {
			if clients[i] != nil {
				_ = clients[i].Close()
			}
		}
	}()
	for i := 1; i < conns; i++ {
		c, err := DialPG(addr, user, database, 5*time.Second)
		if err != nil {
			return nil, fmt.Errorf("%s concurrent dial worker %d: %w", engine, i, err)
		}
		clients[i] = c
	}

	for w, c := range clients {
		if err := c.Prepare("conc_pt_sel", "SELECT id, grp, val, body FROM items WHERE id = $1"); err != nil {
			return nil, fmt.Errorf("%s concurrent prepare conc_pt_sel worker %d: %w", engine, w, err)
		}
		if err := c.Prepare("conc_upd_one", "UPDATE items SET val = val + 1 WHERE id = $1"); err != nil {
			return nil, fmt.Errorf("%s concurrent prepare conc_upd_one worker %d: %w", engine, w, err)
		}
		if _, err := c.QueryPreparedInt("conc_pt_sel", int64(w)+1); err != nil {
			return nil, fmt.Errorf("%s concurrent warmup worker %d: %w", engine, w, err)
		}
	}

	baseOps := totalOps / conns
	remOps := totalOps % conns
	workerOps := make([]int, conns)
	workerStart := make([]int, conns)
	offset := 0
	for w := range conns {
		n := baseOps
		if w < remOps {
			n++
		}
		workerOps[w] = n
		workerStart[w] = offset
		offset += n
	}

	runParallel := func(name string, fn func(w int, c *PGClient, localIdx, globalStart int) error) (Metric, error) {
		var ready, wg sync.WaitGroup
		start := make(chan struct{})
		errs := make([]error, conns)
		ready.Add(conns)
		wg.Add(conns)
		for w := range conns {
			go func(worker int) {
				defer wg.Done()
				c := clients[worker]
				n := workerOps[worker]
				off := workerStart[worker]
				ready.Done()
				<-start
				for i := range n {
					if err := fn(worker, c, i, off); err != nil {
						errs[worker] = fmt.Errorf("%s %s worker %d op %d: %w", engine, name, worker, i, err)
						return
					}
				}
			}(w)
		}
		ready.Wait()
		t0 := time.Now()
		close(start)
		wg.Wait()
		elapsed := time.Since(t0)
		for _, err := range errs {
			if err != nil {
				return Metric{}, err
			}
		}
		rate := float64(totalOps) / elapsed.Seconds()
		return Metric{Name: name, Unit: "ops/s", Value: rate, Rows: int64(totalOps), Higher: true}, nil
	}

	var metrics []Metric
	chunkSize := cfg.Items / conns

	selName := fmt.Sprintf("OLTP (%dc): Concurrent Point SELECT (id=$1)", conns)
	selMetric, err := runParallel(selName, func(w int, c *PGClient, i, off int) error {
		id := int64((off+i)%cfg.Items) + 1
		_, err := c.QueryPreparedInt("conc_pt_sel", id)
		return err
	})
	if err != nil {
		return nil, err
	}
	metrics = append(metrics, selMetric)

	concBaseID := int64(cfg.Items + cfg.WriteOps + 1)
	insName := fmt.Sprintf("OLTP (%dc): Concurrent Durable INSERT (autocommit)", conns)
	insMetric, err := runParallel(insName, func(w int, c *PGClient, i, off int) error {
		id := concBaseID + int64(off+i)
		doc := ftsDocs[(off+i)%len(ftsDocs)]
		q := fmt.Sprintf("INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, '%s')",
			id, ((off+i)%cfg.Groups)+1, (off+i)*7, doc)
		_, err := c.ExecSimple(q)
		return err
	})
	if err != nil {
		return nil, err
	}
	metrics = append(metrics, insMetric)

	updName := fmt.Sprintf("OLTP (%dc): Concurrent Durable UPDATE (autocommit)", conns)
	updMetric, err := runParallel(updName, func(w int, c *PGClient, i, _ int) error {
		id := int64(w*chunkSize+(i%chunkSize)) + 1
		_, err := c.QueryPreparedInt("conc_upd_one", id)
		return err
	})
	if err != nil {
		return nil, err
	}
	metrics = append(metrics, updMetric)

	return metrics, nil
}

// RunUnixAndPipelineBenchmarks runs multi-connection AF_UNIX OLTP rows and
// PGv3 pipeline-mode rows (using AF_UNIX when unixSock is non-empty, or TCP
// addr otherwise). Callers should close any previously open primary client
// first so total open connections remains exactly cfg.Conns.
func RunUnixAndPipelineBenchmarks(engine, addr, unixSock, user, database string, cfg Config) ([]Metric, error) {
	if cfg.Conns <= 0 || cfg.ConcOps <= 0 {
		return nil, nil
	}
	if unixSock == "" && cfg.Pipe <= 0 {
		return nil, nil
	}
	conns := cfg.Conns
	totalOps := cfg.ConcOps
	if cfg.Items < conns {
		return nil, fmt.Errorf("%s unix/pipe: items=%d must be >= conns=%d", engine, cfg.Items, conns)
	}

	dial := func() (*PGClient, error) {
		if unixSock != "" {
			return DialUnix(unixSock, user, database, 5*time.Second)
		}
		return DialPG(addr, user, database, 5*time.Second)
	}

	clients := make([]*PGClient, conns)
	defer func() {
		for _, c := range clients {
			if c != nil {
				_ = c.Close()
			}
		}
	}()
	for i := range conns {
		c, err := dial()
		if err != nil {
			return nil, fmt.Errorf("%s unix/pipe dial worker %d: %w", engine, i, err)
		}
		clients[i] = c
	}

	for w, c := range clients {
		if err := c.Prepare("up_pt_sel", "SELECT id, grp, val, body FROM items WHERE id = $1"); err != nil {
			return nil, fmt.Errorf("%s unix/pipe prepare up_pt_sel worker %d: %w", engine, w, err)
		}
		if err := c.Prepare("up_upd_one", "UPDATE items SET val = val + 1 WHERE id = $1"); err != nil {
			return nil, fmt.Errorf("%s unix/pipe prepare up_upd_one worker %d: %w", engine, w, err)
		}
		if err := c.Prepare("up_ins_one", "INSERT INTO items (id, grp, val, body) VALUES ($1, $2, $3, $4)"); err != nil {
			return nil, fmt.Errorf("%s unix/pipe prepare up_ins_one worker %d: %w", engine, w, err)
		}
		if _, err := c.QueryPreparedInt("up_pt_sel", int64(w)+1); err != nil {
			return nil, fmt.Errorf("%s unix/pipe warmup worker %d: %w", engine, w, err)
		}
	}

	baseOps := totalOps / conns
	remOps := totalOps % conns
	workerOps := make([]int, conns)
	workerStart := make([]int, conns)
	offset := 0
	for w := range conns {
		n := baseOps
		if w < remOps {
			n++
		}
		workerOps[w] = n
		workerStart[w] = offset
		offset += n
	}

	runParallel := func(name string, fn func(w int, c *PGClient, n, off int) error) (Metric, error) {
		var ready, wg sync.WaitGroup
		start := make(chan struct{})
		errs := make([]error, conns)
		ready.Add(conns)
		wg.Add(conns)
		for w := range conns {
			go func(worker int) {
				defer wg.Done()
				c := clients[worker]
				n := workerOps[worker]
				off := workerStart[worker]
				ready.Done()
				<-start
				if err := fn(worker, c, n, off); err != nil {
					errs[worker] = fmt.Errorf("%s %s worker %d: %w", engine, name, worker, err)
				}
			}(w)
		}
		ready.Wait()
		t0 := time.Now()
		close(start)
		wg.Wait()
		elapsed := time.Since(t0)
		for _, err := range errs {
			if err != nil {
				return Metric{}, err
			}
		}
		rate := float64(totalOps) / elapsed.Seconds()
		return Metric{Name: name, Unit: "ops/s", Value: rate, Rows: int64(totalOps), Higher: true}, nil
	}

	var metrics []Metric
	chunkSize := cfg.Items / conns

	if unixSock != "" {
		selName := fmt.Sprintf("OLTP (%dc, AF_UNIX): Concurrent Point SELECT (id=$1)", conns)
		selMetric, err := runParallel(selName, func(w int, c *PGClient, n, off int) error {
			for i := range n {
				id := int64((off+i)%cfg.Items) + 1
				if _, err := c.QueryPreparedInt("up_pt_sel", id); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		metrics = append(metrics, selMetric)

		unixBaseID := int64(cfg.Items + cfg.WriteOps + cfg.ConcOps + 1)
		insName := fmt.Sprintf("OLTP (%dc, AF_UNIX): Concurrent Durable INSERT (autocommit)", conns)
		insMetric, err := runParallel(insName, func(w int, c *PGClient, n, off int) error {
			for i := range n {
				id := unixBaseID + int64(off+i)
				doc := ftsDocs[(off+i)%len(ftsDocs)]
				q := fmt.Sprintf("INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, '%s')",
					id, ((off+i)%cfg.Groups)+1, (off+i)*7, doc)
				if _, err := c.ExecSimple(q); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		metrics = append(metrics, insMetric)

		updName := fmt.Sprintf("OLTP (%dc, AF_UNIX): Concurrent Durable UPDATE (autocommit)", conns)
		updMetric, err := runParallel(updName, func(w int, c *PGClient, n, _ int) error {
			for i := range n {
				id := int64(w*chunkSize+(i%chunkSize)) + 1
				if _, err := c.QueryPreparedInt("up_upd_one", id); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		metrics = append(metrics, updMetric)
	}

	if cfg.Pipe > 0 {
		selName := fmt.Sprintf("OLTP (%dc, pipe=%d): Pipelined Point SELECT (id=$1)", conns, cfg.Pipe)
		selMetric, err := runParallel(selName, func(w int, c *PGClient, n, off int) error {
			ids := make([]int64, 0, cfg.Pipe)
			for i := 0; i < n; i += cfg.Pipe {
				end := min(i+cfg.Pipe, n)
				ids = ids[:0]
				for j := i; j < end; j++ {
					ids = append(ids, int64((off+j)%cfg.Items)+1)
				}
				rows, err := c.QueryPreparedIntPipeline("up_pt_sel", ids)
				if err != nil {
					return err
				}
				if rows != int64(len(ids)) {
					return fmt.Errorf("expected %d rows, got %d", len(ids), rows)
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		metrics = append(metrics, selMetric)

		updName := fmt.Sprintf("OLTP (%dc, pipe=%d): Pipelined Durable UPDATE (autocommit)", conns, cfg.Pipe)
		updMetric, err := runParallel(updName, func(w int, c *PGClient, n, _ int) error {
			ids := make([]int64, 0, cfg.Pipe)
			for i := 0; i < n; i += cfg.Pipe {
				end := min(i+cfg.Pipe, n)
				ids = ids[:0]
				for j := i; j < end; j++ {
					ids = append(ids, int64(w*chunkSize+(j%chunkSize))+1)
				}
				if _, err := c.QueryPreparedIntPipeline("up_upd_one", ids); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		metrics = append(metrics, updMetric)

		pipeInsBaseID := int64(cfg.Items + cfg.WriteOps + 2*totalOps + 1)
		insPipeName := fmt.Sprintf("OLTP (%dc, pipe=%d): Pipelined Durable INSERT (autocommit)", conns, cfg.Pipe)
		insPipeMetric, err := runParallel(insPipeName, func(w int, c *PGClient, n, off int) error {
			var numBuf [3][24]byte
			var params [4][]byte
			for i := 0; i < n; i += cfg.Pipe {
				end := min(i+cfg.Pipe, n)
				c.buf = c.buf[:0]
				for j := i; j < end; j++ {
					seq := off + j
					id := pipeInsBaseID + int64(seq)
					grp := int64((seq % cfg.Groups) + 1)
					val := int64(seq * 7)
					doc := ftsDocs[seq%len(ftsDocs)]
					params[0] = strconv.AppendInt(numBuf[0][:0], id, 10)
					params[1] = strconv.AppendInt(numBuf[1][:0], grp, 10)
					params[2] = strconv.AppendInt(numBuf[2][:0], val, 10)
					params[3] = []byte(doc)
					bindStart := len(c.buf)
					c.buf = append(c.buf, 'B', 0, 0, 0, 0)
					c.buf = appendCString(c.buf, "")
					c.buf = appendCString(c.buf, "up_ins_one")
					c.buf = binary.BigEndian.AppendUint16(c.buf, 0)
					c.buf = binary.BigEndian.AppendUint16(c.buf, 4)
					for p := range 4 {
						c.buf = binary.BigEndian.AppendUint32(c.buf, uint32(len(params[p])))
						c.buf = append(c.buf, params[p]...)
					}
					c.buf = binary.BigEndian.AppendUint16(c.buf, 0)
					binary.BigEndian.PutUint32(c.buf[bindStart+1:bindStart+5], uint32(len(c.buf)-bindStart-1))
					execStart := len(c.buf)
					c.buf = append(c.buf, 'E', 0, 0, 0, 0)
					c.buf = appendCString(c.buf, "")
					c.buf = binary.BigEndian.AppendUint32(c.buf, 0)
					binary.BigEndian.PutUint32(c.buf[execStart+1:execStart+5], uint32(len(c.buf)-execStart-1))
					c.buf = append(c.buf, 'S', 0, 0, 0, 4)
				}
				if _, err := c.conn.Write(c.buf); err != nil {
					return err
				}
				for range end - i {
					if _, err := c.drainUntilReady(); err != nil {
						return err
					}
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		metrics = append(metrics, insPipeMetric)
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

// RunVDB1Benchmarks benchmarks VibeDB's native VDB1 binary wire protocol
// (pgwire.BinaryClient) over AF_UNIX across cfg.Conns parallel connections.
func RunVDB1Benchmarks(engine, addr, unixSock, user, database string, cfg Config) ([]Metric, error) {
	if cfg.Conns <= 0 || cfg.ConcOps <= 0 {
		return nil, nil
	}
	network, target := "tcp", addr
	if unixSock != "" {
		network, target = "unix", unixSock
	}
	conns := cfg.Conns
	totalOps := cfg.ConcOps
	if cfg.Items < conns {
		return nil, fmt.Errorf("%s vdb1: items=%d must be >= conns=%d", engine, cfg.Items, conns)
	}

	clients := make([]*pgwire.BinaryClient, conns)
	selIDs := make([]uint32, conns)
	updIDs := make([]uint32, conns)
	insIDs := make([]uint32, conns)
	defer func() {
		for _, c := range clients {
			if c != nil {
				_ = c.Close()
			}
		}
	}()
	var warmDst [512]byte
	for i := range conns {
		c, err := pgwire.DialBinary(network, target, user, database)
		if err != nil {
			return nil, fmt.Errorf("%s vdb1 dial worker %d: %w", engine, i, err)
		}
		clients[i] = c
		sid, _, err := c.Prepare("SELECT id, grp, val, body FROM items WHERE id = $1")
		if err != nil {
			return nil, fmt.Errorf("%s vdb1 prepare select worker %d: %w", engine, i, err)
		}
		uid, _, err := c.Prepare("UPDATE items SET val = val + 1 WHERE id = $1")
		if err != nil {
			return nil, fmt.Errorf("%s vdb1 prepare update worker %d: %w", engine, i, err)
		}
		iid, _, err := c.Prepare("INSERT INTO items (id, grp, val, body) VALUES ($1, $2, $3, $4)")
		if err != nil {
			return nil, fmt.Errorf("%s vdb1 prepare insert worker %d: %w", engine, i, err)
		}
		selIDs[i] = sid
		updIDs[i] = uid
		insIDs[i] = iid
		if _, _, err := c.ExecInt64(sid, int64(i)+1, warmDst[:0]); err != nil {
			return nil, fmt.Errorf("%s vdb1 warmup worker %d: %w", engine, i, err)
		}
	}

	baseOps := totalOps / conns
	remOps := totalOps % conns
	workerOps := make([]int, conns)
	workerStart := make([]int, conns)
	offset := 0
	for w := range conns {
		n := baseOps
		if w < remOps {
			n++
		}
		workerOps[w] = n
		workerStart[w] = offset
		offset += n
	}

	runParallel := func(name string, fn func(w int, c *pgwire.BinaryClient, n, off int) error) (Metric, error) {
		var ready, wg sync.WaitGroup
		start := make(chan struct{})
		errs := make([]error, conns)
		ready.Add(conns)
		wg.Add(conns)
		for w := range conns {
			go func(worker int) {
				defer wg.Done()
				ready.Done()
				<-start
				if err := fn(worker, clients[worker], workerOps[worker], workerStart[worker]); err != nil {
					errs[worker] = fmt.Errorf("%s %s worker %d: %w", engine, name, worker, err)
				}
			}(w)
		}
		ready.Wait()
		t0 := time.Now()
		close(start)
		wg.Wait()
		elapsed := time.Since(t0)
		for _, err := range errs {
			if err != nil {
				return Metric{}, err
			}
		}
		rate := float64(totalOps) / elapsed.Seconds()
		return Metric{Name: name, Unit: "ops/s", Value: rate, Rows: int64(totalOps), Higher: true}, nil
	}

	var metrics []Metric
	chunkSize := cfg.Items / conns

	selName := fmt.Sprintf("VDB1 (%dc, AF_UNIX): Concurrent Point SELECT (id=$1)", conns)
	m, err := runParallel(selName, func(w int, c *pgwire.BinaryClient, n, off int) error {
		dst := make([]byte, 0, 512)
		sid := selIDs[w]
		for i := range n {
			id := int64((off+i)%cfg.Items) + 1
			var err error
			if _, dst, err = c.ExecInt64(sid, id, dst[:0]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	metrics = append(metrics, m)

	updName := fmt.Sprintf("VDB1 (%dc, AF_UNIX): Concurrent Durable UPDATE (autocommit)", conns)
	m, err = runParallel(updName, func(w int, c *pgwire.BinaryClient, n, _ int) error {
		dst := make([]byte, 0, 64)
		uid := updIDs[w]
		for i := range n {
			id := int64(w*chunkSize+(i%chunkSize)) + 1
			var err error
			if _, dst, err = c.ExecInt64(uid, id, dst[:0]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	metrics = append(metrics, m)

	if cfg.Pipe > 0 {
		selPipeName := fmt.Sprintf("VDB1 (%dc, pipe=%d): Pipelined Point SELECT (id=$1)", conns, cfg.Pipe)
		m, err = runParallel(selPipeName, func(w int, c *pgwire.BinaryClient, n, off int) error {
			ids := make([]int64, 0, cfg.Pipe)
			dst := make([]byte, 0, cfg.Pipe*256)
			sid := selIDs[w]
			for i := 0; i < n; i += cfg.Pipe {
				end := min(i+cfg.Pipe, n)
				ids = ids[:0]
				for j := i; j < end; j++ {
					ids = append(ids, int64((off+j)%cfg.Items)+1)
				}
				var rows uint64
				var err error
				rows, dst, err = c.ExecInt64Pipeline(sid, ids, dst[:0])
				if err != nil {
					return err
				}
				if rows != uint64(len(ids)) {
					return fmt.Errorf("expected %d rows, got %d", len(ids), rows)
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		metrics = append(metrics, m)

		updPipeName := fmt.Sprintf("VDB1 (%dc, pipe=%d): Pipelined Durable UPDATE (autocommit)", conns, cfg.Pipe)
		m, err = runParallel(updPipeName, func(w int, c *pgwire.BinaryClient, n, _ int) error {
			ids := make([]int64, 0, cfg.Pipe)
			dst := make([]byte, 0, cfg.Pipe*16)
			uid := updIDs[w]
			for i := 0; i < n; i += cfg.Pipe {
				end := min(i+cfg.Pipe, n)
				ids = ids[:0]
				for j := i; j < end; j++ {
					ids = append(ids, int64(w*chunkSize+(j%chunkSize))+1)
				}
				if _, dst, err = c.ExecInt64Pipeline(uid, ids, dst[:0]); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		metrics = append(metrics, m)

		vdbInsBaseID := int64(cfg.Items + cfg.WriteOps + 4*totalOps + 1)
		insPipeName := fmt.Sprintf("VDB1 (%dc, pipe=%d): Pipelined Durable INSERT (autocommit)", conns, cfg.Pipe)
		docBytes := make([][]byte, len(ftsDocs))
		for i, d := range ftsDocs {
			docBytes[i] = []byte(d)
		}
		m, err = runParallel(insPipeName, func(w int, c *pgwire.BinaryClient, n, off int) error {
			rowBuf := make([][]pgwire.BinaryInsertArg, cfg.Pipe)
			argBacking := make([]pgwire.BinaryInsertArg, cfg.Pipe*4)
			for i := range cfg.Pipe {
				rowBuf[i] = argBacking[i*4 : (i+1)*4]
			}
			iid := insIDs[w]
			for i := 0; i < n; i += cfg.Pipe {
				end := min(i+cfg.Pipe, n)
				batchLen := end - i
				for j := range batchLen {
					seq := off + i + j
					id := vdbInsBaseID + int64(seq)
					grp := int64((seq % cfg.Groups) + 1)
					val := int64(seq * 7)
					doc := docBytes[seq%len(docBytes)]
					rowBuf[j][0] = pgwire.BinaryInsertArg{IntVal: id}
					rowBuf[j][1] = pgwire.BinaryInsertArg{IntVal: grp}
					rowBuf[j][2] = pgwire.BinaryInsertArg{IntVal: val}
					rowBuf[j][3] = pgwire.BinaryInsertArg{TextVal: doc, IsText: true}
				}
				if _, err := c.ExecTypedInsertPipeline(iid, rowBuf[:batchLen]); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		metrics = append(metrics, m)
	}
	return metrics, nil
}

// FormatSingleEngineTable renders a Markdown table for engine-only rows (such
// as native VDB1 binary wire).
func FormatSingleEngineTable(rep EngineReport) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "| Workload | %s | Rows |\n", rep.Engine)
	sb.WriteString("|---|---:|---:|\n")
	for _, m := range rep.Metrics {
		fmt.Fprintf(&sb, "| %s | %.1f %s | %d |\n", m.Name, m.Value, m.Unit, m.Rows)
	}
	return sb.String()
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
		if pg.DataDirPostVacuumKB > 0 {
			fmt.Fprintf(&sb, "| Storage: Data dir (pre-VACUUM FULL) | %.2f MiB | %.2f MiB | %s | - |\n",
				float64(vibe.DataDirKB)/1024.0, float64(pg.DataDirKB)/1024.0, ratio)
			postRatio := ""
			if vibe.DataDirKB > 0 {
				postRatio = fmt.Sprintf("%.2fx smaller", float64(pg.DataDirPostVacuumKB)/float64(vibe.DataDirKB))
			}
			fmt.Fprintf(&sb, "| Storage: Data dir (PG post-VACUUM FULL vs VibeDB no-VACUUM) | %.2f MiB | %.2f MiB | %s | - |\n",
				float64(vibe.DataDirKB)/1024.0, float64(pg.DataDirPostVacuumKB)/1024.0, postRatio)
		} else {
			fmt.Fprintf(&sb, "| Storage: Data dir (`du -sk`) | %.2f MiB | %.2f MiB | %s | - |\n",
				float64(vibe.DataDirKB)/1024.0, float64(pg.DataDirKB)/1024.0, ratio)
		}
	}
	if vibe.PeakMemoryKB > 0 || pg.PeakMemoryKB > 0 {
		ratio := ""
		if vibe.PeakMemoryKB > 0 {
			ratio = fmt.Sprintf("%.2fx smaller", float64(pg.PeakMemoryKB)/float64(vibe.PeakMemoryKB))
		}
		fmt.Fprintf(&sb, "| "+memoryRow+" | %.2f MiB | %.2f MiB | %s | - |\n",
			float64(vibe.PeakMemoryKB)/1024.0, float64(pg.PeakMemoryKB)/1024.0, ratio)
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
	if vibe.PeakMemoryKB > 0 || pgDefault.PeakMemoryKB > 0 || pgFullSync.PeakMemoryKB > 0 {
		rDef, rFull := "", ""
		if vibe.PeakMemoryKB > 0 {
			rDef = fmt.Sprintf("%.2fx smaller", float64(pgDefault.PeakMemoryKB)/float64(vibe.PeakMemoryKB))
			rFull = fmt.Sprintf("%.2fx smaller", float64(pgFullSync.PeakMemoryKB)/float64(vibe.PeakMemoryKB))
		}
		fmt.Fprintf(&sb, "| "+memoryRow+" | %.2f MiB | %.2f MiB | %s | %.2f MiB | %s | - |\n",
			float64(vibe.PeakMemoryKB)/1024.0,
			float64(pgDefault.PeakMemoryKB)/1024.0, rDef,
			float64(pgFullSync.PeakMemoryKB)/1024.0, rFull)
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
