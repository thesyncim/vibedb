// Package logscompare benchmarks VibeDB partitioned wide columnar log storage
// and direct-to-wide streaming COPY FROM against live PostgreSQL 18.6 over
// PGv3 TCP.
package logscompare

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/bench/pgcompare"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/pgwire"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const (
	// HourMS is one hour in milliseconds.
	HourMS int64 = 3_600_000
	// NumHours is the number of hourly partitions in the benchmark dataset.
	NumHours = 24
	// NumServices is the number of synthetic services in the dimension table.
	NumServices = 16
	// NumHosts is the number of synthetic hosts.
	NumHosts = 64
	// CopyChunkRows is the number of rows buffered per streaming COPY chunk.
	CopyChunkRows = 4096
	// CopyFrameBytes is the maximum CopyData ('d') payload per PGv3 frame.
	CopyFrameBytes = 64 << 10
)

// BaseTSMS returns 2026-01-01T00:00:00Z in epoch milliseconds (exact multiple
// of HourMS and 60000).
var BaseTSMS = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()

// HourTS returns the epoch millisecond start of hour offset h.
func HourTS(h int) int64 {
	return BaseTSMS + int64(h)*HourMS
}

// Config configures a logscompare benchmark run.
type Config struct {
	Rows          int
	Iters         int
	Warmup        int
	WALSyncMethod string
	SkipPostgres  bool
}

// ServiceRow represents one synthetic dimension row.
type ServiceRow struct {
	Name   string
	Tier   string
	Region string
}

// Services returns the deterministic 16-row services dimension table.
func Services() []ServiceRow {
	tiers := []string{"tier-1", "tier-2", "tier-3"}
	regions := []string{"region-a", "region-b", "region-c", "region-d"}
	out := make([]ServiceRow, NumServices)
	for i := range NumServices {
		tier := tiers[2]
		switch {
		case i < 4:
			tier = tiers[0]
		case i < 10:
			tier = tiers[1]
		}
		out[i] = ServiceRow{
			Name:   fmt.Sprintf("svc-%02d", i),
			Tier:   tier,
			Region: regions[i%len(regions)],
		}
	}
	return out
}

// VibeLogsDDL returns the VibeDB partitioned wide columnar schema for logs.
func VibeLogsDDL() string {
	return `CREATE TABLE logs (
		id BIGINT PRIMARY KEY,
		ts BIGINT NOT NULL,
		service TEXT NOT NULL,
		host TEXT NOT NULL,
		level TEXT NOT NULL,
		trace_id TEXT NOT NULL,
		status BIGINT NOT NULL,
		latency_ms DOUBLE PRECISION NOT NULL,
		body TEXT NOT NULL
	) USING columnar PARTITION BY RANGE (ts) WITH (cluster_by = 'service,host,ts', partition_interval = '3600000', retention = '7d', skip_columns = 'body')`
}

// VibeServicesDDL returns the VibeDB columnar schema for services.
func VibeServicesDDL() string {
	return `CREATE TABLE services (
		name TEXT PRIMARY KEY,
		tier TEXT NOT NULL,
		region TEXT NOT NULL
	) USING columnar`
}

// VibeLogsRowDDL returns a standard row-store logs table for in-process parity tests.
func VibeLogsRowDDL() string {
	return `CREATE TABLE logs (
		id BIGINT PRIMARY KEY,
		ts BIGINT NOT NULL,
		service TEXT NOT NULL,
		host TEXT NOT NULL,
		level TEXT NOT NULL,
		trace_id TEXT NOT NULL,
		status BIGINT NOT NULL,
		latency_ms DOUBLE PRECISION NOT NULL,
		body TEXT NOT NULL
	)`
}

// VibeServicesRowDDL returns a standard row-store services table for in-process parity tests.
func VibeServicesRowDDL() string {
	return `CREATE TABLE services (
		name TEXT PRIMARY KEY,
		tier TEXT NOT NULL,
		region TEXT NOT NULL
	)`
}

// PGLogsDDL returns the PostgreSQL 18.6 schema for logs.
func PGLogsDDL() string {
	return `CREATE TABLE logs (
		id BIGINT PRIMARY KEY,
		ts BIGINT NOT NULL,
		service TEXT NOT NULL,
		host TEXT NOT NULL,
		level TEXT NOT NULL,
		trace_id TEXT NOT NULL,
		status BIGINT NOT NULL,
		latency_ms DOUBLE PRECISION NOT NULL,
		body TEXT NOT NULL
	)`
}

// PGLogsIndexDDL returns the realistic composite B-tree index for PostgreSQL 18.6.
func PGLogsIndexDDL() string {
	return `CREATE INDEX idx_logs_ts_service ON logs (ts, service)`
}

// PGServicesDDL returns the PostgreSQL 18.6 schema for services.
func PGServicesDDL() string {
	return `CREATE TABLE services (
		name TEXT PRIMARY KEY,
		tier TEXT NOT NULL,
		region TEXT NOT NULL
	)`
}

// Queries holds the SQL statements for the 5 benchmark scenarios.
type Queries struct {
	NeedleCount string
	NeedleRows  string
	JoinGroupBy string
	TimeBucket  string
	ExpireVibe  string
	ExpirePGDel string
	CutoffTS    int64
}

// BuildQueries constructs the deterministic SQL queries over hours 0..23.
func BuildQueries() Queries {
	h06 := HourTS(6)
	h10 := HourTS(10)
	h11 := HourTS(11)
	h12 := HourTS(12)
	h18 := HourTS(18)
	return Queries{
		NeedleCount: fmt.Sprintf(
			`SELECT COUNT(*) FROM logs WHERE ts >= %d AND ts < %d AND service = 'svc-07' AND body LIKE '%%upstream_timeout%%'`,
			h10, h11,
		),
		NeedleRows: fmt.Sprintf(
			`SELECT id, ts, service, host, status, latency_ms, body FROM logs WHERE ts >= %d AND ts < %d AND service = 'svc-07' AND body LIKE '%%upstream_timeout%%' ORDER BY id`,
			h10, h11,
		),
		JoinGroupBy: fmt.Sprintf(
			`SELECT s.tier, COUNT(*), AVG(l.latency_ms) FROM logs l JOIN services s ON l.service = s.name WHERE l.ts >= %d AND l.ts < %d AND l.status >= 500 GROUP BY s.tier ORDER BY s.tier`,
			h06, h18,
		),
		TimeBucket: fmt.Sprintf(
			`SELECT (ts / 60000) * 60000 AS bucket, service, COUNT(*), MAX(latency_ms) FROM logs WHERE ts >= %d AND ts < %d GROUP BY 1, 2 ORDER BY 1, 2`,
			h10, h11,
		),
		ExpireVibe:  fmt.Sprintf(`ALTER TABLE logs EXPIRE PARTITIONS BEFORE %d`, h12),
		ExpirePGDel: fmt.Sprintf(`DELETE FROM logs WHERE ts < %d`, h12),
		CutoffTS:    h12,
	}
}

var (
	svcNames  [NumServices]string
	hostNames [NumHosts]string
	paths     = [...]string{
		"/api/v1/items",
		"/api/v1/items/list",
		"/api/v1/orders",
		"/api/v1/orders/status",
		"/api/v1/sessions",
		"/api/v1/metrics",
		"/api/v1/health",
		"/api/v1/profile",
	}
)

func init() {
	for i := range NumServices {
		svcNames[i] = fmt.Sprintf("svc-%02d", i)
	}
	for i := range NumHosts {
		hostNames[i] = fmt.Sprintf("host-%02d", i)
	}
}

func makeSynthLogRow(idx, totalRows int, buf *bytes.Buffer, jsonLen *int) {
	// Distribute chronologically across 24 hourly partitions so h12 splits
	// evenly (1,000,000 rows dropped for totalRows=2,000,000).
	h := int((int64(idx) * int64(NumHours)) / int64(totalRows))
	if h >= NumHours {
		h = NumHours - 1
	}
	startIdx := int((int64(h) * int64(totalRows)) / int64(NumHours))
	endIdx := int((int64(h+1) * int64(totalRows)) / int64(NumHours))
	rowsInHour := endIdx - startIdx
	if rowsInHour <= 0 {
		rowsInHour = 1
	}
	local := idx - startIdx
	offsetMS := (int64(local) * HourMS) / int64(rowsInHour)
	ts := HourTS(h) + offsetMS
	id := int64(idx + 1)

	svcIdx := (idx*7 + h*3) % NumServices
	hostIdx := (idx*13 + h*5) % NumHosts

	// Realistic status/level/latency mix.
	var status int64
	var level string
	switch m := (idx*31 + h*17) % 100; {
	case m < 80:
		status = 200
		level = "INFO"
	case m < 86:
		status = 201
		level = "INFO"
	case m < 90:
		status = 204
		level = "INFO"
	case m < 94:
		status = 400
		level = "WARN"
	case m < 97:
		status = 404
		level = "WARN"
	case m == 97:
		status = 500
		level = "ERROR"
	case m == 98:
		status = 502
		level = "ERROR"
	default:
		status = 503
		level = "ERROR"
	}

	latencyMS := 1.5 + float64((idx*17+h*29)%240)*0.25
	if status >= 500 {
		latencyMS += 120.0 + float64((idx*11)%80)*0.5
	} else if status >= 400 {
		latencyMS += 15.0 + float64((idx*7)%20)*0.25
	}

	// Deterministic rare upstream_timeout needles:
	// Since gcd(7, 16) == 1, svc-07 appears exactly once every 16 rows, so
	// slot = local/16 indexes each svc-07 row in hour 10 sequentially.
	isNeedle := false
	if h == 10 && svcIdx == 7 {
		slot := local / NumServices
		if rowsInHour < 16000 {
			isNeedle = slot == 5 || slot == 37
		} else {
			isNeedle = slot%1000 == 37
		}
	} else if (idx+h*997)%25000 == 113 {
		isNeedle = true
	}

	var path string
	var bodyBuf [160]byte
	var body []byte
	if isNeedle {
		status = 504
		level = "ERROR"
		latencyMS = 2500.0 + float64(idx%500)
		path = paths[idx%len(paths)]
		body = bodyBuf[:0]
		body = append(body, "request failed code=504 err=upstream_timeout latency="...)
		body = strconv.AppendFloat(body, latencyMS, 'f', 1, 64)
		body = append(body, "ms path="...)
		body = append(body, path...)
	} else {
		path = paths[(idx+h)%len(paths)]
		body = bodyBuf[:0]
		body = append(body, "request completed status="...)
		body = strconv.AppendInt(body, status, 10)
		body = append(body, " latency="...)
		body = strconv.AppendFloat(body, latencyMS, 'f', 1, 64)
		body = append(body, "ms path="...)
		body = append(body, path...)
	}

	var traceBuf [24]byte
	trace := append(traceBuf[:0], "tr-"...)
	trace = appendHex12(trace, uint64(id))

	svc := svcNames[svcIdx]
	host := hostNames[hostIdx]

	// Append COPY TEXT line: id\tts\tservice\thost\tlevel\ttrace_id\tstatus\tlatency_ms\tbody\n
	var numTmp [32]byte
	idBytes := strconv.AppendInt(numTmp[:0], id, 10)
	buf.Write(idBytes)
	buf.WriteByte('\t')
	tsBytes := strconv.AppendInt(numTmp[:0], ts, 10)
	buf.Write(tsBytes)
	buf.WriteByte('\t')
	buf.WriteString(svc)
	buf.WriteByte('\t')
	buf.WriteString(host)
	buf.WriteByte('\t')
	buf.WriteString(level)
	buf.WriteByte('\t')
	buf.Write(trace)
	buf.WriteByte('\t')
	stBytes := strconv.AppendInt(numTmp[:0], status, 10)
	buf.Write(stBytes)
	buf.WriteByte('\t')
	latBytes := strconv.AppendFloat(numTmp[:0], latencyMS, 'f', -1, 64)
	buf.Write(latBytes)
	buf.WriteByte('\t')
	buf.Write(body)
	buf.WriteByte('\n')

	// Compute exact raw JSON object byte length without allocating:
	// {"id":,"ts":,"service":"","host":"","level":"","trace_id":"","status":,"latency_ms":,"body":""}\n
	const jsonFixed = len(`{"id":,"ts":,"service":"","host":"","level":"","trace_id":"","status":,"latency_ms":,"body":""}`) + 1
	*jsonLen += jsonFixed + len(idBytes) + len(tsBytes) + len(svc) + len(host) + len(level) + len(trace) + len(stBytes) + len(latBytes) + len(body)
}

const hexDigits = "0123456789abcdef"

func appendHex12(dst []byte, v uint64) []byte {
	var tmp [12]byte
	for i := 11; i >= 0; i-- {
		tmp[i] = hexDigits[v&0xf]
		v >>= 4
	}
	return append(dst, tmp[:]...)
}

func buildServicesCopyPayload(svcs []ServiceRow) []byte {
	var buf bytes.Buffer
	for _, s := range svcs {
		buf.WriteString(s.Name)
		buf.WriteByte('\t')
		buf.WriteString(s.Tier)
		buf.WriteByte('\t')
		buf.WriteString(s.Region)
		buf.WriteByte('\n')
	}
	return buf.Bytes()
}

// QueryTiming records latencies across iterations.
type QueryTiming struct {
	Samples []time.Duration
	P50     time.Duration
	Mean    time.Duration
	Min     time.Duration
	Max     time.Duration
}

func summarizeTimings(samples []time.Duration) QueryTiming {
	if len(samples) == 0 {
		return QueryTiming{}
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	var sum time.Duration
	for _, d := range sorted {
		sum += d
	}
	return QueryTiming{
		Samples: sorted,
		P50:     sorted[len(sorted)/2],
		Mean:    sum / time.Duration(len(sorted)),
		Min:     sorted[0],
		Max:     sorted[len(sorted)-1],
	}
}

// EngineResult holds all 5 measurements for one engine.
type EngineResult struct {
	Name          string
	WALSyncMethod string

	IngestRows       int64
	RawJSONBytes     int64
	CopyPayloadBytes int64
	IngestDuration   time.Duration

	DiskTableBytes int64 // VibeDB: *.vjc bytes; PG: pg_total_relation_size(logs)+services
	DiskTotalBytes int64 // Total data dir bytes (du / recursive walk)
	PartitionCount int   // VibeDB auto-created hourly partitions (0 for PG)

	NeedleCount     int64
	NeedleCountTime QueryTiming
	NeedleRows      [][]string
	NeedleRowsTime  QueryTiming

	JoinRows [][]string
	JoinTime QueryTiming

	BucketRows [][]string
	BucketTime QueryTiming

	ExpireDuration       time.Duration
	ExpireBeforeTable    int64
	ExpireAfterTable     int64
	ExpireBeforeTotal    int64
	ExpireAfterTotal     int64
	ExpireDeleteOnlyDur  time.Duration // PG only: DELETE duration before VACUUM FULL
	ExpireVacuumFullDur  time.Duration // PG only: VACUUM (FULL) + CHECKPOINT duration
	ExpireAfterDeleteTbl int64         // PG only: relation bytes after DELETE (before VACUUM FULL)
	RowsAfterExpire      int64
}

// Report contains the full head-to-head benchmark comparison.
type Report struct {
	Rows     int
	Iters    int
	Warmup   int
	PGVer    string
	Vibe     EngineResult
	PG       *EngineResult
	ParityOK bool
	Parity   []string
}

// Run executes the full benchmark against VibeDB (and PostgreSQL 18.6 unless skipped/unavailable).
func Run(cfg Config) (*Report, error) {
	if cfg.Rows <= 0 {
		cfg.Rows = 2_000_000
	}
	if cfg.Iters <= 0 {
		cfg.Iters = 5
	}
	if cfg.Warmup < 0 {
		cfg.Warmup = 1
	}
	syncMethod := cfg.WALSyncMethod
	if syncMethod == "" || syncMethod == "auto" {
		syncMethod = pageio.DefaultWALSyncMethod().String()
		if syncMethod == "" || syncMethod == "auto" {
			syncMethod = "fsync"
		}
	}
	if m, err := pageio.ParseWALSyncMethod(syncMethod); err == nil {
		_ = pageio.SetDefaultWALSyncMethod(m)
	}

	tmpDir, err := os.MkdirTemp("", "vibedb-logscompare-*")
	if err != nil {
		return nil, fmt.Errorf("mkdirtemp: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	queries := BuildQueries()
	rep := &Report{
		Rows:   cfg.Rows,
		Iters:  cfg.Iters,
		Warmup: cfg.Warmup,
	}

	vibeRes, err := runVibeDB(filepath.Join(tmpDir, "vibe"), cfg, queries, syncMethod)
	if err != nil {
		return nil, fmt.Errorf("vibedb run: %w", err)
	}
	rep.Vibe = vibeRes

	if !cfg.SkipPostgres {
		if _, _, err := pgcompare.FindPostgresBinaries(); err == nil {
			pgRes, pgVer, err := runPostgres(filepath.Join(tmpDir, "pg"), cfg, queries, syncMethod)
			if err != nil {
				return nil, fmt.Errorf("postgres run: %w", err)
			}
			rep.PG = &pgRes
			rep.PGVer = pgVer
			rep.Parity = CheckParity(rep.Vibe, *rep.PG)
			rep.ParityOK = len(rep.Parity) == 0
		}
	}
	return rep, nil
}

func runVibeDB(dir string, cfg Config, q Queries, syncMethod string) (EngineResult, error) {
	res := EngineResult{
		Name:          "VibeDB (columnar)",
		WALSyncMethod: syncMethod,
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return res, err
	}
	dbPath := filepath.Join(dir, "catalog.db")
	db, err := sqldriver.Open(dbPath)
	if err != nil {
		return res, err
	}
	srv, err := pgwire.NewServer(db, pgwire.Options{
		Auth:                pgwire.Trust(),
		Database:            "bench",
		DefaultTypedResults: true,
	})
	if err != nil {
		_ = db.Close()
		return res, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = db.Close()
		return res, err
	}
	go func() { _ = srv.Serve(ln) }()
	defer func() {
		_ = srv.Close()
		_ = ln.Close()
		_ = db.Close()
	}()

	c, err := dialPG(ln.Addr().String(), "postgres", "bench")
	if err != nil {
		return res, err
	}
	defer c.Close()

	if err := c.execSimple(VibeServicesDDL()); err != nil {
		return res, fmt.Errorf("create services: %w", err)
	}
	if err := c.execSimple(VibeLogsDDL()); err != nil {
		return res, fmt.Errorf("create logs: %w", err)
	}

	svcPayload := buildServicesCopyPayload(Services())
	if _, err := c.copyFromBytes(`COPY services (name, tier, region) FROM STDIN WITH (FORMAT text)`, svcPayload); err != nil {
		return res, fmt.Errorf("copy services: %w", err)
	}

	t0 := time.Now()
	rowsIngested, rawJSON, copyBytes, err := c.copyFromStream(
		`COPY logs (id, ts, service, host, level, trace_id, status, latency_ms, body) FROM STDIN WITH (FORMAT text)`,
		cfg.Rows,
	)
	if err != nil {
		return res, fmt.Errorf("copy logs: %w", err)
	}
	if rowsIngested != int64(cfg.Rows) {
		return res, fmt.Errorf("copy logs row count=%d want=%d", rowsIngested, cfg.Rows)
	}
	res.IngestDuration = time.Since(t0)
	res.IngestRows = rowsIngested
	res.RawJSONBytes = rawJSON
	res.CopyPayloadBytes = copyBytes

	vjcBytes, totalBytes, vjcCount, err := MeasureVibeDisk(dir)
	if err != nil {
		return res, fmt.Errorf("measure disk: %w", err)
	}
	res.DiskTableBytes = vjcBytes
	res.DiskTotalBytes = totalBytes
	// Subtract services.vjc (1 table) to report logs partition count.
	if vjcCount > 1 {
		res.PartitionCount = vjcCount - 1
	}

	if err := runQuerySuite(c, cfg, q, &res); err != nil {
		return res, err
	}

	res.ExpireBeforeTable = vjcBytes
	res.ExpireBeforeTotal = totalBytes
	tExp := time.Now()
	if err := c.execSimple(q.ExpireVibe); err != nil {
		return res, fmt.Errorf("expire partitions: %w", err)
	}
	res.ExpireDuration = time.Since(tExp)
	afterVJC, afterTotal, _, err := MeasureVibeDisk(dir)
	if err != nil {
		return res, fmt.Errorf("measure disk after expire: %w", err)
	}
	res.ExpireAfterTable = afterVJC
	res.ExpireAfterTotal = afterTotal

	cnt, err := c.queryInt64(`SELECT COUNT(*) FROM logs`)
	if err != nil {
		return res, fmt.Errorf("count after expire: %w", err)
	}
	res.RowsAfterExpire = cnt
	return res, nil
}

func runPostgres(dir string, cfg Config, q Queries, syncMethod string) (EngineResult, string, error) {
	res := EngineResult{
		Name:          "PostgreSQL 18.6",
		WALSyncMethod: syncMethod,
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return res, "", err
	}
	pgProc, err := pgcompare.StartNativePostgresWithSync(dir, syncMethod)
	if err != nil {
		return res, "", err
	}
	defer func() { _ = pgProc.Stop() }()

	c, err := dialPG(pgProc.Addr, "postgres", "postgres")
	if err != nil {
		return res, "", err
	}
	defer c.Close()

	verRows, err := c.queryAllRows(`SELECT version()`)
	pgVer := "PostgreSQL"
	if err == nil && len(verRows) > 0 && len(verRows[0]) > 0 {
		pgVer = verRows[0][0]
	}

	if err := c.execSimple(PGServicesDDL()); err != nil {
		return res, pgVer, fmt.Errorf("pg create services: %w", err)
	}
	if err := c.execSimple(PGLogsDDL()); err != nil {
		return res, pgVer, fmt.Errorf("pg create logs: %w", err)
	}
	if err := c.execSimple(PGLogsIndexDDL()); err != nil {
		return res, pgVer, fmt.Errorf("pg create index: %w", err)
	}

	svcPayload := buildServicesCopyPayload(Services())
	if _, err := c.copyFromBytes(`COPY services (name, tier, region) FROM STDIN WITH (FORMAT text)`, svcPayload); err != nil {
		return res, pgVer, fmt.Errorf("pg copy services: %w", err)
	}

	t0 := time.Now()
	rowsIngested, rawJSON, copyBytes, err := c.copyFromStream(
		`COPY logs (id, ts, service, host, level, trace_id, status, latency_ms, body) FROM STDIN WITH (FORMAT text)`,
		cfg.Rows,
	)
	if err != nil {
		return res, pgVer, fmt.Errorf("pg copy logs: %w", err)
	}
	if rowsIngested != int64(cfg.Rows) {
		return res, pgVer, fmt.Errorf("pg copy logs row count=%d want=%d", rowsIngested, cfg.Rows)
	}
	res.IngestDuration = time.Since(t0)
	res.IngestRows = rowsIngested
	res.RawJSONBytes = rawJSON
	res.CopyPayloadBytes = copyBytes

	if err := c.execSimple(`VACUUM (FULL, ANALYZE) logs`); err != nil {
		return res, pgVer, fmt.Errorf("pg vacuum full logs: %w", err)
	}
	if err := c.execSimple(`VACUUM (FULL, ANALYZE) services`); err != nil {
		return res, pgVer, fmt.Errorf("pg vacuum full services: %w", err)
	}
	if err := c.execSimple(`CHECKPOINT`); err != nil {
		return res, pgVer, fmt.Errorf("pg checkpoint: %w", err)
	}

	relBytes, err := c.queryInt64(`SELECT pg_total_relation_size('logs') + pg_total_relation_size('services')`)
	if err != nil {
		return res, pgVer, fmt.Errorf("pg relation size: %w", err)
	}
	_, totalBytes, err := dirBytes(pgProc.DataDir, "")
	if err != nil {
		return res, pgVer, fmt.Errorf("pg dir size: %w", err)
	}
	res.DiskTableBytes = relBytes
	res.DiskTotalBytes = totalBytes

	if err := runQuerySuite(c, cfg, q, &res); err != nil {
		return res, pgVer, err
	}

	res.ExpireBeforeTable = relBytes
	res.ExpireBeforeTotal = totalBytes
	tDel := time.Now()
	if err := c.execSimple(q.ExpirePGDel); err != nil {
		return res, pgVer, fmt.Errorf("pg delete: %w", err)
	}
	res.ExpireDeleteOnlyDur = time.Since(tDel)
	afterDelRel, err := c.queryInt64(`SELECT pg_total_relation_size('logs') + pg_total_relation_size('services')`)
	if err == nil {
		res.ExpireAfterDeleteTbl = afterDelRel
	}
	tVac := time.Now()
	if err := c.execSimple(`VACUUM (FULL, ANALYZE) logs`); err != nil {
		return res, pgVer, fmt.Errorf("pg post-delete vacuum full: %w", err)
	}
	if err := c.execSimple(`CHECKPOINT`); err != nil {
		return res, pgVer, fmt.Errorf("pg post-delete checkpoint: %w", err)
	}
	res.ExpireVacuumFullDur = time.Since(tVac)
	res.ExpireDuration = res.ExpireDeleteOnlyDur + res.ExpireVacuumFullDur

	afterRel, err := c.queryInt64(`SELECT pg_total_relation_size('logs') + pg_total_relation_size('services')`)
	if err != nil {
		return res, pgVer, fmt.Errorf("pg relation size after vacuum: %w", err)
	}
	_, afterTotal, err := dirBytes(pgProc.DataDir, "")
	if err != nil {
		return res, pgVer, fmt.Errorf("pg dir size after vacuum: %w", err)
	}
	res.ExpireAfterTable = afterRel
	res.ExpireAfterTotal = afterTotal

	cnt, err := c.queryInt64(`SELECT COUNT(*) FROM logs`)
	if err != nil {
		return res, pgVer, fmt.Errorf("pg count after delete: %w", err)
	}
	res.RowsAfterExpire = cnt
	return res, pgVer, nil
}

func runQuerySuite(c *wireClient, cfg Config, q Queries, res *EngineResult) error {
	// 2a. Needle COUNT(*)
	var err error
	res.NeedleCountTime, err = benchQuery(cfg.Warmup, cfg.Iters, func() error {
		n, qerr := c.queryInt64(q.NeedleCount)
		if qerr != nil {
			return qerr
		}
		res.NeedleCount = n
		return nil
	})
	if err != nil {
		return fmt.Errorf("needle count: %w", err)
	}

	// 2b. Needle fetching rows
	res.NeedleRowsTime, err = benchQuery(cfg.Warmup, cfg.Iters, func() error {
		rows, qerr := c.queryAllRows(q.NeedleRows)
		if qerr != nil {
			return qerr
		}
		res.NeedleRows = rows
		return nil
	})
	if err != nil {
		return fmt.Errorf("needle rows: %w", err)
	}

	// 3. Equi-JOIN + GROUP BY
	res.JoinTime, err = benchQuery(cfg.Warmup, cfg.Iters, func() error {
		rows, qerr := c.queryAllRows(q.JoinGroupBy)
		if qerr != nil {
			return qerr
		}
		res.JoinRows = rows
		return nil
	})
	if err != nil {
		return fmt.Errorf("join group by: %w", err)
	}

	// 4. Time-bucketed metric aggregation
	res.BucketTime, err = benchQuery(cfg.Warmup, cfg.Iters, func() error {
		rows, qerr := c.queryAllRows(q.TimeBucket)
		if qerr != nil {
			return qerr
		}
		res.BucketRows = rows
		return nil
	})
	if err != nil {
		return fmt.Errorf("time bucket: %w", err)
	}
	return nil
}

func benchQuery(warmup, iters int, fn func() error) (QueryTiming, error) {
	for range warmup {
		if err := fn(); err != nil {
			return QueryTiming{}, err
		}
	}
	samples := make([]time.Duration, iters)
	for i := range iters {
		t0 := time.Now()
		if err := fn(); err != nil {
			return QueryTiming{}, err
		}
		samples[i] = time.Since(t0)
	}
	return summarizeTimings(samples), nil
}

// CheckParity compares every query and post-expire row count between VibeDB and PostgreSQL 18.6.
func CheckParity(vibe, pg EngineResult) []string {
	var diffs []string
	if vibe.NeedleCount != pg.NeedleCount {
		diffs = append(diffs, fmt.Sprintf("needle count mismatch: vibe=%d pg=%d", vibe.NeedleCount, pg.NeedleCount))
	}
	if d := compareRowSets("needle rows", vibe.NeedleRows, pg.NeedleRows, 1e-6); d != "" {
		diffs = append(diffs, d)
	}
	if d := compareRowSets("join group by", vibe.JoinRows, pg.JoinRows, 1e-6); d != "" {
		diffs = append(diffs, d)
	}
	if d := compareRowSets("time bucket", vibe.BucketRows, pg.BucketRows, 1e-6); d != "" {
		diffs = append(diffs, d)
	}
	if vibe.RowsAfterExpire != pg.RowsAfterExpire {
		diffs = append(diffs, fmt.Sprintf("rows after expire mismatch: vibe=%d pg=%d", vibe.RowsAfterExpire, pg.RowsAfterExpire))
	}
	return diffs
}

func compareRowSets(label string, got, want [][]string, eps float64) string {
	if len(got) != len(want) {
		return fmt.Sprintf("%s row count mismatch: vibe=%d pg=%d", label, len(got), len(want))
	}
	for i := range want {
		if len(got[i]) != len(want[i]) {
			return fmt.Sprintf("%s row %d col count mismatch: vibe=%d pg=%d", label, i, len(got[i]), len(want[i]))
		}
		for j := range want[i] {
			gv := got[i][j]
			wv := want[i][j]
			if gv == wv {
				continue
			}
			gf, gerr := strconv.ParseFloat(gv, 64)
			wf, werr := strconv.ParseFloat(wv, 64)
			if gerr == nil && werr == nil && math.Abs(gf-wf) <= eps {
				continue
			}
			return fmt.Sprintf("%s row %d col %d mismatch: vibe=%q pg=%q", label, i, j, gv, wv)
		}
	}
	return ""
}

// MeasureVibeDisk returns (.vjc bytes, total dir bytes, .vjc file count).
func MeasureVibeDisk(dir string) (vjcBytes, totalBytes int64, vjcCount int, err error) {
	err = filepath.WalkDir(dir, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() {
			return walkErr
		}
		info, ierr := d.Info()
		if ierr != nil {
			return ierr
		}
		sz := info.Size()
		totalBytes += sz
		if strings.HasSuffix(path, ".vjc") {
			vjcBytes += sz
			vjcCount++
		}
		return nil
	})
	return vjcBytes, totalBytes, vjcCount, err
}

func dirBytes(dir, suffix string) (matchBytes, totalBytes int64, err error) {
	err = filepath.WalkDir(dir, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() {
			return walkErr
		}
		info, ierr := d.Info()
		if ierr != nil {
			return ierr
		}
		sz := info.Size()
		totalBytes += sz
		if suffix == "" || strings.HasSuffix(path, suffix) {
			matchBytes += sz
		}
		return nil
	})
	return matchBytes, totalBytes, err
}

// FormatMarkdown renders the complete head-to-head scoreboard table.
func (r *Report) FormatMarkdown() string {
	var b strings.Builder
	v := r.Vibe
	rawMiB := float64(v.RawJSONBytes) / (1024 * 1024)
	copyMiB := float64(v.CopyPayloadBytes) / (1024 * 1024)
	vRPS := float64(v.IngestRows) / v.IngestDuration.Seconds()
	vRawMBs := rawMiB / v.IngestDuration.Seconds()
	vVJCMiB := float64(v.DiskTableBytes) / (1024 * 1024)
	vTotalMiB := float64(v.DiskTotalBytes) / (1024 * 1024)
	vRatio := rawMiB / math.Max(vVJCMiB, 1e-9)
	vTotalRatio := rawMiB / math.Max(vTotalMiB, 1e-9)

	fmt.Fprintf(&b, "## Logs/Time-Series Scorecard (%d rows, 24 hourly partitions, %d iters)\n\n", r.Rows, r.Iters)
	fmt.Fprintf(&b, "- OS/Arch: `%s/%s`, WAL sync mode: `%s`\n", runtime.GOOS, runtime.GOARCH, v.WALSyncMethod)
	if r.PGVer != "" {
		fmt.Fprintf(&b, "- PostgreSQL: `%s`\n", r.PGVer)
	}
	fmt.Fprintf(&b, "- Raw JSON payload: `%.2f MiB` | COPY TEXT stream: `%.2f MiB` | VibeDB partitions created: `%d`\n",
		rawMiB, copyMiB, v.PartitionCount)
	if r.PG != nil {
		if r.ParityOK {
			fmt.Fprintf(&b, "- Result Parity vs PostgreSQL 18.6: **EXACT MATCH (5/5 scenarios)**\n")
		} else {
			fmt.Fprintf(&b, "- Result Parity vs PostgreSQL 18.6: **MISMATCH (%s)**\n", strings.Join(r.Parity, "; "))
		}
	}
	b.WriteByte('\n')

	if r.PG == nil {
		fmt.Fprintln(&b, "| Metric | VibeDB (columnar) |")
		fmt.Fprintln(&b, "|---|---:|")
		fmt.Fprintf(&b, "| Ingest throughput | %.0f rows/s (%.1f raw JSON MiB/s, %v) |\n", vRPS, vRawMBs, v.IngestDuration.Round(time.Millisecond))
		fmt.Fprintf(&b, "| Table storage (`.vjc`) | %.2f MiB (%.2fx vs raw JSON) |\n", vVJCMiB, vRatio)
		fmt.Fprintf(&b, "| Total data dir | %.2f MiB (%.2fx vs raw JSON) |\n", vTotalMiB, vTotalRatio)
		fmt.Fprintf(&b, "| Needle COUNT(*) (`%d` hits) | p50=%v mean=%v |\n", v.NeedleCount, v.NeedleCountTime.P50.Round(10*time.Microsecond), v.NeedleCountTime.Mean.Round(10*time.Microsecond))
		fmt.Fprintf(&b, "| Needle fetch (`%d` rows) | p50=%v mean=%v |\n", len(v.NeedleRows), v.NeedleRowsTime.P50.Round(10*time.Microsecond), v.NeedleRowsTime.Mean.Round(10*time.Microsecond))
		fmt.Fprintf(&b, "| Equi-JOIN + GROUP BY (`%d` rows) | p50=%v mean=%v |\n", len(v.JoinRows), v.JoinTime.P50.Round(10*time.Microsecond), v.JoinTime.Mean.Round(10*time.Microsecond))
		fmt.Fprintf(&b, "| Time-bucket agg (`%d` rows) | p50=%v mean=%v |\n", len(v.BucketRows), v.BucketTime.P50.Round(10*time.Microsecond), v.BucketTime.Mean.Round(10*time.Microsecond))
		vReclaimed := float64(v.ExpireBeforeTable-v.ExpireAfterTable) / (1024 * 1024)
		fmt.Fprintf(&b, "| TTL drop (12/24 parts, %d rows left) | %v (%.2f MiB `.vjc` reclaimed) |\n", v.RowsAfterExpire, v.ExpireDuration.Round(10*time.Microsecond), vReclaimed)
		return b.String()
	}

	p := *r.PG
	pRPS := float64(p.IngestRows) / p.IngestDuration.Seconds()
	pRawMBs := rawMiB / p.IngestDuration.Seconds()
	pRelMiB := float64(p.DiskTableBytes) / (1024 * 1024)
	pTotalMiB := float64(p.DiskTotalBytes) / (1024 * 1024)
	pRatio := rawMiB / math.Max(pRelMiB, 1e-9)
	vReclaimed := float64(v.ExpireBeforeTable-v.ExpireAfterTable) / (1024 * 1024)
	vReclaimedDir := float64(v.ExpireBeforeTotal-v.ExpireAfterTotal) / (1024 * 1024)
	pReclaimed := float64(p.ExpireBeforeTable-p.ExpireAfterTable) / (1024 * 1024)
	pDelTblMiB := float64(p.ExpireAfterDeleteTbl) / (1024 * 1024)

	fmt.Fprintln(&b, "| Scenario | VibeDB (columnar) | PostgreSQL 18.6 | Comparison | Parity |")
	fmt.Fprintln(&b, "|---|---:|---:|---:|---|")
	fmt.Fprintf(&b, "| 1a. Streaming COPY ingest | %.0f rows/s (%.1f raw MiB/s, %v) | %.0f rows/s (%.1f raw MiB/s, %v) | **%.2fx** | %d rows |\n",
		vRPS, vRawMBs, v.IngestDuration.Round(time.Millisecond),
		pRPS, pRawMBs, p.IngestDuration.Round(time.Millisecond),
		vRPS/math.Max(pRPS, 1e-9), v.IngestRows)
	fmt.Fprintf(&b, "| 1b. Table+index storage | %.2f MiB `.vjc` (%.2fx vs raw JSON) | %.2f MiB (%.2fx vs raw JSON, post-VACUUM FULL) | **%.2fx smaller** | — |\n",
		vVJCMiB, vRatio, pRelMiB, pRatio, pRelMiB/math.Max(vVJCMiB, 1e-9))
	fmt.Fprintf(&b, "| 1c. Total data dir | %.2f MiB (%.2fx vs raw JSON) | %.2f MiB | %.2fx smaller | — |\n",
		vTotalMiB, vTotalRatio, pTotalMiB, pTotalMiB/math.Max(vTotalMiB, 1e-9))
	fmt.Fprintf(&b, "| 2a. Needle COUNT(*) | p50=%v mean=%v | p50=%v mean=%v | **%.2fx** | %d=%d |\n",
		v.NeedleCountTime.P50.Round(10*time.Microsecond), v.NeedleCountTime.Mean.Round(10*time.Microsecond),
		p.NeedleCountTime.P50.Round(10*time.Microsecond), p.NeedleCountTime.Mean.Round(10*time.Microsecond),
		float64(p.NeedleCountTime.P50)/math.Max(float64(v.NeedleCountTime.P50), 1),
		v.NeedleCount, p.NeedleCount)
	fmt.Fprintf(&b, "| 2b. Needle fetch rows | p50=%v mean=%v | p50=%v mean=%v | **%.2fx** | %d rows |\n",
		v.NeedleRowsTime.P50.Round(10*time.Microsecond), v.NeedleRowsTime.Mean.Round(10*time.Microsecond),
		p.NeedleRowsTime.P50.Round(10*time.Microsecond), p.NeedleRowsTime.Mean.Round(10*time.Microsecond),
		float64(p.NeedleRowsTime.P50)/math.Max(float64(v.NeedleRowsTime.P50), 1),
		len(v.NeedleRows))
	fmt.Fprintf(&b, "| 3. Equi-JOIN + GROUP BY | p50=%v mean=%v | p50=%v mean=%v | **%.2fx** | %d rows |\n",
		v.JoinTime.P50.Round(10*time.Microsecond), v.JoinTime.Mean.Round(10*time.Microsecond),
		p.JoinTime.P50.Round(10*time.Microsecond), p.JoinTime.Mean.Round(10*time.Microsecond),
		float64(p.JoinTime.P50)/math.Max(float64(v.JoinTime.P50), 1),
		len(v.JoinRows))
	fmt.Fprintf(&b, "| 4. Time-bucket agg (1m) | p50=%v mean=%v | p50=%v mean=%v | **%.2fx** | %d rows |\n",
		v.BucketTime.P50.Round(10*time.Microsecond), v.BucketTime.Mean.Round(10*time.Microsecond),
		p.BucketTime.P50.Round(10*time.Microsecond), p.BucketTime.Mean.Round(10*time.Microsecond),
		float64(p.BucketTime.P50)/math.Max(float64(v.BucketTime.P50), 1),
		len(v.BucketRows))
	fmt.Fprintf(&b, "| 5. TTL drop (50%% data) | %v (`.vjc` -%.2f MiB, dir -%.2f MiB) | %v (DEL %v + VACUUM FULL %v; rel %.2f MiB after DEL, -%.2f MiB after VAC) | **%.1fx faster** | %d=%d rows |\n",
		v.ExpireDuration.Round(10*time.Microsecond), vReclaimed, vReclaimedDir,
		p.ExpireDuration.Round(time.Millisecond),
		p.ExpireDeleteOnlyDur.Round(time.Millisecond),
		p.ExpireVacuumFullDur.Round(time.Millisecond),
		pDelTblMiB, pReclaimed,
		float64(p.ExpireDuration)/math.Max(float64(v.ExpireDuration), 1),
		v.RowsAfterExpire, p.RowsAfterExpire)
	return b.String()
}

// --- Minimal streaming PGv3 wire client -------------------------------------

type wireClient struct {
	conn net.Conn
	br   *bufio.Reader
	hdr  [5]byte
	msg  []byte
	buf  []byte
}

func dialPG(addr, user, database string) (*wireClient, error) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	c := &wireClient{
		conn: conn,
		br:   bufio.NewReaderSize(conn, 128<<10),
		buf:  make([]byte, 0, 4096),
	}
	p := c.buf[:0]
	p = binary.BigEndian.AppendUint32(p, 0)
	p = binary.BigEndian.AppendUint32(p, 196608)
	p = appendCStr(p, "user")
	p = appendCStr(p, user)
	p = appendCStr(p, "database")
	p = appendCStr(p, database)
	p = appendCStr(p, "client_encoding")
	p = appendCStr(p, "UTF8")
	p = append(p, 0)
	binary.BigEndian.PutUint32(p[0:4], uint32(len(p)))
	c.buf = p
	if _, err := c.conn.Write(p); err != nil {
		_ = conn.Close()
		return nil, err
	}
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
		switch typ {
		case 'R':
			if len(body) < 4 || binary.BigEndian.Uint32(body[0:4]) != 0 {
				_ = conn.Close()
				return nil, errors.New("logscompare: unsupported auth method (want trust)")
			}
		case 'Z':
			return c, nil
		case 'E':
			_ = conn.Close()
			return nil, parseWireErr(body)
		}
	}
}

func (c *wireClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	_, _ = c.conn.Write([]byte{'X', 0, 0, 0, 4})
	err := c.conn.Close()
	c.conn = nil
	return err
}

func (c *wireClient) readMsg() (byte, []byte, error) {
	if _, err := io.ReadFull(c.br, c.hdr[:]); err != nil {
		return 0, nil, err
	}
	n := int(binary.BigEndian.Uint32(c.hdr[1:5])) - 4
	if n < 0 {
		return 0, nil, fmt.Errorf("logscompare: negative frame length %d", n+4)
	}
	if cap(c.msg) < n {
		c.msg = make([]byte, n)
	} else {
		c.msg = c.msg[:n]
	}
	if n > 0 {
		if _, err := io.ReadFull(c.br, c.msg); err != nil {
			return 0, nil, err
		}
	}
	return c.hdr[0], c.msg, nil
}

func (c *wireClient) sendFrame(tag byte, payload []byte) error {
	var h [5]byte
	h[0] = tag
	binary.BigEndian.PutUint32(h[1:5], uint32(len(payload)+4))
	if _, err := c.conn.Write(h[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		_, err := c.conn.Write(payload)
		return err
	}
	return nil
}

func (c *wireClient) execSimple(sql string) error {
	c.buf = c.buf[:0]
	c.buf = append(c.buf, 'Q', 0, 0, 0, 0)
	c.buf = appendCStr(c.buf, sql)
	binary.BigEndian.PutUint32(c.buf[1:5], uint32(len(c.buf)-1))
	if _, err := c.conn.Write(c.buf); err != nil {
		return err
	}
	var firstErr error
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			if firstErr != nil {
				return firstErr
			}
			return err
		}
		switch typ {
		case 'E':
			if firstErr == nil {
				firstErr = parseWireErr(body)
			}
		case 'Z':
			return firstErr
		}
	}
}

func (c *wireClient) queryAllRows(sql string) ([][]string, error) {
	c.buf = c.buf[:0]
	c.buf = append(c.buf, 'Q', 0, 0, 0, 0)
	c.buf = appendCStr(c.buf, sql)
	binary.BigEndian.PutUint32(c.buf[1:5], uint32(len(c.buf)-1))
	if _, err := c.conn.Write(c.buf); err != nil {
		return nil, err
	}
	var rows [][]string
	var firstErr error
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			if firstErr != nil {
				return rows, firstErr
			}
			return rows, err
		}
		switch typ {
		case 'D':
			rows = append(rows, decodeTextRow(body))
		case 'E':
			if firstErr == nil {
				firstErr = parseWireErr(body)
			}
		case 'Z':
			return rows, firstErr
		}
	}
}

func (c *wireClient) queryInt64(sql string) (int64, error) {
	rows, err := c.queryAllRows(sql)
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 || len(rows[0]) == 0 {
		return 0, fmt.Errorf("logscompare: query %q returned no rows", sql)
	}
	return strconv.ParseInt(rows[0][0], 10, 64)
}

func (c *wireClient) copyFromBytes(sql string, payload []byte) (int64, error) {
	if err := c.startCopyIn(sql); err != nil {
		return 0, err
	}
	for off := 0; off < len(payload); off += CopyFrameBytes {
		end := min(off+CopyFrameBytes, len(payload))
		if err := c.sendFrame('d', payload[off:end]); err != nil {
			return 0, err
		}
	}
	return c.finishCopyIn()
}

func (c *wireClient) copyFromStream(sql string, totalRows int) (rows int64, rawJSON int64, copyBytes int64, err error) {
	if err := c.startCopyIn(sql); err != nil {
		return 0, 0, 0, err
	}
	var buf bytes.Buffer
	buf.Grow(CopyChunkRows * 160)
	jsonLen := 0

	for i := range totalRows {
		makeSynthLogRow(i, totalRows, &buf, &jsonLen)
		if buf.Len() >= CopyFrameBytes || i == totalRows-1 {
			b := buf.Bytes()
			for off := 0; off < len(b); off += CopyFrameBytes {
				end := min(off+CopyFrameBytes, len(b))
				if err := c.sendFrame('d', b[off:end]); err != nil {
					return 0, 0, 0, err
				}
			}
			copyBytes += int64(len(b))
			buf.Reset()
		}
	}
	rows, err = c.finishCopyIn()
	return rows, int64(jsonLen), copyBytes, err
}

func (c *wireClient) startCopyIn(sql string) error {
	c.buf = c.buf[:0]
	c.buf = append(c.buf, 'Q', 0, 0, 0, 0)
	c.buf = appendCStr(c.buf, sql)
	binary.BigEndian.PutUint32(c.buf[1:5], uint32(len(c.buf)-1))
	if _, err := c.conn.Write(c.buf); err != nil {
		return err
	}
	var firstErr error
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			if firstErr != nil {
				return firstErr
			}
			return err
		}
		switch typ {
		case 'G':
			return nil
		case 'E':
			if firstErr == nil {
				firstErr = parseWireErr(body)
			}
		case 'Z':
			if firstErr != nil {
				return firstErr
			}
			return errors.New("logscompare: unexpected ReadyForQuery before CopyInResponse")
		}
	}
}

func (c *wireClient) finishCopyIn() (int64, error) {
	if err := c.sendFrame('c', nil); err != nil {
		return 0, err
	}
	var count int64
	var firstErr error
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			if firstErr != nil {
				return count, firstErr
			}
			return count, err
		}
		switch typ {
		case 'C':
			tag := strings.TrimRight(string(body), "\x00")
			if n, ok := pgcompare.ParseRowCountSuffix(tag); ok {
				count = n
			}
		case 'E':
			if firstErr == nil {
				firstErr = parseWireErr(body)
			}
		case 'Z':
			return count, firstErr
		}
	}
}

func appendCStr(dst []byte, s string) []byte {
	dst = append(dst, s...)
	return append(dst, 0)
}

func parseWireErr(body []byte) error {
	var code, msg, detail string
	for i := 0; i < len(body) && body[i] != 0; {
		k := body[i]
		i++
		end := i
		for end < len(body) && body[end] != 0 {
			end++
		}
		val := string(body[i:end])
		switch k {
		case 'C':
			code = val
		case 'M':
			msg = val
		case 'D':
			detail = val
		}
		i = end + 1
	}
	if detail != "" {
		return fmt.Errorf("wire %s: %s (%s)", code, msg, detail)
	}
	return fmt.Errorf("wire %s: %s", code, msg)
}

func decodeTextRow(body []byte) []string {
	if len(body) < 2 {
		return nil
	}
	cols := int(binary.BigEndian.Uint16(body[0:2]))
	out := make([]string, cols)
	off := 2
	for i := range cols {
		if off+4 > len(body) {
			break
		}
		sz := int32(binary.BigEndian.Uint32(body[off : off+4]))
		off += 4
		if sz < 0 {
			out[i] = "NULL"
			continue
		}
		end := off + int(sz)
		if end > len(body) {
			break
		}
		out[i] = string(body[off:end])
		off = end
	}
	return out
}
