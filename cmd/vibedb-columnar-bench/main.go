// Command vibedb-columnar-bench loads an identical deterministic analytical
// dataset into either VibeDB (single-node embedded USING columnar / "VCSB")
// or ClickHouse (MergeTree ORDER BY id via HTTP) and measures bulk load speed,
// on-disk bytes/row, cold & warm analytical query latency, OLTP single-row
// update/delete contrast, result hashes/rows, and cgroup v2 io.stat.
package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	_ "github.com/thesyncim/vibedb/sql/driver"
)

const defaultCgroupIOStatPath = "/sys/fs/cgroup/io.stat"

var regions = []string{
	"us-east", "us-west", "eu-west", "eu-central",
	"ap-south", "ap-east", "sa-east", "ca-central",
}

type orderRow struct {
	ID         int64
	Status     int
	Amount     float64
	Qty        int64
	Region     string
	CustomerID int64
	TS         int64
}

func splitMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func makeRow(id int64) orderRow {
	h1 := splitMix64(uint64(id) + 0x123456789abcdef0)
	h2 := splitMix64(h1 ^ 0x517cc1b727220a95)
	cents := 100 + (h1 % 99900) // 1.00 .. 999.99
	return orderRow{
		ID:         id,
		Status:     int(h1 & 7),
		Amount:     float64(cents) / 100.0,
		Qty:        int64(1 + ((h1 >> 3) % 50)),
		Region:     regions[(h2)&7],
		CustomerID: int64((h2 >> 3) % 10000),
		TS:         1700000000 + int64((uint64(id)*7)%31536000),
	}
}

type cgroupIOStat struct {
	RBytes int64 `json:"rbytes"`
	WBytes int64 `json:"wbytes"`
	RIOS   int64 `json:"rios"`
	WIOS   int64 `json:"wios"`
	DBytes int64 `json:"dbytes,omitempty"`
	DIOS   int64 `json:"dios,omitempty"`
}

type ioDelta struct {
	Available     bool         `json:"available"`
	Source        string       `json:"source"`
	Delta         cgroupIOStat `json:"delta"`
	ReadIOPS      float64      `json:"read_iops"`
	WriteIOPS     float64      `json:"write_iops"`
	ReadMBPerSec  float64      `json:"read_mb_per_sec"`
	WriteMBPerSec float64      `json:"write_mb_per_sec"`
}

func readCgroupIOStat(path string) (cgroupIOStat, bool) {
	if path == "" {
		path = defaultCgroupIOStatPath
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return cgroupIOStat{}, false
	}
	var total cgroupIOStat
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 2 {
			continue
		}
		for _, f := range fields[1:] {
			k, v, ok := strings.Cut(f, "=")
			if !ok {
				continue
			}
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				continue
			}
			switch k {
			case "rbytes":
				total.RBytes += n
			case "wbytes":
				total.WBytes += n
			case "rios":
				total.RIOS += n
			case "wios":
				total.WIOS += n
			case "dbytes":
				total.DBytes += n
			case "dios":
				total.DIOS += n
			}
		}
	}
	return total, true
}

func computeIODelta(before cgroupIOStat, okBefore bool, after cgroupIOStat, okAfter bool, elapsedNS int64) ioDelta {
	if !okBefore || !okAfter {
		return ioDelta{Available: false, Source: "unavailable"}
	}
	clamp := func(a, b int64) int64 {
		if b < a {
			return 0
		}
		return b - a
	}
	d := cgroupIOStat{
		RBytes: clamp(before.RBytes, after.RBytes),
		WBytes: clamp(before.WBytes, after.WBytes),
		RIOS:   clamp(before.RIOS, after.RIOS),
		WIOS:   clamp(before.WIOS, after.WIOS),
		DBytes: clamp(before.DBytes, after.DBytes),
		DIOS:   clamp(before.DIOS, after.DIOS),
	}
	sec := float64(elapsedNS) / 1e9
	out := ioDelta{
		Available: true,
		Source:    "cgroup_v2_io_stat",
		Delta:     d,
	}
	if sec > 0 {
		out.ReadIOPS = float64(d.RIOS) / sec
		out.WriteIOPS = float64(d.WIOS) / sec
		out.ReadMBPerSec = float64(d.RBytes) / (1024 * 1024) / sec
		out.WriteMBPerSec = float64(d.WBytes) / (1024 * 1024) / sec
	}
	return out
}

func dirSizeBytes(root string) int64 {
	var total int64
	_ = filepath.Walk(root, func(_ string, info os.FileInfo, err error) error {
		if err == nil && info != nil && !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	return total
}

type loadReport struct {
	Rows                    int64   `json:"rows"`
	BatchSize               int     `json:"batch_size"`
	Method                  string  `json:"method"`
	ElapsedNS               int64   `json:"elapsed_ns"`
	RowsPerSec              float64 `json:"rows_per_sec"`
	DiskBytesAfterLoad      int64   `json:"disk_bytes_after_load"`
	BytesPerRowAfterLoad    float64 `json:"bytes_per_row_after_load"`
	DiskBytesAfterSettle    int64   `json:"disk_bytes_after_settle,omitempty"`
	BytesPerRowAfterSettle  float64 `json:"bytes_per_row_after_settle,omitempty"`
	SettleElapsedNS         int64   `json:"settle_elapsed_ns,omitempty"`
	IO                      ioDelta `json:"io"`
}

type queryReport struct {
	Name       string     `json:"name"`
	SQL        string     `json:"sql"`
	ColdNS     int64      `json:"cold_ns"`
	WarmNS     []int64    `json:"warm_ns"`
	P50NS      int64      `json:"p50_ns"`
	P99NS      int64      `json:"p99_ns"`
	RowCount   int        `json:"row_count"`
	SampleRows [][]string `json:"sample_rows"`
	IO         ioDelta    `json:"io"`
	Error      string     `json:"error,omitempty"`
}

type benchReport struct {
	Engine      string        `json:"engine"`
	Mode        string        `json:"mode"`
	Version     string        `json:"version"`
	StartedUTC  string        `json:"started_utc"`
	Rows        int64         `json:"rows"`
	Repetitions int           `json:"repetitions"`
	Load        loadReport    `json:"load"`
	Queries     []queryReport `json:"queries"`
	Status      string        `json:"status"`
	Error       string        `json:"error,omitempty"`
}

type querySpec struct {
	Name       string
	VibeSQL    string
	CHSQL      string
	IsMutation bool
	VerifySQL  string
}

func buildQueries(rows int64) []querySpec {
	midID := rows / 2
	if midID < 1 {
		midID = 1
	}
	updateID := midID + 1
	if updateID > rows {
		updateID = rows
	}
	deleteID := midID + 2
	if deleteID > rows {
		deleteID = rows
	}
	return []querySpec{
		{
			Name:    "count_all",
			VibeSQL: "SELECT COUNT(*) FROM orders",
			CHSQL:   "SELECT count() FROM orders",
		},
		{
			Name:    "sum_avg_selective",
			VibeSQL: "SELECT COUNT(*), SUM(amount), AVG(amount), SUM(qty) FROM orders WHERE status = 3 AND region = 'us-east'",
			CHSQL:   "SELECT count(), sum(amount), avg(amount), sum(qty) FROM orders WHERE status = 3 AND region = 'us-east'",
		},
		{
			Name:    "sum_avg_broad",
			VibeSQL: "SELECT COUNT(*), SUM(amount), AVG(amount), SUM(qty) FROM orders WHERE status < 6",
			CHSQL:   "SELECT count(), sum(amount), avg(amount), sum(qty) FROM orders WHERE status < 6",
		},
		{
			Name:    "group_by_low_card",
			VibeSQL: "SELECT status, region, COUNT(*), SUM(amount), AVG(qty) FROM orders GROUP BY status, region ORDER BY status, region",
			CHSQL:   "SELECT status, region, count(), sum(amount), avg(qty) FROM orders GROUP BY status, region ORDER BY status, region",
		},
		{
			Name:    "group_by_high_card",
			VibeSQL: "SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) DESC, customer_id ASC LIMIT 20",
			CHSQL:   "SELECT customer_id, count(), sum(amount) FROM orders GROUP BY customer_id ORDER BY sum(amount) DESC, customer_id ASC LIMIT 20",
		},
		{
			Name:    "min_max",
			VibeSQL: "SELECT MIN(amount), MAX(amount), MIN(ts), MAX(ts), MIN(qty), MAX(qty) FROM orders",
			CHSQL:   "SELECT min(amount), max(amount), min(ts), max(ts), min(qty), max(qty) FROM orders",
		},
		{
			Name:    "top_n_order_by",
			VibeSQL: "SELECT id, status, amount, qty, region FROM orders ORDER BY amount DESC, id ASC LIMIT 10",
			CHSQL:   "SELECT id, status, amount, qty, region FROM orders ORDER BY amount DESC, id ASC LIMIT 10",
		},
		{
			Name:    "point_lookup",
			VibeSQL: fmt.Sprintf("SELECT id, status, amount, qty, region, customer_id, ts FROM orders WHERE id = %d", midID),
			CHSQL:   fmt.Sprintf("SELECT id, status, amount, qty, region, customer_id, ts FROM orders WHERE id = %d", midID),
		},
		{
			Name:       "oltp_update_single",
			VibeSQL:    fmt.Sprintf("UPDATE orders SET status = 7, amount = amount + 1.0 WHERE id = %d", updateID),
			CHSQL:      fmt.Sprintf("ALTER TABLE orders UPDATE status = 7, amount = amount + 1.0 WHERE id = %d SETTINGS mutations_sync = 1", updateID),
			IsMutation: true,
			VerifySQL:  fmt.Sprintf("SELECT id, status, amount FROM orders WHERE id = %d", updateID),
		},
		{
			Name:       "oltp_delete_single",
			VibeSQL:    fmt.Sprintf("DELETE FROM orders WHERE id = %d", deleteID),
			CHSQL:      fmt.Sprintf("DELETE FROM orders WHERE id = %d SETTINGS lightweight_deletes_sync = 2", deleteID),
			IsMutation: true,
			VerifySQL:  fmt.Sprintf("SELECT COUNT(*) FROM orders WHERE id = %d", deleteID),
		},
	}
}

func percentileNS(samples []int64, q float64) int64 {
	if len(samples) == 0 {
		return 0
	}
	cp := append([]int64(nil), samples...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	idx := int(math.Ceil(float64(len(cp))*q)) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

func formatCell(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case []byte:
		return string(x)
	case float64:
		return strconv.FormatFloat(x, 'f', 6, 64)
	case float32:
		return strconv.FormatFloat(float64(x), 'f', 6, 32)
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	case string:
		return x
	default:
		return fmt.Sprint(x)
	}
}

func runVibeDB(ctx context.Context, dbPath, dataDir string, rows int64, batchSize, reps int, ioPath string) (benchReport, error) {
	rep := benchReport{
		Engine:      "vibedb",
		Mode:        "single-node embedded sql/driver (CREATE TABLE ... USING columnar / VCSB)",
		StartedUTC:  time.Now().UTC().Format(time.RFC3339Nano),
		Rows:        rows,
		Repetitions: reps,
		Status:      "failed",
	}
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		rep.Error = err.Error()
		return rep, err
	}
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		rep.Error = err.Error()
		return rep, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	rep.Version = "vibedb-embedded-columnar"

	const createDDL = `CREATE TABLE orders (
		id BIGINT PRIMARY KEY,
		status INTEGER,
		amount DOUBLE PRECISION,
		qty BIGINT,
		region TEXT,
		customer_id BIGINT,
		ts BIGINT
	) USING columnar`
	if _, err := db.ExecContext(ctx, createDDL); err != nil {
		rep.Error = fmt.Sprintf("create table: %v", err)
		return rep, err
	}

	ioBefore, okBefore := readCgroupIOStat(ioPath)
	loadStart := time.Now()
	var sb strings.Builder
	for start := int64(1); start <= rows; start += int64(batchSize) {
		end := start + int64(batchSize) - 1
		if end > rows {
			end = rows
		}
		sb.Reset()
		sb.WriteString("INSERT INTO orders (id, status, amount, qty, region, customer_id, ts) VALUES ")
		for id := start; id <= end; id++ {
			if id > start {
				sb.WriteByte(',')
			}
			r := makeRow(id)
			fmt.Fprintf(&sb, "(%d,%d,%.2f,%d,'%s',%d,%d)",
				r.ID, r.Status, r.Amount, r.Qty, r.Region, r.CustomerID, r.TS)
		}
		if _, err := db.ExecContext(ctx, sb.String()); err != nil {
			rep.Error = fmt.Sprintf("insert batch %d..%d: %v", start, end, err)
			return rep, err
		}
		if end%100000 < int64(batchSize) || end == rows {
			elapsed := time.Since(loadStart).Seconds()
			if elapsed > 0 {
				fmt.Fprintf(os.Stderr, "[vibedb] loaded %d/%d rows (%.0f rows/s)\n", end, rows, float64(end)/elapsed)
			}
		}
	}
	loadElapsed := time.Since(loadStart).Nanoseconds()
	ioAfter, okAfter := readCgroupIOStat(ioPath)

	diskBytes := dirSizeBytes(dataDir)
	rep.Load = loadReport{
		Rows:                 rows,
		BatchSize:            batchSize,
		Method:               fmt.Sprintf("batched multi-row INSERT (%d rows/stmt) via embedded sql/driver into USING columnar", batchSize),
		ElapsedNS:            loadElapsed,
		RowsPerSec:           float64(rows) / (float64(loadElapsed) / 1e9),
		DiskBytesAfterLoad:   diskBytes,
		BytesPerRowAfterLoad: float64(diskBytes) / float64(rows),
		IO:                   computeIODelta(ioBefore, okBefore, ioAfter, okAfter, loadElapsed),
	}

	execSelect := func(q string) ([][]string, error) {
		rs, err := db.QueryContext(ctx, q)
		if err != nil {
			return nil, err
		}
		defer rs.Close()
		cols, err := rs.Columns()
		if err != nil {
			return nil, err
		}
		var out [][]string
		for rs.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rs.Scan(ptrs...); err != nil {
				return nil, err
			}
			row := make([]string, len(cols))
			for i, v := range vals {
				row[i] = formatCell(v)
			}
			out = append(out, row)
		}
		return out, rs.Err()
	}

	for _, spec := range buildQueries(rows) {
		qr := queryReport{Name: spec.Name, SQL: spec.VibeSQL}
		qIOBefore, qOKBefore := readCgroupIOStat(ioPath)
		qTotalStart := time.Now()

		if spec.IsMutation {
			t0 := time.Now()
			_, err := db.ExecContext(ctx, spec.VibeSQL)
			elapsed := time.Since(t0).Nanoseconds()
			if err != nil {
				qr.Error = err.Error()
			} else {
				qr.ColdNS = elapsed
				qr.WarmNS = []int64{elapsed}
				qr.P50NS = elapsed
				qr.P99NS = elapsed
				if spec.VerifySQL != "" {
					if vrows, verr := execSelect(spec.VerifySQL); verr != nil {
						qr.Error = fmt.Sprintf("verify: %v", verr)
					} else {
						qr.RowCount = len(vrows)
						qr.SampleRows = vrows
					}
				}
			}
		} else {
			// Cold run
			t0 := time.Now()
			coldRows, err := execSelect(spec.VibeSQL)
			qr.ColdNS = time.Since(t0).Nanoseconds()
			if err != nil {
				qr.Error = err.Error()
			} else {
				qr.RowCount = len(coldRows)
				qr.SampleRows = coldRows
				qr.WarmNS = make([]int64, 0, reps)
				for i := 0; i < reps; i++ {
					ts := time.Now()
					_, werr := execSelect(spec.VibeSQL)
					dur := time.Since(ts).Nanoseconds()
					if werr != nil {
						qr.Error = werr.Error()
						break
					}
					qr.WarmNS = append(qr.WarmNS, dur)
				}
				qr.P50NS = percentileNS(qr.WarmNS, 0.50)
				qr.P99NS = percentileNS(qr.WarmNS, 0.99)
			}
		}
		qTotalElapsed := time.Since(qTotalStart).Nanoseconds()
		qIOAfter, qOKAfter := readCgroupIOStat(ioPath)
		qr.IO = computeIODelta(qIOBefore, qOKBefore, qIOAfter, qOKAfter, qTotalElapsed)
		rep.Queries = append(rep.Queries, qr)
		fmt.Fprintf(os.Stderr, "[vibedb] %s cold=%.2fms p50=%.2fms p99=%.2fms rows=%d err=%q\n",
			qr.Name, float64(qr.ColdNS)/1e6, float64(qr.P50NS)/1e6, float64(qr.P99NS)/1e6, qr.RowCount, qr.Error)
	}
	rep.Status = "complete"
	return rep, nil
}

type chClient struct {
	baseURL string
	http    *http.Client
}

func (c *chClient) exec(ctx context.Context, query string, body io.Reader) (string, error) {
	u := c.baseURL + "/?query=" + url.QueryEscape(query)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, body)
	if err != nil {
		return "", err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("clickhouse HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	return string(data), nil
}

func (c *chClient) selectTSV(ctx context.Context, query string) ([][]string, error) {
	raw, err := c.exec(ctx, query+" FORMAT TabSeparated", nil)
	if err != nil {
		return nil, err
	}
	trimmed := strings.TrimRight(raw, "\n")
	if trimmed == "" {
		return nil, nil
	}
	lines := strings.Split(trimmed, "\n")
	rows := make([][]string, 0, len(lines))
	for _, line := range lines {
		rows = append(rows, strings.Split(line, "\t"))
	}
	return rows, nil
}

func runClickHouse(ctx context.Context, endpoint, dataDir string, rows int64, batchSize, reps int, ioPath string) (benchReport, error) {
	rep := benchReport{
		Engine:      "clickhouse",
		Mode:        "single-node ClickHouse server (MergeTree ORDER BY id) via HTTP native TSV insert",
		StartedUTC:  time.Now().UTC().Format(time.RFC3339Nano),
		Rows:        rows,
		Repetitions: reps,
		Status:      "failed",
	}
	ch := &chClient{baseURL: strings.TrimRight(endpoint, "/"), http: &http.Client{Timeout: 30 * time.Minute}}
	ver, err := ch.exec(ctx, "SELECT version()", nil)
	if err != nil {
		rep.Error = fmt.Sprintf("version: %v", err)
		return rep, err
	}
	rep.Version = strings.TrimSpace(ver)

	if _, err := ch.exec(ctx, "DROP TABLE IF EXISTS orders", nil); err != nil {
		rep.Error = fmt.Sprintf("drop table: %v", err)
		return rep, err
	}
	const createDDL = `CREATE TABLE orders (
		id Int64,
		status Int32,
		amount Float64,
		qty Int64,
		region String,
		customer_id Int64,
		ts Int64
	) ENGINE = MergeTree ORDER BY id`
	if _, err := ch.exec(ctx, createDDL, nil); err != nil {
		rep.Error = fmt.Sprintf("create table: %v", err)
		return rep, err
	}

	ioBefore, okBefore := readCgroupIOStat(ioPath)
	loadStart := time.Now()
	pr, pw := io.Pipe()
	errCh := make(chan error, 1)
	go func() {
		bw := bufio.NewWriterSize(pw, 1<<20)
		var writeErr error
		for id := int64(1); id <= rows; id++ {
			r := makeRow(id)
			if _, err := fmt.Fprintf(bw, "%d\t%d\t%.2f\t%d\t%s\t%d\t%d\n",
				r.ID, r.Status, r.Amount, r.Qty, r.Region, r.CustomerID, r.TS); err != nil {
				writeErr = err
				break
			}
		}
		if writeErr == nil {
			writeErr = bw.Flush()
		}
		_ = pw.CloseWithError(writeErr)
		errCh <- writeErr
	}()
	_, insertErr := ch.exec(ctx, "INSERT INTO orders FORMAT TabSeparated", pr)
	pipeErr := <-errCh
	if insertErr != nil {
		rep.Error = fmt.Sprintf("bulk insert: %v", insertErr)
		return rep, insertErr
	}
	if pipeErr != nil {
		rep.Error = fmt.Sprintf("bulk insert stream: %v", pipeErr)
		return rep, pipeErr
	}
	loadElapsed := time.Since(loadStart).Nanoseconds()
	ioAfter, okAfter := readCgroupIOStat(ioPath)

	chTableBytes := func() int64 {
		res, err := ch.selectTSV(ctx, "SELECT coalesce(sum(bytes_on_disk), 0) FROM system.parts WHERE table = 'orders' AND active")
		if err == nil && len(res) == 1 && len(res[0]) == 1 {
			if n, perr := strconv.ParseInt(strings.TrimSpace(res[0][0]), 10, 64); perr == nil && n > 0 {
				return n
			}
		}
		if dataDir != "" {
			return dirSizeBytes(dataDir)
		}
		return 0
	}

	diskAfterLoad := chTableBytes()
	settleStart := time.Now()
	_, _ = ch.exec(ctx, "OPTIMIZE TABLE orders FINAL", nil)
	settleElapsed := time.Since(settleStart).Nanoseconds()
	diskAfterSettle := chTableBytes()

	rep.Load = loadReport{
		Rows:                   rows,
		BatchSize:              batchSize,
		Method:                 "streaming HTTP INSERT INTO orders FORMAT TabSeparated into MergeTree ORDER BY id",
		ElapsedNS:              loadElapsed,
		RowsPerSec:             float64(rows) / (float64(loadElapsed) / 1e9),
		DiskBytesAfterLoad:     diskAfterLoad,
		BytesPerRowAfterLoad:   float64(diskAfterLoad) / float64(rows),
		DiskBytesAfterSettle:   diskAfterSettle,
		BytesPerRowAfterSettle: float64(diskAfterSettle) / float64(rows),
		SettleElapsedNS:        settleElapsed,
		IO:                     computeIODelta(ioBefore, okBefore, ioAfter, okAfter, loadElapsed),
	}

	for _, spec := range buildQueries(rows) {
		qr := queryReport{Name: spec.Name, SQL: spec.CHSQL}
		qIOBefore, qOKBefore := readCgroupIOStat(ioPath)
		qTotalStart := time.Now()

		if spec.IsMutation {
			t0 := time.Now()
			_, err := ch.exec(ctx, spec.CHSQL, nil)
			elapsed := time.Since(t0).Nanoseconds()
			if err != nil {
				qr.Error = err.Error()
			} else {
				qr.ColdNS = elapsed
				qr.WarmNS = []int64{elapsed}
				qr.P50NS = elapsed
				qr.P99NS = elapsed
				if spec.VerifySQL != "" {
					if vrows, verr := ch.selectTSV(ctx, spec.VerifySQL); verr != nil {
						qr.Error = fmt.Sprintf("verify: %v", verr)
					} else {
						qr.RowCount = len(vrows)
						qr.SampleRows = vrows
					}
				}
			}
		} else {
			t0 := time.Now()
			coldRows, err := ch.selectTSV(ctx, spec.CHSQL)
			qr.ColdNS = time.Since(t0).Nanoseconds()
			if err != nil {
				qr.Error = err.Error()
			} else {
				qr.RowCount = len(coldRows)
				qr.SampleRows = coldRows
				qr.WarmNS = make([]int64, 0, reps)
				for i := 0; i < reps; i++ {
					ts := time.Now()
					_, werr := ch.selectTSV(ctx, spec.CHSQL)
					dur := time.Since(ts).Nanoseconds()
					if werr != nil {
						qr.Error = werr.Error()
						break
					}
					qr.WarmNS = append(qr.WarmNS, dur)
				}
				qr.P50NS = percentileNS(qr.WarmNS, 0.50)
				qr.P99NS = percentileNS(qr.WarmNS, 0.99)
			}
		}
		qTotalElapsed := time.Since(qTotalStart).Nanoseconds()
		qIOAfter, qOKAfter := readCgroupIOStat(ioPath)
		qr.IO = computeIODelta(qIOBefore, qOKBefore, qIOAfter, qOKAfter, qTotalElapsed)
		rep.Queries = append(rep.Queries, qr)
		fmt.Fprintf(os.Stderr, "[clickhouse] %s cold=%.2fms p50=%.2fms p99=%.2fms rows=%d err=%q\n",
			qr.Name, float64(qr.ColdNS)/1e6, float64(qr.P50NS)/1e6, float64(qr.P99NS)/1e6, qr.RowCount, qr.Error)
	}
	rep.Status = "complete"
	return rep, nil
}

func main() {
	var (
		engine    = flag.String("engine", "", "vibedb or clickhouse")
		rows      = flag.Int64("rows", 1_000_000, "number of synthetic orders rows")
		batchSize = flag.Int("batch-size", 64, "rows per multi-row INSERT batch for VibeDB (max 64 by durable batch limit)")
		reps      = flag.Int("repetitions", 5, "warm query repetitions after the cold first run")
		dbPath    = flag.String("db-path", "/data/vibe/orders.vdb", "VibeDB database file path")
		dataDir   = flag.String("data-dir", "/data/vibe", "data directory measured for disk usage")
		chURL     = flag.String("ch-url", "http://127.0.0.1:8123", "ClickHouse HTTP endpoint")
		ioPath    = flag.String("io-stat-path", defaultCgroupIOStatPath, "cgroup v2 io.stat path")
		outPath   = flag.String("output", "", "JSON report output path")
	)
	flag.Parse()
	if *engine != "vibedb" && *engine != "clickhouse" {
		fmt.Fprintln(os.Stderr, "must specify -engine vibedb|clickhouse")
		os.Exit(2)
	}
	if *rows < 10 {
		fmt.Fprintln(os.Stderr, "-rows must be >= 10")
		os.Exit(2)
	}
	if *batchSize < 1 {
		fmt.Fprintln(os.Stderr, "-batch-size must be >= 1")
		os.Exit(2)
	}
	if *reps < 1 {
		fmt.Fprintln(os.Stderr, "-repetitions must be >= 1")
		os.Exit(2)
	}
	ctx := context.Background()
	var rep benchReport
	var err error
	if *engine == "vibedb" {
		rep, err = runVibeDB(ctx, *dbPath, *dataDir, *rows, *batchSize, *reps, *ioPath)
	} else {
		rep, err = runClickHouse(ctx, *chURL, *dataDir, *rows, *batchSize, *reps, *ioPath)
	}
	encoded, mErr := json.MarshalIndent(rep, "", "  ")
	if mErr != nil {
		fmt.Fprintln(os.Stderr, mErr)
		os.Exit(1)
	}
	encoded = append(encoded, '\n')
	if *outPath != "" {
		if wErr := os.WriteFile(*outPath, encoded, 0o600); wErr != nil {
			fmt.Fprintln(os.Stderr, wErr)
			os.Exit(1)
		}
	} else {
		_, _ = os.Stdout.Write(encoded)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
