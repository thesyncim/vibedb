// Command copycompare benchmarks COPY FROM STDIN and COPY TO STDOUT across
// TEXT, CSV, and BINARY formats between VibeDB and ephemeral PostgreSQL 18.6
// over live localhost TCP.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/bench/pgcompare"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/pgwire"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func main() {
	rows := flag.Int("rows", 100_000, "number of mixed typed rows")
	walSync := flag.String("wal-sync", "auto", "PostgreSQL wal_sync_method mode: auto (both on darwin, fsync elsewhere), both, fsync, or fsync_writethrough")
	cpuProfile := flag.String("cpuprofile", "", "write VibeDB COPY CPU profile to file")
	flag.Parse()

	syncMode := *walSync
	if syncMode == "auto" {
		if runtime.GOOS == "darwin" {
			syncMode = "both"
		} else {
			syncMode = "fsync"
		}
	}
	switch syncMode {
	case "fsync", "fsync_writethrough", "both":
	default:
		fmt.Fprintf(os.Stderr, "copycompare: invalid -wal-sync %q (want auto, both, fsync, or fsync_writethrough)\n", *walSync)
		os.Exit(2)
	}
	if (syncMode == "both" || syncMode == "fsync_writethrough") && runtime.GOOS != "darwin" {
		fmt.Fprintf(os.Stderr, "copycompare: -wal-sync=%s is only supported on darwin\n", syncMode)
		os.Exit(2)
	}

	if err := run(*rows, syncMode, *cpuProfile); err != nil {
		fmt.Fprintf(os.Stderr, "copycompare: %v\n", err)
		os.Exit(1)
	}
}

func run(rows int, syncMode, cpuProfile string) error {
	initdbPath, postgresPath, err := pgcompare.FindPostgresBinaries()
	if err != nil {
		return err
	}
	tmpDir, err := os.MkdirTemp("", "vibedb-copycmp-*")
	if err != nil {
		return fmt.Errorf("mkdirtemp: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	uptimeOut, _ := exec.Command("uptime").Output()
	fmt.Printf("Dataset: %d mixed typed rows (int64, float64, text, bool, timestamptz, NULLs, escapes)\n", rows)
	fmt.Printf("Load: %s\n", strings.TrimSpace(string(uptimeOut)))
	if runtime.GOOS == "darwin" {
		fmt.Println("Durability note: VibeDB and PostgreSQL use matched wal_sync_method modes (fsync vs fsync; fsync_writethrough vs fsync_writethrough).")
	}
	fmt.Println()

	const ddl = `CREATE TABLE events (id BIGINT PRIMARY KEY, seq BIGINT, ratio DOUBLE PRECISION, label TEXT, active BOOLEAN, ts TIMESTAMPTZ)`
	textPayload := buildTextPayload(rows)

	type pgTimings struct {
		label                         string
		textIn, csvIn, binIn          time.Duration
		textOut, csvOut, binOut       time.Duration
		textBytes, csvBytes, binBytes []byte
	}
	runPG := func(sub, method string) (pgTimings, error) {
		pgDir := filepath.Join(tmpDir, sub)
		if err := os.MkdirAll(pgDir, 0o700); err != nil {
			return pgTimings{}, fmt.Errorf("mkdir %s: %w", pgDir, err)
		}
		pgAddr, stopPG, err := startPostgresWithSync(initdbPath, postgresPath, pgDir, method)
		if err != nil {
			return pgTimings{}, fmt.Errorf("start pg (%s): %w", method, err)
		}
		defer stopPG()

		pgConn, err := pgcompare.DialPG(pgAddr, "postgres", "postgres", 5*time.Second)
		if err != nil {
			return pgTimings{}, fmt.Errorf("dial pg (%s): %w", method, err)
		}
		defer pgConn.Close()

		if _, err := pgConn.ExecSimple(ddl); err != nil {
			return pgTimings{}, fmt.Errorf("pg ddl (%s): %w", method, err)
		}
		t0 := time.Now()
		if n, err := pgConn.CopyIn(`COPY events (id, seq, ratio, label, active, ts) FROM STDIN WITH (FORMAT text)`, textPayload, 64<<10); err != nil || n != int64(rows) {
			return pgTimings{}, fmt.Errorf("pg seed text (%s) failed n=%d err=%w", method, n, err)
		}
		res := pgTimings{label: "PG 18.6 (" + method + ")", textIn: time.Since(t0), textBytes: textPayload}

		var e error
		res.textOut, res.textBytes, e = benchCopyTo(pgConn, `COPY events (id, seq, ratio, label, active, ts) TO STDOUT WITH (FORMAT text)`)
		if e != nil {
			return pgTimings{}, fmt.Errorf("pg export text (%s): %w", method, e)
		}
		res.csvOut, res.csvBytes, e = benchCopyTo(pgConn, `COPY events (id, seq, ratio, label, active, ts) TO STDOUT WITH (FORMAT csv)`)
		if e != nil {
			return pgTimings{}, fmt.Errorf("pg export csv (%s): %w", method, e)
		}
		res.binOut, res.binBytes, e = benchCopyTo(pgConn, `COPY events (id, seq, ratio, label, active, ts) TO STDOUT WITH (FORMAT binary)`)
		if e != nil {
			return pgTimings{}, fmt.Errorf("pg export binary (%s): %w", method, e)
		}

		if _, err := pgConn.ExecSimple(`TRUNCATE TABLE events`); err != nil {
			return pgTimings{}, fmt.Errorf("pg truncate before csv (%s): %w", method, err)
		}
		t0 = time.Now()
		if n, err := pgConn.CopyIn(`COPY events (id, seq, ratio, label, active, ts) FROM STDIN WITH (FORMAT csv)`, res.csvBytes, 64<<10); err != nil || n != int64(rows) {
			return pgTimings{}, fmt.Errorf("pg import csv (%s) n=%d err=%w", method, n, err)
		}
		res.csvIn = time.Since(t0)

		if _, err := pgConn.ExecSimple(`TRUNCATE TABLE events`); err != nil {
			return pgTimings{}, fmt.Errorf("pg truncate before binary (%s): %w", method, err)
		}
		t0 = time.Now()
		if n, err := pgConn.CopyIn(`COPY events (id, seq, ratio, label, active, ts) FROM STDIN WITH (FORMAT binary)`, res.binBytes, 64<<10); err != nil || n != int64(rows) {
			return pgTimings{}, fmt.Errorf("pg import binary (%s) n=%d err=%w", method, n, err)
		}
		res.binIn = time.Since(t0)
		return res, nil
	}

	var pgRuns []pgTimings
	switch syncMode {
	case "fsync":
		r, err := runPG("pg-fsync", "fsync")
		if err != nil {
			return err
		}
		pgRuns = append(pgRuns, r)
	case "fsync_writethrough":
		r, err := runPG("pg-wt", "fsync_writethrough")
		if err != nil {
			return err
		}
		pgRuns = append(pgRuns, r)
	case "both":
		r1, err := runPG("pg-fsync", "fsync")
		if err != nil {
			return err
		}
		r2, err := runPG("pg-wt", "fsync_writethrough")
		if err != nil {
			return err
		}
		pgRuns = append(pgRuns, r1, r2)
	}
	pgCSVBytes := pgRuns[0].csvBytes
	pgBinBytes := pgRuns[0].binBytes
	pgTextBytes := pgRuns[0].textBytes

	// Match VibeDB's wal_sync_method to the first requested PG sync mode
	// (or each PG mode individually when comparing both).
	vibeSyncMethod := pageio.DefaultWALSyncMethod().String()
	if syncMode == "fsync" || syncMode == "fsync_writethrough" {
		vibeSyncMethod = syncMode
	}
	if m, err := pageio.ParseWALSyncMethod(vibeSyncMethod); err != nil {
		return fmt.Errorf("parse wal sync method %q: %w", vibeSyncMethod, err)
	} else if err := pageio.SetDefaultWALSyncMethod(m); err != nil {
		return fmt.Errorf("set wal sync method %q: %w", vibeSyncMethod, err)
	}
	// Start VibeDB live TCP pgwire server.
	vibeAddr, stopVibe, err := startVibeDB(tmpDir)
	if err != nil {
		return fmt.Errorf("start vibedb: %w", err)
	}
	defer stopVibe()

	vibeConn, err := pgcompare.DialPG(vibeAddr, "postgres", "bench", 5*time.Second)
	if err != nil {
		return fmt.Errorf("dial vibedb: %w", err)
	}
	defer vibeConn.Close()

	if _, err := vibeConn.ExecSimple(ddl); err != nil {
		return fmt.Errorf("vibedb ddl: %w", err)
	}

	type cell struct {
		name      string
		fmtName   string
		dir       string
		payload   []byte
		vibeDur   time.Duration
		vibeErr   error
		vibeBytes int
	}

	cells := []cell{
		{name: "TEXT import", fmtName: "text", dir: "FROM", payload: textPayload},
		{name: "CSV import", fmtName: "csv", dir: "FROM", payload: pgCSVBytes},
		{name: "BINARY import", fmtName: "binary", dir: "FROM", payload: pgBinBytes},
		{name: "TEXT export", fmtName: "text", dir: "TO", payload: pgTextBytes},
		{name: "CSV export", fmtName: "csv", dir: "TO", payload: pgCSVBytes},
		{name: "BINARY export", fmtName: "binary", dir: "TO", payload: pgBinBytes},
	}

	if cpuProfile != "" {
		profFile, err := os.Create(cpuProfile)
		if err != nil {
			return fmt.Errorf("create cpuprofile: %w", err)
		}
		defer profFile.Close()
		if err := pprof.StartCPUProfile(profFile); err != nil {
			return fmt.Errorf("start cpuprofile: %w", err)
		}
		defer pprof.StopCPUProfile()
	}

	// Run VibeDB imports & exports, ensuring exports always read a full table.
	for i := range cells {
		cl := &cells[i]
		if cl.dir == "FROM" {
			if i > 0 {
				if _, err := vibeConn.ExecSimple(`DELETE FROM events`); err != nil {
					return fmt.Errorf("vibedb clear before %s: %w", cl.name, err)
				}
			}
			q := fmt.Sprintf(`COPY events (id, seq, ratio, label, active, ts) FROM STDIN WITH (FORMAT %s)`, cl.fmtName)
			start := time.Now()
			n, err := vibeConn.CopyIn(q, cl.payload, 64<<10)
			cl.vibeDur = time.Since(start)
			cl.vibeErr = err
			if err == nil && n != int64(rows) {
				cl.vibeErr = fmt.Errorf("row count mismatch: got %d want %d", n, rows)
			}
			if err == nil {
				cl.vibeBytes = len(cl.payload)
			}
		} else {
			if cnt, cErr := queryInt(vibeConn, `SELECT COUNT(*) FROM events`); cErr != nil || cnt != int64(rows) {
				if _, dErr := vibeConn.ExecSimple(`DELETE FROM events`); dErr != nil {
					cl.vibeErr = dErr
					continue
				}
				if _, sErr := vibeConn.CopyIn(`COPY events (id, seq, ratio, label, active, ts) FROM STDIN WITH (FORMAT text)`, textPayload, 64<<10); sErr != nil {
					cl.vibeErr = sErr
					continue
				}
			}
			q := fmt.Sprintf(`COPY events (id, seq, ratio, label, active, ts) TO STDOUT WITH (FORMAT %s)`, cl.fmtName)
			dur, out, err := benchCopyTo(vibeConn, q)
			cl.vibeDur = dur
			cl.vibeErr = err
			cl.vibeBytes = len(out)
		}
	}

	for rIdx, pg := range pgRuns {
		if rIdx > 0 {
			fmt.Println()
		}
		pgDurs := []time.Duration{pg.textIn, pg.csvIn, pg.binIn, pg.textOut, pg.csvOut, pg.binOut}
		fmt.Printf("### %s\n\n", pg.label)
		fmt.Println("| Cell | VibeDB rows/s | VibeDB MB/s | PG 18.6 rows/s | PG 18.6 MB/s | Speedup | Payload |")
		fmt.Println("|---|---:|---:|---:|---:|---:|---:|")
		for i, cl := range cells {
			pgRPS := float64(rows) / pgDurs[i].Seconds()
			pgMBs := (float64(len(cl.payload)) / (1024 * 1024)) / pgDurs[i].Seconds()
			if cl.vibeErr != nil {
				fmt.Printf("| %s | ERR (%s) | - | %.0f | %.1f | - | %.2f MiB |\n",
					cl.name, cl.vibeErr, pgRPS, pgMBs, float64(len(cl.payload))/(1024*1024))
				continue
			}
			vRPS := float64(rows) / cl.vibeDur.Seconds()
			vMBs := (float64(cl.vibeBytes) / (1024 * 1024)) / cl.vibeDur.Seconds()
			fmt.Printf("| %s | %.0f | %.1f | %.0f | %.1f | **%.2fx** | %.2f MiB |\n",
				cl.name, vRPS, vMBs, pgRPS, pgMBs, vRPS/pgRPS, float64(cl.vibeBytes)/(1024*1024))
		}
	}
	uptimeEnd, _ := exec.Command("uptime").Output()
	fmt.Printf("\nEnd load: %s\n", strings.TrimSpace(string(uptimeEnd)))
	return nil
}

func queryInt(c *pgcompare.PGClient, q string) (int64, error) {
	rows, first, err := c.QuerySimpleFirstRow(q)
	if err != nil {
		return 0, err
	}
	if rows == 0 || len(first) == 0 {
		return 0, nil
	}
	return strconv.ParseInt(first[0], 10, 64)
}

func benchCopyTo(c *pgcompare.PGClient, q string) (time.Duration, []byte, error) {
	start := time.Now()
	out, err := c.CopyOut(q)
	return time.Since(start), out, err
}

func buildTextPayload(rows int) []byte {
	var buf bytes.Buffer
	buf.Grow(rows * 72)
	for i := 1; i <= rows; i++ {
		buf.WriteString(strconv.Itoa(i))
		buf.WriteByte('\t')
		buf.WriteString(strconv.Itoa(i * 17))
		buf.WriteByte('\t')
		if i%10 == 0 {
			buf.WriteString(`\N`)
		} else {
			buf.WriteString(strconv.FormatFloat(float64(i)*0.125, 'g', -1, 64))
		}
		buf.WriteByte('\t')
		if i%13 == 0 {
			buf.WriteString(`\N`)
		} else if i%7 == 0 {
			buf.WriteString(`item\twith\n"quotes"\\esc_`)
			buf.WriteString(strconv.Itoa(i))
		} else {
			buf.WriteString("payload_row_")
			buf.WriteString(strconv.Itoa(i % 256))
		}
		buf.WriteByte('\t')
		if i%2 == 0 {
			buf.WriteByte('t')
		} else {
			buf.WriteByte('f')
		}
		buf.WriteByte('\t')
		if i%11 == 0 {
			buf.WriteString(`\N`)
		} else {
			sec := int64(i % 86400)
			h := sec / 3600
			m := (sec % 3600) / 60
			s := sec % 60
			fmt.Fprintf(&buf, "2026-01-15 %02d:%02d:%02d+00", h, m, s)
		}
		buf.WriteByte('\n')
	}
	return buf.Bytes()
}

// --- Ephemeral PG 18.6 and VibeDB servers ------------------------------------

func freePort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	p := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return p, nil
}

func startPostgresWithSync(initdbPath, postgresPath, baseDir, walSyncMethod string) (string, func(), error) {
	dataDir := filepath.Join(baseDir, "pgdata")
	var initOut bytes.Buffer
	initCmd := exec.Command(initdbPath, "-D", dataDir, "-U", "postgres", "--auth=trust", "--encoding=UTF8", "--locale=C", "--no-sync")
	initCmd.Stdout = &initOut
	initCmd.Stderr = &initOut
	if err := initCmd.Run(); err != nil {
		return "", nil, fmt.Errorf("initdb: %w\n%s", err, initOut.String())
	}
	port, err := freePort()
	if err != nil {
		return "", nil, err
	}
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	var pgLog bytes.Buffer
	args := []string{
		"-D", dataDir,
		"-h", "127.0.0.1",
		"-p", strconv.Itoa(port),
		"-k", "",
		"-c", "fsync=on",
		"-c", "synchronous_commit=on",
		"-c", "shared_buffers=128MB",
		"-c", "work_mem=32MB",
		"-c", "logging_collector=off",
	}
	if walSyncMethod != "" {
		args = append(args, "-c", "wal_sync_method="+walSyncMethod)
	}
	cmd := exec.Command(postgresPath, args...)
	cmd.Stdout = &pgLog
	cmd.Stderr = &pgLog
	if err := cmd.Start(); err != nil {
		return "", nil, err
	}
	stop := func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_, _ = cmd.Process.Wait()
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		c, err := pgcompare.DialPG(addr, "postgres", "postgres", 5*time.Second)
		if err == nil {
			_ = c.Close()
			return addr, stop, nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	stop()
	return "", nil, fmt.Errorf("postgres not ready:\n%s", pgLog.String())
}

func startVibeDB(baseDir string) (string, func(), error) {
	dir := filepath.Join(baseDir, "vibedata")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", nil, err
	}
	db, err := sqldriver.Open(filepath.Join(dir, "catalog.db"))
	if err != nil {
		return "", nil, err
	}
	srv, err := pgwire.NewServer(db, pgwire.Options{
		Auth:     pgwire.Trust(),
		Database: "bench",
	})
	if err != nil {
		_ = db.Close()
		return "", nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = db.Close()
		return "", nil, err
	}
	go func() { _ = srv.Serve(ln) }()
	stop := func() {
		_ = srv.Close()
		_ = ln.Close()
		_ = db.Close()
	}
	return ln.Addr().String(), stop, nil
}
