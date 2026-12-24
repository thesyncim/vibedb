// Command copycompare benchmarks COPY FROM STDIN and COPY TO STDOUT across
// TEXT, CSV, and BINARY formats between VibeDB and ephemeral PostgreSQL 18.6
// over live localhost TCP.
package main

import (
	"bytes"
	"encoding/binary"
	"errors"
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

	initdbPath, postgresPath, err := findPostgresBinaries()
	if err != nil {
		fmt.Fprintf(os.Stderr, "copycompare: %v\n", err)
		os.Exit(1)
	}
	tmpDir, err := os.MkdirTemp("", "vibedb-copycmp-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "copycompare: mkdirtemp: %v\n", err)
		os.Exit(1)
	}
	defer os.RemoveAll(tmpDir)

	uptimeOut, _ := exec.Command("uptime").Output()
	fmt.Printf("Dataset: %d mixed typed rows (int64, float64, text, bool, timestamptz, NULLs, escapes)\n", *rows)
	fmt.Printf("Load: %s\n", strings.TrimSpace(string(uptimeOut)))
	if runtime.GOOS == "darwin" {
		fmt.Println("Durability note: VibeDB and PostgreSQL use matched wal_sync_method modes (fsync vs fsync; fsync_writethrough vs fsync_writethrough).")
	}
	fmt.Println()

	const ddl = `CREATE TABLE events (id BIGINT PRIMARY KEY, seq BIGINT, ratio DOUBLE PRECISION, label TEXT, active BOOLEAN, ts TIMESTAMPTZ)`
	textPayload := buildTextPayload(*rows)

	type pgTimings struct {
		label                         string
		textIn, csvIn, binIn          time.Duration
		textOut, csvOut, binOut       time.Duration
		textBytes, csvBytes, binBytes []byte
	}
	runPG := func(sub, method string) pgTimings {
		pgDir := filepath.Join(tmpDir, sub)
		if err := os.MkdirAll(pgDir, 0o700); err != nil {
			fmt.Fprintf(os.Stderr, "copycompare: mkdir %s: %v\n", pgDir, err)
			os.Exit(1)
		}
		pgAddr, stopPG, err := startPostgresWithSync(initdbPath, postgresPath, pgDir, method)
		if err != nil {
			fmt.Fprintf(os.Stderr, "copycompare: start pg (%s): %v\n", method, err)
			os.Exit(1)
		}
		defer stopPG()

		pgConn, err := dialPG(pgAddr, "postgres", "postgres")
		if err != nil {
			fmt.Fprintf(os.Stderr, "copycompare: dial pg (%s): %v\n", method, err)
			os.Exit(1)
		}
		defer pgConn.Close()

		if _, err := pgConn.execSimple(ddl); err != nil {
			fmt.Fprintf(os.Stderr, "copycompare: pg ddl (%s): %v\n", method, err)
			os.Exit(1)
		}
		t0 := time.Now()
		if n, err := pgConn.copyFrom(`COPY events (id, seq, ratio, label, active, ts) FROM STDIN WITH (FORMAT text)`, textPayload); err != nil || n != int64(*rows) {
			fmt.Fprintf(os.Stderr, "copycompare: pg seed text (%s) failed n=%d err=%v\n", method, n, err)
			os.Exit(1)
		}
		res := pgTimings{label: "PG 18.6 (" + method + ")", textIn: time.Since(t0), textBytes: textPayload}

		var e error
		res.textOut, res.textBytes, e = pgConn.benchCopyTo(`COPY events (id, seq, ratio, label, active, ts) TO STDOUT WITH (FORMAT text)`)
		if e != nil {
			fmt.Fprintf(os.Stderr, "copycompare: pg export text (%s): %v\n", method, e)
			os.Exit(1)
		}
		res.csvOut, res.csvBytes, e = pgConn.benchCopyTo(`COPY events (id, seq, ratio, label, active, ts) TO STDOUT WITH (FORMAT csv)`)
		if e != nil {
			fmt.Fprintf(os.Stderr, "copycompare: pg export csv (%s): %v\n", method, e)
			os.Exit(1)
		}
		res.binOut, res.binBytes, e = pgConn.benchCopyTo(`COPY events (id, seq, ratio, label, active, ts) TO STDOUT WITH (FORMAT binary)`)
		if e != nil {
			fmt.Fprintf(os.Stderr, "copycompare: pg export binary (%s): %v\n", method, e)
			os.Exit(1)
		}

		_, _ = pgConn.execSimple(`TRUNCATE TABLE events`)
		t0 = time.Now()
		if n, err := pgConn.copyFrom(`COPY events (id, seq, ratio, label, active, ts) FROM STDIN WITH (FORMAT csv)`, res.csvBytes); err != nil || n != int64(*rows) {
			fmt.Fprintf(os.Stderr, "copycompare: pg import csv (%s) n=%d err=%v\n", method, n, err)
			os.Exit(1)
		}
		res.csvIn = time.Since(t0)

		_, _ = pgConn.execSimple(`TRUNCATE TABLE events`)
		t0 = time.Now()
		if n, err := pgConn.copyFrom(`COPY events (id, seq, ratio, label, active, ts) FROM STDIN WITH (FORMAT binary)`, res.binBytes); err != nil || n != int64(*rows) {
			fmt.Fprintf(os.Stderr, "copycompare: pg import binary (%s) n=%d err=%v\n", method, n, err)
			os.Exit(1)
		}
		res.binIn = time.Since(t0)
		return res
	}

	var pgRuns []pgTimings
	switch syncMode {
	case "fsync":
		pgRuns = append(pgRuns, runPG("pg-fsync", "fsync"))
	case "fsync_writethrough":
		pgRuns = append(pgRuns, runPG("pg-wt", "fsync_writethrough"))
	case "both":
		pgRuns = append(pgRuns, runPG("pg-fsync", "fsync"), runPG("pg-wt", "fsync_writethrough"))
	}
	pgCSVBytes := pgRuns[0].csvBytes
	pgBinBytes := pgRuns[0].binBytes
	pgTextBytes := pgRuns[0].textBytes

	// Match VibeDB's wal_sync_method to the first requested PG sync mode
	// (or each PG mode individually when comparing both).
	vibeSyncMethod := pgRuns[0].label
	if syncMode == "fsync_writethrough" {
		vibeSyncMethod = "fsync_writethrough"
	} else if syncMode == "fsync" {
		vibeSyncMethod = "fsync"
	} else {
		vibeSyncMethod = pageio.DefaultWALSyncMethod().String()
	}
	if m, err := pageio.ParseWALSyncMethod(vibeSyncMethod); err == nil {
		_ = pageio.SetDefaultWALSyncMethod(m)
	}
	// Start VibeDB live TCP pgwire server.
	vibeAddr, stopVibe, err := startVibeDB(tmpDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "copycompare: start vibedb: %v\n", err)
		os.Exit(1)
	}
	defer stopVibe()

	vibeConn, err := dialPG(vibeAddr, "postgres", "bench")
	if err != nil {
		fmt.Fprintf(os.Stderr, "copycompare: dial vibedb: %v\n", err)
		os.Exit(1)
	}
	defer vibeConn.Close()

	if _, err := vibeConn.execSimple(ddl); err != nil {
		fmt.Fprintf(os.Stderr, "copycompare: vibedb ddl: %v\n", err)
		os.Exit(1)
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

	var profFile *os.File
	if *cpuProfile != "" {
		profFile, err = os.Create(*cpuProfile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "copycompare: create cpuprofile: %v\n", err)
			os.Exit(1)
		}
		if err := pprof.StartCPUProfile(profFile); err != nil {
			_ = profFile.Close()
			fmt.Fprintf(os.Stderr, "copycompare: start cpuprofile: %v\n", err)
			os.Exit(1)
		}
	}

	// Run VibeDB imports & exports, ensuring exports always read a full table.
	for i := range cells {
		cl := &cells[i]
		if cl.dir == "FROM" {
			if i > 0 {
				if _, err := vibeConn.execSimple(`DELETE FROM events`); err != nil {
					fmt.Fprintf(os.Stderr, "copycompare: vibedb clear before %s: %v\n", cl.name, err)
					os.Exit(1)
				}
			}
			q := fmt.Sprintf(`COPY events (id, seq, ratio, label, active, ts) FROM STDIN WITH (FORMAT %s)`, cl.fmtName)
			start := time.Now()
			n, err := vibeConn.copyFrom(q, cl.payload)
			cl.vibeDur = time.Since(start)
			cl.vibeErr = err
			if err == nil && n != int64(*rows) {
				cl.vibeErr = fmt.Errorf("row count mismatch: got %d want %d", n, *rows)
			}
			if err == nil {
				cl.vibeBytes = len(cl.payload)
			}
		} else {
			if cnt, cErr := vibeConn.queryInt(`SELECT COUNT(*) FROM events`); cErr != nil || cnt != int64(*rows) {
				_, _ = vibeConn.execSimple(`DELETE FROM events`)
				if _, sErr := vibeConn.copyFrom(`COPY events (id, seq, ratio, label, active, ts) FROM STDIN WITH (FORMAT text)`, textPayload); sErr != nil {
					cl.vibeErr = sErr
					continue
				}
			}
			q := fmt.Sprintf(`COPY events (id, seq, ratio, label, active, ts) TO STDOUT WITH (FORMAT %s)`, cl.fmtName)
			dur, out, err := vibeConn.benchCopyTo(q)
			cl.vibeDur = dur
			cl.vibeErr = err
			cl.vibeBytes = len(out)
		}
	}

	if profFile != nil {
		pprof.StopCPUProfile()
		_ = profFile.Close()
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
			pgRPS := float64(*rows) / pgDurs[i].Seconds()
			pgMBs := (float64(len(cl.payload)) / (1024 * 1024)) / pgDurs[i].Seconds()
			if cl.vibeErr != nil {
				fmt.Printf("| %s | ERR (%s) | - | %.0f | %.1f | - | %.2f MiB |\n",
					cl.name, cl.vibeErr, pgRPS, pgMBs, float64(len(cl.payload))/(1024*1024))
				continue
			}
			vRPS := float64(*rows) / cl.vibeDur.Seconds()
			vMBs := (float64(cl.vibeBytes) / (1024 * 1024)) / cl.vibeDur.Seconds()
			fmt.Printf("| %s | %.0f | %.1f | %.0f | %.1f | **%.2fx** | %.2f MiB |\n",
				cl.name, vRPS, vMBs, pgRPS, pgMBs, vRPS/pgRPS, float64(cl.vibeBytes)/(1024*1024))
		}
	}
	uptimeEnd, _ := exec.Command("uptime").Output()
	fmt.Printf("\nEnd load: %s\n", strings.TrimSpace(string(uptimeEnd)))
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

// --- Minimal live PGv3 TCP client --------------------------------------------

type pgClient struct {
	conn net.Conn
	rbuf []byte
	rpos int
	rlen int
}

func dialPG(addr, user, db string) (*pgClient, error) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	c := &pgClient{conn: conn, rbuf: make([]byte, 128<<10)}
	var startup bytes.Buffer
	_ = binary.Write(&startup, binary.BigEndian, int32(0))
	_ = binary.Write(&startup, binary.BigEndian, int32(196608))
	startup.WriteString("user\x00" + user + "\x00database\x00" + db + "\x00\x00")
	b := startup.Bytes()
	binary.BigEndian.PutUint32(b[:4], uint32(len(b)))
	if _, err := conn.Write(b); err != nil {
		_ = conn.Close()
		return nil, err
	}
	for {
		tag, body, err := c.readMsg()
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
		switch tag {
		case 'R':
			if len(body) >= 4 && binary.BigEndian.Uint32(body[:4]) != 0 {
				_ = conn.Close()
				return nil, fmt.Errorf("unsupported auth type %d", binary.BigEndian.Uint32(body[:4]))
			}
		case 'Z':
			return c, nil
		case 'E':
			_ = conn.Close()
			return nil, parsePGError(body)
		}
	}
}

func (c *pgClient) Close() error {
	_, _ = c.conn.Write([]byte{'X', 0, 0, 0, 4})
	return c.conn.Close()
}

func (c *pgClient) readExact(dst []byte) error {
	off := 0
	for off < len(dst) {
		if c.rpos < c.rlen {
			n := copy(dst[off:], c.rbuf[c.rpos:c.rlen])
			c.rpos += n
			off += n
			continue
		}
		if len(dst)-off >= len(c.rbuf) {
			n, err := c.conn.Read(dst[off:])
			if n > 0 {
				off += n
			}
			if err != nil {
				return err
			}
			continue
		}
		n, err := c.conn.Read(c.rbuf)
		if n > 0 {
			c.rpos = 0
			c.rlen = n
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *pgClient) readMsg() (byte, []byte, error) {
	var hdr [5]byte
	if err := c.readExact(hdr[:]); err != nil {
		return 0, nil, err
	}
	n := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
	if n < 0 {
		return 0, nil, fmt.Errorf("negative pg message length %d", n)
	}
	body := make([]byte, n)
	if n > 0 {
		if err := c.readExact(body); err != nil {
			return 0, nil, err
		}
	}
	return hdr[0], body, nil
}

func (c *pgClient) sendMsg(tag byte, body []byte) error {
	var hdr [5]byte
	hdr[0] = tag
	binary.BigEndian.PutUint32(hdr[1:5], uint32(len(body)+4))
	if _, err := c.conn.Write(hdr[:]); err != nil {
		return err
	}
	if len(body) > 0 {
		_, err := c.conn.Write(body)
		return err
	}
	return nil
}

func (c *pgClient) queryInt(q string) (int64, error) {
	if err := c.sendMsg('Q', append([]byte(q), 0)); err != nil {
		return 0, err
	}
	var val int64
	var qErr error
	for {
		tag, body, err := c.readMsg()
		if err != nil {
			return 0, err
		}
		switch tag {
		case 'D':
			if len(body) >= 6 {
				flen := int(int32(binary.BigEndian.Uint32(body[2:6])))
				if flen > 0 && 6+flen <= len(body) {
					if n, err := strconv.ParseInt(string(body[6:6+flen]), 10, 64); err == nil {
						val = n
					}
				}
			}
		case 'E':
			qErr = parsePGError(body)
		case 'Z':
			return val, qErr
		}
	}
}

func (c *pgClient) execSimple(q string) (int64, error) {
	if err := c.sendMsg('Q', append([]byte(q), 0)); err != nil {
		return 0, err
	}
	var count int64
	var qErr error
	for {
		tag, body, err := c.readMsg()
		if err != nil {
			return 0, err
		}
		switch tag {
		case 'D':
			count++
		case 'C':
			s := strings.TrimRight(string(body), "\x00")
			if idx := strings.LastIndexByte(s, ' '); idx >= 0 {
				if n, err := strconv.ParseInt(s[idx+1:], 10, 64); err == nil {
					count = n
				}
			}
		case 'E':
			qErr = parsePGError(body)
		case 'Z':
			return count, qErr
		}
	}
}

func (c *pgClient) copyFrom(q string, payload []byte) (int64, error) {
	if err := c.sendMsg('Q', append([]byte(q), 0)); err != nil {
		return 0, err
	}
	var qErr error
	for {
		tag, body, err := c.readMsg()
		if err != nil {
			return 0, err
		}
		switch tag {
		case 'G':
			goto sendData
		case 'E':
			qErr = parsePGError(body)
		case 'Z':
			return 0, qErr
		}
	}
sendData:
	const chunk = 64 << 10
	for off := 0; off < len(payload); off += chunk {
		end := off + chunk
		if end > len(payload) {
			end = len(payload)
		}
		if err := c.sendMsg('d', payload[off:end]); err != nil {
			return 0, err
		}
	}
	if err := c.sendMsg('c', nil); err != nil {
		return 0, err
	}
	var count int64
	for {
		tag, body, err := c.readMsg()
		if err != nil {
			return 0, err
		}
		switch tag {
		case 'C':
			s := strings.TrimRight(string(body), "\x00")
			if idx := strings.LastIndexByte(s, ' '); idx >= 0 {
				if n, err := strconv.ParseInt(s[idx+1:], 10, 64); err == nil {
					count = n
				}
			}
		case 'E':
			qErr = parsePGError(body)
		case 'Z':
			return count, qErr
		}
	}
}

func (c *pgClient) benchCopyTo(q string) (time.Duration, []byte, error) {
	start := time.Now()
	if err := c.sendMsg('Q', append([]byte(q), 0)); err != nil {
		return 0, nil, err
	}
	var out bytes.Buffer
	var qErr error
	for {
		tag, body, err := c.readMsg()
		if err != nil {
			return 0, nil, err
		}
		switch tag {
		case 'd':
			out.Write(body)
		case 'E':
			qErr = parsePGError(body)
		case 'Z':
			return time.Since(start), out.Bytes(), qErr
		}
	}
}

func parsePGError(body []byte) error {
	msg := "pg error"
	for i := 0; i < len(body) && body[i] != 0; {
		k := body[i]
		i++
		end := bytes.IndexByte(body[i:], 0)
		if end < 0 {
			break
		}
		if k == 'M' {
			msg = string(body[i : i+end])
		}
		i += end + 1
	}
	return errors.New(msg)
}

// --- Ephemeral PG 18.6 and VibeDB servers ------------------------------------

func findPostgresBinaries() (string, string, error) {
	ip, e1 := exec.LookPath("initdb")
	pp, e2 := exec.LookPath("postgres")
	if e1 == nil && e2 == nil {
		return ip, pp, nil
	}
	for _, dir := range []string{"/opt/homebrew/bin", "/usr/local/bin"} {
		ip = filepath.Join(dir, "initdb")
		pp = filepath.Join(dir, "postgres")
		if _, err1 := os.Stat(ip); err1 == nil {
			if _, err2 := os.Stat(pp); err2 == nil {
				return ip, pp, nil
			}
		}
	}
	return "", "", errors.New("initdb/postgres not found")
}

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
		c, err := dialPG(addr, "postgres", "postgres")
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
