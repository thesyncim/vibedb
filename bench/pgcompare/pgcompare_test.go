package pgcompare

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestFormatComparisonTable(t *testing.T) {
	vibe := EngineReport{
		Engine: "vibedb",
		Metrics: []Metric{
			{Name: "Point SELECT", Unit: "us/op", Value: 50, Rows: 1},
			{Name: "INSERT", Unit: "ops/s", Value: 2000, Rows: 100, Higher: true},
		},
		DataDirKB:    2048,
		PeakMemoryKB: 32768,
	}
	pg := EngineReport{
		Engine: "postgres",
		Metrics: []Metric{
			{Name: "Point SELECT", Unit: "us/op", Value: 100, Rows: 1},
			{Name: "INSERT", Unit: "ops/s", Value: 1000, Rows: 100, Higher: true},
		},
		DataDirKB:    8192,
		PeakMemoryKB: 65536,
	}
	tbl := FormatComparisonTable(vibe, pg)
	for _, want := range []string{"| Point SELECT |", "2.00x", "| INSERT |", "4.00x smaller", "2.00x smaller"} {
		if !strings.Contains(tbl, want) {
			t.Fatalf("table missing %q:\n%s", want, tbl)
		}
	}
}

func TestFormatComparisonTablePostVacuum(t *testing.T) {
	vibe := EngineReport{
		Engine:       "vibedb",
		DataDirKB:    2048,
		PeakMemoryKB: 32768,
	}
	pg := EngineReport{
		Engine:              "PG (fsync)",
		DataDirKB:           10240,
		DataDirPostVacuumKB: 8192,
		PGVacuumDur:         120 * time.Millisecond,
		PeakMemoryKB:        65536,
	}
	tbl := FormatComparisonTable(vibe, pg)
	for _, want := range []string{
		"| Storage: Data dir (pre-VACUUM FULL) | 2.00 MiB | 10.00 MiB | 5.00x smaller | - |",
		"| Storage: Data dir (PG post-VACUUM FULL vs VibeDB no-VACUUM) | 2.00 MiB | 8.00 MiB | 4.00x smaller | - |",
	} {
		if !strings.Contains(tbl, want) {
			t.Fatalf("post-vacuum table missing %q:\n%s", want, tbl)
		}
	}
}

func TestVacuumFullAnalyzeStatements(t *testing.T) {
	want := []string{
		"VACUUM (FULL, ANALYZE) categories",
		"VACUUM (FULL, ANALYZE) items",
		"VACUUM (FULL, ANALYZE) orders",
		"CHECKPOINT",
	}
	got := VacuumFullAnalyzeStatements()
	if !slices.Equal(got, want) {
		t.Fatalf("VacuumFullAnalyzeStatements() = %v, want %v", got, want)
	}
}

func TestFormatMatchedComparisonTable(t *testing.T) {
	vibe := EngineReport{
		Engine: "vibedb",
		Metrics: []Metric{
			{Name: "Point SELECT", Unit: "us/op", Value: 50, Rows: 1},
			{Name: "INSERT", Unit: "ops/s", Value: 400, Rows: 100, Higher: true},
		},
		DataDirKB:    2048,
		PeakMemoryKB: 32768,
	}
	pgDef := EngineReport{
		Engine: "PG (fsync)",
		Metrics: []Metric{
			{Name: "Point SELECT", Unit: "us/op", Value: 100, Rows: 1},
			{Name: "INSERT", Unit: "ops/s", Value: 800, Rows: 100, Higher: true},
		},
		DataDirKB:    8192,
		PeakMemoryKB: 65536,
	}
	pgFull := EngineReport{
		Engine: "PG (fsync_writethrough)",
		Metrics: []Metric{
			{Name: "Point SELECT", Unit: "us/op", Value: 150, Rows: 1},
			{Name: "INSERT", Unit: "ops/s", Value: 200, Rows: 100, Higher: true},
		},
		DataDirKB:    10240,
		PeakMemoryKB: 98304,
	}
	tbl := FormatMatchedComparisonTable(vibe, pgDef, pgFull)
	for _, want := range []string{
		"PG (fsync)",
		"PG (fsync_writethrough)",
		"| Point SELECT |",
		"2.00x",
		"3.00x",
		"| INSERT |",
		"0.50x",
		"4.00x smaller",
		"5.00x smaller",
		"3.00x smaller",
	} {
		if !strings.Contains(tbl, want) {
			t.Fatalf("matched table missing %q:\n%s", want, tbl)
		}
	}
}

func TestPGCompareHelpers(t *testing.T) {
	if string(appendInt(nil, 0)) != "0" {
		t.Fatalf("appendInt(0) mismatch")
	}
	if string(appendInt(nil, 123456)) != "123456" {
		t.Fatalf("appendInt(123456) mismatch")
	}
	if n, ok := ParseRowCountSuffix("INSERT 0 42"); !ok || n != 42 {
		t.Fatalf("ParseRowCountSuffix got (%d, %v), want (42, true)", n, ok)
	}
	if _, err := decodeDataRowText([]byte{0}, "NULL"); err == nil {
		t.Fatal("decodeDataRowText accepted truncated header")
	}
	if _, err := decodeDataRowText([]byte{0, 1, 0, 0}, "NULL"); err == nil {
		t.Fatal("decodeDataRowText accepted truncated column length")
	}
	if _, err := decodeDataRowText([]byte{0, 1, 0, 0, 0, 5, 'a', 'b'}, "NULL"); err == nil {
		t.Fatal("decodeDataRowText accepted truncated column value")
	}
	row, err := decodeDataRowText([]byte{0, 2, 0, 0, 0, 2, 'o', 'k', 0xff, 0xff, 0xff, 0xff}, "<NULL>")
	if err != nil || !slices.Equal(row, []string{"ok", "<NULL>"}) {
		t.Fatalf("decodeDataRowText got (%v, %v), want ([ok <NULL>], nil)", row, err)
	}
	pgErr := parsePGError([]byte("C42P01\x00Mmissing table\x00Ddetail text"))
	if pgErr == nil || !strings.Contains(pgErr.Error(), "42P01") || !strings.Contains(pgErr.Error(), "missing table") || !strings.Contains(pgErr.Error(), "detail text") {
		t.Fatalf("parsePGError unexpected error: %v", pgErr)
	}
}

func TestPGClientSimpleRowsAndCopy(t *testing.T) {
	cConn, sConn := net.Pipe()
	defer cConn.Close()
	defer sConn.Close()

	writeMsg := func(w io.Writer, tag byte, body []byte) error {
		var hdr [5]byte
		hdr[0] = tag
		binary.BigEndian.PutUint32(hdr[1:5], uint32(len(body)+4))
		if _, err := w.Write(hdr[:]); err != nil {
			return err
		}
		if len(body) > 0 {
			_, err := w.Write(body)
			return err
		}
		return nil
	}
	readMsg := func(r *bufio.Reader) (byte, []byte, error) {
		var hdr [5]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return 0, nil, err
		}
		n := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
		buf := make([]byte, n)
		if n > 0 {
			if _, err := io.ReadFull(r, buf); err != nil {
				return 0, nil, err
			}
		}
		return hdr[0], buf, nil
	}

	errCh := make(chan error, 1)
	go func() {
		defer close(errCh)
		defer sConn.Close()
		br := bufio.NewReader(sConn)
		// Startup message.
		var lenBuf [4]byte
		if _, err := io.ReadFull(br, lenBuf[:]); err != nil {
			errCh <- err
			return
		}
		rem := make([]byte, binary.BigEndian.Uint32(lenBuf[:])-4)
		if _, err := io.ReadFull(br, rem); err != nil {
			errCh <- err
			return
		}
		if err := writeMsg(sConn, 'R', []byte{0, 0, 0, 0}); err != nil {
			errCh <- err
			return
		}
		if err := writeMsg(sConn, 'Z', []byte{'I'}); err != nil {
			errCh <- err
			return
		}

		// QuerySimpleRows.
		tag, _, err := readMsg(br)
		if err != nil || tag != 'Q' {
			errCh <- errors.New("expected Q for QuerySimpleRows")
			return
		}
		var dr bytes.Buffer
		_ = binary.Write(&dr, binary.BigEndian, uint16(2))
		_ = binary.Write(&dr, binary.BigEndian, int32(2))
		dr.WriteString("42")
		_ = binary.Write(&dr, binary.BigEndian, int32(-1))
		if err := writeMsg(sConn, 'D', dr.Bytes()); err != nil {
			errCh <- err
			return
		}
		if err := writeMsg(sConn, 'Z', []byte{'I'}); err != nil {
			errCh <- err
			return
		}

		// CopyIn.
		if tag, _, err := readMsg(br); err != nil || tag != 'Q' {
			errCh <- errors.New("expected Q for CopyIn")
			return
		}
		if err := writeMsg(sConn, 'G', []byte{0, 0, 0}); err != nil {
			errCh <- err
			return
		}
		var got bytes.Buffer
		for {
			tag, body, err := readMsg(br)
			if err != nil {
				errCh <- err
				return
			}
			if tag == 'c' {
				break
			}
			if tag != 'd' {
				errCh <- errors.New("expected d frame")
				return
			}
			got.Write(body)
		}
		if got.String() != "hello\tworld\n" {
			errCh <- errors.New("copy payload mismatch: " + got.String())
			return
		}
		if err := writeMsg(sConn, 'C', []byte("COPY 1\x00")); err != nil {
			errCh <- err
			return
		}
		if err := writeMsg(sConn, 'Z', []byte{'I'}); err != nil {
			errCh <- err
			return
		}

		// CopyOut.
		if tag, _, err := readMsg(br); err != nil || tag != 'Q' {
			errCh <- errors.New("expected Q for CopyOut")
			return
		}
		if err := writeMsg(sConn, 'd', []byte("out1\n")); err != nil {
			errCh <- err
			return
		}
		if err := writeMsg(sConn, 'd', []byte("out2\n")); err != nil {
			errCh <- err
			return
		}
		if err := writeMsg(sConn, 'Z', []byte{'I'}); err != nil {
			errCh <- err
			return
		}
	}()

	client, err := newPGClient(cConn, "postgres", "bench")
	if err != nil {
		t.Fatalf("newPGClient: %v", err)
	}
	defer client.Close()

	rows, err := client.QuerySimpleRows("SELECT 42, NULL", "<NULL>")
	if err != nil {
		t.Fatalf("QuerySimpleRows: %v", err)
	}
	if len(rows) != 1 || !slices.Equal(rows[0], []string{"42", "<NULL>"}) {
		t.Fatalf("QuerySimpleRows got %v, want [[42 <NULL>]]", rows)
	}
	n, err := client.CopyIn("COPY t FROM STDIN", []byte("hello\tworld\n"), 5)
	if err != nil || n != 1 {
		t.Fatalf("CopyIn got (%d, %v), want (1, nil)", n, err)
	}
	out, err := client.CopyOut("COPY t TO STDOUT")
	if err != nil || string(out) != "out1\nout2\n" {
		t.Fatalf("CopyOut got (%q, %v), want (%q, nil)", string(out), err, "out1\nout2\n")
	}
	if srvErr := <-errCh; srvErr != nil {
		t.Fatalf("mock server error: %v", srvErr)
	}
}

func TestPGCompareLive(t *testing.T) {
	if _, _, err := FindPostgresBinaries(); errors.Is(err, ErrPostgresNotFound) {
		t.Skip("postgres/initdb not found in PATH")
	}
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	tmpDir := t.TempDir()
	vibeBin := filepath.Join(tmpDir, "vibesrv")
	if err := BuildVibeServerBinary(repoRoot, vibeBin); err != nil {
		t.Fatal(err)
	}

	cfg := Config{
		Items:     1000,
		Groups:    50,
		Orders:    2000,
		OLTPIters: 100,
		OLAPIters: 10,
		FTSIters:  10,
		WriteOps:  25,
		Conns:     4,
		ConcOps:   40,
		Pipe:      8,
	}

	run := func(name string, start func() (*ServerProcess, error)) EngineReport {
		t.Helper()
		srv, err := start()
		if err != nil {
			t.Fatalf("%s start: %v", name, err)
		}
		client, err := DialPG(srv.Addr, srv.User, srv.Database, 5*time.Second)
		if err != nil {
			_ = srv.Stop()
			t.Fatalf("%s dial: %v", name, err)
		}
		metrics, runErr := SeedAndBenchmark(name, client, cfg)
		if runErr == nil && cfg.Conns > 0 && cfg.ConcOps > 0 {
			concMetrics, concErr := RunConcurrentBenchmarks(name, srv.Addr, srv.User, srv.Database, client, cfg)
			if concErr != nil {
				runErr = concErr
			} else {
				metrics = append(metrics, concMetrics...)
			}
		}
		_ = client.Close()
		if runErr == nil && cfg.Conns > 0 && cfg.ConcOps > 0 && (srv.UnixSocket != "" || cfg.Pipe > 0) {
			upMetrics, upErr := RunUnixAndPipelineBenchmarks(name, srv.Addr, srv.UnixSocket, srv.User, srv.Database, cfg)
			if upErr != nil {
				runErr = upErr
			} else {
				metrics = append(metrics, upMetrics...)
			}
		}
		_ = srv.Stop()
		if runErr != nil {
			t.Fatalf("%s benchmark: %v", name, runErr)
		}
		sizeKB, _ := DirSizeKB(srv.DataDir)
		return EngineReport{
			Engine:       name,
			Metrics:      metrics,
			DataDirKB:    sizeKB,
			PeakMemoryKB: srv.PeakMemoryKB(),
		}
	}

	vibeRep := run("vibedb", func() (*ServerProcess, error) {
		return StartVibeDBServer(vibeBin, tmpDir)
	})
	pgRep := run("PG (fsync)", func() (*ServerProcess, error) {
		return StartNativePostgres(tmpDir)
	})

	// Verify exact row-count parity across every workload.
	for i := range vibeRep.Metrics {
		if vibeRep.Metrics[i].Rows != pgRep.Metrics[i].Rows {
			t.Errorf("parity mismatch on %s: vibedb=%d pg(fsync)=%d",
				vibeRep.Metrics[i].Name, vibeRep.Metrics[i].Rows, pgRep.Metrics[i].Rows)
		}
	}
	if runtime.GOOS == "darwin" {
		pgFullRep := run("PG (fsync_writethrough)", func() (*ServerProcess, error) {
			return StartNativePostgresWithSync(tmpDir, "fsync_writethrough")
		})
		for i := range vibeRep.Metrics {
			if vibeRep.Metrics[i].Rows != pgFullRep.Metrics[i].Rows {
				t.Errorf("parity mismatch on %s: vibedb=%d pg(fsync_writethrough)=%d",
					vibeRep.Metrics[i].Name, vibeRep.Metrics[i].Rows, pgFullRep.Metrics[i].Rows)
			}
		}
		t.Log("\n" + FormatMatchedComparisonTable(vibeRep, pgRep, pgFullRep))
		return
	}
	t.Log("\n" + FormatComparisonTable(vibeRep, pgRep))
}
