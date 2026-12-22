package pgdiff_test

import (
	"context"
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/pgdiff"
	"github.com/thesyncim/vibedb/pgwire"
	vibedriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

func TestParseDSN(t *testing.T) {
	t.Run("url", func(t *testing.T) {
		cfg, err := pgdiff.ParseDSN("postgres://alice:s3cr3t@127.0.0.1:15432/testdb?application_name=diff")
		if err != nil {
			t.Fatalf("ParseDSN url: %v", err)
		}
		if cfg.Host != "127.0.0.1" || cfg.Port != "15432" || cfg.User != "alice" ||
			cfg.Password != "s3cr3t" || cfg.Database != "testdb" || cfg.ApplicationName != "diff" {
			t.Fatalf("unexpected cfg: %+v", cfg)
		}
	})

	t.Run("libpq_kv", func(t *testing.T) {
		cfg, err := pgdiff.ParseDSN("host=localhost port=5433 user=pg password='my pass' dbname=regression")
		if err != nil {
			t.Fatalf("ParseDSN libpq: %v", err)
		}
		if cfg.Host != "localhost" || cfg.Port != "5433" || cfg.User != "pg" ||
			cfg.Password != "my pass" || cfg.Database != "regression" {
			t.Fatalf("unexpected cfg: %+v", cfg)
		}
	})

	t.Run("empty_fails", func(t *testing.T) {
		if _, err := pgdiff.ParseDSN("   "); err == nil {
			t.Fatal("expected error on empty DSN")
		}
	})

	t.Run("unsupported_sslmode_fails", func(t *testing.T) {
		if _, err := pgdiff.ParseDSN("postgres://u:p@127.0.0.1:5432/db?sslmode=require"); err == nil {
			t.Fatal("expected error on sslmode=require")
		}
		if _, err := pgdiff.ParseDSN("host=127.0.0.1 sslmode=verify-full"); err == nil {
			t.Fatal("expected error on libpq sslmode=verify-full")
		}
		if _, err := pgdiff.ParseDSN("postgres://u:p@127.0.0.1:5432/db?sslmode=disable"); err != nil {
			t.Fatalf("expected sslmode=disable to succeed, got %v", err)
		}
	})
}

func TestCanonicalizeAndCompare(t *testing.T) {
	t.Run("null_vs_string_NULL_never_equal", func(t *testing.T) {
		pgRes := pgdiff.QueryResult{
			Columns: []pgdiff.ColumnDesc{{Name: "a", TypeOID: pgdiff.OIDText}},
			Rows:    [][]pgdiff.Cell{{{Null: true}}},
		}
		vibeStrNull := pgdiff.QueryResult{
			Columns: []pgdiff.ColumnDesc{{Name: "a", TypeOID: pgdiff.OIDJSON}},
			Rows:    [][]pgdiff.Cell{{{Raw: []byte(`"NULL"`)}}},
		}
		comp := pgdiff.CompareResults(pgRes, vibeStrNull, true)
		if comp.Match {
			t.Fatal("SQL NULL must NOT match JSON string \"NULL\"")
		}

		vibeEmpty := pgdiff.QueryResult{
			Columns: []pgdiff.ColumnDesc{{Name: "a", TypeOID: pgdiff.OIDJSON}},
			Rows:    [][]pgdiff.Cell{{{Raw: []byte(`""`)}}},
		}
		if pgdiff.CompareResults(pgRes, vibeEmpty, true).Match {
			t.Fatal("SQL NULL must NOT match empty string")
		}

		vibeNull := pgdiff.QueryResult{
			Columns: []pgdiff.ColumnDesc{{Name: "a", TypeOID: pgdiff.OIDJSON}},
			Rows:    [][]pgdiff.Cell{{{Null: true}}},
		}
		if !pgdiff.CompareResults(pgRes, vibeNull, true).Match {
			t.Fatal("SQL NULL should match SQL NULL")
		}
	})

	t.Run("wire_type_normalization_text_bool_decimal", func(t *testing.T) {
		pgRes := pgdiff.QueryResult{
			Columns: []pgdiff.ColumnDesc{
				{Name: "s", TypeOID: pgdiff.OIDText},
				{Name: "b", TypeOID: pgdiff.OIDBool},
				{Name: "n", TypeOID: pgdiff.OIDNumeric},
				{Name: "z", TypeOID: pgdiff.OIDNumeric},
				{Name: "avg", TypeOID: pgdiff.OIDNumeric},
			},
			Rows: [][]pgdiff.Cell{{
				{Raw: []byte("NULL")},
				{Raw: []byte("t")},
				{Raw: []byte("10.00")},
				{Raw: []byte("-0.0")},
				{Raw: []byte("0.33333333333333333333")},
			}},
		}
		vibeRes := pgdiff.QueryResult{
			Columns: []pgdiff.ColumnDesc{
				{Name: "s", TypeOID: pgdiff.OIDJSON},
				{Name: "b", TypeOID: pgdiff.OIDJSON},
				{Name: "n", TypeOID: pgdiff.OIDJSON},
				{Name: "z", TypeOID: pgdiff.OIDJSON},
				{Name: "avg", TypeOID: pgdiff.OIDJSON},
			},
			Rows: [][]pgdiff.Cell{{
				{Raw: []byte(`"NULL"`)},
				{Raw: []byte("true")},
				{Raw: []byte("1e1")},
				{Raw: []byte("0")},
				{Raw: []byte("0.3333333333333333333333333333333333")},
			}},
		}
		comp := pgdiff.CompareResults(pgRes, vibeRes, true)
		if !comp.Match {
			t.Fatalf("expected canonical match, got mismatch: %s", comp.Reason)
		}
	})

	t.Run("distinct_decimals_and_large_ints_do_not_match", func(t *testing.T) {
		a := pgdiff.CanonicalizeCell(pgdiff.ColumnDesc{TypeOID: pgdiff.OIDNumeric}, pgdiff.Cell{Raw: []byte("1.0001")})
		b := pgdiff.CanonicalizeCell(pgdiff.ColumnDesc{TypeOID: pgdiff.OIDNumeric}, pgdiff.Cell{Raw: []byte("1.0002")})
		if pgdiff.EqualCanonical(a, b) {
			t.Fatal("1.0001 must not equal 1.0002")
		}
		bigA := pgdiff.CanonicalizeCell(pgdiff.ColumnDesc{TypeOID: pgdiff.OIDInt8}, pgdiff.Cell{Raw: []byte("100000000000000001")})
		bigB := pgdiff.CanonicalizeCell(pgdiff.ColumnDesc{TypeOID: pgdiff.OIDInt8}, pgdiff.Cell{Raw: []byte("100000000000000002")})
		if pgdiff.EqualCanonical(bigA, bigB) {
			t.Fatal("distinct 64-bit integers must not match")
		}
	})

	t.Run("ordered_vs_bag_comparison", func(t *testing.T) {
		cols := []pgdiff.ColumnDesc{{Name: "id", TypeOID: pgdiff.OIDInt4}}
		pgRes := pgdiff.QueryResult{
			Columns: cols,
			Rows: [][]pgdiff.Cell{
				{{Raw: []byte("1")}},
				{{Raw: []byte("2")}},
				{{Raw: []byte("2")}},
			},
		}
		reordered := pgdiff.QueryResult{
			Columns: cols,
			Rows: [][]pgdiff.Cell{
				{{Raw: []byte("2")}},
				{{Raw: []byte("1")}},
				{{Raw: []byte("2")}},
			},
		}
		wrongMultiplicity := pgdiff.QueryResult{
			Columns: cols,
			Rows: [][]pgdiff.Cell{
				{{Raw: []byte("1")}},
				{{Raw: []byte("1")}},
				{{Raw: []byte("2")}},
			},
		}

		if pgdiff.CompareResults(pgRes, reordered, true).Match {
			t.Fatal("ordered comparison must fail on swapped rows")
		}
		if !pgdiff.CompareResults(pgRes, reordered, false).Match {
			t.Fatal("bag comparison must succeed on reordered rows with identical multiplicity")
		}
		if pgdiff.CompareResults(pgRes, wrongMultiplicity, false).Match {
			t.Fatal("bag comparison must fail when duplicate multiplicity differs")
		}
	})

	t.Run("error_agreement", func(t *testing.T) {
		errPG := pgdiff.QueryResult{Err: &pgdiff.PGError{Code: "23514", Message: "check constraint"}}
		errVibe := pgdiff.QueryResult{Err: &pgdiff.PGError{Code: "23514", Message: "check failed"}}
		okRes := pgdiff.QueryResult{CommandTag: "INSERT 0 1"}

		if !pgdiff.CompareResults(errPG, errVibe, false).Match {
			t.Fatal("both-error should agree")
		}
		comp := pgdiff.CompareResults(errPG, okRes, false)
		if comp.Match || comp.Kind != pgdiff.MismatchErrorAgreement {
			t.Fatalf("expected MismatchErrorAgreement, got %+v", comp)
		}
	})

	t.Run("statement_outcome", func(t *testing.T) {
		for _, tc := range []struct {
			ref, got pgdiff.QueryResult
			kind     pgdiff.MismatchKind
		}{
			{pgdiff.QueryResult{CommandTag: "UPDATE 2"}, pgdiff.QueryResult{CommandTag: "UPDATE 0"}, pgdiff.MismatchCommandTag},
			{pgdiff.QueryResult{TxStatus: 'T'}, pgdiff.QueryResult{TxStatus: 'I'}, pgdiff.MismatchTransaction},
			{pgdiff.QueryResult{Err: &pgdiff.PGError{Code: "23503"}}, pgdiff.QueryResult{Err: &pgdiff.PGError{Code: "23505"}}, pgdiff.MismatchErrorAgreement},
		} {
			if cmp := pgdiff.CompareResults(tc.ref, tc.got, false); cmp.Match || cmp.Kind != tc.kind {
				t.Fatalf("want %s, got %+v", tc.kind, cmp)
			}
		}
	})

	t.Run("non_finite_number_strict_weak_order_and_bag", func(t *testing.T) {
		cols := []pgdiff.ColumnDesc{{Name: "x", TypeOID: pgdiff.OIDFloat8}}
		vals := []pgdiff.CanonicalValue{
			pgdiff.CanonicalizeCell(cols[0], pgdiff.Cell{Raw: []byte("-Infinity")}),
			pgdiff.CanonicalizeCell(cols[0], pgdiff.Cell{Raw: []byte("-5")}),
			pgdiff.CanonicalizeCell(cols[0], pgdiff.Cell{Raw: []byte("2")}),
			pgdiff.CanonicalizeCell(cols[0], pgdiff.Cell{Raw: []byte("Infinity")}),
			pgdiff.CanonicalizeCell(cols[0], pgdiff.Cell{Raw: []byte("NaN")}),
		}
		for i := range vals {
			for j := i + 1; j < len(vals); j++ {
				if c := pgdiff.CompareCanonical(vals[i], vals[j]); c >= 0 {
					t.Fatalf("expected %s < %s, got %d", vals[i], vals[j], c)
				}
				if c := pgdiff.CompareCanonical(vals[j], vals[i]); c <= 0 {
					t.Fatalf("expected %s > %s, got %d", vals[j], vals[i], c)
				}
			}
		}

		pgRes := pgdiff.QueryResult{
			Columns: cols,
			Rows: [][]pgdiff.Cell{
				{{Raw: []byte("NaN")}},
				{{Raw: []byte("-5")}},
				{{Raw: []byte("-Infinity")}},
				{{Raw: []byte("Infinity")}},
				{{Raw: []byte("2")}},
			},
		}
		vibeRes := pgdiff.QueryResult{
			Columns: cols,
			Rows: [][]pgdiff.Cell{
				{{Raw: []byte("2")}},
				{{Raw: []byte("Infinity")}},
				{{Raw: []byte("NaN")}},
				{{Raw: []byte("-Infinity")}},
				{{Raw: []byte("-5")}},
			},
		}
		if comp := pgdiff.CompareResults(pgRes, vibeRes, false); !comp.Match {
			t.Fatalf("bag comparison with special floats failed: %s", comp.Reason)
		}
	})
}

func TestGeneratorDeterminismAndCoverage(t *testing.T) {
	p1 := pgdiff.GenerateSession(0xdeadbeef01, 60)
	p2 := pgdiff.GenerateSession(0xdeadbeef01, 60)
	if len(p1.Setup) != len(p2.Setup) || len(p1.Queries) != len(p2.Queries) {
		t.Fatalf("session length mismatch for identical seed")
	}
	for i := range p1.Setup {
		if p1.Setup[i] != p2.Setup[i] {
			t.Fatalf("setup[%d] not deterministic: %+v vs %+v", i, p1.Setup[i], p2.Setup[i])
		}
	}
	for i := range p1.Queries {
		if p1.Queries[i] != p2.Queries[i] {
			t.Fatalf("queries[%d] not deterministic: %+v vs %+v", i, p1.Queries[i], p2.Queries[i])
		}
	}

	var corpus strings.Builder
	for s := uint64(1); s <= 12; s++ {
		plan := pgdiff.GenerateSession(s*0x9e3779b97f4a7c15, 60)
		for _, st := range plan.Setup {
			corpus.WriteString(st.SQL)
			corpus.WriteByte('\n')
		}
		for _, st := range plan.Queries {
			corpus.WriteString(st.SQL)
			corpus.WriteByte('\n')
		}
	}
	allSQL := corpus.String()
	requiredTokens := []string{
		"PRIMARY KEY",
		"UNIQUE",
		"CHECK",
		"REFERENCES",
		"GENERATED ALWAYS AS",
		"STORED",
		"SERIAL",
		"GENERATED BY DEFAULT AS IDENTITY",
		"ON CONFLICT",
		"MERGE INTO",
		"INNER JOIN",
		"LEFT JOIN",
		"GROUP BY",
		"HAVING",
		"DISTINCT",
		"ORDER BY",
		"LIMIT",
		"CASE WHEN",
		"COALESCE(",
		"NULLIF(",
		"ABS(",
		"LOWER(",
		"UPPER(",
		"LENGTH(",
		"UNION",
		"INTERSECT",
		"EXCEPT",
		"ROW_NUMBER()",
		"RANK()",
		"DENSE_RANK()",
		"LAG(",
	}
	for _, tok := range requiredTokens {
		if !strings.Contains(allSQL, tok) {
			t.Errorf("generated SQL corpus missing required construct %q", tok)
		}
	}
}

func startInProcessVibeDB(t *testing.T) (dsn string, cleanup func()) {
	t.Helper()
	return startInProcessVibeDBWithAuth(t, pgwire.Trust(), "regress", "")
}

func startInProcessVibeDBWithAuth(t *testing.T, auth pgwire.Authenticator, user, password string) (dsn string, cleanup func()) {
	t.Helper()
	catalogPath := filepath.Join(t.TempDir(), "catalog.vdb")
	db, err := vibedriver.Open(catalogPath)
	if err != nil {
		t.Fatalf("open vibedb catalog: %v", err)
	}
	srv, err := pgwire.NewServer(db, pgwire.Options{
		Auth:     auth,
		Database: "",
	})
	if err != nil {
		_ = db.Close()
		t.Fatalf("new pgwire server: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = db.Close()
		t.Fatalf("listen loopback: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ln)
	}()

	addr := ln.Addr().String()
	cred := user
	if password != "" {
		cred = user + ":" + password
	}
	return fmt.Sprintf("postgres://%s@%s/regression?sslmode=disable", cred, addr), func() {
		_ = srv.Close()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, pgwire.ErrServerClosed) {
				t.Errorf("pgwire serve error: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for pgwire server shutdown")
		}
		if err := db.Close(); err != nil {
			t.Errorf("close vibedb catalog: %v", err)
		}
	}
}

func TestSelfDifferentialInProcessVibeDB(t *testing.T) {
	dsnA, stopA := startInProcessVibeDB(t)
	defer stopA()
	dsnB, stopB := startInProcessVibeDB(t)
	defer stopB()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	dial := func(dsn string) pgdiff.EndpointDialer {
		return func(ctx context.Context) (*pgdiff.Client, error) {
			return pgdiff.Dial(ctx, dsn)
		}
	}
	report, err := pgdiff.RunWithDialers(ctx, pgdiff.Config{
		Seeds:               4,
		QueriesPerSeed:      50,
		BaseSeed:            0x5649424544423031,
		QueryTimeout:        10 * time.Second,
		StopOnFirstMismatch: true,
	}, dial(dsnA), dial(dsnB))
	if err != nil {
		t.Fatalf("self-differential run failed: %v", err)
	}
	if report.MismatchCount != 0 {
		for _, m := range report.Mismatches {
			t.Error(m.FormatReproducer())
		}
		t.Fatalf("expected 0 mismatches in VibeDB-vs-VibeDB self-diff, got %d", report.MismatchCount)
	}
	if report.SeedsRun != 4 {
		t.Fatalf("SeedsRun = %d, want 4", report.SeedsRun)
	}
	if report.StatementsExecuted < 200 {
		t.Fatalf("StatementsExecuted = %d, want >= 200", report.StatementsExecuted)
	}
	// Ensure the vast majority of generated SQL actually succeeds on VibeDB
	// (only intentional CHECK/FK violation probes should error).
	successRate := float64(report.StatementsSucceeded) / float64(report.StatementsExecuted)
	if successRate < 0.85 {
		t.Fatalf("statement success rate too low: %.2f%% (%d/%d ok, %d both errored)",
			successRate*100, report.StatementsSucceeded, report.StatementsExecuted, report.StatementsBothErrored)
	}

	// Verify vibejson serialization round-trip.
	raw, err := report.MarshalJSONBytes()
	if err != nil {
		t.Fatalf("MarshalJSONBytes: %v", err)
	}
	var decoded pgdiff.Report
	if err := vibejson.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("vibejson.Unmarshal report: %v", err)
	}
	if decoded.SeedsRun != report.SeedsRun || decoded.StatementsExecuted != report.StatementsExecuted {
		t.Fatalf("report JSON round-trip mismatch: got %+v, want %+v", decoded, *report)
	}

	t.Logf("self-differential passed: seeds=%d stmts=%d ok=%d both_err=%d ddl=%d dml=%d queries=%d duration=%dms",
		report.SeedsRun, report.StatementsExecuted, report.StatementsSucceeded,
		report.StatementsBothErrored, report.DDLCount, report.DMLCount, report.QueryCount, report.DurationMS)
}

func TestReproducerFormatOnDivergence(t *testing.T) {
	m := pgdiff.Mismatch{
		Seed:           0x1234abcd,
		SeedHex:        "0x000000001234abcd",
		QueriesPerSeed: 40,
		StepIndex:      7,
		Kind:           pgdiff.MismatchRowOrder,
		Reason:         "ordered row 0 differs: PostgreSQL=[1, \"a\"] vs VibeDB=[1, \"b\"]",
		Ordered:        true,
		SQL:            "SELECT id, tag FROM t ORDER BY id",
		History: []string{
			"CREATE TABLE t (id INTEGER PRIMARY KEY, tag TEXT)",
			"INSERT INTO t VALUES (1, 'a')",
		},
		Postgres: pgdiff.ResultSummary{
			CommandTag: "SELECT 1",
			Columns:    []string{"id", "tag"},
			RowCount:   1,
			Rows:       [][]string{{"1", `"a"`}},
		},
		VibeDB: pgdiff.ResultSummary{
			CommandTag: "SELECT 1",
			Columns:    []string{"id", "tag"},
			RowCount:   1,
			Rows:       [][]string{{"1", `"b"`}},
		},
	}
	out := m.FormatReproducer()
	for _, want := range []string{
		"0x000000001234abcd",
		"vibedb-pgdiff --seed 0x000000001234abcd --queries 40",
		"CREATE TABLE t (id INTEGER PRIMARY KEY, tag TEXT);",
		"SELECT id, tag FROM t ORDER BY id;",
		"PostgreSQL result:",
		"VibeDB result:",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("reproducer missing %q:\n%s", want, out)
		}
	}
}

// TestWireClientSCRAMSHA256 verifies our pure-Go SCRAM-SHA-256 handshake
// against VibeDB's real pgwire.SCRAM authenticator (valid + invalid password).
func TestWireClientSCRAMSHA256(t *testing.T) {
	verifier, err := pgwire.NewVerifier("correct-horse-battery")
	if err != nil {
		t.Fatalf("NewVerifier: %v", err)
	}
	auth := pgwire.SCRAM(func(user string) (pgwire.Verifier, bool, error) {
		if user == "pgdiff_user" {
			return verifier, true, nil
		}
		return pgwire.Verifier{}, false, nil
	})

	dsn, stop := startInProcessVibeDBWithAuth(t, auth, "pgdiff_user", "correct-horse-battery")
	defer stop()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := pgdiff.Dial(ctx, dsn)
	if err != nil {
		t.Fatalf("SCRAM Dial with valid credentials failed: %v", err)
	}
	defer func() { _ = client.Close() }()

	res, err := client.Exec(ctx, "SELECT 42 AS answer")
	if err != nil {
		t.Fatalf("Exec after SCRAM auth: %v", err)
	}
	if res.Err != nil {
		t.Fatalf("SQL error after SCRAM auth: %v", res.Err)
	}
	if len(res.Rows) != 1 || string(res.Rows[0][0].Raw) != "42" {
		t.Fatalf("unexpected SELECT 42 result: %+v", res.Rows)
	}

	badDSN := strings.Replace(dsn, "correct-horse-battery", "wrong-password", 1)
	if badClient, err := pgdiff.Dial(ctx, badDSN); err == nil {
		_ = badClient.Close()
		t.Fatal("expected SCRAM auth to reject wrong password")
	}
}

// TestWireClientCleartextAndMD5Auth verifies Cleartext (type 3) and MD5 (type 5)
// authentication branches in wireclient.go over an in-process net.Pipe.
func TestWireClientCleartextAndMD5Auth(t *testing.T) {
	runMockAuth := func(t *testing.T, authType int32, salt [4]byte, wantResp string) {
		t.Helper()
		clientConn, serverConn := net.Pipe()
		defer func() { _ = serverConn.Close() }()

		srvErr := make(chan error, 1)
		go func() {
			defer func() { _ = serverConn.Close() }()
			// Read StartupMessage length + payload.
			var lenBuf [4]byte
			if _, err := io.ReadFull(serverConn, lenBuf[:]); err != nil {
				srvErr <- err
				return
			}
			n := int(binary.BigEndian.Uint32(lenBuf[:]))
			if n < 4 {
				srvErr <- fmt.Errorf("bad startup len %d", n)
				return
			}
			startupPayload := make([]byte, n-4)
			if _, err := io.ReadFull(serverConn, startupPayload); err != nil {
				srvErr <- err
				return
			}
			// Send AuthenticationCleartextPassword (3) or AuthenticationMD5Password (5).
			var authMsg []byte
			if authType == 3 {
				authMsg = []byte{'R', 0, 0, 0, 8, 0, 0, 0, 3}
			} else {
				authMsg = append([]byte{'R', 0, 0, 0, 12, 0, 0, 0, 5}, salt[:]...)
			}
			if _, err := serverConn.Write(authMsg); err != nil {
				srvErr <- err
				return
			}
			// Read PasswordMessage ('p').
			var hdr [5]byte
			if _, err := io.ReadFull(serverConn, hdr[:]); err != nil {
				srvErr <- err
				return
			}
			if hdr[0] != 'p' {
				srvErr <- fmt.Errorf("expected 'p' message, got %q", hdr[0])
				return
			}
			pLen := int(binary.BigEndian.Uint32(hdr[1:5]))
			pwBuf := make([]byte, pLen-4)
			if _, err := io.ReadFull(serverConn, pwBuf); err != nil {
				srvErr <- err
				return
			}
			got := strings.TrimRight(string(pwBuf), "\x00")
			if got != wantResp {
				srvErr <- fmt.Errorf("password mismatch: got %q, want %q", got, wantResp)
				return
			}
			// Send AuthenticationOk + ReadyForQuery('I').
			okAndReady := []byte{'R', 0, 0, 0, 8, 0, 0, 0, 0, 'Z', 0, 0, 0, 5, 'I'}
			if _, err := serverConn.Write(okAndReady); err != nil {
				srvErr <- err
				return
			}
			// Consume Terminate ('X').
			_, _ = io.ReadAll(serverConn)
			srvErr <- nil
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c, err := pgdiff.NewClientFromConn(ctx, clientConn, pgdiff.DSNConfig{
			User:     "alice",
			Password: "secret",
			Database: "testdb",
		})
		if err != nil {
			t.Fatalf("NewClientFromConn (auth=%d): %v", authType, err)
		}
		_ = c.Close()
		if err := <-srvErr; err != nil {
			t.Fatalf("mock auth server (auth=%d): %v", authType, err)
		}
	}

	t.Run("cleartext", func(t *testing.T) {
		runMockAuth(t, 3, [4]byte{}, "secret")
	})

	t.Run("md5", func(t *testing.T) {
		salt := [4]byte{0xde, 0xad, 0xbe, 0xef}
		inner := md5.Sum([]byte("secretalice"))
		outer := md5.Sum(append([]byte(hex.EncodeToString(inner[:])), salt[:]...))
		want := "md5" + hex.EncodeToString(outer[:])
		runMockAuth(t, 5, salt, want)
	})
}

// TestGeneratedSQLHasNoSyntaxOrBindingErrors verifies that every SQL statement
// generated by GenerateSession is syntactically and semantically valid in VibeDB:
// only intentional integrity-constraint violations (SQLSTATE class 23xxx) may error.
func TestGeneratedSQLHasNoSyntaxOrBindingErrors(t *testing.T) {
	dsn, stop := startInProcessVibeDB(t)
	defer stop()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := pgdiff.Dial(ctx, dsn)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = client.Close() }()

	for seedIdx := uint64(0); seedIdx < 10; seedIdx++ {
		plan := pgdiff.GenerateSession(pgdiff.DefaultBaseSeed+seedIdx*0x9e3779b97f4a7c15, 60)
		all := append(append([]pgdiff.Statement{}, plan.Setup...), plan.Queries...)
		for i, stmt := range all {
			res, err := client.Exec(ctx, stmt.SQL)
			if err != nil {
				t.Fatalf("seed %d step %d transport error: %v (sql=%s)", seedIdx, i, err, stmt.SQL)
			}
			if res.Err != nil {
				if !strings.HasPrefix(res.Err.Code, "23") {
					t.Errorf("seed %d step %d unexpected non-constraint error [%s]: %s\nSQL: %s",
						seedIdx, i, res.Err.Code, res.Err.Message, stmt.SQL)
				}
			}
		}
		for _, cl := range plan.Cleanup {
			_, _ = client.Exec(ctx, cl.SQL)
		}
	}
}

// TestLivePostgresDifferential runs the differential oracle against a live
// PostgreSQL 18.6 instance when VIBEDB_PGDIFF_PG_DSN is provided in the environment.
func TestLivePostgresDifferential(t *testing.T) {
	pgDSN := strings.TrimSpace(os.Getenv("VIBEDB_PGDIFF_PG_DSN"))
	if pgDSN == "" {
		t.Skip("VIBEDB_PGDIFF_PG_DSN not set")
	}

	vibeDSN, stopVibe := startInProcessVibeDB(t)
	defer stopVibe()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	report, err := pgdiff.Run(ctx, pgdiff.Config{
		PostgresDSN:         pgDSN,
		VibeDBDSN:           vibeDSN,
		Seeds:               3,
		QueriesPerSeed:      40,
		QueryTimeout:        15 * time.Second,
		StopOnFirstMismatch: true,
	})
	if err != nil {
		t.Fatalf("live PostgreSQL differential run failed: %v", err)
	}
	if report.MismatchCount > 0 {
		for _, m := range report.Mismatches {
			t.Error(m.FormatReproducer())
		}
		t.Fatalf("live PostgreSQL differential found %d mismatch(es)", report.MismatchCount)
	}
	t.Logf("live PG differential passed: seeds=%d stmts=%d ok=%d both_err=%d duration=%dms",
		report.SeedsRun, report.StatementsExecuted, report.StatementsSucceeded, report.StatementsBothErrored, report.DurationMS)
}
