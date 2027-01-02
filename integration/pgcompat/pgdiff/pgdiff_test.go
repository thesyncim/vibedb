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
	"slices"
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
	if !slices.Equal(p1.Setup, p2.Setup) {
		t.Fatalf("setup not deterministic for identical seed")
	}
	if !slices.Equal(p1.Queries, p2.Queries) {
		t.Fatalf("queries not deterministic for identical seed")
	}
	if !slices.Equal(p1.Cleanup, p2.Cleanup) {
		t.Fatalf("cleanup not deterministic for identical seed")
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

func requireLivePostgresDSN(t *testing.T) string {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("VIBEDB_PGDIFF_PG_DSN"))
	if dsn == "" {
		t.Skip("VIBEDB_PGDIFF_PG_DSN not set")
	}
	return dsn
}

func dialTestClient(t *testing.T, ctx context.Context, dsn string) *pgdiff.Client {
	t.Helper()
	c, err := pgdiff.Dial(ctx, dsn)
	if err != nil {
		t.Fatalf("dial client: %v", err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Errorf("close client: %v", err)
		}
	})
	return c
}

func startInProcessVibeDB(t *testing.T) string {
	t.Helper()
	return startInProcessVibeDBWithAuth(t, pgwire.Trust(), "regress", "")
}

func startInProcessVibeDBWithAuth(t *testing.T, auth pgwire.Authenticator, user, password string) string {
	t.Helper()
	catalogPath := filepath.Join(t.TempDir(), "catalog.vdb")
	db, err := vibedriver.Open(catalogPath)
	if err != nil {
		t.Fatalf("open vibedb catalog: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close vibedb catalog: %v", err)
		}
	})
	srv, err := pgwire.NewServer(db, pgwire.Options{
		Auth:     auth,
		Database: "",
	})
	if err != nil {
		t.Fatalf("new pgwire server: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		if closeErr := srv.Close(); closeErr != nil {
			t.Errorf("close pgwire server after listen failure: %v", closeErr)
		}
		t.Fatalf("listen loopback: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ln)
	}()
	t.Cleanup(func() {
		if err := srv.Close(); err != nil {
			t.Errorf("close pgwire server: %v", err)
		}
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, pgwire.ErrServerClosed) {
				t.Errorf("pgwire serve error: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for pgwire server shutdown")
		}
	})

	addr := ln.Addr().String()
	cred := user
	if password != "" {
		cred = user + ":" + password
	}
	return fmt.Sprintf("postgres://%s@%s/regression?sslmode=disable", cred, addr)
}

func TestSelfDifferentialInProcessVibeDB(t *testing.T) {
	dsnA := startInProcessVibeDB(t)
	dsnB := startInProcessVibeDB(t)

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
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

	dsn := startInProcessVibeDBWithAuth(t, auth, "pgdiff_user", "correct-horse-battery")

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	client := dialTestClient(t, ctx, dsn)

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
			if pLen < 4 {
				srvErr <- fmt.Errorf("bad password message len %d", pLen)
				return
			}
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

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		c, err := pgdiff.NewClientFromConn(ctx, clientConn, pgdiff.DSNConfig{
			User:     "alice",
			Password: "secret",
			Database: "testdb",
		})
		if err != nil {
			_ = clientConn.Close()
			<-srvErr
			t.Fatalf("NewClientFromConn (auth=%d): %v", authType, err)
		}
		if err := c.Close(); err != nil {
			t.Errorf("close client (auth=%d): %v", authType, err)
		}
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
	dsn := startInProcessVibeDB(t)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	client := dialTestClient(t, ctx, dsn)

	for seedIdx := uint64(0); seedIdx < 10; seedIdx++ {
		plan := pgdiff.GenerateSession(pgdiff.DefaultBaseSeed+seedIdx*0x9e3779b97f4a7c15, 60)
		all := slices.Concat(plan.Setup, plan.Queries)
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
			if res, err := client.Exec(ctx, cl.SQL); err != nil {
				t.Errorf("seed %d cleanup transport error: %v (sql=%s)", seedIdx, err, cl.SQL)
			} else if res.Err != nil {
				t.Errorf("seed %d cleanup SQL error [%s]: %s (sql=%s)", seedIdx, res.Err.Code, res.Err.Message, cl.SQL)
			}
		}
	}
}

// TestLivePostgresDifferential runs the differential oracle against a live
// PostgreSQL 18.6 instance when VIBEDB_PGDIFF_PG_DSN is provided in the environment.
func TestLivePostgresDifferential(t *testing.T) {
	pgDSN := requireLivePostgresDSN(t)
	vibeDSN := startInProcessVibeDB(t)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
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

func TestStorageModeRewriteAndValidation(t *testing.T) {
	for _, valid := range []string{"", pgdiff.StorageDocument, pgdiff.StorageColumnar, pgdiff.StorageWide, pgdiff.StorageAll} {
		if err := pgdiff.ValidateStorageMode(valid); err != nil {
			t.Errorf("ValidateStorageMode(%q) unexpected error: %v", valid, err)
		}
	}
	if err := pgdiff.ValidateStorageMode("bogus"); err == nil {
		t.Error("ValidateStorageMode(bogus) expected error")
	}

	modes, err := pgdiff.ResolveStorageModes(pgdiff.StorageAll)
	if err != nil || !slices.Equal(modes, []string{pgdiff.StorageDocument, pgdiff.StorageColumnar, pgdiff.StorageWide}) {
		t.Fatalf("ResolveStorageModes(all) = (%v, %v)", modes, err)
	}

	cases := []struct {
		name     string
		sql      string
		mode     string
		wantSQL  string
		wantTbl  string
		wantFlag bool
	}{
		{
			name:     "document_noop",
			sql:      "CREATE TABLE t (id INTEGER PRIMARY KEY)",
			mode:     pgdiff.StorageDocument,
			wantSQL:  "CREATE TABLE t (id INTEGER PRIMARY KEY)",
			wantTbl:  "t",
			wantFlag: true,
		},
		{
			name:     "columnar_append",
			sql:      "CREATE TABLE pgx_1_p (id INTEGER PRIMARY KEY, val INTEGER)",
			mode:     pgdiff.StorageColumnar,
			wantSQL:  "CREATE TABLE pgx_1_p (id INTEGER PRIMARY KEY, val INTEGER) USING columnar",
			wantTbl:  "pgx_1_p",
			wantFlag: true,
		},
		{
			name:     "wide_preserves_semicolon",
			sql:      "CREATE TEMP TABLE IF NOT EXISTS t2(id INT); ",
			mode:     pgdiff.StorageWide,
			wantSQL:  "CREATE TEMP TABLE IF NOT EXISTS t2(id INT) USING columnar;",
			wantTbl:  "t2",
			wantFlag: true,
		},
		{
			name:     "already_using_untouched",
			sql:      "CREATE TABLE t (id INT) USING columnar",
			mode:     pgdiff.StorageColumnar,
			wantSQL:  "CREATE TABLE t (id INT) USING columnar",
			wantTbl:  "t",
			wantFlag: true,
		},
		{
			name:     "ctas_untouched",
			sql:      "CREATE TABLE t AS SELECT 1",
			mode:     pgdiff.StorageColumnar,
			wantSQL:  "CREATE TABLE t AS SELECT 1",
			wantTbl:  "t",
			wantFlag: true,
		},
		{
			name:     "non_create_ignored",
			sql:      "INSERT INTO t VALUES (1)",
			mode:     pgdiff.StorageColumnar,
			wantSQL:  "INSERT INTO t VALUES (1)",
			wantTbl:  "",
			wantFlag: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotSQL, gotTbl, gotFlag := pgdiff.RewriteCreateTableForStorage(tc.sql, tc.mode)
			if gotSQL != tc.wantSQL || gotTbl != tc.wantTbl || gotFlag != tc.wantFlag {
				t.Fatalf("got (%q, %q, %v), want (%q, %q, %v)", gotSQL, gotTbl, gotFlag, tc.wantSQL, tc.wantTbl, tc.wantFlag)
			}
		})
	}
}

func TestStorageModeAllSelfDifferential(t *testing.T) {
	dsnA := startInProcessVibeDB(t)
	dsnB := startInProcessVibeDB(t)

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	dial := func(dsn string) pgdiff.EndpointDialer {
		return func(ctx context.Context) (*pgdiff.Client, error) {
			return pgdiff.Dial(ctx, dsn)
		}
	}
	report, err := pgdiff.RunWithDialers(ctx, pgdiff.Config{
		StorageMode:         pgdiff.StorageAll,
		Seeds:               1,
		QueriesPerSeed:      20,
		BaseSeed:            0x5649424544423031,
		QueryTimeout:        10 * time.Second,
		StopOnFirstMismatch: false,
	}, dial(dsnA), dial(dsnB))
	if err != nil {
		t.Fatalf("storage-mode all self-diff failed: %v", err)
	}
	if len(report.ModeReports) != 3 {
		t.Fatalf("ModeReports len = %d, want 3", len(report.ModeReports))
	}
	if report.SealCount == 0 {
		t.Fatalf("expected SealCount > 0 for wide mode, got 0")
	}
	t.Logf("storage-mode all self-diff: seeds=%d stmts=%d seals=%d mismatches=%d",
		report.SeedsRun, report.StatementsExecuted, report.SealCount, report.MismatchCount)
	for _, m := range report.Mismatches {
		t.Logf("layer mismatch (storage=%s): %s", m.StorageMode, m.Reason)
	}
}
