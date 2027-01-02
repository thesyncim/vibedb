package sqlancer_test

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/pgdiff"
	"github.com/thesyncim/vibedb/pgwire"
	vibedriver "github.com/thesyncim/vibedb/sql/driver"
)

type probeQuery struct {
	Source string
	Name   string
	SQL    string
}

// Upstream SQLancer commit a513c87781ed879e5aae6bc78f8b6c6056bd7a99 (v2.0.0)
// discovery, bootstrap, and schema introspection queries issued verbatim over JDBC.
func sqlancerDiscoveryProbes() []probeQuery {
	return []probeQuery{
		// PostgresGlobalState.java setConnection()
		{
			Source: "PostgresGlobalState.java:getCollnames",
			Name:   "pg_collation",
			SQL:    "SELECT collname FROM pg_collation WHERE collname LIKE '%utf8' or collname = 'C';",
		},
		{
			Source: "PostgresGlobalState.java:getOpclasses",
			Name:   "pg_opclass",
			SQL:    "select opcname FROM pg_opclass;",
		},
		{
			Source: "PostgresGlobalState.java:getOperators",
			Name:   "pg_operator",
			SQL:    "SELECT oprname FROM pg_operator;",
		},
		{
			Source: "PostgresGlobalState.java:getTableAccessMethods",
			Name:   "pg_am",
			SQL:    "SELECT amname FROM pg_am WHERE amtype = 't';",
		},

		// PostgresProvider.java readFunctions()
		{
			Source: "PostgresProvider.java:readFunctions",
			Name:   "pg_proc",
			SQL:    "SELECT proname, provolatile FROM pg_proc;",
		},

		// PostgresProvider.java createDatabase()
		{
			Source: "PostgresProvider.java:createDatabase",
			Name:   "drop_database_force",
			SQL:    "DROP DATABASE FORCE IF EXISTS sqlancer_probe_db",
		},
		{
			Source: "PostgresProvider.java:createDatabase",
			Name:   "drop_database",
			SQL:    "DROP DATABASE IF EXISTS sqlancer_probe_db",
		},
		{
			Source: "PostgresProvider.java:createDatabase",
			Name:   "create_database",
			SQL:    "CREATE DATABASE sqlancer_probe_db",
		},
		{
			Source: "PostgresProvider.java:prepareTables",
			Name:   "set_statement_timeout",
			SQL:    "SET SESSION statement_timeout = 5000;",
		},

		// PostgresSchema.java fromConnection() / helpers
		{
			Source: "PostgresSchema.java:fromConnection",
			Name:   "tables_join_pg_class_pg_namespace",
			SQL:    "SELECT t.table_name, t.table_schema, t.table_type, t.is_insertable_into, c.relkind FROM information_schema.tables t JOIN pg_class c ON c.relname = t.table_name JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = t.table_schema WHERE t.table_schema='public' OR t.table_schema LIKE 'pg_temp_%' ORDER BY t.table_name;",
		},
		{
			Source: "PostgresSchema.java:getTableColumns",
			Name:   "information_schema_columns",
			SQL:    "select column_name, data_type from INFORMATION_SCHEMA.COLUMNS where table_name = 't0' ORDER BY column_name",
		},
		{
			Source: "PostgresSchema.java:getIndexes",
			Name:   "pg_indexes",
			SQL:    "SELECT indexname FROM pg_indexes WHERE tablename='t0' ORDER BY indexname;",
		},
		{
			Source: "PostgresSchema.java:getStatistics",
			Name:   "pg_statistic_ext",
			SQL:    "SELECT stxname FROM pg_statistic_ext ORDER BY stxname;",
		},

		// PostgresSchema.java PostgresTables.getRandomRowValue()
		{
			Source: "PostgresSchema.java:getRandomRowValue",
			Name:   "random_pivot_row",
			SQL:    "SELECT t0.c0 AS t0c0, t0.c1 AS t0c1 FROM t0 ORDER BY RANDOM() LIMIT 1",
		},

		// Standard pgjdbc startup / introspection queries
		{
			Source: "pgjdbc:startup",
			Name:   "version",
			SQL:    "SELECT version()",
		},
		{
			Source: "pgjdbc:startup",
			Name:   "current_database",
			SQL:    "SELECT current_database()",
		},
		{
			Source: "pgjdbc:startup",
			Name:   "current_schema",
			SQL:    "SELECT current_schema()",
		},
		{
			Source: "pgjdbc:startup",
			Name:   "set_extra_float_digits",
			SQL:    "SET extra_float_digits = 3",
		},
		{
			Source: "pgjdbc:startup",
			Name:   "set_application_name",
			SQL:    "SET application_name = 'PostgreSQL JDBC Driver'",
		},
	}
}

func openProbeVibeClient(t *testing.T, ctx context.Context) *pgdiff.Client {
	t.Helper()
	db, err := vibedriver.Open(filepath.Join(t.TempDir(), "probe.vdb"))
	if err != nil {
		t.Fatalf("open vibedb: %v", err)
	}
	srv, err := pgwire.NewServer(db, pgwire.Options{
		Auth:                pgwire.Trust(),
		DefaultTypedResults: true,
	})
	if err != nil {
		_ = db.Close()
		t.Fatalf("pgwire.NewServer: %v", err)
	}
	cConn, sConn := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.ServeConn(sConn)
	}()
	t.Cleanup(func() {
		_ = cConn.Close()
		<-done
		_ = srv.Close()
		_ = db.Close()
	})
	client, err := pgdiff.NewClientFromConn(ctx, cConn, pgdiff.DSNConfig{
		User:            "postgres",
		Database:        "test",
		ApplicationName: "sqlancer-catalog-probe",
	})
	if err != nil {
		t.Fatalf("NewClientFromConn: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// TestUpstreamSQLancerCatalogProbe probes VibeDB with the exact discovery,
// bootstrap, and schema introspection queries executed by unmodified upstream
// SQLancer (a513c87781ed879e5aae6bc78f8b6c6056bd7a99) and reports every exact
// compatibility result honestly (zero patching or stubbing).
func TestUpstreamSQLancerCatalogProbe(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	vibe := openProbeVibeClient(t, ctx)
	for _, ddl := range []string{
		"CREATE TABLE t0 (c0 BIGINT PRIMARY KEY, c1 TEXT)",
		"CREATE INDEX i0 ON t0 (c1)",
		"INSERT INTO t0 (c0, c1) VALUES (1, 'alpha'), (2, NULL)",
	} {
		res, err := vibe.Exec(ctx, ddl)
		if err != nil || res.Err != nil {
			t.Fatalf("setup VibeDB fixture %q: err=%v pgErr=%v", ddl, err, res.Err)
		}
	}

	var pg *pgdiff.Client
	if dsn := strings.TrimSpace(os.Getenv("VIBEDB_SQLANCER_PG_DSN")); dsn != "" {
		c, err := pgdiff.Dial(ctx, dsn)
		if err != nil {
			t.Fatalf("dial PG control %q: %v", dsn, err)
		}
		t.Cleanup(func() {
			_, _ = c.Exec(context.Background(), "DROP DATABASE IF EXISTS sqlancer_probe_db")
			_ = c.Close()
		})
		for _, ddl := range []string{
			"SET search_path = pg_temp",
			"CREATE TABLE t0 (c0 BIGINT PRIMARY KEY, c1 TEXT)",
			"CREATE INDEX i0 ON t0 (c1)",
			"INSERT INTO t0 (c0, c1) VALUES (1, 'alpha'), (2, NULL)",
		} {
			res, err := c.Exec(ctx, ddl)
			if err != nil || res.Err != nil {
				t.Fatalf("setup PG control fixture %q: err=%v pgErr=%v", ddl, err, res.Err)
			}
		}
		pg = c
	}

	probes := sqlancerDiscoveryProbes()
	vibeOK, vibeFail := 0, 0
	for _, p := range probes {
		vres, err := vibe.Exec(ctx, p.SQL)
		if err != nil {
			t.Fatalf("VibeDB transport error on %s: %v", p.Name, err)
		}
		vStatus := "PASS"
		vDetail := ""
		if vres.Err != nil {
			vStatus = "FAIL"
			vDetail = "SQLSTATE=" + vres.Err.Code + " msg=" + vres.Err.Message
			vibeFail++
		} else {
			vDetail = vres.CommandTag
			if len(vres.Rows) > 0 && len(vres.Rows) <= 5 {
				var sample []string
				for _, r := range vres.Rows {
					cols := make([]string, len(r))
					for i, c := range r {
						if c.Null {
							cols[i] = "NULL"
						} else {
							cols[i] = string(c.Raw)
						}
					}
					sample = append(sample, "["+strings.Join(cols, ", ")+"]")
				}
				vDetail += " rows=" + strings.Join(sample, " ")
			}
			vibeOK++
		}

		pgNote := ""
		if pg != nil {
			pres, perr := pg.Exec(ctx, p.SQL)
			if perr != nil {
				t.Fatalf("PG control transport error on %s: %v", p.Name, perr)
			}
			if pres.Err != nil {
				pgNote = " | PG=FAIL(" + pres.Err.Code + ": " + pres.Err.Message + ")"
			} else {
				pgNote = " | PG=PASS(" + pres.CommandTag + ")"
			}
		}
		t.Logf("[%s] %-36s (%s) -> %s%s\n    SQL: %s",
			vStatus, p.Name, p.Source, vDetail, pgNote, p.SQL)
	}
	t.Logf("SUMMARY: %d/%d probes PASS on VibeDB, %d/%d FAIL (control PG attached=%v)",
		vibeOK, len(probes), vibeFail, len(probes), pg != nil)
}
