package pgclient_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/pgwire"
)

// TestLocalPSQLDocumentAndColumnar exercises a local `psql` binary directly in
// PATH (no Docker required) over loopback TCP + SCRAM against both document
// (default) and USING columnar tables. It verifies DDL, DML, COPY FROM STDIN,
// NULL vs empty-string distinction, transactions/ROLLBACK, meta-commands
// (\dt, \d), error/resync handling, and durability across close/reopen.
func TestLocalPSQLDocumentAndColumnar(t *testing.T) {
	psqlPath, err := exec.LookPath("psql")
	if err != nil {
		t.Skipf("local psql not found in PATH: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	verOut, err := exec.CommandContext(ctx, psqlPath, "--version").CombinedOutput()
	if err != nil {
		t.Fatalf("run %s --version: %v\n%s", psqlPath, err, verOut)
	}
	t.Logf("using %s", strings.TrimSpace(string(verOut)))

	modes := []struct {
		name  string
		using string
	}{
		{name: "document", using: ""},
		{name: "columnar", using: " USING columnar"},
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			dbPath := filepath.Join(t.TempDir(), "local_psql_"+mode.name+".vdb")
			database := openCatalog(t, dbPath)

			sessionErrors := make(chan error, 8)
			server, _ := serveCatalogAt(t, database, "127.0.0.1:0", func(options *pgwire.Options) {
				options.OnError = func(err error) {
					select {
					case sessionErrors <- err:
					default:
					}
				}
			})
			port := listenerPort(t, server.listener)
			table := "local_psql_items_" + mode.name

			setupScript := fmt.Sprintf(`
\pset null '<NULL>'
CREATE TABLE %s (
	id BIGINT PRIMARY KEY,
	label TEXT,
	amount NUMERIC(12,2),
	flag BOOLEAN,
	note TEXT
)%s;
CREATE INDEX %s_by_label ON %s(label);
INSERT INTO %s (id, label, amount, flag, note) VALUES (1, 'alpha', 12.50, true, 'first');
INSERT INTO %s (id, label, amount, flag, note) VALUES (2, '', 0.00, false, NULL);
COPY %s (id, label, amount, flag, note) FROM STDIN;
3	gamma	99.95	t	from-copy
4	\N	\N	\N	\N
\.
SELECT 'SEL_RAW', id, label, amount, flag, note FROM %s ORDER BY id;
SET vibedb.typed_results = on;
SELECT 'SEL_TYPED', id, label, amount, flag, note FROM %s ORDER BY id;
RESET vibedb.typed_results;
SELECT 'NULL_NOTES', COUNT(*) FROM %s WHERE note IS NULL;
SELECT 'EMPTY_LABELS', COUNT(*) FROM %s WHERE label = '';
UPDATE %s SET label = 'alpha-updated', amount = 15.75 WHERE id = 1;
SELECT 'AFTER_UPD', id, label, amount FROM %s WHERE id = 1;
DELETE FROM %s WHERE id = 3;
SELECT 'AFTER_DEL_CNT', COUNT(*) FROM %s;
BEGIN;
INSERT INTO %s (id, label, amount, flag, note) VALUES (99, 'rolled', 1.00, true, 'discard');
UPDATE %s SET label = 'mutated' WHERE id = 2;
SELECT 'TX_IN_CNT', COUNT(*) FROM %s;
ROLLBACK;
SELECT 'AFTER_ROLLBACK_CNT', COUNT(*) FROM %s;
SELECT 'AFTER_ROLLBACK_ID2', id, label, note FROM %s WHERE id = 2;
BEGIN;
INSERT INTO %s (id, label, amount, flag, note) VALUES (5, 'committed', 42.00, true, 'tx-ok');
COMMIT;
SELECT 'AFTER_COMMIT_CNT', COUNT(*) FROM %s;
\pset tuples_only off
\dt
\d %s
\echo __VIBEDB_LOCAL_PSQL_OK__
\q
`,
				table, mode.using,
				table, table,
				table,
				table,
				table,
				table,
				table,
				table,
				table,
				table,
				table,
				table,
				table,
				table,
				table,
				table,
				table,
				table,
				table,
				table,
				table,
			)

			setupOut, err := runLocalPSQL(ctx, psqlPath, port, true, setupScript)
			if err != nil {
				t.Fatalf("local psql (%s) session failed: %v\n%s", mode.name, err, setupOut)
			}

			assertOutputContains(t, setupOut,
				`SEL_RAW|1|"alpha"|12.50|true|"first"`,
				`SEL_RAW|2|""|0.00|false|<NULL>`,
				`SEL_RAW|3|"gamma"|99.95|true|"from-copy"`,
				`SEL_RAW|4|<NULL>|<NULL>|<NULL>|<NULL>`,
				`SEL_TYPED|1|alpha|12.50|t|first`,
				`SEL_TYPED|2||0.00|f|<NULL>`,
				`SEL_TYPED|3|gamma|99.95|t|from-copy`,
				`SEL_TYPED|4|<NULL>|<NULL>|<NULL>|<NULL>`,
				"NULL_NOTES|2",
				"EMPTY_LABELS|1",
				`AFTER_UPD|1|"alpha-updated"|15.75`,
				"AFTER_DEL_CNT|3",
				"TX_IN_CNT|4",
				"AFTER_ROLLBACK_CNT|3",
				`AFTER_ROLLBACK_ID2|2|""|<NULL>`,
				"AFTER_COMMIT_CNT|4",
				"List of tables",
				"public|"+table+"|table|"+testUser,
				"id|integer||not null|",
				fmt.Sprintf(`"%s_pkey" PRIMARY KEY, exact (id)`, table),
				fmt.Sprintf(`"%s_by_label" exact (label)`, table),
				"__VIBEDB_LOCAL_PSQL_OK__",
			)

			resyncOut, err := runLocalPSQL(ctx, psqlPath, port, false, fmt.Sprintf(`
SELECT * FROM missing_%s_table;
SELECT 'LOCAL_PSQL_RESYNC_OK';
\d missing_%s_table
\echo __VIBEDB_LOCAL_PSQL_RESYNC_OK__
\q
`, mode.name, mode.name))
			if err != nil {
				t.Fatalf("local psql (%s) resync session failed: %v\n%s", mode.name, err, resyncOut)
			}
			assertOutputContains(t, resyncOut,
				"42P01",
				"LOCAL_PSQL_RESYNC_OK",
				fmt.Sprintf(`Did not find any relation named "missing_%s_table".`, mode.name),
				"__VIBEDB_LOCAL_PSQL_RESYNC_OK__",
			)

			server.stop()
			select {
			case sErr := <-sessionErrors:
				t.Fatalf("clean local psql (%s) session ended with server error: %v", mode.name, sErr)
			default:
			}
			if err := database.Close(); err != nil {
				t.Fatalf("close catalog (%s): %v", mode.name, err)
			}

			reopened := openCatalog(t, dbPath)
			server2, _ := serveCatalogAt(t, reopened, "127.0.0.1:0", nil)
			reopenOut, err := runLocalPSQL(ctx, psqlPath, listenerPort(t, server2.listener), true, fmt.Sprintf(`
\pset null '<NULL>'
SELECT 'REOPEN_CNT', COUNT(*) FROM %s;
SELECT 'REOPEN_ID5', id, label, amount, flag, note FROM %s WHERE id = 5;
SELECT 'REOPEN_NULL_CNT', COUNT(*) FROM %s WHERE label IS NULL;
\q
`, table, table, table))
			if err != nil {
				t.Fatalf("local psql (%s) reopen verification failed: %v\n%s", mode.name, err, reopenOut)
			}
			assertOutputContains(t, reopenOut,
				"REOPEN_CNT|4",
				`REOPEN_ID5|5|"committed"|42.00|true|"tx-ok"`,
				"REOPEN_NULL_CNT|1",
			)
			server2.stop()
			if err := reopened.Close(); err != nil {
				t.Fatalf("close reopened catalog (%s): %v", mode.name, err)
			}
		})
	}
}

func runLocalPSQL(ctx context.Context, psqlPath string, port int, onErrorStop bool, script string) (string, error) {
	cmd := exec.CommandContext(ctx, psqlPath,
		"-X",
		"--no-align",
		"--tuples-only",
		"--set=VERBOSITY=sqlstate",
		"--set=ON_ERROR_STOP="+strconv.FormatBool(onErrorStop),
		"--host=127.0.0.1",
		"--port="+strconv.Itoa(port),
		"--username="+testUser,
		"--dbname="+testDatabase,
	)
	cmd.Env = append(os.Environ(),
		"LC_ALL=C",
		"PGPASSWORD="+testPassword,
		"PGCLIENTENCODING=UTF8",
		"PGCONNECT_TIMEOUT=10",
		"PGSSLMODE=disable",
		"PGGSSENCMODE=disable",
	)
	cmd.Stdin = strings.NewReader(script)
	out, err := cmd.CombinedOutput()
	if ctxErr := ctx.Err(); ctxErr != nil {
		err = errors.Join(err, ctxErr)
	}
	return string(out), err
}
