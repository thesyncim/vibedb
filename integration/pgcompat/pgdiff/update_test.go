package pgdiff_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/pgdiff"
)

// PostgreSQL owns only session-private tables, even when the caller provides
// an existing reference database. Both servers execute identical DML. Check
// the command tag even for updates without RETURNING or without matched rows.
func TestLivePostgresUpdates(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("VIBEDB_PGDIFF_PG_DSN"))
	if dsn == "" {
		t.Skip("VIBEDB_PGDIFF_PG_DSN not set")
	}
	vibeDSN, stop := startInProcessVibeDB(t)
	defer stop()
	for _, mode := range []string{"temporary", "durable"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			connect := func(dsn string) *pgdiff.Client {
				c, err := pgdiff.Dial(ctx, dsn)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = c.Close() })
				return c
			}
			pg, vibe := connect(dsn), connect(vibeDSN)
			exec := func(t *testing.T, c *pgdiff.Client, sql string) pgdiff.QueryResult {
				t.Helper()
				result, err := c.Exec(ctx, sql)
				if err != nil {
					t.Fatalf("%s: %v", sql, err)
				}
				return result
			}
			for _, def := range []string{
				"pgdiff_target (id INTEGER PRIMARY KEY, z INTEGER DEFAULT 10, a INTEGER, label TEXT)",
				"pgdiff_delta (id INTEGER PRIMARY KEY, delta INTEGER)",
				"pgdiff_unkeyed (a INTEGER DEFAULT 10, b INTEGER, c TEXT)",
			} {
				for _, conn := range []*pgdiff.Client{pg, vibe} {
					create := "CREATE TEMP TABLE "
					if conn == vibe && mode == "durable" {
						create = "CREATE TABLE "
					}
					if r := exec(t, conn, create+def); r.Err != nil {
						t.Fatal(def, r.Err)
					}
				}
			}
			check := func(t *testing.T, sql string, wantError bool) {
				t.Helper()
				ref, got := exec(t, pg, sql), exec(t, vibe, sql)
				if (ref.Err != nil) != wantError {
					t.Fatalf("unexpected reference result for %s: %v", sql, ref.Err)
				}
				if diff := pgdiff.CompareResults(ref, got, strings.HasPrefix(sql, "SELECT")); !diff.Match {
					t.Fatalf("%s: %s", sql, diff.Reason)
				}
				for i, col := range ref.Columns {
					if got.Columns[i].Name != col.Name {
						t.Fatalf("%s: column %d = %q, want %q", sql, i, got.Columns[i].Name, col.Name)
					}
				}
			}
			check(t, "INSERT INTO pgdiff_target (id,z,a,label) VALUES (1,5,10,'foo'), (2,7,9,'bar'), (3,1,NULL,NULL)", false)
			check(t, "INSERT INTO pgdiff_delta (id,delta) VALUES (1,4),(2,-2)", false)
			const rows = "SELECT id,z,a,label FROM pgdiff_target ORDER BY id"
			for _, tc := range []struct {
				name, sql string
				reject    bool
			}{
				{"set", "UPDATE pgdiff_target SET z=z+1 WHERE id=2", false},
				{"no_op", "UPDATE pgdiff_target SET z=z WHERE id=1", false},
				{"no_match", "UPDATE pgdiff_target SET z=0 WHERE id=9 RETURNING id,z", false},
				{"simultaneous", "UPDATE pgdiff_target SET z=a,a=z WHERE id<3 RETURNING id,z,a", false},
				{"row", "UPDATE pgdiff_target SET (z,a)=(a,z) WHERE id<3 RETURNING id,z,a", false},
				{"mixed", "UPDATE pgdiff_target SET (label,a)=('car',z+a), z=z+1 WHERE id=1 RETURNING id,z,a,label", false},
				{"default", "UPDATE pgdiff_target SET (label,a,z)=ROW('bugle',a+11,DEFAULT) WHERE label='foo' RETURNING id,z,a,label", false},
				{"reset", "UPDATE pgdiff_target SET z=DEFAULT,a=DEFAULT RETURNING id,z,a", false},
				{"alias", "UPDATE pgdiff_target t SET z=t.z+10 WHERE t.id=2 RETURNING t.id,t.z", false},
				{"single_row", "UPDATE pgdiff_target SET (a)=ROW(9) WHERE id=2 RETURNING a", false},
				{"values_from", "UPDATE pgdiff_target SET z=v.i FROM (VALUES(100,10),(105,9)) AS v(i,j) WHERE pgdiff_target.a=v.j RETURNING id,z", false},
				{"row_from", "UPDATE pgdiff_target AS t SET (a,z)=(t.z,d.delta) FROM pgdiff_delta d WHERE t.id=d.id RETURNING t.id,t.a,t.z", false},
				{"row_select", "UPDATE pgdiff_target SET (a,z)=(SELECT z+1,a) WHERE id=2 RETURNING id,a,z", false},
				{"row_select_empty", "UPDATE pgdiff_target SET (a,z)=(SELECT z,a WHERE id=2) WHERE id=1 RETURNING id,a,z", false},
				{"joined_returning", "UPDATE pgdiff_target AS t SET z=t.z+d.delta FROM pgdiff_delta d WHERE t.id=d.id RETURNING t.id,t.z,d.delta AS change", false},
				{"qualified_star", "UPDATE pgdiff_target AS t SET z=12 WHERE t.id=2 RETURNING t.*", false},
				{"star", "UPDATE pgdiff_target SET z=12 WHERE id=2 RETURNING *", false},
				{"nulls", "UPDATE pgdiff_target SET a=COALESCE(a,0)+5 WHERE a IS NULL OR a<10 RETURNING id,a", false},
				{"from", "UPDATE pgdiff_target AS t SET z=t.z+d.delta FROM pgdiff_delta AS d WHERE t.id=d.id RETURNING t.id,t.z", false},
				{"hidden_target", "UPDATE pgdiff_target t SET z=pgdiff_target.z+1 WHERE t.id=1", true},
				{"qualified_target", "UPDATE pgdiff_target t SET t.z=1 WHERE t.id=1", true},
				{"duplicate", "UPDATE pgdiff_target SET (z,a)=(1,2),z=3 WHERE id=1", true},
				{"width", "UPDATE pgdiff_target SET (z,a)=ROW(1) WHERE id=1", true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					check(t, "BEGIN", false)
					defer func() {
						check(t, "ROLLBACK", false)
						check(t, rows, false)
					}()
					check(t, tc.sql, tc.reject)
					if !tc.reject {
						check(t, rows, false)
					}
				})
			}
			check(t, "INSERT INTO pgdiff_target SELECT id+10,z,a+1,label FROM pgdiff_target WHERE id<3 RETURNING *", false)
			check(t, "UPDATE pgdiff_target SET (a,z)=(z,a) WHERE id>10 RETURNING id,z,a", false)
			check(t, "DELETE FROM pgdiff_target WHERE id>10 RETURNING *", false)
			check(t, rows, false)
			check(t, "BEGIN", false)
			check(t, "UPDATE pgdiff_target SET a=z WHERE id=3 RETURNING id,a", false)
			check(t, "COMMIT", false)
			check(t, rows, false)
			// Duplicate targets must remain distinct, even if each joins twice.
			const unkeyed = "SELECT a,b,c FROM pgdiff_unkeyed ORDER BY b,a"
			const update = "UPDATE pgdiff_unkeyed SET a=v.i FROM (VALUES(100,20),(100,20)) AS v(i,j) WHERE pgdiff_unkeyed.b=v.j RETURNING pgdiff_unkeyed.*"
			const remove = "DELETE FROM pgdiff_unkeyed USING pgdiff_delta d WHERE pgdiff_unkeyed.a=d.id RETURNING pgdiff_unkeyed.*"
			check(t, "INSERT INTO pgdiff_unkeyed VALUES (1,20,'foo'),(1,20,'foo'),(2,21,NULL)", false)
			check(t, "BEGIN", false)
			check(t, update, false)
			check(t, remove, false)
			check(t, unkeyed, false)
			check(t, "ROLLBACK", false)
			check(t, unkeyed, false)
			check(t, update, false)
			check(t, unkeyed, false)
			check(t, remove, false)
			check(t, unkeyed, false)
			check(t, "BEGIN", false)
			check(t, "UPDATE pgdiff_unkeyed SET a=v.i FROM (VALUES(1,20)) AS v(i,j) WHERE pgdiff_unkeyed.b=v.j RETURNING pgdiff_unkeyed.*", false)
			check(t, "COMMIT", false)
			check(t, unkeyed, false)
		})
	}
}
