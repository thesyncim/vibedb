package pgdiff_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/pgdiff"
)

// PostgreSQL objects live only in this connection's temporary namespace.
// Explicit schema qualification is required for pg_temp routines.
func TestLivePostgresRoutines(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("VIBEDB_PGDIFF_PG_DSN"))
	if dsn == "" {
		t.Skip("VIBEDB_PGDIFF_PG_DSN not set")
	}
	vibeDSN, stop := startInProcessVibeDB(t)
	defer stop()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	pg, err := pgdiff.Dial(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()
	vb, err := pgdiff.Dial(ctx, vibeDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer vb.Close()
	check := func(sql string, reject bool) {
		t.Helper()
		refSQL := strings.ReplaceAll(sql, "public.", "pg_temp.")
		refSQL = strings.Replace(refSQL, "CREATE TABLE", "CREATE TEMP TABLE", 1)
		ref, err := pg.Exec(ctx, refSQL)
		if err != nil {
			t.Fatal(err)
		}
		if (ref.Err != nil) != reject {
			t.Fatalf("reference %s failed expectation: %v", refSQL, ref.Err)
		}
		got, err := vb.Exec(ctx, sql)
		if err != nil {
			t.Fatal(err)
		}
		if diff := pgdiff.CompareResults(ref, got, true); !diff.Match {
			t.Fatalf("%s: %s", sql, diff.Reason)
		}
	}
	const rows = "SELECT id FROM pgdiff_log ORDER BY id"
	check("CREATE TABLE pgdiff_log (id INTEGER PRIMARY KEY)", false)
	check("CREATE PROCEDURE public.pgdiff_append(n integer) LANGUAGE SQL AS $$ INSERT INTO pgdiff_log (id) VALUES ($1) $$", false)
	check("CALL public.pgdiff_append(1)", false)
	check("BEGIN", false)
	check("CALL public.pgdiff_append(2)", false)
	check(rows, false)
	check("ROLLBACK", false)
	check(rows, false)
	check("CREATE OR REPLACE PROCEDURE public.pgdiff_append(n integer) LANGUAGE SQL AS $$ INSERT INTO pgdiff_log (id) VALUES ($1); INSERT INTO pgdiff_log (id) VALUES (1) $$", false)
	check("CALL public.pgdiff_append(3)", true)
	check(rows, false)
	check("DROP PROCEDURE public.pgdiff_append(integer)", false)
	check("DROP PROCEDURE IF EXISTS public.pgdiff_append(integer)", false)
	check("CALL public.pgdiff_append(4)", true)
	check("DO $$ BEGIN RETURN; END $$", false)
	check("DO LANGUAGE plpgsql $$ BEGIN RAISE EXCEPTION 'boom'; END $$", true)
	check("CREATE FUNCTION public.check_id() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.id < 0 THEN RAISE EXCEPTION 'negative id'; END IF; RETURN NEW; END; $$", false)
	check("CREATE TRIGGER positive_id BEFORE INSERT OR UPDATE ON pgdiff_log FOR EACH ROW EXECUTE FUNCTION public.check_id()", false)
	check("INSERT INTO pgdiff_log (id) VALUES (9),(-1)", true)
	check(rows, false)
	check("UPDATE pgdiff_log SET id = -1 WHERE id = 1", true)
	check(rows, false)
	check("INSERT INTO pgdiff_log (id) VALUES (2)", false)
	check("DROP TRIGGER positive_id ON pgdiff_log", false)
	check("DROP FUNCTION public.check_id()", false)
	check("INSERT INTO pgdiff_log (id) VALUES (-1)", false)
	check(rows, false)
	check(`CREATE PROCEDURE public.pgdiff_range(lo INTEGER, hi INTEGER, undo BOOLEAN)
LANGUAGE plpgsql AS $$
BEGIN
  FOR k IN lo..hi LOOP
    INSERT INTO pgdiff_log (id) VALUES (k);
  END LOOP;
  IF undo THEN RAISE EXCEPTION 'undo'; END IF;
END; $$`, false)
	check("CALL public.pgdiff_range(5,7,true)", true)
	check(rows, false)
	check("CALL public.pgdiff_range(5,7,false)", false)
	check("CALL public.pgdiff_range(3,5,false)", true)
	check(rows, false)
	check("DROP PROCEDURE public.pgdiff_range(INTEGER,INTEGER,BOOLEAN)", false)
	check(`CREATE PROCEDURE public.pgdiff_exec(k INTEGER,remove_row BOOLEAN)
LANGUAGE plpgsql AS $$
BEGIN
  EXECUTE CASE WHEN remove_row THEN 'DELETE FROM pgdiff_log WHERE id=$1'
               ELSE 'INSERT INTO pgdiff_log(id) VALUES($1)' END USING k+1;
END; $$`, false)
	check("CALL public.pgdiff_exec(40,false)", false)
	check("CALL public.pgdiff_exec(40,false)", true)
	check(rows, false)
	check("CALL public.pgdiff_exec(40,true)", false)
	check(rows, false)
	check("DROP PROCEDURE public.pgdiff_exec(INTEGER,BOOLEAN)", false)

	// One entry per event, including zero affected rows. A repeated event
	// conflicts on the audit key and must undo every row of the statement.
	check("CREATE TABLE pgdiff_events (op TEXT PRIMARY KEY, source TEXT, scope TEXT, timing TEXT, binding TEXT)", false)
	check(`CREATE FUNCTION public.pgdiff_audit() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 INSERT INTO pgdiff_events(op,source,scope,timing,binding) VALUES (TG_OP,TG_TABLE_NAME,TG_LEVEL,TG_WHEN,TG_NAME);
 RETURN NULL;
 END; $$`, false)
	check("CREATE TRIGGER record_op AFTER INSERT OR UPDATE OR DELETE ON pgdiff_log FOR EACH STATEMENT EXECUTE FUNCTION public.pgdiff_audit()", false)
	check("UPDATE pgdiff_log SET id=77 WHERE id=12345", false)
	check("DELETE FROM pgdiff_log WHERE id=12345", false)
	check("INSERT INTO pgdiff_log(id) VALUES(81),(82)", false)
	check("INSERT INTO pgdiff_log(id) VALUES(83),(84)", true)
	check(rows, false)
	check("SELECT op,source,scope,timing,binding FROM pgdiff_events ORDER BY op", false)
	check("DROP TRIGGER record_op ON pgdiff_log", false)
	check("DROP FUNCTION public.pgdiff_audit()", false)

	check("CREATE TABLE pgdiff_parent (id INTEGER PRIMARY KEY)", false)
	check("CREATE TABLE pgdiff_child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES pgdiff_parent(id) ON DELETE CASCADE, n INTEGER)", false)
	check("CREATE TABLE pgdiff_removed (id INTEGER PRIMARY KEY, n INTEGER)", false)
	check(`CREATE FUNCTION public.pgdiff_adjust() RETURNS trigger LANGUAGE plpgsql AS $$
 DECLARE total INTEGER := NEW.n;
 BEGIN
 FOR i IN 1..3 LOOP total := total+i; END LOOP;
 NEW.n := total;
 RETURN NEW;
 END; $$`, false)
	check("CREATE TRIGGER adjust BEFORE INSERT ON pgdiff_child FOR EACH ROW EXECUTE FUNCTION public.pgdiff_adjust()", false)
	check(`CREATE FUNCTION public.pgdiff_archive() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 INSERT INTO pgdiff_removed(id,n) VALUES (OLD.id,OLD.n);
 RETURN NULL;
 END; $$`, false)
	check("CREATE TRIGGER archive AFTER DELETE ON pgdiff_child FOR EACH ROW EXECUTE FUNCTION public.pgdiff_archive()", false)
	check("INSERT INTO pgdiff_parent(id) VALUES(1)", false)
	check("INSERT INTO pgdiff_child(id,pid,n) VALUES(10,1,1),(11,1,2)", false)
	check("INSERT INTO pgdiff_removed(id,n) VALUES(11,99)", false)
	check("DELETE FROM pgdiff_parent WHERE id=1", true)
	check("SELECT id FROM pgdiff_parent", false)
	check("SELECT id,n FROM pgdiff_child ORDER BY id", false)
	check("SELECT id,n FROM pgdiff_removed ORDER BY id", false)
	check("DELETE FROM pgdiff_removed WHERE id=11", false)
	check("DELETE FROM pgdiff_parent WHERE id=1", false)
	check("SELECT id,n FROM pgdiff_removed ORDER BY id", false)

	// Protected writes must unwind before the handler runs. The handler
	// can reuse the rolled-back key and still see the local variable.
	check("CREATE TABLE pgdiff_batch(id INTEGER PRIMARY KEY,n INTEGER)", false)
	check("CREATE TABLE pgdiff_prior(id INTEGER PRIMARY KEY,n INTEGER)", false)
	check(`CREATE PROCEDURE public.pgdiff_recover() LANGUAGE plpgsql AS $$
 DECLARE v INTEGER := 10;
 BEGIN
   INSERT INTO pgdiff_batch(id,n) VALUES (1,5);
   BEGIN
     INSERT INTO pgdiff_batch(id,n) VALUES (2,6);
     v := v + 1;
     INSERT INTO pgdiff_batch(id,n) VALUES (1,7);
   EXCEPTION WHEN unique_violation THEN
     INSERT INTO pgdiff_batch(id,n) VALUES (2,v);
   END;
 END; $$`, false)
	check("CALL public.pgdiff_recover()", false)
	check("SELECT id,n FROM pgdiff_batch ORDER BY id", false)
	check(`CREATE FUNCTION public.pgdiff_prior_rows() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   INSERT INTO pgdiff_prior(id,n) SELECT id,n FROM prior_rows;
   RETURN NULL;
 END; $$`, false)
	check("CREATE TRIGGER copy_prior AFTER UPDATE ON pgdiff_batch REFERENCING OLD TABLE AS prior_rows FOR EACH STATEMENT EXECUTE FUNCTION public.pgdiff_prior_rows()", false)
	check("UPDATE pgdiff_batch SET n=100 WHERE id=99", false)
	check("UPDATE pgdiff_batch SET n=100", false)
	check("UPDATE pgdiff_batch SET n=200", true)
	check("SELECT id,n FROM pgdiff_prior ORDER BY id", false)
	check("SELECT id,n FROM pgdiff_batch ORDER BY id", false)

	check("DROP TRIGGER copy_prior ON pgdiff_batch", false)
	check("CREATE TABLE pgdiff_changes(id INTEGER PRIMARY KEY, prior INTEGER, current_n INTEGER)", false)
	check(`CREATE FUNCTION public.pgdiff_changeset() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   INSERT INTO pgdiff_changes(id,prior,current_n)
     SELECT o.id,o.n,a.n FROM before_rows o JOIN after_rows a ON o.id=a.id;
   RETURN NULL;
 END; $$`, false)
	check("CREATE TRIGGER changeset AFTER UPDATE ON pgdiff_batch REFERENCING OLD TABLE AS before_rows NEW TABLE AS after_rows FOR EACH STATEMENT EXECUTE FUNCTION public.pgdiff_changeset()", false)
	check("CREATE TABLE pgdiff_summary(nrows INTEGER PRIMARY KEY,total INTEGER,lo INTEGER,hi INTEGER)", false)
	check(`CREATE FUNCTION public.pgdiff_summarize() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   INSERT INTO pgdiff_summary(nrows,total,lo,hi)
     SELECT COUNT(*),SUM(n),MIN(n),MAX(n) FROM changed;
   RETURN NULL;
 END; $$`, false)
	check("CREATE TRIGGER summarize AFTER UPDATE ON pgdiff_batch REFERENCING NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION public.pgdiff_summarize()", false)
	check(`CREATE PROCEDURE public.pgdiff_dynamic(suffix TEXT, v INTEGER) LANGUAGE plpgsql AS $$
 DECLARE q TEXT := 'UPDATE pgdiff_batch SET n=$1 ' || suffix;
 BEGIN
   EXECUTE q USING v;
 END; $$`, false)
	check("CALL public.pgdiff_dynamic('WHERE id=99',40)", false)
	check("CALL public.pgdiff_dynamic('WHERE id>0',42)", false)
	check("CALL public.pgdiff_dynamic('WHERE id>0',43)", true)
	check("SELECT id,prior,current_n FROM pgdiff_changes ORDER BY id", false)
	check("SELECT nrows,total,lo,hi FROM pgdiff_summary ORDER BY nrows", false)
	check("SELECT id,n FROM pgdiff_batch ORDER BY id", false)

	check("CREATE TABLE pgdiff_retry(id INTEGER PRIMARY KEY)", false)
	check("INSERT INTO pgdiff_retry(id) VALUES(3)", false)
	check(`CREATE FUNCTION public.pgdiff_retry_audit() RETURNS trigger LANGUAGE plpgsql AS $$
 DECLARE k INTEGER := NEW.id;
 BEGIN
   BEGIN
     INSERT INTO pgdiff_retry(id) VALUES (10);
     INSERT INTO pgdiff_retry(id) VALUES (k);
   EXCEPTION WHEN unique_violation THEN
     INSERT INTO pgdiff_retry(id) VALUES (20);
   END;
   RETURN NULL;
 END; $$`, false)
	check("CREATE TRIGGER retry_audit AFTER INSERT ON pgdiff_batch FOR EACH ROW EXECUTE FUNCTION public.pgdiff_retry_audit()", false)
	check("INSERT INTO pgdiff_batch(id,n) VALUES (3,1)", false)
	check("SELECT id FROM pgdiff_retry ORDER BY id", false)

	check("CREATE TABLE pgdiff_rollup_src(id INTEGER PRIMARY KEY, bucket INTEGER, qty INTEGER)", false)
	check("INSERT INTO pgdiff_rollup_src(id,bucket,qty) VALUES(1,7,5),(2,7,10),(3,8,2),(4,NULL,9)", false)
	check("CREATE TABLE pgdiff_seen(id INTEGER PRIMARY KEY, qty INTEGER)", false)
	check(`CREATE PROCEDURE public.pgdiff_read(cmd TEXT,k INTEGER) LANGUAGE plpgsql AS $$
 DECLARE event_id INTEGER; amount INTEGER;
 BEGIN
   EXECUTE cmd INTO STRICT event_id,amount USING k;
   INSERT INTO pgdiff_seen(id,qty) VALUES(event_id,amount);
 END; $$`, false)
	check("CALL public.pgdiff_read('SELECT id,qty FROM pgdiff_rollup_src WHERE id=$1',1)", false)
	check("CALL public.pgdiff_read('UPDATE pgdiff_rollup_src SET qty=12 WHERE id=$1 RETURNING id,qty',2)", false)
	check("CALL public.pgdiff_read('SELECT id,qty FROM pgdiff_rollup_src WHERE id=$1',99)", true)
	check("CALL public.pgdiff_read('UPDATE pgdiff_rollup_src SET qty=99 WHERE id>$1 RETURNING id,qty',2)", true)
	check("SELECT id,qty FROM pgdiff_seen ORDER BY id", false)
	check("SELECT id,qty FROM pgdiff_rollup_src ORDER BY id", false)
	check("CREATE TABLE pgdiff_groups(first_id INTEGER PRIMARY KEY, bucket INTEGER, n INTEGER, total INTEGER)", false)
	check(`CREATE FUNCTION public.pgdiff_rollup() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   INSERT INTO pgdiff_groups(first_id,bucket,n,total)
     SELECT MIN(id),bucket,COUNT(*),SUM(qty) FROM changed GROUP BY bucket;
   RETURN NULL;
 END; $$`, false)
	check("CREATE TRIGGER rollup AFTER UPDATE ON pgdiff_rollup_src REFERENCING NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION public.pgdiff_rollup()", false)
	check("CREATE TABLE pgdiff_pairs(a INTEGER,b INTEGER,PRIMARY KEY(a,b))", false)
	check(`CREATE FUNCTION public.pgdiff_pairs_fn() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   INSERT INTO pgdiff_pairs(a,b) SELECT o.id,n.id FROM prior o JOIN changed n ON o.bucket=n.bucket;
   RETURN NULL;
 END; $$`, false)
	check("CREATE TRIGGER pair_rows AFTER UPDATE ON pgdiff_rollup_src REFERENCING OLD TABLE AS prior NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION public.pgdiff_pairs_fn()", false)
	check("UPDATE pgdiff_rollup_src SET qty=1 WHERE id=99", false)
	check("UPDATE pgdiff_rollup_src SET qty=qty+1", false)
	check("SELECT first_id,bucket,n,total FROM pgdiff_groups ORDER BY first_id", false)
	check("SELECT a,b FROM pgdiff_pairs ORDER BY a,b", false)

	check("DROP TRIGGER pair_rows ON pgdiff_rollup_src", false)
	check("DROP TRIGGER rollup ON pgdiff_rollup_src", false)
	check("DELETE FROM pgdiff_pairs", false)
	check(`CREATE FUNCTION public.pgdiff_order_fn() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   INSERT INTO pgdiff_pairs(a,b) SELECT o.id,n.id FROM changed n JOIN prior o ON n.bucket>o.bucket;
   RETURN NULL;
 END; $$`, false)
	check("CREATE TRIGGER order_rows AFTER UPDATE ON pgdiff_rollup_src REFERENCING OLD TABLE AS prior NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION public.pgdiff_order_fn()", false)
	check("UPDATE pgdiff_rollup_src SET qty=1", false)
	check("SELECT a,b FROM pgdiff_pairs ORDER BY a,b", false)

	check("DROP TRIGGER order_rows ON pgdiff_rollup_src", false)
	check("CREATE TABLE pgdiff_joined(id INTEGER PRIMARY KEY, matches INTEGER, total INTEGER)", false)
	check(`CREATE FUNCTION public.pgdiff_joined_fn() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   INSERT INTO pgdiff_joined(id,matches,total)
     SELECT o.id,COUNT(n.id),SUM(n.qty) FROM prior o LEFT JOIN changed n
       ON o.bucket=n.bucket AND o.id<>n.id
       GROUP BY o.id HAVING COUNT(n.id)=0;
   RETURN NULL;
 END; $$`, false)
	check("CREATE TRIGGER join_rows AFTER UPDATE ON pgdiff_rollup_src REFERENCING OLD TABLE AS prior NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION public.pgdiff_joined_fn()", false)
	check("UPDATE pgdiff_rollup_src SET qty=3", false)
	check("SELECT id,matches,total FROM pgdiff_joined ORDER BY id", false)
	check("UPDATE pgdiff_rollup_src SET qty=4", true)
	check("SELECT id,qty FROM pgdiff_rollup_src ORDER BY id", false)
	check("DROP TRIGGER join_rows ON pgdiff_rollup_src", false)
	check("CREATE TABLE pgdiff_diagnostics(id INTEGER PRIMARY KEY, state_text TEXT, detail_text TEXT)", false)
	check(`CREATE PROCEDURE public.pgdiff_query_proc(k INTEGER) LANGUAGE plpgsql AS $$
 DECLARE event_id INTEGER; amount INTEGER; st TEXT; msg TEXT;
 BEGIN
   SELECT id,qty INTO STRICT event_id,amount FROM pgdiff_rollup_src WHERE id=$1;
   UPDATE pgdiff_rollup_src SET qty=5 WHERE id=$1 RETURNING qty INTO amount;
   BEGIN
     BEGIN
       RAISE EXCEPTION 'amount %', amount USING ERRCODE='Z9001';
     EXCEPTION WHEN SQLSTATE 'Z9001' THEN
       RAISE;
     END;
   EXCEPTION WHEN SQLSTATE 'Z9001' THEN
     GET STACKED DIAGNOSTICS st=RETURNED_SQLSTATE, msg=MESSAGE_TEXT;
     INSERT INTO pgdiff_diagnostics(id,state_text,detail_text) VALUES(event_id,st,msg);
   END;
 END; $$`, false)
	check("CALL public.pgdiff_query_proc(2)", false)
	check("CALL public.pgdiff_query_proc(99)", true)
	check("SELECT id,state_text,detail_text FROM pgdiff_diagnostics ORDER BY id", false)
	check("SELECT id,qty FROM pgdiff_rollup_src ORDER BY id", false)
	check(`CREATE PROCEDURE public.pgdiff_fetch(INOUT total INTEGER, OUT first_id INTEGER, OUT last_id INTEGER)
 LANGUAGE plpgsql AS $$
 DECLARE c REFCURSOR; r RECORD;
 BEGIN
   OPEN c FOR SELECT id,qty FROM pgdiff_rollup_src ORDER BY id;
   LOOP
     FETCH NEXT FROM c INTO r;
     EXIT WHEN NOT FOUND;
     IF first_id IS NULL THEN first_id := r.id; END IF;
     last_id := r.id;
     total := total + r.qty;
   END LOOP;
   CLOSE c;
 END; $$`, false)
	check("CALL public.pgdiff_fetch(10,NULL,NULL)", false)
	check("CALL public.pgdiff_fetch(-1,NULL,NULL)", false)
	check("DROP PROCEDURE public.pgdiff_fetch(integer)", false)
	check(`CREATE PROCEDURE public.pgdiff_sets(INOUT ids REFCURSOR, INOUT amounts REFCURSOR)
 LANGUAGE plpgsql AS $$
 BEGIN
   OPEN ids FOR SELECT id FROM pgdiff_rollup_src ORDER BY id;
   OPEN amounts FOR SELECT qty FROM pgdiff_rollup_src ORDER BY id;
 END; $$`, false)
	check("BEGIN", false)
	check("CALL public.pgdiff_sets('id_list','amount_list')", false)
	check("FETCH NEXT FROM id_list", false)
	check("FETCH ALL FROM amount_list", false)
	check("FETCH ALL FROM id_list", false)
	check("CLOSE id_list", false)
	check("COMMIT", false)
	check("FETCH ALL FROM amount_list", true)
}
