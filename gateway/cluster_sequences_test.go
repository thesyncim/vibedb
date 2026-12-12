package gateway

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

func newClusterSequenceTestServer(t *testing.T, seqStore DistributedSequenceStore, viewStore DistributedViewStore) (*pgwire.Server, *PostgreSQLBackend) {
	t.Helper()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Node: rafttransport.NodeID{0x11}, Generation: 1}
	backend := &PostgreSQLBackend{
		Executor:      executor,
		Authorize:     func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		SequenceStore: seqStore,
		ViewStore:     viewStore,
	}
	server, err := pgwire.NewServerWithBackend(backend, pgwire.Options{
		Auth:     pgwire.Trust(),
		Database: "app",
	})
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return server, backend
}

func requireWireSQLState(t *testing.T, what string, msgs map[byte][][]byte, wantCode string) {
	t.Helper()
	fields := sqlDiagnosticErrorFields(t, msgs)
	if fields['C'] != wantCode {
		t.Fatalf("%s: got SQLSTATE %q (%q), want %q", what, fields['C'], fields['M'], wantCode)
	}
}

func wireCommandTag(t *testing.T, msgs map[byte][][]byte) string {
	t.Helper()
	if len(msgs['E']) != 0 {
		t.Fatalf("unexpected error: %+v", sqlDiagnosticErrorFields(t, msgs))
	}
	if len(msgs['C']) == 0 {
		t.Fatalf("missing CommandComplete message")
	}
	return strings.TrimRight(string(msgs['C'][len(msgs['C'])-1]), "\x00")
}

func TestClusterSequencesDDLAndSQLSTATEs(t *testing.T) {
	server, _ := newClusterSequenceTestServer(t, nil, nil)
	c := openSQLDiagnosticWireSession(t, server)

	// CREATE SEQUENCE + command tag + IF NOT EXISTS + duplicate 42P07.
	if tag := wireCommandTag(t, c.query(t, `CREATE SEQUENCE item_seq`)); tag != "CREATE SEQUENCE" {
		t.Fatalf("CREATE SEQUENCE tag = %q, want CREATE SEQUENCE", tag)
	}
	wireRequireOK(t, c.query(t, `CREATE SEQUENCE IF NOT EXISTS item_seq`), 'I')
	requireWireSQLState(t, "duplicate CREATE SEQUENCE", c.query(t, `CREATE SEQUENCE item_seq`), "42P07")

	// Colliding with existing cluster table returns 42P07.
	requireWireSQLState(t, "CREATE SEQUENCE colliding with table", c.query(t, `CREATE SEQUENCE messages`), "42P07")

	// Invalid definitions return 22023.
	for _, bad := range []string{
		`CREATE SEQUENCE bad_inc INCREMENT BY 0`,
		`CREATE SEQUENCE bad_cache CACHE 0`,
		`CREATE SEQUENCE bad_bounds MINVALUE 10 MAXVALUE 5`,
		`CREATE SEQUENCE bad_start MINVALUE 10 MAXVALUE 20 START WITH 5`,
		`CREATE SEQUENCE bad_small AS SMALLINT MAXVALUE 40000`,
	} {
		requireWireSQLState(t, bad, c.query(t, bad), "22023")
	}

	// Missing sequence errors on DROP / ALTER -> 42P01, IF EXISTS -> no-op.
	requireWireSQLState(t, "DROP missing sequence", c.query(t, `DROP SEQUENCE no_such_seq`), "42P01")
	wireRequireOK(t, c.query(t, `DROP SEQUENCE IF EXISTS no_such_seq`), 'I')
	requireWireSQLState(t, "ALTER missing sequence", c.query(t, `ALTER SEQUENCE no_such_seq RESTART`), "42P01")
	wireRequireOK(t, c.query(t, `ALTER SEQUENCE IF EXISTS no_such_seq RESTART`), 'I')

	// ALTER SEQUENCE + RESTART.
	if rows := wireRows(t, c.query(t, `SELECT nextval('item_seq')`)); len(rows) != 1 || rows[0][0] != "1" {
		t.Fatalf("nextval[1] = %v, want [[1]]", rows)
	}
	if tag := wireCommandTag(t, c.query(t, `ALTER SEQUENCE item_seq INCREMENT BY 5 MINVALUE 10 MAXVALUE 100 RESTART WITH 20 CACHE 4`)); tag != "ALTER SEQUENCE" {
		t.Fatalf("ALTER SEQUENCE tag = %q, want ALTER SEQUENCE", tag)
	}
	if rows := wireRows(t, c.query(t, `SELECT nextval('item_seq'), nextval('item_seq')`)); len(rows) != 1 || rows[0][0] != "20" || rows[0][1] != "25" {
		t.Fatalf("nextval after ALTER RESTART = %v, want [[20 25]]", rows)
	}

	// ALTER SEQUENCE without RESTART where current value is outside new bounds -> 22003.
	requireWireSQLState(t, "ALTER bounds excluding current value", c.query(t, `ALTER SEQUENCE item_seq MINVALUE 50`), "22003")

	// ALTER SEQUENCE RESTART (without WITH) restarts to Start (1 clamped to 10 -> 10).
	wireRequireOK(t, c.query(t, `ALTER SEQUENCE item_seq START WITH 30 RESTART`), 'I')
	if rows := wireRows(t, c.query(t, `SELECT nextval('item_seq')`)); len(rows) != 1 || rows[0][0] != "30" {
		t.Fatalf("nextval after RESTART to START = %v, want [[30]]", rows)
	}

	// DROP SEQUENCE + subsequent nextval/currval -> 42P01.
	if tag := wireCommandTag(t, c.query(t, `DROP SEQUENCE item_seq`)); tag != "DROP SEQUENCE" {
		t.Fatalf("DROP SEQUENCE tag = %q, want DROP SEQUENCE", tag)
	}
	requireWireSQLState(t, "nextval after DROP", c.query(t, `SELECT nextval('item_seq')`), "42P01")
	requireWireSQLState(t, "currval after DROP", c.query(t, `SELECT currval('item_seq')`), "42P01")
	requireWireSQLState(t, "setval after DROP", c.query(t, `SELECT setval('item_seq', 1)`), "42P01")
}

func TestClusterSequencesFunctionsSessionIsolationBoundsAndCycle(t *testing.T) {
	server, _ := newClusterSequenceTestServer(t, nil, nil)
	s1 := openSQLDiagnosticWireSession(t, server)
	s2 := openSQLDiagnosticWireSession(t, server)

	wireRequireOK(t, s1.query(t, `CREATE SEQUENCE seq_a START WITH 10 INCREMENT BY 2 MAXVALUE 100 CACHE 8`), 'I')

	// currval / lastval before any nextval -> 55000.
	requireWireSQLState(t, "s1 currval before nextval", s1.query(t, `SELECT currval('seq_a')`), "55000")
	requireWireSQLState(t, "s1 lastval before nextval", s1.query(t, `SELECT lastval()`), "55000")
	requireWireSQLState(t, "currval on missing sequence", s1.query(t, `SELECT currval('does_not_exist')`), "42P01")

	// Session 1 advances; Session 2 remains uninitialized.
	if rows := wireRows(t, s1.query(t, `SELECT nextval('seq_a')`)); len(rows) != 1 || rows[0][0] != "10" {
		t.Fatalf("s1 nextval = %v, want [[10]]", rows)
	}
	if rows := wireRows(t, s1.query(t, `SELECT currval('seq_a') AS c, lastval() AS l`)); len(rows) != 1 || rows[0][0] != "10" || rows[0][1] != "10" {
		t.Fatalf("s1 currval/lastval = %v, want [[10 10]]", rows)
	}
	requireWireSQLState(t, "s2 currval isolated from s1", s2.query(t, `SELECT currval('seq_a')`), "55000")
	requireWireSQLState(t, "s2 lastval isolated from s1", s2.query(t, `SELECT lastval()`), "55000")

	// Session 2 advances; Session 1 currval stays at 10.
	if rows := wireRows(t, s2.query(t, `SELECT nextval('public.seq_a') AS n, currval('public.seq_a') AS c, lastval() AS l`)); len(rows) != 1 || rows[0][0] != "12" || rows[0][1] != "12" || rows[0][2] != "12" {
		t.Fatalf("s2 nextval/currval/lastval = %v, want [[12 12 12]]", rows)
	}
	if rows := wireRows(t, s1.query(t, `SELECT currval('seq_a'), lastval()`)); len(rows) != 1 || rows[0][0] != "10" || rows[0][1] != "10" {
		t.Fatalf("s1 currval/lastval mutated by s2 = %v, want [[10 10]]", rows)
	}

	// setval(name, val) (is_called=true) invalidates cached block and updates session state.
	if rows := wireRows(t, s1.query(t, `SELECT setval('seq_a', 50)`)); len(rows) != 1 || rows[0][0] != "50" {
		t.Fatalf("setval(50) = %v, want [[50]]", rows)
	}
	if rows := wireRows(t, s1.query(t, `SELECT currval('seq_a'), lastval()`)); len(rows) != 1 || rows[0][0] != "50" || rows[0][1] != "50" {
		t.Fatalf("currval/lastval after setval(50) = %v, want [[50 50]]", rows)
	}
	if rows := wireRows(t, s1.query(t, `SELECT nextval('seq_a')`)); len(rows) != 1 || rows[0][0] != "52" {
		t.Fatalf("nextval after setval(50) = %v, want [[52]]", rows)
	}

	// setval(name, val, false) invalidates cached block, does NOT overwrite session currval,
	// and causes next nextval() to return val.
	if rows := wireRows(t, s1.query(t, `SELECT setval('seq_a', 80, false)`)); len(rows) != 1 || rows[0][0] != "80" {
		t.Fatalf("setval(80, false) = %v, want [[80]]", rows)
	}
	if rows := wireRows(t, s1.query(t, `SELECT currval('seq_a')`)); len(rows) != 1 || rows[0][0] != "52" {
		t.Fatalf("currval after setval(80, false) = %v, want [[52]]", rows)
	}
	if rows := wireRows(t, s1.query(t, `SELECT nextval('seq_a')`)); len(rows) != 1 || rows[0][0] != "80" {
		t.Fatalf("nextval after setval(80, false) = %v, want [[80]]", rows)
	}

	// setval out of bounds -> 22003.
	requireWireSQLState(t, "setval above MAXVALUE", s1.query(t, `SELECT setval('seq_a', 101)`), "22003")
	requireWireSQLState(t, "setval below MINVALUE", s1.query(t, `SELECT setval('seq_a', 0)`), "22003")

	// Negative increment with NO CYCLE exhaustion -> 2200H.
	wireRequireOK(t, s1.query(t, `CREATE SEQUENCE seq_desc INCREMENT BY -1 MINVALUE 1 MAXVALUE 3 START WITH 3 NO CYCLE`), 'I')
	for _, want := range []string{"3", "2", "1"} {
		if rows := wireRows(t, s1.query(t, `SELECT nextval('seq_desc')`)); len(rows) != 1 || rows[0][0] != want {
			t.Fatalf("seq_desc nextval = %v, want [[%s]]", rows, want)
		}
	}
	requireWireSQLState(t, "seq_desc exhausted", s1.query(t, `SELECT nextval('seq_desc')`), "2200H")

	// Ascending and descending CYCLE wrap-around.
	wireRequireOK(t, s1.query(t, `CREATE SEQUENCE seq_cyc_asc MINVALUE 1 MAXVALUE 3 START WITH 1 CACHE 2 CYCLE`), 'I')
	for _, want := range []string{"1", "2", "3", "1", "2"} {
		if rows := wireRows(t, s1.query(t, `SELECT nextval('seq_cyc_asc')`)); len(rows) != 1 || rows[0][0] != want {
			t.Fatalf("seq_cyc_asc = %v, want [[%s]]", rows, want)
		}
	}
	wireRequireOK(t, s1.query(t, `CREATE SEQUENCE seq_cyc_desc INCREMENT BY -2 MINVALUE -3 MAXVALUE 3 START WITH 1 CYCLE`), 'I')
	for _, want := range []string{"1", "-1", "-3", "3", "1"} {
		if rows := wireRows(t, s1.query(t, `SELECT nextval('seq_cyc_desc')`)); len(rows) != 1 || rows[0][0] != want {
			t.Fatalf("seq_cyc_desc = %v, want [[%s]]", rows, want)
		}
	}

	// Extreme int64 bounds without signed overflow.
	wireRequireOK(t, s1.query(t, fmt.Sprintf(`CREATE SEQUENCE seq_max64 START WITH %d MAXVALUE %d NO CYCLE`, int64(math.MaxInt64-1), int64(math.MaxInt64))), 'I')
	if rows := wireRows(t, s1.query(t, `SELECT nextval('seq_max64'), nextval('seq_max64')`)); len(rows) != 1 ||
		rows[0][0] != strconv.FormatInt(math.MaxInt64-1, 10) || rows[0][1] != strconv.FormatInt(math.MaxInt64, 10) {
		t.Fatalf("seq_max64 = %v", rows)
	}
	requireWireSQLState(t, "seq_max64 exhausted", s1.query(t, `SELECT nextval('seq_max64')`), "2200H")

	wireRequireOK(t, s1.query(t, fmt.Sprintf(`CREATE SEQUENCE seq_min64 INCREMENT BY -1 MINVALUE %d START WITH %d NO CYCLE`, int64(math.MinInt64), int64(math.MinInt64+1))), 'I')
	if rows := wireRows(t, s1.query(t, `SELECT nextval('seq_min64'), nextval('seq_min64')`)); len(rows) != 1 ||
		rows[0][0] != strconv.FormatInt(math.MinInt64+1, 10) || rows[0][1] != strconv.FormatInt(math.MinInt64, 10) {
		t.Fatalf("seq_min64 = %v", rows)
	}
	requireWireSQLState(t, "seq_min64 exhausted", s1.query(t, `SELECT nextval('seq_min64')`), "2200H")

	// Sequence advances inside BEGIN ... ROLLBACK are NOT rolled back.
	wireRequireOK(t, s1.query(t, `CREATE SEQUENCE seq_tx`), 'I')
	wireRequireOK(t, s1.query(t, `BEGIN`), 'T')
	if rows := wireRows(t, s1.query(t, `SELECT nextval('seq_tx')`)); len(rows) != 1 || rows[0][0] != "1" {
		t.Fatalf("seq_tx in BEGIN = %v, want [[1]]", rows)
	}
	wireRequireOK(t, s1.query(t, `ROLLBACK`), 'I')
	if rows := wireRows(t, s1.query(t, `SELECT nextval('seq_tx')`)); len(rows) != 1 || rows[0][0] != "2" {
		t.Fatalf("seq_tx after ROLLBACK = %v, want [[2]]", rows)
	}
}

func TestClusterSequencesConcurrentMonotonicRace(t *testing.T) {
	storePath := filepath.Join(t.TempDir(), "concurrent.sequences")
	seqStore, err := NewFileSequenceStore(storePath)
	if err != nil {
		t.Fatalf("NewFileSequenceStore: %v", err)
	}
	server, backend := newClusterSequenceTestServer(t, seqStore, nil)
	setup := openSQLDiagnosticWireSession(t, server)
	wireRequireOK(t, setup.query(t, `CREATE SEQUENCE conc_cached CACHE 16`), 'I')
	wireRequireOK(t, setup.query(t, `CREATE SEQUENCE conc_uncached CACHE 1`), 'I')

	// 1. Concurrent multi-goroutine nextval on cached sequence over live pgwire sessions.
	const workers = 8
	const perWorker = 100
	results := make([][]int64, workers)
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sess, sErr := backend.NewSession(context.Background(), pgwire.SessionIdentity{User: "local"})
			if sErr != nil {
				errCh <- sErr
				return
			}
			defer sess.Close()
			local := make([]int64, 0, perWorker)
			var prev int64
			for i := 0; i < perWorker; i++ {
				stmt, pErr := sess.Prepare(context.Background(), `SELECT nextval('conc_cached')`)
				if pErr != nil {
					errCh <- pErr
					return
				}
				var rows pgwire.BackendRows
				qErr := stmt.QueryInto(context.Background(), nil, &rows)
				if qErr != nil {
					_ = stmt.Close()
					errCh <- qErr
					return
				}
				if !rows.Next() {
					_ = rows.Close()
					_ = stmt.Close()
					errCh <- fmt.Errorf("worker %d iter %d: no row", id, i)
					return
				}
				cell := rows.Cell(0)
				v, ok := cell.Int64()
				if !ok && !cell.IsNull() {
					if parsed, parseErr := strconv.ParseInt(strings.TrimSpace(string(cell.JSON())), 10, 64); parseErr == nil {
						v, ok = parsed, true
					}
				}
				_ = rows.Close()
				_ = stmt.Close()
				if !ok {
					errCh <- fmt.Errorf("worker %d iter %d: non-int64 result", id, i)
					return
				}
				if v <= prev {
					errCh <- fmt.Errorf("worker %d non-monotonic: %d <= %d", id, v, prev)
					return
				}
				prev = v
				local = append(local, v)
			}
			results[id] = local
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent cached nextval error: %v", err)
	}

	all := make([]int64, 0, workers*perWorker)
	for _, slice := range results {
		all = append(all, slice...)
	}
	slices.Sort(all)
	if len(all) != workers*perWorker {
		t.Fatalf("total generated = %d, want %d", len(all), workers*perWorker)
	}
	for i, v := range all {
		want := int64(i + 1)
		if v != want {
			t.Fatalf("sorted[%d] = %d, want %d (duplicate or gap)", i, v, want)
		}
	}

	// 2. Concurrent uncached durable nextval + concurrent ListSequences under -race.
	const uncachedWorkers = 4
	const uncachedPerWorker = 25
	uncachedCh := make(chan int64, uncachedWorkers*uncachedPerWorker)
	uncachedErrCh := make(chan error, uncachedWorkers+1)
	mgr := backend.sequenceManager()
	var wg2 sync.WaitGroup
	for w := 0; w < uncachedWorkers; w++ {
		wg2.Add(1)
		go func() {
			defer wg2.Done()
			var prev int64
			for i := 0; i < uncachedPerWorker; i++ {
				v, nErr := mgr.NextVal("conc_uncached")
				if nErr != nil {
					uncachedErrCh <- nErr
					return
				}
				if v <= prev {
					uncachedErrCh <- fmt.Errorf("non-monotonic uncached %d <= %d", v, prev)
					return
				}
				prev = v
				uncachedCh <- v
			}
		}()
	}
	wg2.Add(1)
	go func() {
		defer wg2.Done()
		for i := 0; i < 40; i++ {
			if _, lErr := mgr.ListSequences(); lErr != nil {
				uncachedErrCh <- lErr
				return
			}
		}
	}()
	wg2.Wait()
	close(uncachedCh)
	close(uncachedErrCh)
	for err := range uncachedErrCh {
		t.Fatalf("concurrent uncached error: %v", err)
	}
	uncachedVals := make([]int64, 0, uncachedWorkers*uncachedPerWorker)
	for v := range uncachedCh {
		uncachedVals = append(uncachedVals, v)
	}
	slices.Sort(uncachedVals)
	for i, v := range uncachedVals {
		if v != int64(i+1) {
			t.Fatalf("uncached sorted[%d] = %d, want %d", i, v, i+1)
		}
	}
}

func TestClusterSequencesPersistenceAcrossGatewayRestart(t *testing.T) {
	dir := t.TempDir()
	seqPath := filepath.Join(dir, "gateway.sequences")

	// Phase 1: create sequences, advance cached & uncached, drop one, restart one.
	store1, err := NewFileSequenceStore(seqPath)
	if err != nil {
		t.Fatalf("NewFileSequenceStore 1: %v", err)
	}
	server1, _ := newClusterSequenceTestServer(t, store1, nil)
	c1 := openSQLDiagnosticWireSession(t, server1)

	wireRequireOK(t, c1.query(t, `CREATE SEQUENCE s_exact CACHE 1`), 'I')
	wireRequireOK(t, c1.query(t, `CREATE SEQUENCE s_cached CACHE 10`), 'I')
	wireRequireOK(t, c1.query(t, `CREATE SEQUENCE s_restarted START WITH 1`), 'I')
	wireRequireOK(t, c1.query(t, `CREATE SEQUENCE s_dropped`), 'I')

	for want := int64(1); want <= 3; want++ {
		if rows := wireRows(t, c1.query(t, `SELECT nextval('s_exact')`)); len(rows) != 1 || rows[0][0] != strconv.FormatInt(want, 10) {
			t.Fatalf("pre-restart s_exact = %v, want %d", rows, want)
		}
	}
	// s_cached allocates durable block [1..10], returns 1, 2, 3.
	for want := int64(1); want <= 3; want++ {
		if rows := wireRows(t, c1.query(t, `SELECT nextval('s_cached')`)); len(rows) != 1 || rows[0][0] != strconv.FormatInt(want, 10) {
			t.Fatalf("pre-restart s_cached = %v, want %d", rows, want)
		}
	}
	wireRequireOK(t, c1.query(t, `ALTER SEQUENCE s_restarted RESTART WITH 500`), 'I')
	wireRequireOK(t, c1.query(t, `DROP SEQUENCE s_dropped`), 'I')
	_ = server1.Close()

	// Phase 2: fresh gateway opened against the same durable FileSequenceStore.
	store2, err := NewFileSequenceStore(seqPath)
	if err != nil {
		t.Fatalf("NewFileSequenceStore 2: %v", err)
	}
	server2, _ := newClusterSequenceTestServer(t, store2, nil)
	c2 := openSQLDiagnosticWireSession(t, server2)

	// s_exact continues immediately at 4 (zero duplicates).
	if rows := wireRows(t, c2.query(t, `SELECT nextval('s_exact')`)); len(rows) != 1 || rows[0][0] != "4" {
		t.Fatalf("post-restart s_exact = %v, want [[4]]", rows)
	}
	// s_cached resumes strictly after persisted HWM 10 -> 11 (never duplicates 1..10).
	if rows := wireRows(t, c2.query(t, `SELECT nextval('s_cached')`)); len(rows) != 1 || rows[0][0] != "11" {
		t.Fatalf("post-restart s_cached = %v, want [[11]]", rows)
	}
	// s_restarted starts at 500.
	if rows := wireRows(t, c2.query(t, `SELECT nextval('s_restarted')`)); len(rows) != 1 || rows[0][0] != "500" {
		t.Fatalf("post-restart s_restarted = %v, want [[500]]", rows)
	}
	// s_dropped remains dropped.
	requireWireSQLState(t, "dropped sequence after restart", c2.query(t, `SELECT nextval('s_dropped')`), "42P01")

	// Phase 3: CAS conflict check on FileSequenceStore.
	if _, err := store2.CompareAndSave(context.Background(), 0, nil); !errors.Is(err, ErrSequenceStoreConflict) {
		t.Fatalf("stale CAS err = %v, want ErrSequenceStoreConflict", err)
	}

	// Phase 4: sibling .sequences derivation from FileViewStore.
	viewPath := filepath.Join(dir, "sibling.views")
	viewStoreA, err := NewFileViewStore(viewPath)
	if err != nil {
		t.Fatalf("NewFileViewStore A: %v", err)
	}
	srvViewA, _ := newClusterSequenceTestServer(t, nil, viewStoreA)
	cvA := openSQLDiagnosticWireSession(t, srvViewA)
	wireRequireOK(t, cvA.query(t, `CREATE SEQUENCE sib_seq START WITH 7`), 'I')
	if rows := wireRows(t, cvA.query(t, `SELECT nextval('sib_seq')`)); len(rows) != 1 || rows[0][0] != "7" {
		t.Fatalf("sib_seq pre-restart = %v, want [[7]]", rows)
	}
	_ = srvViewA.Close()

	viewStoreB, err := NewFileViewStore(viewPath)
	if err != nil {
		t.Fatalf("NewFileViewStore B: %v", err)
	}
	srvViewB, _ := newClusterSequenceTestServer(t, nil, viewStoreB)
	cvB := openSQLDiagnosticWireSession(t, srvViewB)
	if rows := wireRows(t, cvB.query(t, `SELECT nextval('sib_seq')`)); len(rows) != 1 || rows[0][0] != "8" {
		t.Fatalf("sib_seq post-restart = %v, want [[8]]", rows)
	}

	// Phase 5: corrupted sequence file fails closed.
	corruptPath := filepath.Join(dir, "corrupt.sequences")
	if err := os.WriteFile(corruptPath, []byte("not-a-valid-sequence-store-frame-at-all-0123456789abcdef"), 0o600); err != nil {
		t.Fatalf("WriteFile corrupt: %v", err)
	}
	corruptStore, err := NewFileSequenceStore(corruptPath)
	if err != nil {
		t.Fatalf("NewFileSequenceStore corrupt: %v", err)
	}
	corruptMgr := newClusterSequenceManager(corruptStore)
	if _, err := corruptMgr.NextVal("anything"); !errors.Is(err, driver.ErrSequenceStateCorrupt) {
		t.Fatalf("corrupt store NextVal err = %v, want ErrSequenceStateCorrupt", err)
	}
}

func TestClusterSequencesDefaultNextvalOnInsert(t *testing.T) {
	itemsDDL := `CREATE TABLE items (id BIGINT PRIMARY KEY DEFAULT nextval('item_seq'), name TEXT)`
	serialDDL := `CREATE TABLE serial_items (id SERIAL PRIMARY KEY, name TEXT)`
	exec, snap := buildFKTestSnapshot(t, []struct {
		name string
		ddl  string
	}{
		{"items", itemsDDL},
		{"serial_items", serialDDL},
	}, true)

	seqPath := filepath.Join(t.TempDir(), "insert.sequences")
	seqStore, err := NewFileSequenceStore(seqPath)
	if err != nil {
		t.Fatalf("NewFileSequenceStore: %v", err)
	}

	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()),
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 0x42
	server, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor:       exec,
			Authorize:      func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
			DistributedTxn: coord,
			SequenceStore:  seqStore,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	defer server.Close()

	c := openSQLDiagnosticWireSession(t, server)
	wireRequireOK(t, c.query(t, `CREATE SEQUENCE item_seq`), 'I')

	// 1. Interactive INSERT with omitted PK column DEFAULT nextval('item_seq').
	wireRequireOK(t, c.query(t, `INSERT INTO items (name) VALUES ('a'), ('b')`), 'I')
	wireRequireOK(t, c.query(t, `INSERT INTO items (id, name) VALUES (DEFAULT, 'c')`), 'I')
	wireRequireOK(t, c.query(t, `INSERT INTO items (id, name) VALUES (99, 'explicit')`), 'I')
	retRows := wireRows(t, c.query(t, `INSERT INTO items (name) VALUES ('d') RETURNING id, name`))
	if len(retRows) != 1 || retRows[0][0] != "4" || retRows[0][1] != `"d"` {
		t.Fatalf("INSERT RETURNING = %v, want [[4 \"d\"]]", retRows)
	}

	rows := wireRows(t, c.query(t, `SELECT id, name FROM items ORDER BY id`))
	wantRows := [][]string{
		{"1", `"a"`},
		{"2", `"b"`},
		{"3", `"c"`},
		{"4", `"d"`},
		{"99", `"explicit"`},
	}
	if len(rows) != len(wantRows) {
		t.Fatalf("items rows = %v, want %v", rows, wantRows)
	}
	for i := range wantRows {
		if rows[i][0] != wantRows[i][0] || rows[i][1] != wantRows[i][1] {
			t.Fatalf("items[%d] = %v, want %v", i, rows[i], wantRows[i])
		}
	}

	// 2. SERIAL table on the same backend still allocates ClusterIDGenerator IDs.
	serialRet := wireRows(t, c.query(t, `INSERT INTO serial_items (name) VALUES ('s1'), ('s2') RETURNING id`))
	if len(serialRet) != 2 {
		t.Fatalf("serial_items RETURNING = %v, want 2 rows", serialRet)
	}
	sid1, err1 := strconv.ParseInt(serialRet[0][0], 10, 64)
	sid2, err2 := strconv.ParseInt(serialRet[1][0], 10, 64)
	if err1 != nil || err2 != nil || sid1 <= 0 || sid2 <= sid1 {
		t.Fatalf("serial_items IDs = (%q, %q), want strictly monotonic positive IDs", serialRet[0][0], serialRet[1][0])
	}

	// 3. Autocommit replicated_sql_transaction path also evaluates DEFAULT nextval('item_seq')!
	routes := make(map[raftmember.GroupKey]ReplicatedRoute)
	for _, rd := range snap.replicatedDescriptors() {
		if r, ok := snap.ResolveReplicatedRoute(rd.Distribution, rd.Shard, nil); ok {
			routes[r.Group] = r
		}
	}
	transport := &fkBatchingTransport{routes: routes}
	data, err := NewReplicatedExecutor(transport, 3, time.Second)
	if err != nil {
		t.Fatalf("NewReplicatedExecutor: %v", err)
	}
	authCtx, err := serviceauthz.WithAuthority(context.Background(), authority)
	if err != nil {
		t.Fatalf("WithAuthority: %v", err)
	}
	targets, handled, err := exec.planReplicatedSQLTransactionWithData(
		authCtx, snap,
		[]Query{{SQL: `INSERT INTO items (name) VALUES ('auto1'), ('auto2')`, Class: ClassBatch}},
		exec.profileFor(ClassBatch), data,
	)
	if err != nil || !handled {
		t.Fatalf("autocommit INSERT DEFAULT nextval: handled=%v err=%v", handled, err)
	}
	var autoDocs []string
	for _, tgt := range targets {
		for _, batch := range tgt.Batches {
			for _, mut := range batch.Mutations {
				autoDocs = append(autoDocs, string(mut.Value))
			}
		}
	}
	slices.Sort(autoDocs)
	wantAuto := []string{
		`{"name":"auto1","id":5}`,
		`{"name":"auto2","id":6}`,
	}
	if !slices.Equal(autoDocs, wantAuto) {
		t.Fatalf("autocommit DEFAULT nextval docs = %v, want %v", autoDocs, wantAuto)
	}

	// 4. After restart against the same FileSequenceStore, INSERT immediately
	// resolves DEFAULT nextval('item_seq') without needing any prior sequence call.
	exec2, _ := buildFKTestSnapshot(t, []struct {
		name string
		ddl  string
	}{
		{"items", itemsDDL},
	}, true)
	seqStore2, err := NewFileSequenceStore(seqPath)
	if err != nil {
		t.Fatalf("NewFileSequenceStore 2: %v", err)
	}
	coord2, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()),
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator 2: %v", err)
	}
	server2, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor:       exec2,
			Authorize:      func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
			DistributedTxn: coord2,
			SequenceStore:  seqStore2,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend 2: %v", err)
	}
	defer server2.Close()
	c2 := openSQLDiagnosticWireSession(t, server2)
	afterRestart := wireRows(t, c2.query(t, `INSERT INTO items (name) VALUES ('after-restart') RETURNING id, name`))
	if len(afterRestart) != 1 || afterRestart[0][0] != "7" || afterRestart[0][1] != `"after-restart"` {
		t.Fatalf("INSERT after restart RETURNING = %v, want [[7 \"after-restart\"]]", afterRestart)
	}

	// 5. Dropping the sequence causes INSERT to fail with 42P01 (never fabricates an ID).
	wireRequireOK(t, c2.query(t, `DROP SEQUENCE item_seq`), 'I')
	requireWireSQLState(t, "INSERT with dropped DEFAULT sequence", c2.query(t, `INSERT INTO items (name) VALUES ('missing')`), "42P01")
}

func TestClusterSequencesPGCatalogAndInformationSchema(t *testing.T) {
	seqPath := filepath.Join(t.TempDir(), "catalog.sequences")
	store1, err := NewFileSequenceStore(seqPath)
	if err != nil {
		t.Fatalf("NewFileSequenceStore 1: %v", err)
	}
	server1, _ := newClusterSequenceTestServer(t, store1, nil)
	c1 := openSQLDiagnosticWireSession(t, server1)

	// Empty state returns 0 rows cleanly on both pg_sequences and information_schema.sequences.
	if rows := wireRows(t, c1.query(t, `SELECT sequencename FROM pg_catalog.pg_sequences`)); len(rows) != 0 {
		t.Fatalf("empty pg_sequences = %v, want 0 rows", rows)
	}
	if rows := wireRows(t, c1.query(t, `SELECT sequence_name FROM information_schema.sequences`)); len(rows) != 0 {
		t.Fatalf("empty information_schema.sequences = %v, want 0 rows", rows)
	}

	wireRequireOK(t, c1.query(t, `CREATE SEQUENCE order_num_seq START WITH 100 INCREMENT BY 5 MINVALUE 10 MAXVALUE 500 CACHE 4 CYCLE`), 'I')

	// pg_catalog.pg_sequences metadata before nextval (last_value is NULL).
	pgRows := wireRows(t, c1.query(t, `
		SELECT schemaname, sequencename, sequenceowner, data_type, start_value, min_value, max_value, increment_by, cycle, cache_size, last_value
		FROM pg_catalog.pg_sequences
		WHERE sequencename = 'order_num_seq'
	`))
	wantPG := []string{"public", "order_num_seq", "vibedb", "bigint", "100", "10", "500", "5", "true", "4", "<NULL>"}
	if len(pgRows) != 1 || !slices.Equal(pgRows[0], wantPG) {
		t.Fatalf("pg_sequences before nextval = %v, want [%v]", pgRows, wantPG)
	}

	// information_schema.sequences metadata.
	infoRows := wireRows(t, c1.query(t, `
		SELECT sequence_catalog, sequence_schema, sequence_name, data_type, numeric_precision, numeric_precision_radix, numeric_scale, start_value, minimum_value, maximum_value, increment, cycle_option
		FROM information_schema.sequences
		WHERE sequence_schema = 'public' AND sequence_name = 'order_num_seq'
	`))
	wantInfo := []string{"app", "public", "order_num_seq", "bigint", "64", "2", "0", "100", "10", "500", "5", "YES"}
	if len(infoRows) != 1 || !slices.Equal(infoRows[0], wantInfo) {
		t.Fatalf("information_schema.sequences = %v, want [%v]", infoRows, wantInfo)
	}

	// pg_catalog.pg_class lists the sequence with relkind = 'S'.
	classRows := wireRows(t, c1.query(t, `SELECT relname, relkind FROM pg_catalog.pg_class WHERE relkind = 'S'`))
	if len(classRows) != 1 || classRows[0][0] != "order_num_seq" || classRows[0][1] != "S" {
		t.Fatalf("pg_class relkind='S' = %v, want [[order_num_seq S]]", classRows)
	}

	// Advance sequence and verify live last_value in unqualified pg_sequences.
	if rows := wireRows(t, c1.query(t, `SELECT nextval('order_num_seq')`)); len(rows) != 1 || rows[0][0] != "100" {
		t.Fatalf("nextval = %v, want [[100]]", rows)
	}
	lastRows := wireRows(t, c1.query(t, `SELECT last_value FROM pg_sequences WHERE sequencename = 'order_num_seq'`))
	if len(lastRows) != 1 || lastRows[0][0] != "100" {
		t.Fatalf("pg_sequences last_value after nextval = %v, want [[100]]", lastRows)
	}

	// ALTER SEQUENCE RESTART resets last_value to NULL and updates max_value.
	wireRequireOK(t, c1.query(t, `ALTER SEQUENCE order_num_seq MAXVALUE 999 RESTART WITH 200`), 'I')
	afterAlter := wireRows(t, c1.query(t, `SELECT max_value, last_value FROM pg_catalog.pg_sequences WHERE sequencename = 'order_num_seq'`))
	if len(afterAlter) != 1 || afterAlter[0][0] != "999" || afterAlter[0][1] != "<NULL>" {
		t.Fatalf("pg_sequences after ALTER RESTART = %v, want [[999 <NULL>]]", afterAlter)
	}
	_ = server1.Close()

	// After gateway restart, BOTH pg_sequences and information_schema.sequences reflect durable state!
	store2, err := NewFileSequenceStore(seqPath)
	if err != nil {
		t.Fatalf("NewFileSequenceStore 2: %v", err)
	}
	server2, _ := newClusterSequenceTestServer(t, store2, nil)
	c2 := openSQLDiagnosticWireSession(t, server2)

	reloadedPG := wireRows(t, c2.query(t, `SELECT sequencename, max_value FROM pg_catalog.pg_sequences`))
	if len(reloadedPG) != 1 || reloadedPG[0][0] != "order_num_seq" || reloadedPG[0][1] != "999" {
		t.Fatalf("pg_sequences after restart = %v, want [[order_num_seq 999]]", reloadedPG)
	}
	reloadedInfo := wireRows(t, c2.query(t, `SELECT sequence_name, maximum_value FROM information_schema.sequences`))
	if len(reloadedInfo) != 1 || reloadedInfo[0][0] != "order_num_seq" || reloadedInfo[0][1] != "999" {
		t.Fatalf("information_schema.sequences after restart = %v, want [[order_num_seq 999]]", reloadedInfo)
	}

	// DROP SEQUENCE removes it from both catalog views.
	wireRequireOK(t, c2.query(t, `DROP SEQUENCE order_num_seq`), 'I')
	if rows := wireRows(t, c2.query(t, `SELECT sequencename FROM pg_catalog.pg_sequences`)); len(rows) != 0 {
		t.Fatalf("pg_sequences after DROP = %v, want empty", rows)
	}
	if rows := wireRows(t, c2.query(t, `SELECT sequence_name FROM information_schema.sequences`)); len(rows) != 0 {
		t.Fatalf("information_schema.sequences after DROP = %v, want empty", rows)
	}
}

func TestClusterSequencesCapabilityEnforcement(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Node: rafttransport.NodeID{0x22}, Generation: 1}
	backend := &PostgreSQLBackend{
		Executor: executor,
		AuthorizeCapabilities: func(id pgwire.SessionIdentity) (serviceauthz.Authority, serviceauthz.Capability, error) {
			if id.User == "reader" {
				return authority, serviceauthz.CapabilityDataRead, nil
			}
			return authority, serviceauthz.CapabilityDataRead | serviceauthz.CapabilityDataWrite | serviceauthz.CapabilitySchema, nil
		},
	}
	admin, err := backend.NewSession(context.Background(), pgwire.SessionIdentity{User: "admin"})
	if err != nil {
		t.Fatalf("NewSession admin: %v", err)
	}
	defer admin.Close()
	reader, err := backend.NewSession(context.Background(), pgwire.SessionIdentity{User: "reader"})
	if err != nil {
		t.Fatalf("NewSession reader: %v", err)
	}
	defer reader.Close()

	// Admin creates sequence.
	st, err := admin.Prepare(context.Background(), `CREATE SEQUENCE cap_seq`)
	if err != nil {
		t.Fatalf("admin Prepare CREATE SEQUENCE: %v", err)
	}
	if _, err := st.Exec(context.Background(), nil); err != nil {
		t.Fatalf("admin Exec CREATE SEQUENCE: %v", err)
	}
	_ = st.Close()

	// Read-only user cannot CREATE SEQUENCE or advance nextval/setval.
	if _, err := reader.Prepare(context.Background(), `CREATE SEQUENCE ro_seq`); !errors.Is(err, ErrReplicatedUnauthorized) {
		t.Fatalf("reader CREATE SEQUENCE err = %v, want ErrReplicatedUnauthorized", err)
	}
	nvStmt, err := reader.Prepare(context.Background(), `SELECT nextval('cap_seq')`)
	if err != nil {
		t.Fatalf("reader Prepare nextval: %v", err)
	}
	var rows pgwire.BackendRows
	if err := nvStmt.QueryInto(context.Background(), nil, &rows); !errors.Is(err, ErrReplicatedUnauthorized) {
		t.Fatalf("reader nextval err = %v, want ErrReplicatedUnauthorized", err)
	}
	_ = nvStmt.Close()
}

func installFsyncDirInjector(t *testing.T, targetDir string) (setErr func(error), calls *atomic.Int64) {
	t.Helper()
	prev := fsyncDirHook
	var injected atomic.Pointer[error]
	var count atomic.Int64
	cleanTarget := filepath.Clean(targetDir)
	fsyncDirHook = func(dir string) error {
		if filepath.Clean(dir) == cleanTarget {
			count.Add(1)
			if p := injected.Load(); p != nil {
				return *p
			}
		}
		return prev(dir)
	}
	t.Cleanup(func() {
		fsyncDirHook = prev
	})
	return func(err error) {
		if err == nil {
			injected.Store(nil)
			return
		}
		cp := err
		injected.Store(&cp)
	}, &count
}

func assertNoLeftoverTempFiles(t *testing.T, dir, prefix string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%q): %v", dir, err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), prefix) && strings.HasSuffix(entry.Name(), ".tmp") {
			t.Fatalf("orphaned temp file left behind in %q: %s", dir, entry.Name())
		}
	}
}

func assertStoreFileMode0600(t *testing.T, path string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		return
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat(%q): %v", path, err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("file %q permissions = %#o, want 0600", path, perm)
	}
}

func TestFileSequenceStoreFsyncDirFailurePoisonAndRecovery(t *testing.T) {
	dir := t.TempDir()
	seqPath := filepath.Join(dir, "fault.sequences")
	setFsyncErr, syncCalls := installFsyncDirInjector(t, dir)

	store, err := NewFileSequenceStore(seqPath)
	if err != nil {
		t.Fatalf("NewFileSequenceStore: %v", err)
	}
	mgr := newClusterSequenceManager(store)

	// Create two sequences: one uncached (CACHE 1) and one cached (CACHE 5).
	if err := mgr.CreateSequence(context.Background(), &sqlast.CreateSequenceStmt{
		Name: "seq_exact",
		Options: sqlast.SequenceOptions{
			HasStart: true, Start: 1,
			HasCache: true, Cache: 1,
		},
	}, nil); err != nil {
		t.Fatalf("CreateSequence seq_exact: %v", err)
	}
	if err := mgr.CreateSequence(context.Background(), &sqlast.CreateSequenceStmt{
		Name: "seq_cached",
		Options: sqlast.SequenceOptions{
			HasStart: true, Start: 100,
			HasCache: true, Cache: 5,
		},
	}, nil); err != nil {
		t.Fatalf("CreateSequence seq_cached: %v", err)
	}
	assertStoreFileMode0600(t, seqPath)
	assertNoLeftoverTempFiles(t, dir, ".sequences-")
	if syncCalls.Load() < 2 {
		t.Fatalf("fsyncDirHook calls = %d, want >= 2", syncCalls.Load())
	}

	// Advance both sequences durably before injecting fault.
	for want := int64(1); want <= 2; want++ {
		got, nErr := mgr.NextVal("seq_exact")
		if nErr != nil || got != want {
			t.Fatalf("pre-fault NextVal(seq_exact) = (%d, %v), want (%d, nil)", got, nErr, want)
		}
	}
	// seq_cached allocates durable block [100..104] and holds blockRemaining=4 in memory.
	if got, nErr := mgr.NextVal("seq_cached"); nErr != nil || got != 100 {
		t.Fatalf("pre-fault NextVal(seq_cached) = (%d, %v), want (100, nil)", got, nErr)
	}

	store.mu.Lock()
	verBefore := store.version
	store.mu.Unlock()

	// Inject EIO on parent directory fsync after os.Rename.
	errEIO := errors.New("injected EIO on sequence dir fsync")
	setFsyncErr(errEIO)

	if _, err := mgr.NextVal("seq_exact"); !errors.Is(err, durable.ErrCommitOutcomeUnknown) || !errors.Is(err, errEIO) {
		t.Fatalf("NextVal(seq_exact) on fsyncDir EIO = %v, want ErrCommitOutcomeUnknown wrapping EIO", err)
	}

	// Version MUST NOT have been silently advanced to verBefore+1.
	store.mu.Lock()
	verAfterFail := store.version
	poisoned := store.durableErr
	store.mu.Unlock()
	if verAfterFail != verBefore {
		t.Fatalf("store.version after fsyncDir failure = %d, want unchanged %d", verAfterFail, verBefore)
	}
	if !errors.Is(poisoned, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("store.durableErr = %v, want ErrCommitOutcomeUnknown", poisoned)
	}

	// Reload while directory sync is STILL failing MUST keep the store poisoned and fail closed.
	errENOSPC := errors.New("injected ENOSPC on sequence dir fsync")
	setFsyncErr(errENOSPC)
	if err := mgr.Reload(context.Background()); !errors.Is(err, durable.ErrCommitOutcomeUnknown) || !errors.Is(err, errENOSPC) {
		t.Fatalf("Reload while fsyncDir still fails = %v, want ErrCommitOutcomeUnknown wrapping ENOSPC", err)
	}

	// Even after fsyncDir becomes healthy again, ALL operations MUST fail closed until explicit Reload!
	setFsyncErr(nil)
	if _, err := mgr.NextVal("seq_exact"); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("subsequent NextVal(seq_exact) before reload = %v, want ErrCommitOutcomeUnknown", err)
	}
	if _, err := mgr.NextVal("seq_cached"); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("subsequent cached NextVal(seq_cached) before reload = %v, want ErrCommitOutcomeUnknown", err)
	}
	if _, err := mgr.SetVal("seq_exact", 50, true); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("SetVal before reload = %v, want ErrCommitOutcomeUnknown", err)
	}
	if err := mgr.CreateSequence(context.Background(), &sqlast.CreateSequenceStmt{Name: "seq_blocked"}, nil); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("CreateSequence before reload = %v, want ErrCommitOutcomeUnknown", err)
	}
	if err := mgr.AlterSequence(context.Background(), &sqlast.AlterSequenceStmt{Name: "seq_exact", Options: sqlast.SequenceOptions{HasCache: true, Cache: 2}}); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("AlterSequence before reload = %v, want ErrCommitOutcomeUnknown", err)
	}
	if err := mgr.DropSequence(context.Background(), &sqlast.DropSequenceStmt{Name: "seq_exact"}); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("DropSequence before reload = %v, want ErrCommitOutcomeUnknown", err)
	}
	if _, err := mgr.ListSequences(); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("ListSequences before reload = %v, want ErrCommitOutcomeUnknown", err)
	}
	if err := store.Save(context.Background(), nil); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("FileSequenceStore.Save before reload = %v, want ErrCommitOutcomeUnknown", err)
	}
	if _, err := store.CompareAndSave(context.Background(), verBefore, nil); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("FileSequenceStore.CompareAndSave(verBefore) before reload = %v, want ErrCommitOutcomeUnknown", err)
	}
	if _, err := store.CompareAndSave(context.Background(), verBefore+1, nil); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("FileSequenceStore.CompareAndSave(verBefore+1) before reload = %v, want ErrCommitOutcomeUnknown", err)
	}

	// Recovery path 1: directory sync now succeeds and Reload reconciles against on-disk state.
	// The renamed frame (version verBefore+1, seq_exact HWM=3, seq_cached HWM=104) is now synced on disk.
	if err := mgr.Reload(context.Background()); err != nil {
		t.Fatalf("Reload after fsyncDir recovery: %v", err)
	}
	store.mu.Lock()
	verReloaded := store.version
	store.mu.Unlock()
	if verReloaded != verBefore+1 {
		t.Fatalf("reloaded store.version = %d, want %d", verReloaded, verBefore+1)
	}
	// NextVal resumes strictly after on-disk HWM (zero duplicate IDs!).
	if got, err := mgr.NextVal("seq_exact"); err != nil || got != 4 {
		t.Fatalf("post-reload NextVal(seq_exact) = (%d, %v), want (4, nil)", got, err)
	}
	if got, err := mgr.NextVal("seq_cached"); err != nil || got != 105 {
		t.Fatalf("post-reload NextVal(seq_cached) = (%d, %v), want (105, nil)", got, err)
	}

	// Recovery path 2: SetVal post-rename fsyncDir failure on a cached sequence MUST NOT allow
	// fast-path NextVal to hand out cached IDs while disk may have rolled back or advanced.
	// Simulate power loss reverting the directory entry to the prior durable snapshot.
	if err := mgr.CreateSequence(context.Background(), &sqlast.CreateSequenceStmt{
		Name: "seq_powerloss",
		Options: sqlast.SequenceOptions{
			HasStart: true, Start: 1,
			HasCache: true, Cache: 5,
		},
	}, nil); err != nil {
		t.Fatalf("CreateSequence seq_powerloss: %v", err)
	}
	if got, err := mgr.NextVal("seq_powerloss"); err != nil || got != 1 {
		t.Fatalf("pre-crash NextVal(seq_powerloss) = (%d, %v), want (1, nil)", got, err)
	}
	priorDurableBytes, err := os.ReadFile(seqPath)
	if err != nil {
		t.Fatalf("ReadFile durable snapshot: %v", err)
	}

	setFsyncErr(errENOSPC)
	if _, err := mgr.SetVal("seq_powerloss", 1, false); !errors.Is(err, durable.ErrCommitOutcomeUnknown) || !errors.Is(err, errENOSPC) {
		t.Fatalf("SetVal on fsyncDir ENOSPC = %v, want ErrCommitOutcomeUnknown wrapping ENOSPC", err)
	}
	// Cached blockRemaining=4 MUST fail closed!
	if _, err := mgr.NextVal("seq_powerloss"); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("cached NextVal after poisoned SetVal = %v, want ErrCommitOutcomeUnknown", err)
	}

	// Simulate power loss reverting the un-fsynced rename to priorDurableBytes and restarting gateway.
	setFsyncErr(nil)
	if err := os.WriteFile(seqPath, priorDurableBytes, 0o600); err != nil {
		t.Fatalf("simulate power-loss revert: %v", err)
	}
	restartedStore, err := NewFileSequenceStore(seqPath)
	if err != nil {
		t.Fatalf("NewFileSequenceStore restart: %v", err)
	}
	restartedMgr := newClusterSequenceManager(restartedStore)
	if got, err := restartedMgr.NextVal("seq_powerloss"); err != nil || got != 6 {
		t.Fatalf("post-powerloss NextVal(seq_powerloss) = (%d, %v), want (6, nil) with zero duplicates", got, err)
	}

	// Pre-rename failure (e.g. target replaced by directory so os.Rename fails) MUST clean up
	// temporary files and MUST NOT poison the store with ErrCommitOutcomeUnknown.
	blockedDir := t.TempDir()
	blockedPath := filepath.Join(blockedDir, "blocked.sequences")
	blockedStore, err := NewFileSequenceStore(blockedPath)
	if err != nil {
		t.Fatalf("NewFileSequenceStore blocked: %v", err)
	}
	if err := os.Mkdir(blockedPath, 0o700); err != nil {
		t.Fatalf("Mkdir blocking target: %v", err)
	}
	saveErr := blockedStore.Save(context.Background(), nil)
	if saveErr == nil {
		t.Fatal("expected pre-rename error when target path is a directory")
	}
	if errors.Is(saveErr, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("pre-rename error should not be ErrCommitOutcomeUnknown: %v", saveErr)
	}
	assertNoLeftoverTempFiles(t, blockedDir, ".sequences-")
	if err := os.Remove(blockedPath); err != nil {
		t.Fatalf("remove blocking dir: %v", err)
	}
	if err := blockedStore.Save(context.Background(), nil); err != nil {
		t.Fatalf("store should remain healthy after pre-rename failure: %v", err)
	}
	assertStoreFileMode0600(t, blockedPath)
	assertNoLeftoverTempFiles(t, blockedDir, ".sequences-")
}

func TestFileSequenceStoreFsyncDirFaultConcurrentRace(t *testing.T) {
	dir := t.TempDir()
	seqPath := filepath.Join(dir, "race.sequences")
	setFsyncErr, _ := installFsyncDirInjector(t, dir)

	store, err := NewFileSequenceStore(seqPath)
	if err != nil {
		t.Fatalf("NewFileSequenceStore: %v", err)
	}
	mgr := newClusterSequenceManager(store)
	if err := mgr.CreateSequence(context.Background(), &sqlast.CreateSequenceStmt{
		Name: "race_seq",
		Options: sqlast.SequenceOptions{
			HasStart: true, Start: 1,
			HasCache: true, Cache: 1,
		},
	}, nil); err != nil {
		t.Fatalf("CreateSequence: %v", err)
	}

	errEIO := errors.New("concurrent injected EIO")
	const workers = 6
	const iters = 20

	var (
		mu   sync.Mutex
		seen = make(map[int64]struct{})
		wg   sync.WaitGroup
	)
	errCh := make(chan error, workers*iters+4)

	// Trigger fault midway through concurrent allocations.
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(2 * time.Millisecond)
		setFsyncErr(errEIO)
	}()

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range iters {
				v, nErr := mgr.NextVal("race_seq")
				if nErr != nil {
					if !errors.Is(nErr, durable.ErrCommitOutcomeUnknown) {
						errCh <- fmt.Errorf("unexpected non-unknown error: %w", nErr)
						return
					}
					continue
				}
				mu.Lock()
				if _, dup := seen[v]; dup {
					mu.Unlock()
					errCh <- fmt.Errorf("duplicate sequence value issued: %d", v)
					return
				}
				seen[v] = struct{}{}
				mu.Unlock()
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for range iters {
			if _, lErr := mgr.ListSequences(); lErr != nil && !errors.Is(lErr, durable.ErrCommitOutcomeUnknown) {
				errCh <- fmt.Errorf("unexpected ListSequences error: %w", lErr)
				return
			}
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Ensure poison is triggered even if all workers finished before the timer fired.
	setFsyncErr(errEIO)
	if _, err := mgr.NextVal("race_seq"); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("expected ErrCommitOutcomeUnknown under EIO, got %v", err)
	}

	// Recover via Reload and confirm subsequent IDs never duplicate any pre-fault ID.
	setFsyncErr(nil)
	if err := mgr.Reload(context.Background()); err != nil {
		t.Fatalf("Reload after concurrent fault: %v", err)
	}
	for range 10 {
		v, nErr := mgr.NextVal("race_seq")
		if nErr != nil {
			t.Fatalf("post-reload NextVal: %v", nErr)
		}
		if _, dup := seen[v]; dup {
			t.Fatalf("post-reload issued duplicate sequence value %d", v)
		}
		seen[v] = struct{}{}
	}
	assertNoLeftoverTempFiles(t, dir, ".sequences-")
}
