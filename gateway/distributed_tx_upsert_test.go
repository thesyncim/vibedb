package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// newUpsertHarness serves the tables of internal/stmt/testdata over two
// shards each, with their unique columns in global indexes.
func newUpsertHarness(tb testing.TB) (*Executor, *distributedtxn.InteractiveCoordinator, *countingParticipants) {
	tb.Helper()
	type spec = struct{ name, ddl string }
	exec, snap := buildFKTestSnapshot(tb, []struct {
		name string
		ddl  string
	}{
		spec{"t", `CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, v TEXT DEFAULT 'dflt')`},
		spec{"u", `CREATE TABLE u (id INTEGER PRIMARY KEY, v INTEGER)`},
		spec{"g", `CREATE TABLE g (id INTEGER PRIMARY KEY, a INTEGER NOT NULL, c INTEGER GENERATED ALWAYS AS (a*2) STORED, CHECK (a<100))`},
		spec{"par", `CREATE TABLE par (id INTEGER PRIMARY KEY, k INTEGER)`},
		spec{"chi", `CREATE TABLE chi (id INTEGER PRIMARY KEY, p INTEGER REFERENCES par (id) ON UPDATE CASCADE)`},
		spec{"t_a", `CREATE TABLE t_a (id INTEGER PRIMARY KEY)`},
		spec{"par_k", `CREATE TABLE par_k (id INTEGER PRIMARY KEY)`},
	}, false)
	next := withUniqueIndexes(tb, snap, uniqueIndex{"t", "/a", "t_a"}, uniqueIndex{"par", "/k", "par_k"})
	parts := &countingParticipants{ShardParticipantAdapter: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore())}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(),
		Participants: parts, Isolation: distributedtxn.IsolationSerializable,
	})
	if err != nil {
		tb.Fatal(err)
	}
	return NewExecutor(exec.client, NewCatalogHolder(next), Options{}), coord, parts
}

// uniqueIndex is a UNIQUE column and the table that holds its index.
type uniqueIndex struct{ table, column, relation string }

// withUniqueIndexes backs UNIQUE columns with global indexes, as CREATE TABLE
// does on a cluster.
func withUniqueIndexes(tb testing.TB, snap *Snapshot, unique ...uniqueIndex) *Snapshot {
	tb.Helper()
	config := snap.config
	config.Placements = slices.Clone(config.Placements)
	profiles := slices.Clone(snap.replicatedTableProfiles())
	decls := slices.Clone(snap.ReplicatedTableDeclarations())
	var indexes []IndexDescriptor
	for i, ix := range unique {
		indexes = append(indexes, IndexDescriptor{
			IndexID: uint64(i + 1), Incarnation: 1, Table: ix.table, Name: ix.relation + "_key", Relation: ix.relation,
			Paths: []string{ix.column}, LocatorPaths: []string{"/id"}, PrimaryPaths: []string{"/id"},
			Flags: IndexGlobal | IndexUnique | IndexOrdered, Lifecycle: IndexReady,
		})
		for j := range config.Placements {
			if config.Placements[j].Table == ix.relation {
				config.Placements[j].Columns = []string{ix.column}
			}
		}
		for j := range profiles {
			if profiles[j].Table == ix.relation {
				profiles[j].PrimaryKeys = []string{ix.column}
			}
		}
		decls = slices.DeleteFunc(decls, func(d ReplicatedTableDeclaration) bool { return d.Table == ix.relation })
	}
	next, err := NewSnapshotWithReplicatedTableMetadata(config, snap.endpoints, snap.Generation()+1,
		indexes, nil, snap.replicatedDescriptors(), profiles, decls)
	if err != nil {
		tb.Fatal(err)
	}
	return next
}

// clusterUpsertGaps are the cases the cluster refuses today, with what it
// lacks or the code it answers with instead.
var clusterUpsertGaps = map[string]string{
	"set_default_subquery":          "scalar subqueries in SET",
	"subquery_sees_statement_start": "scalar subqueries in SET",
	"set_row":                       "SET (a, b) = ...",
	"on_constraint_pk":              "ON CONSTRAINT",
	"on_constraint_a":               "ON CONSTRAINT",
	"on_constraint_a_pk_violated":   "ON CONSTRAINT",
	"on_constraint_unknown":         "ON CONSTRAINT",
	"update_no_target":              "refusing DO UPDATE without a target",
}

// TestClusterUpsertMatchesPostgres runs the recorded cases in an interactive
// transaction over in-memory shards.
func TestClusterUpsertMatchesPostgres(t *testing.T) {
	raw, err := os.ReadFile("../internal/stmt/testdata/upsert_pg16.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name, Stmt, Table, Code string
		Setup, Rows, After      []string
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	ran := 0
	for _, c := range cases {
		if !slices.Contains([]string{"t", "u", "g", "par", "chi"}, c.Table) {
			continue // expression and partial indexes, sequences, PL/pgSQL
		}
		ran++
		t.Run(c.Name, func(t *testing.T) {
			if gap := clusterUpsertGaps[c.Name]; gap != "" {
				t.Skip("needs " + gap)
			}
			exec, coord, _ := newUpsertHarness(t)
			authority := serviceauthz.Authority{Generation: 1}
			authority.Node[0] = 2
			server, err := pgwire.NewServerWithBackend(&PostgreSQLBackend{
				Executor:       exec,
				Authorize:      func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
				DistributedTxn: coord,
			}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = server.Close() })
			client := openSQLDiagnosticWireSession(t, server)
			// This catalog has no column types, so text arrives as JSON.
			text := func(got map[byte][][]byte) (rows []string) {
				for _, row := range wireRows(t, got) {
					line := strings.ReplaceAll(strings.Join(row, "|"), "<NULL>", "NULL")
					rows = append(rows, strings.ReplaceAll(line, `"`, ""))
				}
				return rows
			}
			wireRequireOK(t, client.query(t, "BEGIN"), 'T')
			for _, q := range c.Setup {
				if !strings.HasPrefix(q, "create ") {
					wireRequireOK(t, client.query(t, q), 'T')
				}
			}
			wireRequireOK(t, client.query(t, "COMMIT"), 'I')
			wireRequireOK(t, client.query(t, "BEGIN"), 'T')
			stmt := c.Stmt
			if rest, ok := strings.CutPrefix(stmt, "begin; "); ok {
				first, second, _ := strings.Cut(strings.TrimSuffix(rest, "; commit"), "; ")
				wireRequireOK(t, client.query(t, first), 'T')
				stmt = second
			}
			got := client.query(t, stmt)
			code := ""
			if len(got['E']) != 0 {
				code = wireErrorSQLState(t, got)
			}
			if code != c.Code {
				t.Errorf("SQLSTATE %q, PostgreSQL %q: %q", code, c.Code, got['E'])
			}
			if code == "" {
				if rows := text(got); !slices.Equal(rows, c.Rows) {
					t.Errorf("returned %q, PostgreSQL %q", rows, c.Rows)
				}
				wireRequireOK(t, client.query(t, "COMMIT"), 'I')
			} else {
				wireRequireOK(t, client.query(t, "ROLLBACK"), 'I')
			}
			wireRequireOK(t, client.query(t, "BEGIN"), 'T')
			if after := text(client.query(t, "SELECT * FROM "+c.Table+" ORDER BY id")); !slices.Equal(after, c.After) {
				t.Errorf("table holds %q, PostgreSQL %q", after, c.After)
			}
			wireRequireOK(t, client.query(t, "ROLLBACK"), 'I')
		})
	}
	if ran < 40 {
		t.Fatalf("only %d cases ran", ran)
	}
}

// TestInteractiveUpsertCosts bounds the round trips of an upsert. A batch of
// rows takes one parallel round trip per lookup, whatever its size, and one
// more for the entries of unique indexes it did not look up.
func TestInteractiveUpsertCosts(t *testing.T) {
	exec, coord, parts := newUpsertHarness(t)
	ctx := context.Background()
	session := func(ws *DistributedTxWorkspace) *DistributedTxSession {
		s, err := exec.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, ws)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	run := func(s *DistributedTxSession, text string) int64 {
		t.Helper()
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if err := parser.ParseStatement(&parsed, text); err != nil {
			t.Fatal(err)
		}
		res, err := s.ExecParsed(ctx, &parsed, text, nil)
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		return res.RowsAffected
	}
	values := func(table string, from, n int) string {
		var b strings.Builder
		b.WriteString("INSERT INTO " + table + " VALUES ")
		for i := from; i < from+n; i++ {
			if i > from {
				b.WriteByte(',')
			}
			if strings.HasPrefix(table, "t") {
				fmt.Fprintf(&b, "(%d,%d,1)", i, 10000+i)
			} else {
				fmt.Fprintf(&b, "(%d,1)", i)
			}
		}
		return b.String()
	}
	var ws DistributedTxWorkspace
	s := session(&ws)
	run(s, values("u (id,v)", 0, 200))
	run(s, values("t (id,a,b)", 0, 200))
	if _, err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name, table, conflict string
		from                  int
		one, hundred          int64 // reads for 1 and 100 rows
	}{
		{"new rows", "u (id,v)", " ON CONFLICT (id) DO UPDATE SET v=excluded.v", 1000, 1, 2},
		{"old rows", "u (id,v)", " ON CONFLICT (id) DO UPDATE SET v=excluded.v", 0, 1, 2},
		{"old rows, nothing", "u (id,v)", " ON CONFLICT DO NOTHING", 0, 1, 2},
		{"new rows, primary key", "t (id,a,b)", " ON CONFLICT (id) DO NOTHING", 1000, 2, 4},
		{"plain insert", "t (id,a,b)", "", 1000, 2, 4},
		{"new rows, no target", "t (id,a,b)", " ON CONFLICT DO NOTHING", 1000, 2, 4},
		{"new rows, unique", "t (id,a,b)", " ON CONFLICT (a) DO UPDATE SET b=2", 1000, 2, 4},
		{"old rows, unique", "t (id,a,b)", " ON CONFLICT (a) DO UPDATE SET b=2", 0, 2, 4},
	} {
		for _, n := range []int{1, 100} {
			s := session(&ws)
			parts.reset()
			run(s, values(c.table, c.from, n)+c.conflict)
			got, want := parts.points.Load()+parts.batches.Load(), c.one
			if n > 1 {
				want = c.hundred
			}
			t.Logf("%s, %d: %d reads", c.name, n, got)
			if got > want {
				t.Errorf("%s: %d rows take %d reads, want at most %d", c.name, n, got, want)
			}
			if err := s.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// The rows RETURNING hands over stay as they are when later statements reuse
// the working memory.
func TestReturnedInsertRowsOutliveTheStatement(t *testing.T) {
	exec, coord, _ := newUpsertHarness(t)
	ctx := t.Context()
	var ws DistributedTxWorkspace
	s, err := exec.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, &ws)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Rollback(ctx)
	for i, conflict := range []string{"", " ON CONFLICT DO NOTHING", " ON CONFLICT (id) DO UPDATE SET v=excluded.v"} {
		from := 100 * (i + 1)
		_, docs, err := s.ExecSQLWithReturning(ctx, fmt.Sprintf("INSERT INTO u (id,v) VALUES (%d,1),(%d,2)%s RETURNING *", from, from+1, conflict), nil)
		if err != nil || len(docs) != 2 {
			t.Fatalf("%q returned %q, %v", conflict, docs, err)
		}
		want := fmt.Sprintf("%s", docs)
		for j := range 4 {
			if _, err := s.ExecSQL(ctx, fmt.Sprintf("INSERT INTO u (id,v) VALUES (%d,777),(%d,777)%s", 9000+10*from+2*j, 9001+10*from+2*j, conflict), nil); err != nil {
				t.Fatal(err)
			}
		}
		if got := fmt.Sprintf("%s", docs); got != want {
			t.Errorf("%q: returned rows became %s, were %s", conflict, got, want)
		}
	}
}

// TestLiveRF3UpsertRace has two gateways upsert the same rows on live shards.
// Every upsert that commits adds one, so a lost update or a second row for a
// key shows in the sums.
func TestLiveRF3UpsertRace(t *testing.T) {
	h := newLiveRF3ParityHarness(t)
	_, _, _, _, _, other := h.openGateway(t)
	left, right := h.leftIDs[0], h.rightIDs[0]
	upsert := fmt.Sprintf("INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'n', 1), (%d, '%s', 'n', 1) "+
		"ON CONFLICT (id) DO UPDATE SET score = users.score + 1", left, h.leftEmails[0], right, h.rightEmails[0])
	clients := []sqlDiagnosticWireSession{
		openSQLDiagnosticWireSession(t, h.server), openSQLDiagnosticWireSession(t, other),
	}
	const each = 15
	var committed, retried atomic.Int64
	var wg sync.WaitGroup
	for _, client := range clients {
		wg.Go(func() {
			for done, tries := 0, 0; done < each && tries < 2000; tries++ {
				failed := client.query(t, "BEGIN")
				if len(failed['E']) == 0 {
					if failed = client.query(t, upsert); len(failed['E']) == 0 {
						failed = client.query(t, "COMMIT")
					} else {
						client.query(t, "ROLLBACK")
					}
				}
				if len(failed['E']) == 0 {
					done++
					committed.Add(1)
					continue
				}
				// Two first inserts of one key may also meet as a duplicate.
				if state := wireErrorSQLState(t, failed); state != "40001" && state != "23505" {
					t.Errorf("SQLSTATE %s: %q", state, failed['E'])
					return
				}
				retried.Add(1)
				time.Sleep(time.Duration(tries%7) * time.Millisecond)
			}
		})
	}
	wg.Wait()
	t.Logf("%d committed, %d retried", committed.Load(), retried.Load())
	if committed.Load() != int64(each*len(clients)) {
		t.Fatalf("%d upserts committed, want %d", committed.Load(), each*len(clients))
	}
	_, _, _, _, _, fresh := h.openGateway(t)
	client := openSQLDiagnosticWireSession(t, fresh)
	read := func() string {
		t.Helper()
		wireRequireOK(t, client.query(t, "BEGIN"), 'T')
		rows := wireRows(t, client.query(t, "SELECT id, score FROM users ORDER BY id"))
		wireRequireOK(t, client.query(t, "ROLLBACK"), 'I')
		return fmt.Sprint(rows)
	}
	sums := [][2]int{{left, each * len(clients)}, {right, each * len(clients)}}
	slices.SortFunc(sums, func(a, b [2]int) int { return a[0] - b[0] })
	if got, want := read(), fmt.Sprint(sums); got != want {
		t.Fatalf("rows %s, want %s", got, want)
	}

	// A DO UPDATE that moves its row to the other shard, as a statement of its
	// own, and INSERT ... SELECT over the rows it leaves.
	wireRequireOK(t, client.query(t, fmt.Sprintf(
		"INSERT INTO users (id, score) VALUES (%d, 0) ON CONFLICT (id) DO UPDATE SET id = %d, score = 7", left, h.rightIDs[1])), 'I')
	wireRequireOK(t, client.query(t, fmt.Sprintf(
		"INSERT INTO users (id, score) SELECT id, 1 FROM users WHERE id = %d ON CONFLICT (id) DO UPDATE SET score = users.score + EXCLUDED.score", h.rightIDs[1])), 'I')
	sums = [][2]int{{right, each * len(clients)}, {h.rightIDs[1], 8}}
	slices.SortFunc(sums, func(a, b [2]int) int { return a[0] - b[0] })
	if got, want := read(), fmt.Sprint(sums); got != want {
		t.Fatalf("rows after the move %s, want %s", got, want)
	}
}
