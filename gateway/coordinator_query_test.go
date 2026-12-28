package gateway

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/shardservice/shardtest"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

func TestCoordinatorQueryMatchesGlobalSQLSemantics(t *testing.T) {
	client, _ := newTwoShardCluster(t, 3)
	executor := NewExecutor(client, NewCatalogHolder(twoShardSnapshot(t, 1, 3)), Options{})
	for _, tc := range []struct {
		sql  string
		want []string
	}{
		{`SELECT COALESCE(SUM(n), 0) FROM messages`, []string{"10"}},
		{`SELECT COUNT(*), SUM(n), AVG(n) FROM messages WHERE COALESCE(n,0)>1`, []string{"3|9|3.0000000000000000"}},
		{`SELECT n, COUNT(*) FROM messages WHERE n IS DISTINCT FROM NULL GROUP BY n ORDER BY -SUM(n) LIMIT 2`, []string{"4|1", "3|1"}},
		{`SELECT COUNT(*), COALESCE(SUM(n),0) FROM messages WHERE COALESCE(n,0)>100`, []string{"0|0"}},
		{`WITH c AS (SELECT n FROM messages) SELECT SUM(n) FROM c WHERE COALESCE(n,0)>2`, []string{"7"}},
		{`SELECT n, COUNT(*), ROW_NUMBER() OVER (ORDER BY n) AS rn FROM messages WHERE COALESCE(n,0)>2 GROUP BY n ORDER BY n`, []string{"3|1|1", "4|1|2"}},
		{`SELECT SUM(c.n) FROM messages AS a JOIN messages AS b ON a.n=b.n JOIN messages AS c ON b.n=c.n WHERE COALESCE(c.n,0)>2`, []string{"7"}},
		{`SELECT GREATEST(SUM(n), 5), LEAST(MAX(n), 3), NULLIF(COUNT(*), 0) FROM messages`, []string{"10|3|4"}},
		{`SELECT n FROM messages WHERE n=1 OR COALESCE(n,0)=4 ORDER BY n`, []string{"1", "4"}},
		{`SELECT d.n FROM (SELECT n, CASE WHEN n>2 THEN TRUE ELSE FALSE END AS visible FROM messages) AS d WHERE d.visible ORDER BY d.n`, []string{"3", "4"}},
		{`SELECT n FROM messages ORDER BY GREATEST(n,0) DESC LIMIT 2`, []string{"4", "3"}},
		{`SELECT n FROM messages WHERE n IS DISTINCT FROM NULL ORDER BY -n LIMIT 2`, []string{"4", "3"}},
		{`SELECT n FROM messages WHERE COALESCE(n,0) IS NOT DISTINCT FROM 4`, []string{"4"}},
		{`SELECT n FROM messages ORDER BY -n LIMIT 2 OFFSET 1`, []string{"3", "2"}},
		{`SELECT n FROM messages GROUP BY n ORDER BY COALESCE(SUM(n),0) DESC LIMIT 2`, []string{"4", "3"}},
		{`SELECT a.n FROM messages AS a JOIN messages AS b ON a.n=b.n ORDER BY -b.n LIMIT 2`, []string{"4", "3"}},
		{`SELECT n, ROW_NUMBER() OVER (ORDER BY n) AS rn FROM messages ORDER BY -n LIMIT 2`, []string{"4|4", "3|3"}},
		{`SELECT AVG(n) FROM messages`, []string{"2.5000000000000000"}},
		{`SELECT d.*,COALESCE(d.n,0) AS score FROM (SELECT n FROM messages) d ORDER BY score DESC LIMIT 2`, []string{"4|4", "3|3"}},
		{`SELECT n FROM messages ORDER BY n DESC LIMIT 2 OFFSET 1`, []string{"3", "2"}},
		{`SELECT DISTINCT n FROM messages ORDER BY n`, []string{"1", "2", "3", "4"}},
		{`SELECT COUNT(*) FROM messages HAVING COUNT(*) > 3`, []string{"4"}},
		{`SELECT COALESCE(SUM(n),0) FROM messages HAVING COUNT(*)>3`, []string{"10"}},
		{`SELECT n FROM messages GROUP BY n HAVING SUM(n)>2 ORDER BY n`, []string{"3", "4"}},
		{`SELECT n FROM messages GROUP BY n HAVING n=1 OR COALESCE(SUM(n),0)>3 ORDER BY n`, []string{"1", "4"}},
		{`SELECT 1 FROM messages WHERE n>100 HAVING COUNT(*)=0`, []string{"1"}},
		{`WITH c AS (SELECT n FROM messages) SELECT SUM(n) FROM c`, []string{"10"}},
		{`SELECT SUM(d.n) FROM (SELECT n FROM messages) AS d`, []string{"10"}},
		{`SELECT n FROM messages WHERE n < 3 UNION ALL SELECT n FROM messages WHERE n > 2 ORDER BY 1 DESC`, []string{"4", "3", "2", "1"}},
		{`SELECT n, ROW_NUMBER() OVER (ORDER BY n DESC) AS rn FROM messages ORDER BY rn`, []string{"4|1", "3|2", "2|3", "1|4"}},
		{`SELECT a.n, b.n FROM messages AS a CROSS JOIN messages AS b WHERE a.n = 1 AND b.n = 4`, []string{"1|4"}},
		{`SELECT a.n,d.total FROM messages a LEFT JOIN LATERAL (SELECT SUM(a.n) AS total FROM messages b WHERE b.n=a.n GROUP BY a.n HAVING COUNT(*)>0 AND SUM(b.n)>2) d ON TRUE ORDER BY a.n`, []string{"1|null", "2|null", "3|3", "4|4"}},
		{`SELECT a.n,d.total FROM messages a LEFT JOIN LATERAL (SELECT COUNT(*) AS total FROM messages b WHERE b.n=a.n HAVING SUM(a.n)>2) d ON TRUE ORDER BY a.n`, []string{"1|null", "2|null", "3|1", "4|1"}},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			result, err := executor.Query(context.Background(), Query{SQL: tc.sql, Class: ClassBatch})
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, row := range shardtest.JSONRows(&result.Rows) {
				got = append(got, joinedSQLCells(row))
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
			if result.ShardsFanned != 2 {
				t.Fatalf("read %d shards", result.ShardsFanned)
			}
		})
	}
}

func TestCoordinatorRejectsDeclaredDomainMismatchBeforeSourceIO(t *testing.T) {
	config, endpoints, descriptor, profile := testReplicatedTableInput(t)
	snapshot, err := NewSnapshotWithReplicatedTableMetadata(config, endpoints, 5, nil, nil,
		[]ReplicatedShardDescriptor{descriptor}, []ReplicatedTableProfile{profile},
		[]ReplicatedTableDeclaration{{Table: "messages", CreateTable: `CREATE TABLE messages (id TEXT PRIMARY KEY, score INTEGER)`}})
	if err != nil {
		t.Fatal(err)
	}
	client := NewClient(func(context.Context, string) (net.Conn, error) {
		t.Error("schema analysis opened a shard connection")
		return nil, errors.New("unexpected shard read")
	})
	executor := NewExecutor(client, NewCatalogHolder(snapshot), Options{})
	for _, statement := range []string{
		`WITH c AS (SELECT id FROM messages WHERE id=score) SELECT id FROM c LIMIT 0`,
		`WITH c AS (SELECT id,score FROM messages ORDER BY CASE WHEN id=score THEN 1 ELSE 0 END) SELECT id FROM c LIMIT 0`,
		`SELECT COALESCE(SUM(score),0) FROM messages WHERE id=score`,
		`SELECT COALESCE(SUM(score),0) FROM messages WHERE false AND id=score`,
		`SELECT id FROM messages WHERE id IS DISTINCT FROM score LIMIT 0`,
	} {
		_, err := executor.Query(t.Context(), Query{SQL: statement, Class: ClassBatch})
		var mismatch *sqlast.UndefinedOperatorError
		if !errors.As(err, &mismatch) {
			t.Fatalf("%s: expected schema operator mismatch, got %T %v", statement, err, err)
		}
	}
}
func joinedSQLCells(row []shardservice.Cell) string {
	var out string
	for i, cell := range row {
		if i != 0 {
			out += "|"
		}
		if cell.Null {
			out += "null"
		} else {
			out += string(cell.Bytes)
		}
	}
	return out
}

func TestCoordinatorQueryPrunesNestedShardKeysWithoutCrossingLimit(t *testing.T) {
	client, nodes := newTwoShardCluster(t, 3)
	snapshot := twoShardSnapshot(t, 1, 3)
	executor := NewExecutor(client, NewCatalogHolder(snapshot), Options{})
	mapper := distribution.NewNativeMapperWithBucketBits(1, distribution.DefaultVirtualBucketBits)
	var keys [2]string
	for i := 0; keys[0] == "" || keys[1] == ""; i++ {
		key := fmt.Sprintf("routed-%d", i)
		point, err := mapper.PointFor([]distribution.Scalar{distribution.NewString(key)})
		if err != nil {
			t.Fatal(err)
		}
		target, ok := snapshot.config.Manifests[0].ResolvePointTarget(point)
		if !ok {
			t.Fatal("no target")
		}
		index := 0
		if target.Shard == "80-" {
			index = 1
		}
		if keys[index] != "" {
			continue
		}
		keys[index] = key
		node := nodes["shard-a"]
		if index == 1 {
			node = nodes["shard-b"]
		}
		seed(t, client, node, seedStmt{sql: `INSERT INTO messages (tenant_id,n) VALUES (?,100)`, params: []shardservice.Param{shardservice.StringParam(key)}})
	}
	// More documents are present on the selected shard than this source cap
	// allows. Passing proves the remote scan applies the propagated key filter.
	t.Run("source key filtering", func(t *testing.T) {
		profile := executor.profileFor(ClassBatch)
		profile.PerShardRows = 1
		result, err := executor.queryWithProfile(t.Context(), Query{SQL: `WITH c AS (SELECT tenant_id,n FROM messages) SELECT SUM(n)+1 FROM c WHERE tenant_id=?`, Params: []shardservice.Param{shardservice.StringParam(keys[0])}, Class: ClassBatch}, profile)
		if err != nil || result == nil || result.ShardsFanned != 1 || result.Rows.Len() != 1 || joinedSQLCells(shardtest.JSONRow(&result.Rows, 0)) != "101" {
			t.Fatalf("source filter: result=%+v err=%v", result, err)
		}
	})
	for _, tc := range []struct {
		sql    string
		params []shardservice.Param
		shards int
		want   []string
	}{
		{`WITH c(owner,n) AS (SELECT tenant_id,n FROM messages) SELECT SUM(n)+1 FROM c WHERE owner=?`, []shardservice.Param{shardservice.StringParam(keys[0])}, 1, []string{"101"}},
		{`WITH c(owner,n) AS (SELECT tenant_id,n FROM messages) SELECT COUNT(*), SUM(n) FROM c WHERE owner IS NOT DISTINCT FROM ? AND COALESCE(n,0)>?`, []shardservice.Param{shardservice.StringParam(keys[0]), shardservice.NumberParam("50")}, 1, []string{"1|100"}},
		{`SELECT COUNT(*) FROM messages WHERE tenant_id IS NOT DISTINCT FROM NULL`, nil, 0, []string{"0"}},
		{`SELECT COUNT(*) FROM messages WHERE false`, nil, 0, []string{"0"}},
		{`SELECT tenant_id FROM messages WHERE NOT true`, nil, 0, nil},
		{`WITH c(owner,n) AS (SELECT tenant_id,n FROM messages) SELECT COUNT(*) FROM c WHERE false`, nil, 0, []string{"0"}},
		{`SELECT COUNT(*) FROM (SELECT tenant_id,n FROM messages) AS d WHERE NOT true`, nil, 0, []string{"0"}},
		{`WITH c(owner,n) AS (SELECT tenant_id,n FROM messages) SELECT n+1 FROM c WHERE false OR owner=?`, []shardservice.Param{shardservice.StringParam(keys[0])}, 1, []string{"101"}},
		{`WITH c AS (SELECT tenant_id,n FROM messages) SELECT n+1 FROM c WHERE false UNION ALL SELECT n+1 FROM c WHERE tenant_id=?`, []shardservice.Param{shardservice.StringParam(keys[1])}, 1, []string{"101"}},
		{`SELECT d.n FROM (SELECT tenant_id,n FROM messages ORDER BY n LIMIT 1) AS d WHERE false`, nil, 2, nil},
		{`WITH c(owner,n) AS (SELECT tenant_id,n FROM messages) SELECT c.*,COALESCE(c.n,0) AS score FROM c WHERE owner=? ORDER BY score DESC`, []shardservice.Param{shardservice.StringParam(keys[0])}, 1, []string{fmt.Sprintf("%q|100|100", keys[0])}},
		{`WITH c(owner,n) AS (SELECT tenant_id,n FROM messages) SELECT SUM(n)+1 FROM c WHERE owner=? HAVING COUNT(*)>0`, []shardservice.Param{shardservice.StringParam(keys[0])}, 1, []string{"101"}},
		{`SELECT 1 FROM messages WHERE tenant_id IS NOT DISTINCT FROM NULL HAVING COUNT(*)=0`, nil, 0, []string{"1"}},
		{`SELECT 1 FROM messages WHERE tenant_id IS NOT DISTINCT FROM NULL ORDER BY COUNT(*)`, nil, 0, []string{"1"}},
		{`SELECT d.total FROM messages a CROSS JOIN LATERAL (SELECT COUNT(*) AS total FROM messages b WHERE b.tenant_id=? GROUP BY a.n HAVING SUM(a.n)>0 AND SUM(b.n)>0) d WHERE a.tenant_id=?`, []shardservice.Param{shardservice.StringParam(keys[0]), shardservice.StringParam(keys[0])}, 1, []string{"1"}},
		{`SELECT SUM(c.n) FROM messages AS a JOIN messages AS b ON a.tenant_id=b.tenant_id JOIN messages AS c ON b.tenant_id=c.tenant_id WHERE a.tenant_id=? AND COALESCE(c.n,0)>50`, []shardservice.Param{shardservice.StringParam(keys[0])}, 1, []string{"100"}},
		{`WITH c(owner,n) AS (SELECT tenant_id,n FROM messages) SELECT n+1 FROM c WHERE owner IS NOT DISTINCT FROM ?`, []shardservice.Param{shardservice.StringParam(keys[0])}, 1, []string{"101"}},
		{`SELECT n FROM messages WHERE tenant_id IS NOT DISTINCT FROM ?`, []shardservice.Param{shardservice.StringParam(keys[1])}, 1, []string{"100"}},
		{`WITH c(owner,n) AS (SELECT tenant_id,n FROM messages) SELECT n+1 FROM c WHERE owner IS NOT DISTINCT FROM NULL`, nil, 0, nil},
		{`WITH unused AS (SELECT * FROM messages), c AS (SELECT tenant_id,n FROM messages) SELECT SUM(n)+1 FROM c WHERE tenant_id=?`, []shardservice.Param{shardservice.StringParam(keys[0])}, 1, []string{"101"}},
		{`WITH c AS (SELECT tenant_id AS owner,n FROM messages) SELECT SUM(n)+1 FROM c WHERE owner=?`, []shardservice.Param{shardservice.StringParam(keys[0])}, 1, []string{"101"}},
		{`SELECT SUM(d.n)+1 FROM (SELECT tenant_id,n FROM messages) AS d WHERE d.tenant_id=?`, []shardservice.Param{shardservice.StringParam(keys[1])}, 1, []string{"101"}},
		{`WITH unused AS (SELECT ?), c AS (SELECT n FROM messages WHERE tenant_id=?) SELECT SUM(n)+? FROM c`, []shardservice.Param{shardservice.NumberParam("999"), shardservice.StringParam(keys[0]), shardservice.NumberParam("2")}, 1, []string{"102"}},
		{`SELECT COALESCE(SUM(b.n),0) FROM messages AS a JOIN messages AS b ON a.tenant_id=b.tenant_id WHERE a.tenant_id=?`, []shardservice.Param{shardservice.StringParam(keys[0])}, 1, []string{"100"}},
		{`SELECT COALESCE(SUM(n),0) FROM messages WHERE tenant_id=? OR tenant_id=?`, []shardservice.Param{shardservice.StringParam(keys[0]), shardservice.StringParam(keys[0])}, 1, []string{"100"}},
		{`SELECT COALESCE(SUM(n),0) FROM messages WHERE tenant_id=? OR tenant_id=?`, []shardservice.Param{shardservice.StringParam(keys[0]), shardservice.StringParam(keys[1])}, 2, []string{"200"}},
		{`SELECT n+? FROM messages WHERE tenant_id=? UNION ALL SELECT n+? FROM messages WHERE tenant_id=? ORDER BY 1`, []shardservice.Param{shardservice.NumberParam("1"), shardservice.StringParam(keys[0]), shardservice.NumberParam("2"), shardservice.StringParam(keys[0])}, 1, []string{"101", "102"}},
		{`SELECT n FROM messages WHERE tenant_id=? UNION ALL SELECT n FROM messages WHERE tenant_id=?`, []shardservice.Param{shardservice.StringParam(keys[0]), shardservice.StringParam(keys[1])}, 2, []string{"100", "100"}},
		{`WITH c AS (SELECT tenant_id,n FROM messages) SELECT COALESCE(SUM(a.n)+SUM(b.n),0) FROM c AS a CROSS JOIN c AS b WHERE a.tenant_id=? AND b.tenant_id=?`, []shardservice.Param{shardservice.StringParam(keys[0]), shardservice.StringParam(keys[1])}, 2, []string{"200"}},
		{`SELECT COALESCE(SUM(n),0) FROM messages WHERE tenant_id=? OR n=4`, []shardservice.Param{shardservice.StringParam(keys[0])}, 2, []string{"104"}},
		{`SELECT d.n FROM (SELECT tenant_id,n FROM messages ORDER BY n LIMIT 1) AS d WHERE d.tenant_id=?`, []shardservice.Param{shardservice.StringParam(keys[0])}, 2, nil},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			result, err := executor.Query(t.Context(), Query{SQL: tc.sql, Params: tc.params, Class: ClassBatch})
			if err != nil {
				t.Fatal(err)
			}
			explain, err := executor.Explain(t.Context(), Query{SQL: tc.sql, Params: tc.params, Class: ClassBatch})
			if err != nil {
				t.Fatal(err)
			}
			if explain.Shards != result.ShardsFanned || explain.RouteKind != result.RouteKind || explain.ScatterReason != result.ScatterReason || explain.PlanFingerprint == "" || explain.PlanFingerprint != result.PlanFingerprint {
				t.Fatalf("EXPLAIN and execution disagree: explain=%+v result=%+v", explain, result)
			}
			var got []string
			for _, row := range shardtest.JSONRows(&result.Rows) {
				got = append(got, joinedSQLCells(row))
			}
			if !reflect.DeepEqual(got, tc.want) || result.ShardsFanned != tc.shards {
				t.Fatalf("got=%v shards=%d; want=%v shards=%d", got, result.ShardsFanned, tc.want, tc.shards)
			}
		})
	}
}

func makeBenchmarkCoordinatorInput(n int, twoTables bool) [][]shardservice.Cell {
	rows := make([][]shardservice.Cell, 0, n*2)
	for i := range n {
		doc := fmt.Sprintf(`{"tenant_id":"tenant-%03d","n":%d,"tag":"tag-%02d","flag":%t}`, i%16, i, i%32, i%2 == 0)
		rows = append(rows, []shardservice.Cell{
			{Bytes: []byte(doc)},
			{Bytes: []byte("0")},
		})
	}
	if twoTables {
		for i := range n {
			doc := fmt.Sprintf(`{"tenant_id":"tenant-%03d","score":%d,"label":"lbl-%02d"}`, i%16, i*10, i%16)
			rows = append(rows, []shardservice.Cell{
				{Bytes: []byte(doc)},
				{Bytes: []byte("1")},
			})
		}
	}
	return rows
}

func TestOwnCursorRowsMultiChunkArenaParity(t *testing.T) {
	// Cross the 4,096-row NextRun boundary so ownCursorRows appends multiple
	// runs into one growing contiguous byte arena.
	const numRows = 5000
	var seg store.Segment
	want := make([]string, numRows)
	for i := range numRows {
		val := fmt.Sprintf("row-payload-%05d", i)
		want[i] = val
		doc := fmt.Sprintf(`{"id":%d,"s":%q}`, i, val)
		if _, err := seg.Append([]byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	const stmtSQL = `SELECT id, s FROM items ORDER BY id`
	parsed, err := sqlast.Parse(stmtSQL)
	if err != nil {
		t.Fatal(err)
	}
	compiled, err := query.PrepareParsedStatementWithParameterTypes(stmtSQL, parsed, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer compiled.Release()
	var exec query.Exec
	defer exec.Release()
	cursor, err := compiled.RunInto(&exec, query.FromSegment(&seg), nil)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := ownCursorRows(t.Context(), nil, &cursor, 2)
	if err != nil {
		t.Fatal(err)
	}
	if rows.Len() != numRows {
		t.Fatalf("got %d rows, want %d", rows.Len(), numRows)
	}
	idCol := rows.Column(0)
	sCol := rows.Column(1)
	for i := range numRows {
		id, ok := idCol[i].Int64()
		if !ok || id != int64(i) {
			t.Fatalf("row %d id=%v ok=%v", i, id, ok)
		}
		txt, ok := sCol[i].Text()
		if !ok || txt != want[i] {
			t.Fatalf("row %d s=%q ok=%v, want %q", i, txt, ok, want[i])
		}
	}
}

func BenchmarkCoordinatorQueryOutput(b *testing.B) {
	const numRows = 512
	var seg store.Segment
	for i := range numRows {
		doc := fmt.Sprintf(`{"tenant_id":"tenant-%03d","n":%d,"tag":"tag-%02d","opt":%s}`,
			i%16, i, i%32, func() string {
				if i%4 == 0 {
					return "null"
				}
				return fmt.Sprintf(`"val-%03d"`, i)
			}())
		if _, err := seg.Append([]byte(doc)); err != nil {
			b.Fatal(err)
		}
	}
	stmtSQL := `SELECT tenant_id, n, tag, opt FROM messages ORDER BY n`
	parsed, err := sqlast.Parse(stmtSQL)
	if err != nil {
		b.Fatal(err)
	}
	compiled, err := query.PrepareParsedStatementWithParameterTypes(stmtSQL, parsed, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer compiled.Release()

	var exec query.Exec
	defer exec.Release()
	baseCursor, err := compiled.RunInto(&exec, query.FromSegment(&seg), nil)
	if err != nil {
		b.Fatal(err)
	}
	numCols := len(compiled.Columns())

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		cursor := baseCursor
		rows, err := ownCursorRows(context.Background(), nil, &cursor, numCols)
		if err != nil || rows.Len() != numRows {
			b.Fatalf("ownCursorRows: len=%d err=%v", rows.Len(), err)
		}
	}
}

func BenchmarkCoordinatorQueryIngestAndEval(b *testing.B) {
	ctx := context.Background()
	profile := DefaultProfiles()[ClassBatch]

	b.Run("single_table_256rows", func(b *testing.B) {
		stmtSQL := `SELECT tenant_id, n, tag, flag FROM messages WHERE n >= 0 ORDER BY n`
		parsed, err := sqlast.Parse(stmtSQL)
		if err != nil {
			b.Fatal(err)
		}
		compiled, err := query.PrepareParsedStatementWithParameterTypes(stmtSQL, parsed, nil)
		if err != nil {
			b.Fatal(err)
		}
		defer compiled.Release()
		tables := coordinatorPhysicalTables(parsed)
		input := makeBenchmarkCoordinatorInput(256, false)

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var cancel query.CancelFlag
			rows, err := evalCoordinatorRows(ctx, compiled, parsed, tables, rowsOfJSON(input), profile, nil, &cancel, nil)
			if err != nil || rows.Len() != 256 {
				b.Fatalf("evalCoordinatorRows: len=%d err=%v", rows.Len(), err)
			}
		}
	})

	b.Run("self_join_128rows", func(b *testing.B) {
		stmtSQL := `SELECT a.tenant_id, a.n, b.tag FROM messages AS a JOIN messages AS b ON a.n = b.n ORDER BY a.n`
		parsed, err := sqlast.Parse(stmtSQL)
		if err != nil {
			b.Fatal(err)
		}
		compiled, err := query.PrepareParsedStatementWithParameterTypes(stmtSQL, parsed, nil)
		if err != nil {
			b.Fatal(err)
		}
		defer compiled.Release()
		tables := coordinatorPhysicalTables(parsed)
		input := makeBenchmarkCoordinatorInput(128, false)

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var cancel query.CancelFlag
			rows, err := evalCoordinatorRows(ctx, compiled, parsed, tables, rowsOfJSON(input), profile, nil, &cancel, nil)
			if err != nil || rows.Len() != 128 {
				b.Fatalf("evalCoordinatorRows: len=%d err=%v", rows.Len(), err)
			}
		}
	})
}

func TestCoordinatorQueryOutputArenaPacking(t *testing.T) {
	// Include row 0 with NULLs and short values followed by much larger rows so
	// the arena growth + rebase path is thoroughly exercised.
	const numRows = 128
	var seg store.Segment
	want := make([]string, numRows)
	for i := range numRows {
		var optJSON, optWant string
		switch {
		case i == 0 || i%5 == 0:
			optJSON = "null"
			optWant = "null"
		case i%7 == 0:
			optJSON = `""`
			optWant = `""`
		default:
			payload := strings.Repeat("x", 10+(i%64))
			optJSON = fmt.Sprintf("%q", payload)
			optWant = optJSON
		}
		doc := fmt.Sprintf(`{"tenant_id":"t-%03d","n":%d,"flag":%t,"opt":%s}`, i, i, i%2 == 0, optJSON)
		if _, err := seg.Append([]byte(doc)); err != nil {
			t.Fatalf("seg.Append[%d]: %v", i, err)
		}
		want[i] = fmt.Sprintf("%q|%d|%t|%s", fmt.Sprintf("t-%03d", i), i, i%2 == 0, optWant)
	}

	stmtSQL := `SELECT tenant_id, n, flag, opt FROM messages ORDER BY n`
	parsed, err := sqlast.Parse(stmtSQL)
	if err != nil {
		t.Fatal(err)
	}
	compiled, err := query.PrepareParsedStatementWithParameterTypes(stmtSQL, parsed, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer compiled.Release()

	var exec query.Exec
	defer exec.Release()
	baseCursor, err := compiled.RunInto(&exec, query.FromSegment(&seg), nil)
	if err != nil {
		t.Fatal(err)
	}
	numCols := len(compiled.Columns())

	cursor := baseCursor
	rows, err := ownCursorRows(context.Background(), nil, &cursor, numCols)
	if err != nil {
		t.Fatal(err)
	}
	if rows.Len() != numRows {
		t.Fatalf("rows = %d, want %d", rows.Len(), numRows)
	}
	for r, row := range shardtest.JSONRows(&rows) {
		if got := joinedSQLCells(row); got != want[r] {
			t.Fatalf("row[%d] = %q, want %q", r, got, want[r])
		}
	}

	// The copy allocates once per column and run, not per row.
	allocs := testing.AllocsPerRun(50, func() {
		c := baseCursor
		if _, err := ownCursorRows(context.Background(), nil, &c, numCols); err != nil {
			t.Fatal(err)
		}
	})
	if limit := float64(2*numCols + 4); !raceDetectorEnabled && allocs > limit {
		t.Fatalf("ownCursorRows allocs/op = %.1f, want <= %v", allocs, limit)
	}

	// Verify 0-row and 1-row fast paths.
	for _, tc := range []struct {
		name string
		sql  string
		want []string
	}{
		{"zero_rows", `SELECT tenant_id, n FROM messages WHERE n < 0`, nil},
		{"one_row", `SELECT COUNT(*), SUM(n) FROM messages`, []string{"128|8128"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := sqlast.Parse(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			c, err := query.PrepareParsedStatementWithParameterTypes(tc.sql, p, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Release()
			var ex query.Exec
			defer ex.Release()
			cur, err := c.RunInto(&ex, query.FromSegment(&seg), nil)
			if err != nil {
				t.Fatal(err)
			}
			rows, err := ownCursorRows(context.Background(), nil, &cur, len(c.Columns()))
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, row := range shardtest.JSONRows(&rows) {
				got = append(got, joinedSQLCells(row))
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCoordinatorQuerySourceIndexBudgetAndParity(t *testing.T) {
	for _, tc := range []struct {
		in    string
		limit int
		want  int
		ok    bool
	}{
		{"0", 1, 0, true},
		{"0", 3, 0, true},
		{"2", 3, 2, true},
		{"3", 3, 0, false},
		{"-1", 3, 0, false},
		{"0.5", 3, 0, false},
		{`"0"`, 3, 0, false},
		{"null", 3, 0, false},
		{"999999999999999999999999", 10, 0, false},
		{"0", 0, 0, false},
	} {
		rows := rowsOfJSON([][]shardservice.Cell{{cell("{}"), cell(tc.in)}})
		sources := newCoordinatorSources(make([]string, max(tc.limit, 2)), nil)
		sources.columns = sources.columns[:tc.limit]
		source, err := newCoordinatorSource(&rows, &sources, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got, ok := source.table(0); got != tc.want || ok != tc.ok {
			t.Fatalf("source index %s below %d = (%d, %v), want (%d, %v)", tc.in, tc.limit, got, ok, tc.want, tc.ok)
		}
	}

	ctx := context.Background()
	input100 := makeBenchmarkCoordinatorInput(100, false)
	inputTwoTables := makeBenchmarkCoordinatorInput(64, true)

	// 2. Verify reduced memory amplification: 100 rows (~60B JSON each) must fit
	// easily within a 128 KiB MaxAggregateBytes budget (previously the 16x + 512
	// charge demanded > 180 KiB and failed), while an overly tiny budget still
	// cleanly returns ErrResultLimit.
	for _, tc := range []struct {
		name string
		sql  string
		rows [][]shardservice.Cell
	}{
		{"direct_segment", `SELECT COUNT(*), SUM(n) FROM messages`, input100},
		{"catalog_builder", `WITH c AS (SELECT n FROM messages) SELECT COUNT(*), SUM(n) FROM c`, input100},
	} {
		t.Run(tc.name+"_budget", func(t *testing.T) {
			parsed, err := sqlast.Parse(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			compiled, err := query.PrepareParsedStatementWithParameterTypes(tc.sql, parsed, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer compiled.Release()
			tables := coordinatorPhysicalTables(parsed)

			tight := DefaultProfiles()[ClassBatch]
			tight.MaxAggregateBytes = 128 << 10
			var cancel query.CancelFlag
			rows, err := evalCoordinatorRows(ctx, compiled, parsed, tables, rowsOfJSON(tc.rows), tight, nil, &cancel, nil)
			if err != nil {
				t.Fatalf("tight 128KiB budget failed unexpectedly: %v", err)
			}
			if rows.Len() != 1 || joinedSQLCells(shardtest.JSONRow(&rows, 0)) != "100|4950" {
				t.Fatalf("got rows=%v, want [100|4950]", rows)
			}

			tooSmall := DefaultProfiles()[ClassBatch]
			tooSmall.MaxAggregateBytes = 4 << 10
			if _, err := evalCoordinatorRows(ctx, compiled, parsed, tables, rowsOfJSON(tc.rows), tooSmall, nil, &cancel, nil); !errors.Is(err, ErrResultLimit) {
				t.Fatalf("4KiB budget err = %v, want ErrResultLimit", err)
			}

			// Malformed source rows must fail with ErrMalformedRequest.
			badRows := [][]shardservice.Cell{{{Bytes: []byte(`{"n":1}`)}, {Bytes: []byte("99")}}}
			if _, err := evalCoordinatorRows(ctx, compiled, parsed, tables, rowsOfJSON(badRows), tight, nil, &cancel, nil); !errors.Is(err, ErrMalformedRequest) {
				t.Fatalf("bad source index err = %v, want ErrMalformedRequest", err)
			}
			nullRows := [][]shardservice.Cell{{{Null: true}, {Bytes: []byte("0")}}}
			if _, err := evalCoordinatorRows(ctx, compiled, parsed, tables, rowsOfJSON(nullRows), tight, nil, &cancel, nil); !errors.Is(err, ErrMalformedRequest) {
				t.Fatalf("null payload err = %v, want ErrMalformedRequest", err)
			}
		})
	}

	// 3. Full parity between evalCoordinatorRows (direct Segment, small Table,
	// and large Builder paths) and reference store.Database execution.
	buildRefDB := func(tables []string, rows [][]shardservice.Cell) store.DatabaseSnapshot {
		var db store.Database
		cols := make([]*store.Table, len(tables))
		for i, name := range tables {
			c, err := db.CreateTable(name, store.Options{})
			if err != nil {
				t.Fatal(err)
			}
			cols[i] = c
		}
		for ord, row := range rows {
			idx, ok := sourceIndex(row[1], len(tables))
			if !ok {
				t.Fatalf("bad idx %q", row[1].Bytes)
			}
			if _, err := cols[idx].Put(fmt.Appendf(nil, "%d", ord), row[0].Bytes); err != nil {
				t.Fatal(err)
			}
		}
		return db.Snapshot()
	}

	for _, tc := range []struct {
		name string
		sql  string
		rows [][]shardservice.Cell
	}{
		{"direct_group_having_order", `SELECT tenant_id, COUNT(*), SUM(n) FROM messages WHERE n >= 10 GROUP BY tenant_id HAVING SUM(n) > 100 ORDER BY tenant_id LIMIT 5 OFFSET 1`, input100},
		{"direct_window", `SELECT n, ROW_NUMBER() OVER (ORDER BY n DESC) AS rn FROM messages WHERE n < 20 ORDER BY rn LIMIT 5`, input100},
		{"direct_distinct", `SELECT DISTINCT tenant_id FROM messages ORDER BY tenant_id LIMIT 8`, input100},
		{"catalog_large_self_join", `SELECT a.n, b.tag FROM messages AS a JOIN messages AS b ON a.n = b.n WHERE a.n < 10 ORDER BY a.n`, input100},
		{"catalog_large_two_table_join", `SELECT m.tenant_id, COUNT(*), SUM(u.score) FROM messages AS m JOIN users AS u ON m.tenant_id = u.tenant_id GROUP BY m.tenant_id ORDER BY m.tenant_id LIMIT 6`, inputTwoTables},
		{"catalog_large_union_cte", `WITH c AS (SELECT n FROM messages WHERE n < 5) SELECT n FROM c UNION ALL SELECT n FROM messages WHERE n >= 95 ORDER BY 1`, input100},
		{"catalog_small_join", `SELECT a.n, b.n FROM messages AS a JOIN messages AS b ON a.n = b.n ORDER BY a.n`, makeBenchmarkCoordinatorInput(8, false)},
	} {
		t.Run("parity_"+tc.name, func(t *testing.T) {
			parsed, err := sqlast.Parse(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			compiled, err := query.PrepareParsedStatementWithParameterTypes(tc.sql, parsed, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer compiled.Release()
			tables := coordinatorPhysicalTables(parsed)

			var cancel query.CancelFlag
			gotRows, err := evalCoordinatorRows(ctx, compiled, parsed, tables, rowsOfJSON(tc.rows), DefaultProfiles()[ClassBatch], nil, &cancel, nil)
			if err != nil {
				t.Fatalf("evalCoordinatorRows: %v", err)
			}

			var refExec query.Exec
			defer refExec.Release()
			refCur, err := compiled.RunInto(&refExec, query.FromDatabase(buildRefDB(tables, tc.rows), compiled.Table()), nil)
			if err != nil {
				t.Fatalf("ref RunInto: %v", err)
			}
			var wantStrs, gotStrs []string
			for refCur.Next() {
				cells := make([]shardservice.Cell, len(compiled.Columns()))
				for i := range cells {
					cell := refCur.Cell(i)
					cells[i] = shardservice.Cell{Null: cell.IsNull()}
					if !cell.IsNull() {
						cells[i].Bytes = cell.AppendJSON(nil)
					}
				}
				wantStrs = append(wantStrs, joinedSQLCells(cells))
			}
			for _, row := range shardtest.JSONRows(&gotRows) {
				gotStrs = append(gotStrs, joinedSQLCells(row))
			}
			if !reflect.DeepEqual(gotStrs, wantStrs) {
				t.Fatalf("parity mismatch:\ngot:  %v\nwant: %v", gotStrs, wantStrs)
			}
		})
	}
}

// evalCoordinatorRows evaluates rows of a document and its table's ordinal.
func evalCoordinatorRows(
	ctx context.Context, compiled *query.Statement, root *sqlast.SelectStmt, tables []string,
	rows colwire.Rows, profile Profile, memory *nodemem.Reservation, cancel *query.CancelFlag, args []any,
) (colwire.Rows, error) {
	sources := newCoordinatorSources(tables, nil)
	sources.ordinals = true
	return evalCoordinatorRowsWithStats(ctx, compiled, root, nil, tables, &sources, nil,
		[]colwire.Rows{rows.Slice(0, rows.Len()/2), {}, rows.Slice(rows.Len()/2, rows.Len())}, profile, memory, cancel, args)
}
