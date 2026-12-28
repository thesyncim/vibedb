package query

import (
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func TestPG18JSONBTypeofAndNullSemantics(t *testing.T) {
	db := &store.Database{}
	tbl, err := db.CreateTable("docs", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.Put([]byte("1"), []byte(`{"id":1,"payload":{"k":null,"s":"hi"}}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.Put([]byte("2"), []byte(`{"id":2,"payload":{}}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.Put([]byte("3"), []byte(`{"id":3,"payload":null}`)); err != nil {
		t.Fatal(err)
	}
	q := `SELECT id, jsonb_typeof(payload->'k') AS k_type, (payload->'k') IS NULL AS k_is_null, jsonb_typeof(payload) AS p_type FROM docs ORDER BY id`
	st, err := PrepareStatement(q)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	var ex Exec
	defer ex.Release()
	cur, err := st.RunInto(&ex, FromDatabase(db.Snapshot(), "docs"), nil)
	if err != nil {
		t.Fatal(err)
	}
	type row struct {
		id      string
		kType   string
		kIsNull string
		pType   string
	}
	var got []row
	for cur.Next() {
		got = append(got, row{
			id:      string(cur.Cell(0).JSON()),
			kType:   string(cur.Cell(1).JSON()),
			kIsNull: string(cur.Cell(2).JSON()),
			pType:   string(cur.Cell(3).JSON()),
		})
	}
	want := []row{
		{id: "1", kType: `"null"`, kIsNull: "false", pType: `"object"`},
		{id: "2", kType: "null", kIsNull: "true", pType: `"object"`},
		{id: "3", kType: "null", kIsNull: "true", pType: "null"},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestPG18ChainedCTEJoinWithGroupBy(t *testing.T) {
	db := &store.Database{}
	tbl, err := db.CreateTable("p", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, doc := range []struct{ k, v string }{
		{"1", `{"id":1,"grp":1,"val":10}`},
		{"2", `{"id":2,"grp":1,"val":null}`},
		{"3", `{"id":3,"grp":2,"val":5}`},
	} {
		if _, err := tbl.Put([]byte(doc.k), []byte(doc.v)); err != nil {
			t.Fatal(err)
		}
	}
	q := `WITH grp_stats AS (
		SELECT grp, COUNT(*) AS cnt, SUM(val) AS sum_val FROM p GROUP BY grp
	), filtered AS (
		SELECT p.id, p.grp, p.val, gs.cnt, gs.sum_val FROM p p JOIN grp_stats gs ON p.grp = gs.grp WHERE gs.cnt >= 1
	) SELECT id, grp, val, cnt, sum_val FROM filtered ORDER BY id ASC`
	st, err := PrepareStatement(q)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	var ex Exec
	defer ex.Release()
	cur, err := st.RunInto(&ex, FromDatabase(db.Snapshot(), "p"), nil)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for cur.Next() {
		got = append(got, string(cur.Cell(0).JSON())+","+string(cur.Cell(3).JSON())+","+string(cur.Cell(4).JSON()))
	}
	want := []string{"1,2,10", "2,2,10", "3,1,5"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestPG18RecursiveCTETableless(t *testing.T) {
	db := &store.Database{}
	q := `WITH RECURSIVE seq(n, total) AS (
		SELECT 1, 1
		UNION ALL
		SELECT n + 1, total + n + 1 FROM seq WHERE n < 5
	) SELECT n, total FROM seq ORDER BY n ASC`
	st, err := PrepareStatement(q)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	var ex Exec
	defer ex.Release()
	cur, err := st.RunInto(&ex, FromDatabase(db.Snapshot(), ""), nil)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for cur.Next() {
		got = append(got, string(cur.Cell(0).JSON())+":"+string(cur.Cell(1).JSON()))
	}
	want := []string{"1:1", "2:3", "3:6", "4:10", "5:15"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
