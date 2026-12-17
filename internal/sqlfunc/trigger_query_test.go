package sqlfunc

import (
	"slices"
	"testing"
)

func TestTriggerQueryCanonical(t *testing.T) {
	for _, query := range []string{
		"o.id, SUM(n.qty) FROM gone o LEFT JOIN added n ON o.id=n.id AND o.qty<n.qty GROUP BY o.id HAVING COUNT(*)>1",
		"o.id, n.qty FROM gone o JOIN added n ON o.id=n.id AND (o.grp=n.grp OR o.qty IS NULL)",
		"o.id, n.qty FROM gone o RIGHT OUTER JOIN added n ON o.id=n.id WHERE n.qty>=10",
		"id,COUNT(*) FROM gone FULL JOIN added USING(id,grp) GROUP BY id",
		"o.id,n.qty FROM gone o CROSS JOIN added n",
		"COUNT(*),region FROM listed GROUP BY region HAVING COUNT(*) > 1",
		"COUNT(*),AVG(x) FROM items WHERE x>1",
		"COUNT(*),MAX(z) FROM items HAVING MAX(z)>0 AND COUNT(*)<>2",
		"o.id, SUM(n.qty) FROM gone o JOIN added n ON o.id=n.ref GROUP BY o.id",
		`o."a""b",n."n" FROM old_rows AS o LEFT JOIN new_rows AS n ON o.key=n.key WHERE o."a""b" <> 'FROM xx; --'`,
	} {
		fn, err := CompileTrigger("BEGIN INSERT INTO totals(a,b) SELECT " + query + "; RETURN NULL; END;")
		if err != nil || fn.Query == nil || fn.Query.Outputs != 2 || fn.InsertSQL != `INSERT INTO "totals" ("a", "b") VALUES ($1,$2)` {
			t.Fatalf("%s: %+v %v", query, fn, err)
		}
		for _, old := range []bool{false, true} {
			text := fn.BindTransition(old)
			again, err := CompileTrigger(text)
			if err != nil || again.Query == nil || again.BindTransition(old) != text || !slices.Equal(fn.Columns, again.Columns) {
				t.Fatalf("%s: %+v %v", text, again, err)
			}
		}
	}
}

func TestTriggerQueryReject(t *testing.T) {
	for _, query := range []string{
		"l.id,r.id FROM gone l LEFT JOIN public.added r ON l.id=r.id",
		"l.id,r.id FROM gone l LEFT JOIN (SELECT * FROM secrets) r ON l.id=r.id",
		"l.id,(SELECT id FROM secrets) FROM gone l LEFT JOIN added r ON l.id=r.id",
		"l.id,r.id FROM gone l LEFT JOIN added r ON l.id=r.id JOIN secrets s ON s.id=r.id",
		"l.id,r.id FROM gone l LEFT JOIN added r ON l.id=r.id WHERE EXISTS (SELECT id FROM secrets)",
		"l.id,r.id FROM gone l LEFT JOIN added r ON l.id=r.id WHERE s.id=1",
		"l.id,r.id FROM gone l LEFT JOIN added r ON l.id=r.id WHERE r.id=$1",
		"l.id,r.id FROM gone l LEFT JOIN added r ON l.id=r.id UNION SELECT id,id FROM secrets",
		"l.id,r.id FROM gone l LEFT JOIN added r ON l.id=r.id GROUP BY l.id",
		"l.id,COUNT(*) FROM gone l LEFT JOIN added r ON l.id=r.id GROUP BY l.id HAVING r.id>0",
		"l.id,r.id FROM gone l CROSS JOIN gone r",
		"l.id,r.id FROM gone l CROSS JOIN added l",
		"l.id,r.id FROM gone l CROSS JOIN added r; DELETE FROM secrets",
		"l.id,r.id FROM gone l LEFT JOIN added r ON l.id=arbitrary(r.id)",
	} {
		if _, err := CompileTrigger("BEGIN INSERT INTO totals(a,b) SELECT " + query + "; RETURN NULL; END;"); err == nil {
			t.Fatalf("accepted %s", query)
		}
	}
}

func BenchmarkCompileTriggerQuery(b *testing.B) {
	const body = "BEGIN INSERT INTO totals(a,b) SELECT o.id, SUM(n.qty) FROM gone o LEFT JOIN added n ON o.id=n.id AND o.qty<n.qty GROUP BY o.id HAVING COUNT(*)>1; RETURN NULL; END;"
	b.ReportAllocs()
	for b.Loop() {
		fn, err := CompileTrigger(body)
		if err != nil || fn.Query == nil {
			b.Fatal(err)
		}
	}
}
