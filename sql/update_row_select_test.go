package sql

import "testing"

func TestUpdateRowSelect(t *testing.T) {
	var p Parser
	var stmt Statement
	for _, src := range []string{
		"UPDATE t SET (a,b)=(SELECT b+?,a),c=? WHERE id=?",
		"UPDATE t SET (a,b)=(SELECT ALL b,a WHERE k=?),c=? WHERE id=?",
		"UPDATE t SET (a)=(SELECT ?),c=? WHERE id=?",
		"UPDATE t SET (a,b)=(SELECT ? AS x,b AS y WHERE FALSE),c=? WHERE id=?",
	} {
		if err := p.ParseStatement(&stmt, src); err != nil {
			t.Errorf("%s: %v", src, err)
			continue
		}
		if stmt.Update.Params != 3 || stmt.Update.Filter.Where.Value.Ordinal != 2 {
			t.Fatal(src, stmt.Update)
		}
	}
	for _, src := range []string{
		"UPDATE t SET (a,b)=(SELECT a)",
		"UPDATE t SET (a,b)=(SELECT a,b,c)",
		"UPDATE t SET (a,b)=(SELECT x,y FROM source)",
		"UPDATE t SET (a,b)=(SELECT a,b UNION SELECT c,d)",
		"UPDATE t SET (a,b)=(SELECT DEFAULT,b)",
		"UPDATE t SET (a,b)=ROW(SELECT a,b)",
		"UPDATE t SET (a,b)=(SELECT sum(a),b)",
	} {
		if err := p.ParseStatement(&stmt, src); err == nil {
			t.Errorf("accepted %s", src)
		}
	}
}

func BenchmarkUpdateRowSelect(b *testing.B) {
	for _, tc := range []struct{ name, src string }{
		{"constructor", "UPDATE t SET (a,b)=(b,a) WHERE id=?"},
		{"select", "UPDATE t SET (a,b)=(SELECT b,a) WHERE id=?"},
		{"filtered", "UPDATE t SET (a,b)=(SELECT b,a WHERE k=?) WHERE id=?"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var p Parser
			var stmt Statement
			b.ReportAllocs()
			for b.Loop() {
				if err := p.ParseStatement(&stmt, tc.src); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
