package sql

import "testing"

// BenchmarkStatementStorage measures both public statement entry points. Owned
// statements outlive their parser. Reused statements borrow its arenas.
func BenchmarkStatementStorage(b *testing.B) {
	for _, query := range []struct{ name, src string }{
		{"Point", "SELECT id, name FROM users WHERE id = ?"},
		{"Update", "UPDATE users SET name = ?, active = ? WHERE id = ? RETURNING id, name"},
		{"Aggregate", benchGrouped},
		{"Join", benchJoin},
		{"CTE", "WITH amounts AS (SELECT customer_id, SUM(amount) AS total FROM orders WHERE paid = TRUE GROUP BY customer_id) SELECT u.name, a.total FROM users AS u JOIN amounts AS a ON u.id = a.customer_id WHERE a.total > ? ORDER BY a.total DESC LIMIT 10"},
	} {
		b.Run(query.name+"/Owned", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := ParseStatement(query.src); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(query.name+"/Reuse", func(b *testing.B) {
			var p Parser
			var s Statement
			if err := p.ParseStatement(&s, query.src); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := p.ParseStatement(&s, query.src); err != nil {
					b.Fatal(err)
				}
			}
			if retained, ok := p.SessionReadRetainedBytes(); ok {
				b.ReportMetric(float64(retained), "B/retained")
			}
		})
	}
}
