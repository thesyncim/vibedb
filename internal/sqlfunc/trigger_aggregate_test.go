package sqlfunc

import "testing"

func TestTriggerTransitionAggregateShape(t *testing.T) {
	const prefix = "BEGIN INSERT INTO totals(a,b) SELECT "
	const suffix = "; RETURN NULL; END;"
	for _, text := range []string{"count(*),sum(l.qty) FROM listed AS l", "MAX(qty),MIN(qty) FROM listed", "COUNT(qty), AVG(qty) FROM listed"} {
		f, err := CompileTrigger(prefix + text + suffix)
		if err != nil || len(f.Aggregates) != 2 || len(f.Columns) != 1 || f.Columns[0] != "qty" {
			t.Fatalf("%s: %+v %v", text, f, err)
		}
		for _, old := range []bool{false, true} {
			bound := f.BindTransition(old)
			again, err := CompileTrigger(bound)
			if err != nil || again.BindTransition(old) != bound {
				t.Fatalf("%s: %v", bound, err)
			}
		}
	}
	for _, text := range []string{"COUNT(*),x FROM items", "SUM(*),COUNT(*) FROM items", "COUNT(*),avg(x) FROM items WHERE x>1", "COUNT(*),sum(other.x) FROM items", "sum(x),sum(y) FROM items JOIN extra ON items.x=extra.y", "count(*),count(DISTINCT x) FROM items"} {
		if _, err := CompileTrigger(prefix + text + suffix); err == nil {
			t.Fatalf("accepted %s", text)
		}
	}
}
