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
	for _, text := range []string{"COUNT(*),x FROM items", "SUM(*),COUNT(*) FROM items", "COUNT(*),avg(x) FROM items WHERE missing.x>1", "COUNT(*),sum(other.x) FROM items", "sum(x),sum(y) FROM items JOIN extra ON items.x=extra.y", "count(*),count(DISTINCT x) FROM items"} {
		if _, err := CompileTrigger(prefix + text + suffix); err == nil {
			t.Fatalf("accepted %s", text)
		}
	}
}

func TestTriggerTransitionGroupedShape(t *testing.T) {
	const prefix = "BEGIN INSERT INTO totals(a,b) SELECT "
	const suffix = "; RETURN NULL; END;"
	for _, text := range []string{"c.region,COUNT(*) FROM listed c GROUP BY c.region, c.team", "SUM(qty),region FROM listed GROUP BY region", "MAX(qty),MIN(qty) FROM listed GROUP BY region"} {
		f, err := CompileTrigger(prefix + text + suffix)
		if err != nil || len(f.GroupBy) == 0 {
			t.Fatalf("%s: %v", text, err)
		}
		bound := f.BindTransition(true)
		again, err := CompileTrigger(bound)
		if err != nil || again.BindTransition(true) != bound {
			t.Fatalf("%s: %v", bound, err)
		}
	}
	for _, text := range []string{"region,count(*) FROM listed GROUP BY other", "region,sum(qty) FROM listed GROUP BY other.region", "COUNT(*),region FROM listed GROUP BY region HAVING unknown(region) > 1"} {
		if _, err := CompileTrigger(prefix + text + suffix); err == nil {
			t.Fatalf("accepted %s", text)
		}
	}
}
