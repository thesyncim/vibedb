package query

import "testing"

func TestGraphReferences(t *testing.T) {
	for _, tt := range []struct {
		sql  string
		want bool
	}{
		{"SELECT graph_node_count('rail')", true},
		{"SELECT graph_distance('rail', ?, ?)", true},
		{"SELECT graph_node_count('sea'), graph_reachable('rail', 1, 2)", true},
		{"SELECT graph_distance('sea', 1, 2)", false},
		{"SELECT graph_node_count(), graph_distance(?, ?)", false},
		{"SELECT 'graph_distance(''rail'',1,2)'", false},
	} {
		st, err := PrepareStatement(tt.sql)
		if err != nil {
			t.Fatalf("%s: %v", tt.sql, err)
		}
		got := st.ReferencesGraph(func(name string) bool { return name == "rail" })
		st.Release()
		if got != tt.want {
			t.Errorf("%s matched %t", tt.sql, got)
		}
	}
}
