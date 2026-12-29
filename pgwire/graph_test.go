package pgwire

import (
	"testing"

	"github.com/thesyncim/vibegraph/graph"
	"github.com/thesyncim/vibedb/query"
)

func TestWireGraphIdentity(t *testing.T) {
	g := graph.NewDistanceReader(graph.EmptyReader{})
	defer g.Close()
	srv, err := NewServer(testDatabase(t, "items", nil), Options{Auth: Trust(), Database: "graphs",
		GraphForSession: func(id SessionIdentity) query.GraphReader {
			if id.User == "reader" && id.Database == "graphs" {
				return g
			}
			return nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	for _, user := range []string{"reader", "guest"} {
		c := dial(t, srv)
		c.startup(map[string]string{"user": user, "database": "graphs"})
		msgs := c.query("SELECT graph_node_count()")
		if user == "guest" {
			find(t, msgs, msgErrorResponse)
			continue
		}
		requireWireOK(t, msgs)
		rows := rowsOf(t, msgs)
		if len(rows) != 1 || string(rows[0][0]) != "0" {
			t.Fatal(rows)
		}
	}
}
