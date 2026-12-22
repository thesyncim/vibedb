package gateway

import (
	"context"
	"errors"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// memoryViews stands for the cluster catalog that views are published to.
type memoryViews struct {
	views []driver.ViewInfo
	err   error
}

func (m *memoryViews) Save(_ context.Context, views []driver.ViewInfo) error {
	if m.err != nil {
		return m.err
	}
	m.views = views
	return nil
}

// follow gives a gateway the views that others published.
func (m *memoryViews) follow(b *PostgreSQLBackend) {
	set := make(map[string]driver.ViewInfo, len(m.views))
	for _, info := range m.views {
		set[info.Name] = info
	}
	b.viewRegistry().applyCatalog(set, nil)
}

func TestViewsNeedACatalogThatTakesThem(t *testing.T) {
	view := func(name string) *sqlast.CreateViewStmt {
		return &sqlast.CreateViewStmt{Name: name, QuerySQL: "SELECT 1"}
	}
	refused := (&PostgreSQLBackend{}).viewRegistry()
	var state interface{ SQLState() string }
	if err := refused.createView(view("v"), nil); !errors.As(err, &state) || state.SQLState() != "0A000" {
		t.Fatalf("CREATE VIEW without a catalog = %v, want SQLSTATE 0A000", err)
	}
	if refused.hasRelation("v") {
		t.Fatal("a refused view is visible")
	}

	store := &memoryViews{}
	reg := (&PostgreSQLBackend{ViewStore: store}).viewRegistry()
	if err := reg.createView(view("kept"), nil); err != nil {
		t.Fatal(err)
	}
	generation := reg.currentGeneration()
	store.err = errors.New("the catalog is unavailable")
	if err := reg.createView(view("lost"), nil); !errors.Is(err, store.err) {
		t.Fatalf("CREATE VIEW = %v, want %v", err, store.err)
	}
	if err := reg.dropView(&sqlast.DropViewStmt{Name: "kept"}, nil); !errors.Is(err, store.err) {
		t.Fatalf("DROP VIEW = %v, want %v", err, store.err)
	}
	if reg.hasRelation("lost") || !reg.hasRelation("kept") || reg.currentGeneration() != generation {
		t.Fatal("an unpublished change is visible")
	}
}
