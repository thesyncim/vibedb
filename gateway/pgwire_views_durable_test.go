package gateway

import (
	"os"
	"path/filepath"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestFileViewStorePersistsAcrossGatewayRestartAndGuardsCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gateway.views")
	storeA, err := NewFileViewStore(path)
	if err != nil {
		t.Fatalf("NewFileViewStore A: %v", err)
	}
	backendA := &PostgreSQLBackend{ViewStore: storeA}
	regA := backendA.viewRegistry()

	createSQL := `CREATE VIEW active_users (id, name) AS SELECT id, name FROM users WHERE active = TRUE`
	var p sqlast.Parser
	var stmt sqlast.Statement
	if err := p.ParseStatement(&stmt, createSQL); err != nil {
		t.Fatalf("parse CREATE VIEW: %v", err)
	}
	if err := regA.createView(stmt.CreateView, createSQL, nil); err != nil {
		t.Fatalf("createView: %v", err)
	}

	// Simulate gateway restart against the same durable view store.
	storeB, err := NewFileViewStore(path)
	if err != nil {
		t.Fatalf("NewFileViewStore B: %v", err)
	}
	backendB := &PostgreSQLBackend{ViewStore: storeB}
	regB := backendB.viewRegistry()
	def, ok, err := regB.ResolveSQLView("active_users")
	if err != nil || !ok {
		t.Fatalf("ResolveSQLView after restart = (%+v, %v, %v), want found", def, ok, err)
	}
	if def.Query == "" || len(def.Columns) != 2 || def.Columns[0] != "id" || def.Columns[1] != "name" {
		t.Fatalf("unexpected persisted view def: %+v", def)
	}

	// DROP VIEW persists removal cleanly.
	if err := regB.dropView(&sqlast.DropViewStmt{Name: "active_users"}, nil); err != nil {
		t.Fatalf("dropView: %v", err)
	}
	storeC, err := NewFileViewStore(path)
	if err != nil {
		t.Fatalf("NewFileViewStore C: %v", err)
	}
	backendC := &PostgreSQLBackend{ViewStore: storeC}
	if _, ok, _ := backendC.viewRegistry().ResolveSQLView("active_users"); ok {
		t.Fatal("dropped view resurrected after restart")
	}

	// Corrupt view file fails closed instead of silently losing views.
	if err := os.WriteFile(path, []byte(`{"version":1,"sha256":"deadbeef","views":[]}`), 0o600); err != nil {
		t.Fatalf("WriteFile corrupt: %v", err)
	}
	storeD, _ := NewFileViewStore(path)
	backendD := &PostgreSQLBackend{ViewStore: storeD}
	if err := backendD.viewRegistry().createView(stmt.CreateView, createSQL, nil); err == nil {
		t.Fatal("expected checksum error on corrupted view store")
	}
}
