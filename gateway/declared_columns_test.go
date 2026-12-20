package gateway

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

func declaredAccounts(columns ...string) []replicatedTableDeclaration {
	info := driver.TableInfo{Name: "accounts"}
	for _, column := range columns {
		info.Columns = append(info.Columns, driver.ColumnInfo{Path: "/" + column})
	}
	return []replicatedTableDeclaration{{declaration: ReplicatedTableDeclaration{Table: "accounts"}, info: info}}
}

// A column added through another gateway binds after one authenticated
// catalog refresh; a column no generation declares stays 42703 and costs no
// more than that one refresh.
func TestPostgreSQLUndefinedColumnRefreshesStaleCatalogOnce(t *testing.T) {
	fixture, _, stale := reviewCatalogMissingMessages(t)
	stale.replicatedTableDeclarations = declaredAccounts("id")
	fresh := fixture.snapshot
	fresh.replicatedTableDeclarations = declaredAccounts("id", "extra")
	refreshes := 0
	executor := NewExecutor(nil, NewCatalogHolder(stale), Options{Refresh: func(context.Context, uint64) (*Snapshot, error) {
		refreshes++
		return fresh, nil
	}})
	backend := &PostgreSQLBackend{Executor: executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return serviceauthz.Authority{Node: [16]byte{1}, Generation: 1}, nil
		},
	}
	session, err := backend.NewSession(t.Context(), pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	statement, err := session.Prepare(t.Context(), `SELECT extra FROM accounts WHERE id = ?`)
	if err != nil {
		t.Fatalf("column declared by the newer generation: %v", err)
	}
	statement.Close()
	if refreshes != 1 || executor.catalog.Current().Generation() != fresh.Generation() {
		t.Fatalf("refreshes=%d", refreshes)
	}

	_, err = session.Prepare(t.Context(), `SELECT nope FROM accounts WHERE id = ?`)
	var undefined *sqlast.UndefinedColumnError
	if !errors.As(err, &undefined) || undefined.Msg != `column "nope" does not exist` {
		t.Fatalf("undeclared column: %v", err)
	}
	if refreshes != 2 {
		t.Fatalf("refreshes=%d, want one per undefined column", refreshes)
	}
}
