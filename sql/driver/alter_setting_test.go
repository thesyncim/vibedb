//go:build !noext

package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/settings"
)

func TestAlterSettingEmbeddedPersists(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	ctx := context.Background()
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`CREATE ROLE alice WITH LOGIN`,
		`ALTER SYSTEM SET hnsw.ef_search = 77`,
		`ALTER ROLE alice SET statement_timeout = '5s'`,
		`ALTER ROLE ALL SET myapp.tenant = 'acme'`,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	for stmt, code := range map[string]string{
		`ALTER SYSTEM SET hnsw.ef_search = 0`:          settings.SQLStateInvalidParameterValue,
		`ALTER DATABASE app SET statement_timeout = 1`: settings.SQLStateUndefinedObject,
		`ALTER ROLE nobody SET statement_timeout = 1`:  settings.SQLStateUndefinedObject,
		`ALTER SYSTEM SET integer_datetimes = off`:     settings.SQLStateCantChangeRuntimeParam,
		`ALTER ROLE alice SET no_such_parameter = 'x'`: settings.SQLStateUndefinedObject,
	} {
		_, err := db.ExecContext(ctx, stmt)
		var se *settings.Error
		if !errors.As(err, &se) || se.Code != code {
			t.Errorf("%s: error %v, want %s", stmt, err, code)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cn.Close()
	var ef int
	if err := cn.Raw(func(dc any) error {
		ef = dc.(*conn).effectiveHNSWEfSearch()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if ef != 77 {
		t.Fatalf("reopened connection hnsw.ef_search = %d, want the ALTER SYSTEM default 77", ef)
	}
	if _, err := cn.ExecContext(ctx, `DROP ROLE alice`); err != nil {
		t.Fatal(err)
	}
	if _, err := cn.ExecContext(ctx, `ALTER SYSTEM RESET ALL`); err != nil {
		t.Fatal(err)
	}
	if err := cn.Raw(func(dc any) error {
		c := dc.(*conn)
		c.db.mu.Lock()
		defer c.db.mu.Unlock()
		cat := c.db.catalog.Settings
		if len(cat.System) != 0 || len(cat.DBRole) != 1 || cat.DBRole[0].Role != "" {
			t.Errorf("catalog after DROP ROLE and RESET ALL = %+v", cat)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
