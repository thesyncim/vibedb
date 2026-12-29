package repldriver

import (
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestClusterCoveringIndexAndLocator(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want bool
	}{
		{`CREATE INDEX a ON t (x) INCLUDE (y, z)`, true},
		{`CREATE INDEX a ON t (x)`, false},
		{`CREATE UNIQUE INDEX a ON t (x) INCLUDE (y)`, false},
	} {
		stmt, err := sqlast.ParseStatement(tc.sql)
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if got := ClusterCoveringIndex(stmt.CreateIndex); got != tc.want {
			t.Fatalf("ClusterCoveringIndex(%q) = %v, want %v", tc.sql, got, tc.want)
		}
	}
	if locator, ok := CoveringIndexLocator([]string{"/id"}, []string{"/b", "/id", "/a"}); !ok || len(locator) != 3 || locator[0] != "/id" || locator[1] != "/b" || locator[2] != "/a" {
		t.Fatalf("CoveringIndexLocator = %v, %t; want [/id /b /a], true", locator, ok)
	}
	if _, ok := CoveringIndexLocator([]string{"/id"}, []string{"/a", "/b", "/c", "/d", "/e", "/f", "/g", "/h"}); ok {
		t.Fatal("CoveringIndexLocator accepted locator wider than ClusterKeyspaceWidth")
	}
}
