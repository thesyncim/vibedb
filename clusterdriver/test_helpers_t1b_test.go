package clusterdriver

import (
	stdsql "database/sql"
	"testing"
)

func cloneIndexMeta(source []indexMeta) []indexMeta {
	if len(source) == 0 {
		return nil
	}
	out := make([]indexMeta, len(source))
	for i := range source {
		out[i] = source[i]
		if len(source[i].Paths) != 0 {
			out[i].Paths = append([]string(nil), source[i].Paths...)
		}
	}
	return out
}

func assertSurfaceCount(t *testing.T, db *stdsql.DB, statement string, want int64) {
	t.Helper()
	var got int64
	if err := db.QueryRow(statement).Scan(&got); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
	if got != want {
		t.Fatalf("%s = %d, want %d", statement, got, want)
	}
}
