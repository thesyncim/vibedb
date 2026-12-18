package vibedb_test

import (
	"testing"

	"github.com/thesyncim/vibedb"
)

func TestRemoteOwnedPortalSchemaSurvivesSessionClose(t *testing.T) {
	db, p, _ := remoteReport(t)
	if err := db.Begin(t.Context(), vibedb.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	var rows vibedb.Cursor
	if err := p.QueryInto(t.Context(), nil, &rows); err != nil {
		t.Fatal(err)
	}
	if ok, err := rows.NextResultSet(); !ok || err != nil {
		t.Fatalf("first portal: %v %v", ok, err)
	}
	owned := rows.AppendSchema(nil)
	if ok, err := rows.NextResultSet(); !ok || err != nil {
		t.Fatalf("second portal: %v %v", ok, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if len(owned) != 1 || owned[0].Header != "id" {
		t.Fatalf("owned schema changed: %v", owned)
	}
	if rows.Next() || rows.Columns() != nil {
		t.Fatal("remote session did not retire active cursor")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}
