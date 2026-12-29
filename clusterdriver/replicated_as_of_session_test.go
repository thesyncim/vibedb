package clusterdriver

import (
	"context"
	"errors"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/pkg/hlc"
	"github.com/thesyncim/vibedb/query"
)

func TestReplicatedAsOfReadSessionReconstructsHistoricalSnapshot(t *testing.T) {
	_, db, binding, _ := prepareReplicatedTestRoot(t, "sql-as-of-cut", false)
	base := requireReplicatedShardStoreBind(t, db, binding, "docs")
	bootstrap := testReplicatedApplyBootstrap()
	claim, _, err := db.OpenReplicatedApply(base, bootstrap, testReplicatedApplyOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer claim.Close()
	if _, err = claim.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)
	if _, err := claim.ArmAsOf(); err != nil {
		t.Fatalf("ArmAsOf: %v", err)
	}

	wall := int64(1_700_000_000_000_000_000)
	nextMeta := func(index uint64, step int64) raftmodel.ApplyMeta {
		wall += step
		meta := testReplicatedApplyMeta(index)
		meta.Stamp = raftmodel.EntryStamp{Form: raftmodel.EntryStampAbsolute, Wall: wall}
		return meta
	}

	seq := uint64(1)
	index := uint64(2)

	put := func(document string) {
		t.Helper()
		seq++
		index++
		command := testReplicatedApplyCommand(base, epoch, seq, replication.Mutation{
			Kind:  replication.MutationPut,
			Key:   testReplicatedApplyKey(t, db, []byte(document)),
			Value: []byte(document),
		})
		if _, err := claim.ApplyNormal(nextMeta(index, 10_000_000), command); err != nil {
			t.Fatal(err)
		}
	}
	del := func(document string) {
		t.Helper()
		seq++
		index++
		command := testReplicatedApplyCommand(base, epoch, seq, replication.Mutation{
			Kind: replication.MutationDelete,
			Key:  testReplicatedApplyKey(t, db, []byte(document)),
		})
		if _, err := claim.ApplyNormal(nextMeta(index, 10_000_000), command); err != nil {
			t.Fatal(err)
		}
	}

	// Historical state at T1:
	//   a: 10 (untouched after T1)
	//   b: 20 (updated to 200, then 250 after T1)
	//   c: 30 (deleted after T1)
	put(`{"id":"a","value":10}`)
	put(`{"id":"b","value":20}`)
	put(`{"id":"c","value":30}`)
	t1 := hlc.Timestamp{WallTime: wall, Logical: 0}

	// Post-T1 mutations:
	//   b updated twice (20 -> 200 -> 250)
	//   c deleted
	//   d inserted (40)
	//   e inserted then deleted (transient post-T1 key)
	put(`{"id":"b","value":200}`)
	put(`{"id":"b","value":250}`)
	del(`{"id":"c","value":30}`)
	put(`{"id":"d","value":40}`)
	put(`{"id":"e","value":50}`)
	del(`{"id":"e","value":50}`)

	// Advance closed timestamp past T1 via an empty stamped Raft entry.
	index++
	if _, err := claim.ApplyNormal(nextMeta(index, 5_000_000_000), nil); err != nil {
		t.Fatalf("advance closed timestamp: %v", err)
	}

	var asOfCut replicatedstate.AsOfReadCut
	if err := claim.DataReadCutAsOfInto(nil, t1, index, &asOfCut); err != nil {
		t.Fatalf("DataReadCutAsOfInto: %v", err)
	}
	defer asOfCut.Close()

	ctx := context.Background()
	reader, err := claim.NewAsOfReadSession(ctx, &asOfCut, query.ExecOptions{})
	if err != nil {
		t.Fatalf("NewAsOfReadSession: %v", err)
	}
	defer reader.Close()

	for _, tc := range []struct {
		sql  string
		want string
	}{
		{`SELECT COUNT(*) FROM docs`, "3"},
		{`SELECT SUM(value) FROM docs`, "60"},
		{`SELECT value FROM docs WHERE id = 'a'`, "10"},
		{`SELECT value FROM docs WHERE id = 'b'`, "20"},
		{`SELECT value FROM docs WHERE id = 'c'`, "30"},
		{`SELECT COUNT(*) FROM docs WHERE id = 'd'`, "0"},
		{`SELECT COUNT(*) FROM docs WHERE id = 'e'`, "0"},
		{`SELECT value FROM docs ORDER BY value DESC LIMIT 1`, "30"},
		{`SELECT a.value FROM docs a JOIN docs b ON a.id = b.id WHERE a.id = 'b'`, "20"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			p, err := reader.Prepare(ctx, tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			var cur sqldriver.Cursor
			defer cur.Close()
			if err := p.QueryInto(ctx, nil, &cur); err != nil {
				t.Fatal(err)
			}
			if !cur.Next() {
				t.Fatalf("no row returned for %q", tc.sql)
			}
			if got := string(cur.Cell(0).AppendJSON(nil)); got != tc.want {
				t.Fatalf("%q = %s, want %s", tc.sql, got, tc.want)
			}
			if cur.Next() {
				t.Fatalf("unexpected second row for %q", tc.sql)
			}
		})
	}

	// The physical tree holds the newer rows, so stored columns must not leave it.
	for _, sql := range []string{`SELECT id, value FROM docs`, `SELECT id, value FROM docs WHERE id >= 'a' AND id < 'z'`} {
		p, err := reader.Prepare(ctx, sql)
		if err != nil {
			t.Fatal(err)
		}
		var cur Cursor
		if err := p.QueryInto(ctx, nil, &cur); err != nil {
			t.Fatal(err)
		}
		var rows []string
		for cur.Next() {
			var b strings.Builder
			for i := range p.Columns() {
				b.Write(cur.Cell(i).AppendJSON(nil))
				b.WriteByte('|')
			}
			rows = append(rows, b.String())
		}
		_ = cur.Close()
		if got := strings.Join(rows, " "); got != `"a"|10| "b"|20| "c"|30|` {
			t.Fatalf("%s = %s", sql, got)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
	}

	// Read-only enforcement on AsOf session.
	if _, err := reader.Prepare(ctx, `DELETE FROM docs`); !errors.Is(err, sqldriver.ErrReadOnlyTransaction) {
		t.Fatalf("write on AsOf session = %v, want ErrReadOnlyTransaction", err)
	}
	// Current latest DataReadCut MUST still reflect post-T1 state (a=10, b=250, d=40 => sum=300, count=3).
	var latest replicatedstate.DataReadCut
	if err := claim.DataReadCutInto(nil, index, &latest); err != nil {
		t.Fatal(err)
	}
	defer latest.Close()
	latestReader, err := claim.NewDataReadSession(ctx, &latest, query.ExecOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer latestReader.Close()
	p, err := latestReader.Prepare(ctx, `SELECT SUM(value) FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var cur sqldriver.Cursor
	defer cur.Close()
	if err := p.QueryInto(ctx, nil, &cur); err != nil {
		t.Fatal(err)
	}
	if !cur.Next() || string(cur.Cell(0).AppendJSON(nil)) != "300" {
		t.Fatalf("latest SUM(value) != 300")
	}
}
