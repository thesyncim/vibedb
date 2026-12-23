package gateway

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/replication"
)

func directMutationBatchRequest(t testing.TB, n int) ReplicatedDirectMutation {
	t.Helper()
	req := directMutationAllocationFixture(t)
	statuses := [4]string{"pending", "paid", "shipped", "done"}
	regions := [3]string{"us-east", "eu-west", "ap-south"}
	muts := make([]replication.Mutation, n)
	for i := range n {
		muts[i] = replication.Mutation{
			Kind: replication.MutationPut,
			Key:  []byte(fmt.Sprintf("ord/%06d", i)),
			Value: []byte(fmt.Sprintf(
				`{"amount":%d,"currency":"USD","customer":"cust-%05d","id":%d,"region":"%s","status":"%s","tenant":"acme-corp"}`,
				100+i*7, i%250, 10000+i, regions[i%len(regions)], statuses[i%len(statuses)],
			)),
		}
	}
	req.Target.Batches = []replication.RelationMutationBatch{{
		Relation:  1,
		Mutations: muts,
	}}
	return req
}

func TestDirectMutationCompactBatchEncodeAndZeroAllocs(t *testing.T) {
	var ws directMutationEncodeWorkspace
	dst := make([]byte, 0, 64<<10)

	// 1-row and 4-row OLTP stay byte-identical raw (zero overhead).
	for _, n := range []int{1, 4} {
		req := directMutationBatchRequest(t, n)
		raw, _, err := appendReplicatedDirectMutationCommandPrepared(nil, nil, req)
		if err != nil {
			t.Fatalf("raw n=%d: %v", n, err)
		}
		got, _, err := appendReplicatedDirectMutationCommandPrepared(dst[:0], &ws, req)
		if err != nil {
			t.Fatalf("prepared n=%d: %v", n, err)
		}
		if !bytes.Equal(got, raw) {
			t.Fatalf("n=%d changed raw bytes", n)
		}
		view, err := replication.OpenCommand(got)
		if err != nil || view.IsCompactBatches() {
			t.Fatalf("n=%d view: compact=%v err=%v", n, view.IsCompactBatches(), err)
		}
	}

	// 16-row and 100-row batches use RMB1 compact framing and shrink dramatically.
	for _, n := range []int{16, 100} {
		req := directMutationBatchRequest(t, n)
		raw, _, err := appendReplicatedDirectMutationCommandPrepared(nil, nil, req)
		if err != nil {
			t.Fatalf("raw n=%d: %v", n, err)
		}
		got, _, err := appendReplicatedDirectMutationCommandPrepared(dst[:0], &ws, req)
		if err != nil {
			t.Fatalf("prepared n=%d: %v", n, err)
		}
		if len(got) >= len(raw) {
			t.Fatalf("n=%d compact=%d >= raw=%d", n, len(got), len(raw))
		}
		view, err := replication.OpenCommand(got)
		if err != nil {
			t.Fatalf("OpenCommand n=%d: %v", n, err)
		}
		if !view.IsCompactBatches() || view.MutationCount() != n {
			t.Fatalf("n=%d compact=%v count=%d", n, view.IsCompactBatches(), view.MutationCount())
		}
		pct := 100.0 * float64(len(raw)-len(got)) / float64(len(raw))
		t.Logf("DirectMutate rows=%d: raw=%dB compact=%dB (-%.1f%%)", n, len(raw), len(got), pct)
	}

	// Warm zero-alloc gates on BOTH 1-row (raw) and 100-row (RMB1).
	for _, n := range []int{1, 100} {
		req := directMutationBatchRequest(t, n)
		dst, _, err := appendReplicatedDirectMutationCommandPrepared(dst[:0], &ws, req)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := replication.OpenCommand(dst); err != nil {
			t.Fatal(err)
		}
		allocs := testing.AllocsPerRun(200, func() {
			var e error
			dst, _, e = appendReplicatedDirectMutationCommandPrepared(dst[:0], &ws, req)
			if e != nil {
				t.Fatal(e)
			}
		})
		if allocs != 0 {
			t.Fatalf("appendReplicatedDirectMutationCommandPrepared rows=%d allocs=%v, want 0", n, allocs)
		}
	}
}

func TestLiveRF3CompactBatchInsertAndReplay(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	c := openSQLDiagnosticWireSession(t, h.server)

	// Measure the 100-row direct-mutation envelope bytes before/after RMB1.
	req := directMutationBatchRequest(t, 100)
	rawBytes, _, err := appendReplicatedDirectMutationCommandPrepared(nil, nil, req)
	if err != nil {
		t.Fatal(err)
	}
	var ws directMutationEncodeWorkspace
	cmpBytes, _, err := appendReplicatedDirectMutationCommandPrepared(nil, &ws, req)
	if err != nil {
		t.Fatal(err)
	}
	view, err := replication.OpenCommand(cmpBytes)
	if err != nil {
		t.Fatalf("OpenCommand compact: %v", err)
	}
	if !view.IsCompactBatches() {
		t.Fatal("expected IsCompactBatches() == true for 100-row batch")
	}
	t.Logf("100-row Raft command: raw=%dB compact=%dB (-%.1f%%)",
		len(rawBytes), len(cmpBytes), 100.0*float64(len(rawBytes)-len(cmpBytes))/float64(len(rawBytes)))

	// Insert 120 rows across a real 3-node RF3 cluster over PGWire (triggers RMB1
	// live on DirectMutate!).
	const rows = 120
	var b strings.Builder
	b.WriteString("INSERT INTO messages (id, n) VALUES ")
	for i := range rows {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "('rmb-%04d', %d)", i, i)
	}
	wireRequireOK(t, c.query(t, b.String()), 'I')

	got := wireRows(t, c.query(t, `SELECT COUNT(*), MIN(n), MAX(n), SUM(n) FROM messages`))
	wantSum := (rows - 1) * rows / 2
	if len(got) != 1 || got[0][0] != fmt.Sprint(rows) || got[0][1] != "0" ||
		got[0][2] != fmt.Sprint(rows-1) || got[0][3] != fmt.Sprint(wantSum) {
		t.Fatalf("aggregate mismatch: got=%v want=[%d 0 %d %d]", got, rows, rows-1, wantSum)
	}

	// Verify duplicate batch fails closed with 23505 (no silent overwrite).
	requireWireSQLState(t, "duplicate RMB1 insert", c.query(t, b.String()), "23505")
}

func BenchmarkDirectMutationCompactEncode(b *testing.B) {
	for _, n := range []int{1, 16, 100, 1000} {
		req := directMutationBatchRequest(b, n)
		raw, _, err := appendReplicatedDirectMutationCommandPrepared(nil, nil, req)
		if err != nil {
			b.Fatal(err)
		}
		var ws directMutationEncodeWorkspace
		cmp, _, err := appendReplicatedDirectMutationCommandPrepared(nil, &ws, req)
		if err != nil {
			b.Fatal(err)
		}
		view, err := replication.OpenCommand(cmp)
		if err != nil {
			b.Fatal(err)
		}
		rawDst := make([]byte, 0, len(raw)+64)
		cmpDst := make([]byte, 0, len(raw)+64)
		b.Run(fmt.Sprintf("raw/rows=%d", n), func(b *testing.B) {
			b.ReportMetric(float64(len(raw))/float64(n), "wire_B/row")
			b.ReportAllocs()
			for b.Loop() {
				var e error
				rawDst, _, e = appendReplicatedDirectMutationCommandPrepared(rawDst[:0], nil, req)
				if e != nil {
					b.Fatal(e)
				}
			}
		})
		b.Run(fmt.Sprintf("compact=%v/rows=%d", view.IsCompactBatches(), n), func(b *testing.B) {
			b.ReportMetric(float64(len(cmp))/float64(n), "wire_B/row")
			b.ReportAllocs()
			for b.Loop() {
				var e error
				cmpDst, _, e = appendReplicatedDirectMutationCommandPrepared(cmpDst[:0], &ws, req)
				if e != nil {
					b.Fatal(e)
				}
			}
		})
	}
}
