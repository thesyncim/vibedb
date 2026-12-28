package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/sql/driver"
)

// countingParticipants counts participant round trips: one per point read,
// batched read and key page.
type countingParticipants struct {
	*ShardParticipantAdapter
	points, batches, pages atomic.Int64
	wireBytes              atomic.Int64  // keys and values a reply carries
	latency                time.Duration // simulated network round trip
}

func (c *countingParticipants) wait() {
	if c.latency > 0 {
		time.Sleep(c.latency)
	}
}

func (c *countingParticipants) ReadMVCC(ctx context.Context, groupID uint64, key []byte, cut hlc.ReadCut, txnID uint64) (distributedtxn.ParticipantReadResult, error) {
	c.points.Add(1)
	c.wait()
	return c.ShardParticipantAdapter.ReadMVCC(ctx, groupID, key, cut, txnID)
}

func (c *countingParticipants) ReadMVCCBatch(ctx context.Context, groupID uint64, keys [][]byte, cut hlc.ReadCut, txnID uint64) ([]distributedtxn.ParticipantReadResult, error) {
	c.batches.Add(1)
	c.wait()
	out := make([]distributedtxn.ParticipantReadResult, len(keys))
	n := 0
	for i, key := range keys {
		res, err := c.ShardParticipantAdapter.ReadMVCC(ctx, groupID, key, cut, txnID)
		if err != nil {
			return nil, err
		}
		out[i] = res
		n += len(res.Value) + 1
	}
	c.wireBytes.Add(int64(n))
	return out, nil
}

func (c *countingParticipants) ReadMVCCBatchInto(ctx context.Context, groupID uint64, keys [][]byte, cut hlc.ReadCut, txnID uint64, scratch *distributedtxn.ScanScratch) ([]distributedtxn.ParticipantReadResult, error) {
	c.batches.Add(1)
	c.wait()
	out, err := c.ShardParticipantAdapter.ReadMVCCBatchInto(ctx, groupID, keys, cut, txnID, scratch)
	if err != nil {
		return nil, err
	}
	n := 0
	for i := range out {
		n += len(out[i].Value) + 1
	}
	c.wireBytes.Add(int64(n))
	return out, nil
}

func (c *countingParticipants) ScanKeyPageInto(ctx context.Context, groupID uint64, prefix, after []byte, limit int, scratch *distributedtxn.ScanScratch) ([][]byte, []byte, error) {
	c.pages.Add(1)
	c.wait()
	keys, next, err := c.ShardParticipantAdapter.ScanKeyPageInto(ctx, groupID, prefix, after, limit, scratch)
	n := len(next)
	for _, k := range keys {
		n += len(k)
	}
	c.wireBytes.Add(int64(n))
	return keys, next, err
}

func (c *countingParticipants) reset() {
	c.points.Store(0)
	c.batches.Store(0)
	c.pages.Store(0)
	c.wireBytes.Store(0)
}

type clusterAccessHarness struct {
	exec  *Executor
	snap  *Snapshot
	coord *distributedtxn.InteractiveCoordinator
	parts *countingParticipants
}

func newClusterAccessHarness(t *testing.T) *clusterAccessHarness {
	t.Helper()
	exec, snap := buildFKTestSnapshot(t, []struct {
		name string
		ddl  string
	}{{"items", `CREATE TABLE items (id TEXT PRIMARY KEY, n INTEGER)`}}, false)
	parts := &countingParticipants{ShardParticipantAdapter: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore())}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: parts,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	return &clusterAccessHarness{exec: exec, snap: snap, coord: coord, parts: parts}
}

func (h *clusterAccessHarness) begin(t testing.TB, ws *DistributedTxWorkspace) (*DistributedTxSession, *clusterTable) {
	t.Helper()
	s, err := h.exec.BeginDistributedTxInto(context.Background(), h.coord, driver.TxOptions{}, ws)
	if err != nil {
		t.Fatal(err)
	}
	table, err := s.newClusterTable(h.snap, "items")
	if err != nil {
		t.Fatal(err)
	}
	return s, table
}

func insertRow(ctx context.Context, w tableaccess.Writer, key, doc []byte) error {
	var c tableaccess.Changes
	c.Insert(key, doc)
	_, err := w.Apply(ctx, &c)
	return err
}

func deleteRow(ctx context.Context, w tableaccess.Writer, key []byte) error {
	var c tableaccess.Changes
	c.Delete(key, nil)
	_, err := w.Apply(ctx, &c)
	return err
}

func itemKey(i int) []byte {
	k, _ := orderedkey.AppendStringString(nil, fmt.Sprintf("k%04d", i), orderedkey.Ascending)
	return k
}

func itemDoc(i int) []byte { return []byte(fmt.Sprintf(`{"id":"k%04d","n":%d}`, i, i)) }

func TestClusterTableAccessContract(t *testing.T) {
	ctx := context.Background()
	h := newClusterAccessHarness(t)
	const rows = 200
	var ws DistributedTxWorkspace
	s, table := h.begin(t, &ws)
	for i := range rows {
		if err := insertRow(ctx, table, itemKey(i), itemDoc(i)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	s, table = h.begin(t, &ws)
	keys := make([][]byte, rows+1)
	for i := range rows {
		keys[i] = itemKey(i)
	}
	keys[rows] = itemKey(rows + 7) // missing
	found := make([]bool, len(keys))
	var batch tableaccess.RowBatch
	h.parts.reset()
	if err := table.Get(ctx, keys, &batch, found); err != nil {
		t.Fatal(err)
	}
	if batch.Len() != rows || found[rows] {
		t.Fatalf("Get found %d rows, missing key found=%v", batch.Len(), found[rows])
	}
	for i := range rows {
		if !found[i] || string(batch.Key(i)) != string(keys[i]) || string(batch.Doc(i)) != string(itemDoc(i)) {
			t.Fatalf("row %d: found=%v key=%q doc=%s", i, found[i], batch.Key(i), batch.Doc(i))
		}
	}
	shards := int64(len(table.tableShards()))
	if got := h.parts.batches.Load(); got > shards || h.parts.points.Load() != 0 {
		t.Fatalf("Get of %d keys took %d batched and %d point reads over %d shards, want at most one batch per shard",
			len(keys), got, h.parts.points.Load(), shards)
	}
	t.Logf("Get %d keys: %d round trips over %d shards", len(keys), h.parts.batches.Load()+h.parts.points.Load(), shards)

	// Own writes are visible to the scan; deleted rows are not.
	for i := 0; i < rows; i += 2 {
		if err := deleteRow(ctx, table, itemKey(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := insertRow(ctx, table, itemKey(rows+1), itemDoc(rows+1)); err != nil {
		t.Fatal(err)
	}
	h.parts.reset()
	seen := map[string]string{}
	err := table.Scan(ctx, tableaccess.Span{}, nil, 16, func(b *tableaccess.RowBatch) error {
		if b.Len() > 16 {
			t.Fatalf("batch of %d rows, want at most 16", b.Len())
		}
		for i := range b.Len() {
			seen[string(b.Key(i))] = string(b.Doc(i))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(seen) != rows/2+1 {
		t.Fatalf("scan saw %d rows, want %d", len(seen), rows/2+1)
	}
	for i := 1; i < rows; i += 2 {
		if seen[string(itemKey(i))] != string(itemDoc(i)) {
			t.Fatalf("scan missed row %d", i)
		}
	}
	if seen[string(itemKey(rows+1))] != string(itemDoc(rows+1)) {
		t.Fatal("scan missed the transaction's own insert")
	}
	t.Logf("scan: %d key pages, %d batched reads, %d point reads", h.parts.pages.Load(), h.parts.batches.Load(), h.parts.points.Load())

	// A bounded span and an early stop.
	n := 0
	span := tableaccess.Span{Lower: itemKey(51), Upper: itemKey(61)}
	if err := table.Scan(ctx, span, nil, 0, func(b *tableaccess.RowBatch) error {
		for i := range b.Len() {
			if !span.Contains(b.Key(i)) {
				t.Fatalf("row %q outside span", b.Key(i))
			}
		}
		n += b.Len()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if n != 5 {
		t.Fatalf("span scan saw %d rows, want 5", n)
	}
	if err := table.Scan(ctx, tableaccess.Span{}, nil, 1, func(*tableaccess.RowBatch) error { return tableaccess.ErrStop }); err != nil {
		t.Fatal(err)
	}
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestClusterTableAccessWarmedGetAllocations(t *testing.T) {
	ctx := context.Background()
	h := newClusterAccessHarness(t)
	var ws DistributedTxWorkspace
	s, table := h.begin(t, &ws)
	for i := range 64 {
		if err := insertRow(ctx, table, itemKey(i), itemDoc(i)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	s, table = h.begin(t, &ws)
	defer s.Rollback(ctx)
	keys := make([][]byte, 64)
	for i := range keys {
		keys[i] = itemKey(i)
	}
	found := make([]bool, len(keys))
	var batch tableaccess.RowBatch
	get := func() {
		batch.Reset()
		if err := table.Get(ctx, keys, &batch, found); err != nil {
			t.Fatal(err)
		}
	}
	get()
	// The adapter's own work is allocation-free; what remains is the
	// transaction's read path and the test participant store.
	t.Logf("warmed Get of %d keys: %.0f allocs", len(keys), testing.AllocsPerRun(20, get))
}

func BenchmarkClusterTableAccessGet(b *testing.B) {
	ctx := context.Background()
	h := newClusterAccessHarness(&testing.T{})
	var ws DistributedTxWorkspace
	s, table := h.begin(b, &ws)
	const n = 256
	for i := range n {
		if err := insertRow(ctx, table, itemKey(i), itemDoc(i)); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := s.Commit(ctx); err != nil {
		b.Fatal(err)
	}
	keys := make([][]byte, n)
	rowKeys := make([][]byte, n)
	groups := make([]uint64, n)
	for i := range keys {
		keys[i] = itemKey(i)
		rowKeys[i] = append(append([]byte(nil), table.prefix...), keys[i]...)
		groups[i], _ = table.route(keys[i])
	}
	found := make([]bool, n)
	var batch tableaccess.RowBatch
	b.Run("contract", func(b *testing.B) {
		s, table := h.begin(b, &ws)
		defer s.Rollback(ctx)
		h.parts.reset()
		b.ReportAllocs()
		for b.Loop() {
			batch.Reset()
			if err := table.Get(ctx, keys, &batch, found); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(h.parts.batches.Load()+h.parts.points.Load())/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/key")
	})
	b.Run("per-key-read", func(b *testing.B) {
		s, _ := h.begin(b, &ws)
		defer s.Rollback(ctx)
		h.parts.reset()
		b.ReportAllocs()
		for b.Loop() {
			for i := range rowKeys {
				if _, _, err := s.txn.Read(ctx, groups[i], rowKeys[i]); err != nil {
					b.Fatal(err)
				}
			}
		}
		b.ReportMetric(float64(h.parts.batches.Load()+h.parts.points.Load())/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/key")
	})
}

func TestClusterTableAccessTxn(t *testing.T) {
	ctx := context.Background()
	h := newClusterAccessHarness(t)
	open := func() tableaccess.Txn {
		s, err := h.exec.BeginDistributedTxInto(ctx, h.coord, driver.TxOptions{}, new(DistributedTxWorkspace))
		if err != nil {
			t.Fatal(err)
		}
		return s.TableAccess(h.snap)
	}
	count := func(x tableaccess.Txn) int {
		r, err := x.Reader("items")
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		if err := r.Scan(ctx, tableaccess.Span{}, nil, 0, func(b *tableaccess.RowBatch) error { n += b.Len(); return nil }); err != nil {
			t.Fatal(err)
		}
		return n
	}
	x := open()
	w, err := x.Writer("items")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 10 {
		if err := insertRow(ctx, w, itemKey(i), itemDoc(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := x.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := x.Reader("items"); err != tableaccess.ErrTxnDone {
		t.Fatalf("Reader after Commit: %v", err)
	}
	x = open()
	w, _ = x.Writer("items")
	if err := deleteRow(ctx, w, itemKey(0)); err != nil {
		t.Fatal(err)
	}
	if n := count(x); n != 9 {
		t.Fatalf("own delete: %d rows, want 9", n)
	}
	if err := x.Rollback(); err != nil {
		t.Fatal(err)
	}
	if n := count(open()); n != 10 {
		t.Fatalf("after rollback: %d rows, want 10", n)
	}
	if _, err := open().Reader("missing"); err != tableaccess.ErrUnknownTable {
		t.Fatalf("unknown table: %v", err)
	}
}

// BenchmarkClusterTableAccessScan compares the contract scan, which reads all
// shards' pages in parallel rounds, with the serial shard-after-shard table
// walk, under a simulated 200us network round trip.
func BenchmarkClusterTableAccessScan(b *testing.B) {
	ctx := context.Background()
	h := newClusterAccessHarness(&testing.T{})
	var ws DistributedTxWorkspace
	s, table := h.begin(b, &ws)
	const n = 2048
	for i := range n {
		if err := insertRow(ctx, table, itemKey(i), itemDoc(i)); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := s.Commit(ctx); err != nil {
		b.Fatal(err)
	}
	h.parts.latency = 200 * time.Microsecond
	report := func(b *testing.B, rows int) {
		if rows != n {
			b.Fatalf("scanned %d rows, want %d", rows, n)
		}
		trips := h.parts.batches.Load() + h.parts.points.Load() + h.parts.pages.Load()
		b.ReportMetric(float64(trips)/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	}
	b.Run("contract-parallel", func(b *testing.B) {
		s, table := h.begin(b, &ws)
		defer s.Rollback(ctx)
		h.parts.reset()
		rows := 0
		b.ReportAllocs()
		for b.Loop() {
			rows = 0
			if err := table.Scan(ctx, tableaccess.Span{}, nil, 0, func(batch *tableaccess.RowBatch) error {
				rows += batch.Len()
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
		report(b, rows)
	})
	b.Run("serial-table-walk", func(b *testing.B) {
		s, _ := h.begin(b, &ws)
		defer s.Rollback(ctx)
		h.parts.reset()
		rows := 0
		b.ReportAllocs()
		for b.Loop() {
			rows = 0
			if err := s.forEachTableRow(ctx, h.snap, "items", func(distributedCandidateRow) error {
				rows++
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
		report(b, rows)
	})
}

// wideDoc is a twelve-column row.
func wideDoc(i int) []byte {
	return []byte(fmt.Sprintf(`{"id":"k%04d","n":%d,"c2":"alpha-%04d","c3":%d,"c4":"bravo-%04d","c5":%d.5,`+
		`"c6":"charlie-%04d","c7":true,"c8":"delta-%04d","c9":%d,"c10":"echo-%04d","c11":null}`,
		i, i, i, i*3, i, i, i, i, i*7, i))
}

// BenchmarkClusterTableAccessScanPushdown scans 2048 twelve-column rows over
// two shards at a simulated 200us round trip with a 1%-selective filter
// (n < 21) projecting two of the twelve columns. wire-B/op counts the keys
// and values participant replies carry.
func BenchmarkClusterTableAccessScanPushdown(b *testing.B) {
	ctx := context.Background()
	h := newClusterAccessHarness(&testing.T{})
	var ws DistributedTxWorkspace
	s, table := h.begin(b, &ws)
	const n = 2048
	for i := range n {
		if err := insertRow(ctx, table, itemKey(i), wideDoc(i)); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := s.Commit(ctx); err != nil {
		b.Fatal(err)
	}
	h.parts.latency = 200 * time.Microsecond
	filter := []tableaccess.Term{{Column: 0, Op: tableaccess.OpLT, Kind: tableaccess.LitNumber, Lit: []byte("21")}}
	push, _ := tableaccess.NewPushdown([]string{"n", "id"}, filter, nil)
	project, _ := tableaccess.NewPushdown([]string{"n", "id"}, filter, []int{1, 0})
	for _, c := range []struct {
		name string
		push *tableaccess.Pushdown
	}{{"none", nil}, {"filter", push}, {"filter-project", project}} {
		b.Run(c.name, func(b *testing.B) {
			s, table := h.begin(b, &ws)
			defer s.Rollback(ctx)
			h.parts.reset()
			rows, delivered := 0, 0
			b.ReportAllocs()
			for b.Loop() {
				rows = 0
				if err := table.Scan(ctx, tableaccess.Span{}, c.push, 0, func(batch *tableaccess.RowBatch) error {
					rows += batch.Len()
					for i := range batch.Len() {
						delivered += len(batch.Key(i)) + len(batch.Doc(i))
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
			}
			if want := map[bool]int{true: n, false: 21}[c.push == nil]; rows != want {
				b.Fatalf("scanned %d rows, want %d", rows, want)
			}
			trips := h.parts.batches.Load() + h.parts.points.Load() + h.parts.pages.Load()
			b.ReportMetric(float64(trips)/float64(b.N), "roundtrips/op")
			b.ReportMetric(float64(h.parts.wireBytes.Load())/float64(b.N), "wire-B/op")
			b.ReportMetric(float64(delivered)/float64(b.N), "delivered-B/op")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		})
	}
}

func TestClusterTableOpenScanPauseResumeAndRewind(t *testing.T) {
	ctx := context.Background()
	h := newClusterAccessHarness(t)
	var ws DistributedTxWorkspace
	s, table := h.begin(t, &ws)
	const n = 120
	for i := range n {
		if err := insertRow(ctx, table, itemKey(i), fmt.Appendf(nil, `{"id":"k%04d","n":%d}`, i, i)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	s, table = h.begin(t, &ws)
	defer s.Rollback(ctx)
	// Gateway statements run under a savepoint so distributedtxn keeps the
	// write-log history that fenced scans and Rewind read through.
	if err := s.txn.Savepoint(ctx, "stmt"); err != nil {
		t.Fatal(err)
	}
	cur, err := table.OpenScan(tableaccess.Span{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close()

	var first, rest, rewound []string
	var kept tableaccess.RowBatch
	more, err := cur.Next(ctx, 7, func(b *tableaccess.RowBatch) error {
		if b.Len() == 0 || b.Len() > 7 {
			t.Fatalf("batch of %d rows, want 1..7", b.Len())
		}
		b.Take(&kept)
		for i := range kept.Len() {
			first = append(first, fmt.Sprintf("%s=%s", kept.Key(i), kept.Doc(i)))
		}
		return tableaccess.ErrStop
	})
	if err != nil || !more || len(first) != 7 {
		t.Fatalf("first pause: more=%v len=%d err=%v", more, len(first), err)
	}

	// Stage writes while cursor is paused: they must stay invisible on resume AND rewind.
	if err := insertRow(ctx, table, itemKey(n+1), []byte(`{"id":"new","n":999}`)); err != nil {
		t.Fatal(err)
	}
	var upd tableaccess.Changes
	upd.Update(itemKey(0), nil, itemKey(0), []byte(`{"id":"k0000","n":999}`))
	if _, err := table.Apply(ctx, &upd); err != nil {
		t.Fatal(err)
	}
	if err := deleteRow(ctx, table, itemKey(1)); err != nil {
		t.Fatal(err)
	}

	for {
		m, err := cur.Next(ctx, 11, func(b *tableaccess.RowBatch) error {
			if b.Len() == 0 || b.Len() > 11 {
				t.Fatalf("batch of %d rows, want 1..11", b.Len())
			}
			b.Take(&kept)
			for i := range kept.Len() {
				rest = append(rest, fmt.Sprintf("%s=%s", kept.Key(i), kept.Doc(i)))
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if !m {
			break
		}
	}
	all := append(slices.Clone(first), rest...)
	if len(all) != n {
		t.Fatalf("paused+mutated scan returned %d rows, want %d", len(all), n)
	}
	sorted := slices.Clone(all)
	slices.Sort(sorted)
	var want []string
	for i := range n {
		want = append(want, fmt.Sprintf("%s={\"id\":\"k%04d\",\"n\":%d}", itemKey(i), i, i))
	}
	slices.Sort(want)
	if !slices.Equal(sorted, want) {
		t.Fatalf("paused+mutated mismatch:\ngot  %v\nwant %v", sorted[:5], want[:5])
	}

	// Rewind repeats the exact same rows in the exact same order at the same read cut & write fence.
	if !cur.Rewind() {
		t.Fatal("Rewind returned false")
	}
	for {
		m, err := cur.Next(ctx, 13, func(b *tableaccess.RowBatch) error {
			b.Take(&kept)
			for i := range kept.Len() {
				rewound = append(rewound, fmt.Sprintf("%s=%s", kept.Key(i), kept.Doc(i)))
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if !m {
			break
		}
	}
	if !slices.Equal(rewound, all) {
		for i := range min(len(rewound), len(all)) {
			if rewound[i] != all[i] {
				t.Fatalf("rewound mismatch at %d (len %d vs %d):\ngot  %s\nwant %s", i, len(rewound), len(all), rewound[i], all[i])
			}
		}
		t.Fatalf("rewound order/content mismatch: len %d vs %d", len(rewound), len(all))
	}

	// Pushdown + span on OpenScan.
	push, err := tableaccess.NewPushdown([]string{"n"}, []tableaccess.Term{
		{Column: 0, Op: tableaccess.OpLT, Kind: tableaccess.LitNumber, Lit: []byte("10")},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	pcur, err := table.OpenScan(tableaccess.Span{Lower: itemKey(3), Upper: itemKey(20)}, push)
	if err != nil {
		t.Fatal(err)
	}
	defer pcur.Close()
	gotPush := 0
	for {
		m, err := pcur.Next(ctx, 3, func(b *tableaccess.RowBatch) error {
			gotPush += b.Len()
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if !m {
			break
		}
	}
	if gotPush != 7 {
		t.Fatalf("span+push got %d rows, want 7", gotPush)
	}

	// Cancelled context.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	ccur, err := table.OpenScan(tableaccess.Span{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ccur.Close()
	if _, err := ccur.Next(cancelled, 4, func(*tableaccess.RowBatch) error {
		t.Fatal("sink called on cancelled context")
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: got %v, want context.Canceled", err)
	}
}
