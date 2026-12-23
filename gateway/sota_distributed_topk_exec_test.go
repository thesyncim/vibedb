package gateway

import (
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

type topKMockTransport struct {
	mu           sync.Mutex
	shards       map[distribution.ShardID]*shardservice.ShardResponse
	seenSQL      []string
	rowsReturned int64
	wireBytes    int64
}

func (m *topKMockTransport) Do(_ context.Context, _ string, req *shardservice.ShardRequest) (*shardservice.ShardResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.seenSQL = append(m.seenSQL, req.SQL)
	full := m.shards[req.Shard]
	if full == nil {
		return nil, fmt.Errorf("unknown shard %q", req.Shard)
	}
	// Parse shard-local LIMIT N from req.SQL so we measure real pushed-down wire bytes.
	rows := full.Rows
	if stmt, err := sqlast.Parse(req.SQL); err == nil && stmt.Limit != nil && stmt.Limit.Kind == sqlast.OperandNumber {
		if lim, ok := parseLimitUint31([]byte(stmt.Limit.Text)); ok {
			if lim < rows.Len() {
				rows = rows.Slice(0, lim)
			}
		}
	}
	m.rowsReturned += int64(rows.Len())
	m.wireBytes += int64(rows.Len() * 24)
	return &shardservice.ShardResponse{
		Kind:    shardservice.ResponseRows,
		Columns: full.Columns,
		Rows:    rows,
	}, nil
}

func (m *topKMockTransport) DoBatches(ctx context.Context, addr string, req *shardservice.ShardRequest, onBatch func(*shardservice.ShardResponse) error) error {
	resp, err := m.Do(ctx, addr, req)
	if err != nil {
		return err
	}
	return onBatch(resp)
}

func newTopK16ShardEnv(t testing.TB, nShards, rowsPerShard int) (*Executor, *topKMockTransport, []OrderKey) {
	t.Helper()
	order := []OrderKey{{Column: 1, Desc: true, Nulls: sqlast.WindowNullsFirst}}
	raw := makeTopKTestShards(nShards, rowsPerShard, 202612, false, false)

	shards := make([]distribution.Shard, nShards)
	endpoints := make(map[distribution.EndpointID]string, nShards)
	shardMap := make(map[distribution.ShardID]*shardservice.ShardResponse, nShards)
	for i := range nShards {
		sid := distribution.ShardID(fmt.Sprintf("s-%02d", i))
		eid := distribution.EndpointID(fmt.Sprintf("ep-%02d", i))
		var startPt, endPt distribution.KeyspacePoint
		binary.BigEndian.PutUint64(startPt[:], uint64(i)<<60)
		end := distribution.KeyspaceEnd{Max: true}
		if i+1 < nShards {
			binary.BigEndian.PutUint64(endPt[:], uint64(i+1)<<60)
			end = distribution.KeyspaceEnd{Point: endPt}
		}
		shards[i] = distribution.Shard{
			ID: sid, AllocationGeneration: distribution.ShardAllocationGeneration(i + 1), Epoch: 1,
			Range:   distribution.KeyRange{Start: startPt, End: end},
			Leaders: []distribution.EndpointID{eid},
		}
		endpoints[eid] = fmt.Sprintf("127.0.0.1:%d", 9000+i)
		// Put id in col 0, v in col 1 (descending sorted locally).
		c0, c1 := raw[i].Rows.Column(2), raw[i].Rows.Column(0)
		var rows colwire.Rows
		rows.SetColumn(0, c0)
		rows.SetColumn(1, c1)
		resp := &shardservice.ShardResponse{
			Kind: shardservice.ResponseRows,
			Columns: []shardservice.Column{
				{Name: "id", TypeOID: 20},
				{Name: "v", TypeOID: 20},
			},
			Rows: rows,
		}
		sortOrder := []OrderKey{{Column: 1, Desc: true, Nulls: sqlast.WindowNullsFirst}}
		n := resp.Rows.Len()
		idx := make([]int, n)
		for k := range n {
			idx[k] = k
		}
		c1Col := resp.Rows.Column(1)
		for a := 1; a < n; a++ {
			cur := idx[a]
			b := a - 1
			for b >= 0 && compareOrderedCells(&c1Col[cur], &c1Col[idx[b]], sortOrder[0]) < 0 {
				idx[b+1] = idx[b]
				b--
			}
			idx[b+1] = cur
		}
		resp.Rows = resp.Rows.Select(idx)
		shardMap[sid] = resp
	}

	manifest, err := distribution.NewManifest("orders-dist", 1, shards)
	if err != nil {
		t.Fatal(err)
	}
	spec := distribution.DistributionSpec{Name: "orders-dist", Arity: 1, MapperVersion: distribution.NativeMapperVersion}
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{spec},
		Placements: []distribution.TablePlacement{
			{Table: "orders", Distribution: "orders-dist", Columns: []string{"/id"}},
		},
		Manifests: []*distribution.Manifest{manifest},
	}
	snap, err := NewSnapshot(cfg, endpoints, 1)
	if err != nil {
		t.Fatal(err)
	}
	tr := &topKMockTransport{shards: shardMap}
	profiles := DefaultProfiles()
	batch := profiles[ClassBatch]
	batch.ReadPolicy = shardservice.ReadStale
	profiles[ClassBatch] = batch
	exec := NewExecutor(tr, NewCatalogHolder(snap), Options{Profiles: profiles})
	return exec, tr, order
}

func TestLiveDistributedTopKExecutorWiring(t *testing.T) {
	const (
		nShards      = 16
		rowsPerShard = 1024
	)
	exec, tr, _ := newTopK16ShardEnv(t, nShards, rowsPerShard)

	// Case 1: ORDER BY v DESC LIMIT 20
	res, err := exec.Query(context.Background(), Query{
		SQL:   `SELECT id, v FROM orders ORDER BY v DESC LIMIT 20`,
		Class: ClassBatch,
	})
	if err != nil {
		t.Fatalf("LIMIT 20 query: %v", err)
	}
	if res.ShardsFanned != nShards {
		t.Fatalf("ShardsFanned=%d want %d", res.ShardsFanned, nShards)
	}
	if res.Rows.Len() != 20 {
		t.Fatalf("LIMIT 20 rows=%d want 20", res.Rows.Len())
	}
	wantFullWire := int64(nShards * rowsPerShard * 24)
	if tr.wireBytes*50 > wantFullWire {
		t.Fatalf("expected >50x wire reduction, got %d vs %d", tr.wireBytes, wantFullWire)
	}

	// Verify descending global order against full-gather mergeRowsWindow.
	allShards := make([]*shardservice.ShardResponse, 0, nShards)
	for _, resp := range tr.shards {
		allShards = append(allShards, resp)
	}
	_, want20, err := mergeRowsWindow(allShards, []OrderKey{{Column: 1, Desc: true, Nulls: sqlast.WindowNullsFirst}}, 0, 20, true)
	if err != nil {
		t.Fatal(err)
	}
	for r := range 20 {
		gv, _ := res.Rows.Column(1)[r].Int64()
		wv, _ := want20.Column(1)[r].Int64()
		if gv != wv {
			t.Fatalf("LIMIT 20 row %d v got=%d want=%d", r, gv, wv)
		}
	}

	// Case 2: ORDER BY v DESC LIMIT 20 OFFSET 40 -> shard SQL must say LIMIT 60 with no OFFSET.
	tr.seenSQL = nil
	tr.wireBytes = 0
	res2, err := exec.Query(context.Background(), Query{
		SQL:   `SELECT id, v FROM orders ORDER BY v DESC LIMIT 20 OFFSET 40`,
		Class: ClassBatch,
	})
	if err != nil {
		t.Fatalf("LIMIT 20 OFFSET 40 query: %v", err)
	}
	if res2.Rows.Len() != 20 {
		t.Fatalf("LIMIT 20 OFFSET 40 rows=%d want 20", res2.Rows.Len())
	}
	for i, s := range tr.seenSQL {
		if !strings.Contains(s, "LIMIT 60") || strings.Contains(s, "OFFSET") {
			t.Fatalf("shard %d SQL=%q want LIMIT 60 without OFFSET", i, s)
		}
	}
	_, wantOff, err := mergeRowsWindow(allShards, []OrderKey{{Column: 1, Desc: true, Nulls: sqlast.WindowNullsFirst}}, 40, 20, true)
	if err != nil {
		t.Fatal(err)
	}
	for r := range 20 {
		gv, _ := res2.Rows.Column(1)[r].Int64()
		wv, _ := wantOff.Column(1)[r].Int64()
		if gv != wv {
			t.Fatalf("LIMIT 20 OFFSET 40 row %d v got=%d want=%d", r, gv, wv)
		}
	}
}

func TestMergeDistributedTopKOwnedNoAliasingRace(t *testing.T) {
	shards := makeTopKTestShards(16, 128, 12345, false, false)
	order := []OrderKey{{Column: 0, Nulls: sqlast.WindowNullsLast}}
	for _, s := range shards {
		sortShardLocally(s, order)
	}
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			var prev int64
			for i := range 25 {
				off := (g + i) % 10
				_, rows, err := mergeDistributedTopKOwned(shards, order, off, 20, true)
				if err != nil || rows.Len() != 20 {
					t.Errorf("err=%v len=%d", err, rows.Len())
					return
				}
				first, _ := rows.Column(0)[0].Int64()
				if i > 0 && off == (g+i-1)%10 && first != prev {
					t.Errorf("aliasing detected")
					return
				}
				prev = first
			}
		})
	}
	wg.Wait()
}

func BenchmarkLiveDistributedTopK16ShardsLimit20(b *testing.B) {
	const (
		nShards      = 16
		rowsPerShard = 1024
		limit        = 20
	)
	order := []OrderKey{{Column: 0, Nulls: sqlast.WindowNullsLast}}
	full := makeTopKTestShards(nShards, rowsPerShard, 9999, false, false)
	pushdown := make([]*shardservice.ShardResponse, nShards)
	var fullWireBytes, pushWireBytes int64
	for i, s := range full {
		sortShardLocally(s, order)
		pushdown[i] = &shardservice.ShardResponse{
			Kind:    shardservice.ResponseRows,
			Columns: s.Columns,
			Rows:    s.Rows.Slice(0, limit),
		}
		fullWireBytes += int64(s.Rows.Len() * 24)
		pushWireBytes += int64(pushdown[i].Rows.Len() * 24)
	}

	b.Run("before_full_gather_mergeRowsWindow", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, rows, err := mergeRowsWindow(full, order, 0, limit, true)
			if err != nil || rows.Len() != limit {
				b.Fatalf("mergeRowsWindow: len=%d err=%v", rows.Len(), err)
			}
		}
		b.ReportMetric(float64(fullWireBytes), "wire_B")
	})
	b.Run("after_pushdown_mergeDistributedTopKOwned", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, rows, err := mergeDistributedTopKOwned(pushdown, order, 0, limit, true)
			if err != nil || rows.Len() != limit {
				b.Fatalf("mergeDistributedTopKOwned: len=%d err=%v", rows.Len(), err)
			}
		}
		b.ReportMetric(float64(pushWireBytes), "wire_B")
		b.ReportMetric(float64(fullWireBytes)/float64(pushWireBytes), "wire_x")
	})
}
