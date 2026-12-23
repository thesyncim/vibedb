package gatewayruntime

import (
	"fmt"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/rafttransport"
)

func addControlRosterMemberForTest(rt *Runtime, node rafttransport.NodeID, inc uint64) {
	rt.controlRosterMu.Lock()
	defer rt.controlRosterMu.Unlock()
	prev := rt.controlRoster.Load()
	nodes := make(map[rafttransport.NodeID]map[uint64]struct{}, 1)
	if prev != nil {
		for k, v := range prev.nodes {
			nodes[k] = v
		}
	}
	old := nodes[node]
	dup := make(map[uint64]struct{}, len(old)+1)
	for k := range old {
		dup[k] = struct{}{}
	}
	dup[inc] = struct{}{}
	nodes[node] = dup
	rt.controlRoster.Store(&controlRosterSnapshot{nodes: nodes})
}

func newWriteTableBenchFixture(tb testing.TB, count int) *postgresTableWriters {
	tb.Helper()
	w := &postgresTableWriters{
		writers:   make(map[string]*postgresDurableWriter, count),
		gates:     make(map[string]*postgresTableGate, count),
		closeDone: make(chan struct{}),
	}
	w.drained.L = &w.mu
	for i := range count {
		name := fmt.Sprintf("tbl_%02d", i)
		w.writers[name] = &postgresDurableWriter{}
		w.gates[name] = &postgresTableGate{}
	}
	w.publishDirLocked()
	return w
}

func (w *postgresTableWriters) enterTableFast(table string) (*postgresTableActiveShard, bool) {
	dir := w.dir.Load()
	if dir == nil || dir.closed {
		return nil, false
	}
	if _, ok := dir.tables[table]; !ok {
		return nil, false
	}
	shard := &w.activeShards[postgresTableSQLHash(table)&(postgresTableActiveShards-1)]
	if !w.acquireActive(shard) {
		return nil, false
	}
	return shard, true
}

func BenchmarkControlRosterLookup(b *testing.B) {
	var rt Runtime
	roster := make(map[rafttransport.NodeID]map[uint64]struct{}, 16)
	nodes := make([]rafttransport.NodeID, 16)
	for i := range nodes {
		nodes[i][0] = byte(i + 1)
		roster[nodes[i]] = map[uint64]struct{}{1: {}, 2: {}}
	}
	rt.setControlRoster(roster)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			n := nodes[i&15]
			i++
			if !rt.hasControlRosterNode(n) {
				b.Fatal("missing node")
			}
		}
	})
}

func BenchmarkWriteTableLookup(b *testing.B) {
	w := newWriteTableBenchFixture(b, 16)
	names := make([]string, 16)
	for i := range names {
		names[i] = fmt.Sprintf("tbl_%02d", i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			name := names[i&15]
			i++
			shard, ok := w.enterTableFast(name)
			if !ok {
				b.Fatal("missing table")
			}
			w.releaseActive(shard)
		}
	})
}

func TestGatewayRuntimeRCUZeroAllocsAndStress(t *testing.T) {
	var rt Runtime
	var n0 rafttransport.NodeID
	n0[0] = 1
	rt.setControlRoster(map[rafttransport.NodeID]map[uint64]struct{}{
		n0: {1: {}},
	})
	checkRoster := func() {
		if !rt.hasControlRosterNode(n0) {
			t.Fatal("missing node")
		}
	}
	checkRoster()
	if n := testing.AllocsPerRun(50, checkRoster); n != 0 {
		t.Fatalf("controlRoster lookup allocs=%v, want 0", n)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for g := range 15 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var node rafttransport.NodeID
			node[0] = 1
			for {
				select {
				case <-stop:
					return
				default:
					if inc, ok := rt.controlRosterIncarnations(node); ok {
						_, _ = inc[uint64(1+id%4)]
					}
				}
			}
		}(g)
	}
	for i := range 64 {
		var node rafttransport.NodeID
		node[0] = byte(1 + i%8)
		addControlRosterMemberForTest(&rt, node, uint64(1+i%4))
	}
	close(stop)
	wg.Wait()

	w := newWriteTableBenchFixture(t, 16)
	enterLeave := func() {
		shard, ok := w.enterTableFast("tbl_07")
		if !ok {
			t.Fatal("missing tbl_07")
		}
		w.releaseActive(shard)
	}
	enterLeave()
	if n := testing.AllocsPerRun(50, enterLeave); n != 0 {
		t.Fatalf("postgresTableWriters enter/leave allocs=%v, want 0", n)
	}
	stop2 := make(chan struct{})
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			name := fmt.Sprintf("tbl_%02d", id%16)
			for {
				select {
				case <-stop2:
					return
				default:
					if shard, ok := w.enterTableFast(name); ok {
						w.releaseActive(shard)
					}
				}
			}
		}(g)
	}
	for range 1000 {
		if shard, ok := w.enterTableFast("tbl_00"); ok {
			w.releaseActive(shard)
		}
	}
	close(stop2)
	wg.Wait()
}
