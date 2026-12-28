package kubeoperator

import (
	"fmt"
	"strings"
	"testing"
)

func TestMemberIndexRelease(t *testing.T) {
	var idx shardMemberIndex
	idx.build([]ShardMemberHealth{{PodName: "shard", NodeID: "node", Role: ShardRoleLeader}})
	entries := idx.entries
	if !idx.release() || len(idx.entries) != 0 || idx.byPod.Len() != 0 || entries[0] != (shardMemberEntry{}) {
		t.Fatal("released index retained member state")
	}
	idx.build([]ShardMemberHealth{{PodName: strings.Repeat("x", maxPooledPodBytes+1)}})
	if idx.release() {
		t.Fatal("pooled an oversized pod name arena")
	}
	var large shardMemberIndex
	large.build(make([]ShardMemberHealth, maxPooledMembers+1))
	if large.release() {
		t.Fatal("pooled too many member entries")
	}
}

func TestMetricsRenderScratchReset(t *testing.T) {
	rec := []reconcileCounterKey{{namespace: "ns", cluster: "db", result: "error"}}
	errs := []clusterMetricKey{{namespace: "ns", cluster: "db"}}
	phases := []clusterMetricKey{{namespace: "ns", cluster: "db"}}
	s := metricsRenderScratch{buf: []byte("metrics"), recKeys: rec, errKeys: errs, phaseKeys: phases}
	if !s.reset() || len(s.buf)+len(s.recKeys)+len(s.errKeys)+len(s.phaseKeys) != 0 {
		t.Fatal("scratch did not reset")
	}
	if rec[0] != (reconcileCounterKey{}) || errs[0] != (clusterMetricKey{}) || phases[0] != (clusterMetricKey{}) {
		t.Fatal("scratch retained metric labels")
	}
	s.buf = make([]byte, 0, maxMetricsBuffer+1)
	s.recKeys = make([]reconcileCounterKey, 0, maxMetricKeys+1)
	s.errKeys = make([]clusterMetricKey, 0, maxMetricKeys+1)
	s.phaseKeys = make([]clusterMetricKey, 0, maxMetricKeys+1)
	if s.reset() && (s.buf != nil || s.recKeys != nil || s.errKeys != nil || s.phaseKeys != nil) {
		t.Fatal("pooled oversized metric buffers")
	}
}

func TestShardMemberIndexAndBootstrapTable(t *testing.T) {
	members := []ShardMemberHealth{
		{PodName: "db-shards-0", Role: ShardRoleLeader, Healthy: true, CaughtUp: true},
		{PodName: "db-shards-1", Role: ShardRoleFollower, Healthy: true, CaughtUp: true},
		{PodName: "db-shards-2", Role: ShardRoleFollower, Healthy: true, CaughtUp: false, LagEntries: 4},
	}
	idx := acquireMemberIndex(members)
	defer memberIndexPool.Put(idx)

	if !idx.has("db-shards-0") || idx.has("db-shards-9") {
		t.Fatalf("unexpected has results on shardMemberIndex")
	}
	if !idx.isLeader("db-shards-0") || idx.isLeader("db-shards-1") {
		t.Fatalf("unexpected isLeader results on shardMemberIndex")
	}
	m, flags, ok := idx.lookup("db-shards-2")
	if !ok || m.LagEntries != 4 || flags&shardMemberFlagHealthy == 0 || flags&shardMemberFlagCaughtUp != 0 {
		t.Fatalf("unexpected lookup result: m=%+v flags=%#x ok=%v", m, flags, ok)
	}

	var tbl bootstrapDataTable
	tbl.putString("z.vibejson", []byte("z"), bootstrapEntryBinary)
	tbl.putString("a.vibejson", []byte("a"), bootstrapEntryBinary)
	tbl.putString("a.vibejson", []byte("a2"), bootstrapEntrySecret)
	var stack [4]bootstrapDataEntry
	got := tbl.appendSortedEntries(stack[:0])
	if len(got) != 2 || got[0].key != "a.vibejson" || string(got[0].val) != "a2" || got[0].flags != bootstrapEntrySecret {
		t.Fatalf("unexpected sorted bootstrap entries: %+v", got)
	}
	if got[1].key != "z.vibejson" || string(got[1].val) != "z" {
		t.Fatalf("unexpected second bootstrap entry: %+v", got[1])
	}
}

func BenchmarkShardMemberIndexResetLookup(b *testing.B) {
	members := make([]ShardMemberHealth, 7)
	for i := range members {
		role := ShardRoleFollower
		if i == 0 {
			role = ShardRoleLeader
		}
		members[i] = ShardMemberHealth{
			PodName:  fmt.Sprintf("vibedb-shards-%d", i),
			Role:     role,
			Healthy:  true,
			CaughtUp: true,
		}
	}
	// Warm pool once.
	memberIndexPool.Put(acquireMemberIndex(members))
	b.ReportAllocs()
	for b.Loop() {
		idx := acquireMemberIndex(members)
		if !idx.isLeader("vibedb-shards-0") || !idx.has("vibedb-shards-6") {
			b.Fatal("unexpected member lookup")
		}
		memberIndexPool.Put(idx)
	}
}

func BenchmarkBootstrapDataTableSortedAppend(b *testing.B) {
	var tbl bootstrapDataTable
	for i := range 16 {
		tbl.putString(fmt.Sprintf("manifest-%02d.vibejson", 15-i), []byte("payload"), bootstrapEntryBinary)
	}
	var stack [32]bootstrapDataEntry
	b.ReportAllocs()
	for b.Loop() {
		entries := tbl.appendSortedEntries(stack[:0])
		if len(entries) != 16 || entries[0].key != "manifest-00.vibejson" {
			b.Fatal("unexpected sort order")
		}
	}
}
