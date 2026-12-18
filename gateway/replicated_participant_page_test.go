package gateway

import (
	"bytes"
	"strconv"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/shardservice"
)

func TestLiveRF3ParticipantKeyPage(t *testing.T) {
	c := newLiveRF3AlterCluster(t, "CREATE TABLE items(id TEXT PRIMARY KEY,qty INTEGER)", "CREATE TABLE orders(id TEXT PRIMARY KEY,qty INTEGER)")
	sess := openSQLDiagnosticWireSession(t, c.server)
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		wireRequireOK(t, wireQueryWithTimeout(t, sess, "INSERT INTO orders(id,qty) VALUES ('"+key+"',1)", 30*time.Second), 'I')
	}
	store, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{Catalog: c.holder, Executor: c.replicated, Authority: c.userAuth, MaxScanRows: 2})
	if err != nil {
		t.Fatal(err)
	}
	shards, err := new(DistributedTxSession).tableShards(c.holder.Current(), "orders")
	if err != nil || len(shards) != 1 {
		t.Fatalf("%v %v", shards, err)
	}
	var after []byte
	var seen string
	for i := 0; i < 5; i++ {
		keys, next, err := store.ScanKeyPage(t.Context(), shards[0].groupID, EncodeDistributedTablePrefix("orders"), after, 4)
		if err != nil || len(keys) > 2 {
			t.Fatalf("page %d %v %v", i, keys, err)
		}
		for _, key := range keys {
			_, pk, _ := DecodeDistributedKey(key)
			seen += pk
		}
		if next == nil {
			break
		}
		after = next
	}
	if seen != "abcde" {
		t.Fatal(seen)
	}
}

func TestParticipantPageSeek(t *testing.T) {
	key, err := participantPageRow("t", 2, []shardservice.Cell{{Bytes: []byte(`"a'b"`)}, {Bytes: []byte("10")}})
	if err != nil {
		t.Fatal(err)
	}
	var req shardservice.ShardRequest
	if err = bindParticipantPage(&req, "t", []string{"a", "b"}, key.order, 2); err != nil || len(req.Params) != 3 || string(req.Params[1].Bytes) != "a'b" || string(req.Params[2].Bytes) != "10" {
		t.Fatalf("%+v %v", req, err)
	}
	if err = bindParticipantPage(&req, "t", []string{"a"}, key.order, 2); err == nil {
		t.Fatal("accepted wrong arity")
	}
}

func historyFixture(n int) *replicatedParticipantGroup {
	g := &replicatedParticipantGroup{keyIdx: make(map[string]uint32)}
	for i := 1; i <= n; i++ {
		ks := g.getOrCreateKey(EncodeDistributedKey("t", strconv.Itoa(i)))
		ks.scalarKind = replicatedKeyKindNumber
		ks.chain.Delete(hlc.Timestamp{WallTime: 1})
	}
	return g
}

func TestParticipantPageHistory(t *testing.T) {
	g := historyFixture(12)
	var after []byte
	for i := 1; i <= 12; i += 2 {
		live, err := participantPageRow("t", 1, []shardservice.Cell{{Bytes: []byte("12")}})
		if err != nil {
			t.Fatal(err)
		}
		page, err := g.mergePageHistory(t.Context(), []participantPageKey{live}, "t\x00", after, 2, false)
		if err != nil || len(page) != 2 {
			t.Fatalf("%v %v", page, err)
		}
		for j, k := range page {
			if !bytes.Equal(k.key, EncodeDistributedKey("t", strconv.Itoa(i+j))) {
				t.Fatalf("%q", k.key)
			}
		}
		after = page[1].order
	}
}
func BenchmarkParticipantPageHistory(b *testing.B) {
	g := historyFixture(1024)
	page := make([]participantPageKey, 0, 32)
	b.ReportAllocs()
	for b.Loop() {
		_, err := g.mergePageHistory(b.Context(), page, "t\x00", nil, 32, false)
		if err != nil {
			b.Fatal(err)
		}
	}
}
