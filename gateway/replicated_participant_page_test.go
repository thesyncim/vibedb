package gateway

import (
	"bytes"
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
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
		ks := g.getOrCreateKey(EncodeDistributedNumberKey("t", strconv.Itoa(i)))
		ks.chain.Delete(hlc.Timestamp{WallTime: 1})
		g.indexHistory(ks, true)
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
		page, err := g.mergePageHistory(t.Context(), []participantPageKey{live}, "t\x00", after, 2)
		if err != nil || len(page) != 2 {
			t.Fatalf("%v %v", page, err)
		}
		for j, k := range page {
			if !bytes.Equal(k.key, EncodeDistributedNumberKey("t", strconv.Itoa(i+j))) {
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
		_, err := g.mergePageHistory(b.Context(), page, "t\x00", nil, 32)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestParticipantPageHistoryLifecycle(t *testing.T) {
	const n = 5000
	g := historyFixture(n)
	// Remove arbitrary nodes, including internal ones, then remap all slots.
	for i := 1; i <= n; i++ {
		k := string(EncodeDistributedNumberKey("t", strconv.Itoa((i*97)%n+1)))
		if i%7 != 0 {
			g.deleteKeyLocked(k, g.keyIdx[k])
		}
	}
	if !g.maybeCompactKeyStatesLocked() {
		t.Fatal("expected slot compaction")
	}
	for _, table := range []string{"before", "z", "t"} {
		for i := n + 1; i <= n+50; i++ {
			key := EncodeDistributedNumberKey(table, strconv.Itoa(i))
			ks := g.getOrCreateKey(key)
			ks.chain.Delete(hlc.Timestamp{WallTime: 1})
			g.indexHistory(ks, true)
		}
	}
	var after []byte
	want := 1
	for {
		rows, err := g.mergePageHistory(t.Context(), nil, "t\x00", after, 13)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) == 0 {
			break
		}
		for _, row := range rows {
			for want <= n+50 && g.lookupKey(EncodeDistributedNumberKey("t", strconv.Itoa(want))) == nil {
				want++
			}
			if want > n+50 || string(row.key) != string(EncodeDistributedNumberKey("t", strconv.Itoa(want))) {
				t.Fatalf("expected %d, got %q", want, row.key)
			}
			want++
		}
		after = rows[len(rows)-1].order
	}
	if want != n+51 {
		t.Fatalf("missing rows from %d", want)
	}
}

// TestParticipantPageIntentOrder checks that staged intents page in their
// typed key order: string keys lexically, number keys numerically.
func TestParticipantPageIntentOrder(t *testing.T) {
	for _, tc := range []struct {
		encode func(table, pk string) []byte
		first  string
	}{
		{EncodeDistributedKey, "10"},
		{EncodeDistributedNumberKey, "2"},
	} {
		g := historyFixture(0)
		writes := []distributedtxn.WriteIntent{{Key: tc.encode("t", "2")}, {Key: tc.encode("t", "10")}}
		if err := reserveLocalIntents(nil, g, 1, 1, hlc.Timestamp{}, hlc.Timestamp{WallTime: 1}, nil, writes); err != nil {
			t.Fatal(err)
		}
		rows, err := g.mergePageHistory(t.Context(), nil, "t\x00", nil, 3)
		if err != nil || len(rows) != 2 || string(rows[0].key) != string(tc.encode("t", tc.first)) {
			t.Fatalf("expected %q first, got %v %v", tc.first, rows, err)
		}
		releaseLocalIntents(g, 1, writes)
		if g.historyRoot != 0 {
			t.Fatal("aborted writes remained indexed")
		}
	}
}

func BenchmarkParticipantPageHistorySeek(b *testing.B) {
	for _, size := range []int{1024, 65536} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			g := historyFixture(size)
			page := make([]participantPageKey, 0, 32)
			after := []byte(g.lookupKey(EncodeDistributedNumberKey("t", strconv.Itoa(size-32))).historyOrder())
			b.ReportAllocs()
			for b.Loop() {
				rows, err := g.mergePageHistory(b.Context(), page, "t\x00", after, 32)
				if err != nil || len(rows) != 32 {
					b.Fatalf("got %d %v", len(rows), err)
				}
			}
		})
	}
}

// TestLiveRF3ScanAndReadsTrackNoKeyStates checks that listing and reading
// keys leaves the group no per-key state. Validation compares values on the
// shard, so a read needs no timestamp-cache entry; a state per scanned key
// would only crowd out written keys and, past the group's key-state bound,
// fold their commits into the commit floor and fail older snapshots.
func TestLiveRF3ScanAndReadsTrackNoKeyStates(t *testing.T) {
	c := newLiveRF3AlterCluster(t, "CREATE TABLE items(id TEXT PRIMARY KEY,qty INTEGER)", "CREATE TABLE orders(id TEXT PRIMARY KEY,qty INTEGER)")
	sess := openSQLDiagnosticWireSession(t, c.server)
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		wireRequireOK(t, wireQueryWithTimeout(t, sess, "INSERT INTO orders(id,qty) VALUES ('"+key+"',1)", 30*time.Second), 'I')
	}
	store, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{Catalog: c.holder, Executor: c.replicated, Authority: c.userAuth})
	if err != nil {
		t.Fatal(err)
	}
	shards, err := new(DistributedTxSession).tableShards(c.holder.Current(), "orders")
	if err != nil || len(shards) != 1 {
		t.Fatalf("%v %v", shards, err)
	}
	group := shards[0].groupID
	keys, _, err := store.ScanKeyPage(t.Context(), group, EncodeDistributedTablePrefix("orders"), nil, 16)
	if err != nil || len(keys) != 5 {
		t.Fatalf("scan %d keys: %v", len(keys), err)
	}
	cut := hlc.NewClosedReadCut(hlc.Timestamp{WallTime: time.Now().UnixNano()})
	results, err := store.ReadMVCCBatch(t.Context(), group, keys, cut, 7)
	if err != nil || len(results) != 5 {
		t.Fatalf("read %d keys: %v", len(results), err)
	}
	for i, res := range results {
		if !res.Found {
			t.Fatalf("key %q not found", keys[i])
		}
	}
	if _, err := store.ReadMVCC(t.Context(), group, keys[0], cut, 7); err != nil {
		t.Fatal(err)
	}
	g := store.getGroup(group)
	g.mu.RLock()
	tracked, logged := len(g.keyIdx), g.txnReads[7].len()
	g.mu.RUnlock()
	if tracked != 0 {
		t.Fatalf("scan and reads left %d key states, want 0", tracked)
	}
	if logged != 5 {
		t.Fatalf("read log holds %d observations, want 5", logged)
	}
}

// slowSQLReadClient delays every leader SQL read by delay before sending
// it, as a loaded shard would, and forwards everything else unchanged.
// With stall set, every request instead blocks until its context ends, as
// a stalled or partitioned leader would. With stallOnRead set, the next
// leader SQL read sets stall once it is in flight, so discovery succeeds
// and the leader goes silent under the read.
type slowSQLReadClient struct {
	inner       ReplicatedRoundTripper
	delay       time.Duration
	stall       *atomic.Bool
	stallOnRead *atomic.Bool
}

func (c slowSQLReadClient) stalled(ctx context.Context) bool {
	if c.stall == nil || !c.stall.Load() {
		return false
	}
	<-ctx.Done()
	return true
}

func (c slowSQLReadClient) DoReplicated(ctx context.Context, endpoint ReplicatedEndpoint, request *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	if c.stalled(ctx) {
		return nil, ctx.Err()
	}
	return c.inner.DoReplicated(ctx, endpoint, request)
}

func (c slowSQLReadClient) DoReplicatedCall(ctx context.Context, endpoint ReplicatedEndpoint, call *shardservice.ReplicatedCall) (*shardservice.ReplicatedReply, error) {
	if c.stalled(ctx) {
		return nil, ctx.Err()
	}
	if call.SQL != nil && call.Request.Operation == shardservice.ReplicatedQueryLeader &&
		c.stallOnRead != nil && c.stallOnRead.Load() {
		c.stall.Store(true)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if call.SQL != nil && call.Request.Operation == shardservice.ReplicatedQueryLeader {
		select {
		case <-time.After(c.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if semantic, ok := c.inner.(ReplicatedCallRoundTripper); ok {
		return semantic.DoReplicatedCall(ctx, endpoint, call)
	}
	return doRemoteReplicatedCall(ctx, c.inner, endpoint, call)
}

// TestLiveRF3ParticipantPageOutlivesTheAttemptTimeout: a transaction's scan
// page is a shard SQL read bounded by the statement's deadline
// (statement_timeout), not by the RF3 attempt timeout, which bounds only
// transport and admission. Every page here takes four times the attempt
// timeout, as on a loaded shard; it must still complete with and without a
// statement deadline, and a statement deadline shorter than the page still
// ends it.
func TestLiveRF3ParticipantPageOutlivesTheAttemptTimeout(t *testing.T) {
	c := newLiveRF3AlterCluster(t, "CREATE TABLE items(id TEXT PRIMARY KEY,qty INTEGER)", "CREATE TABLE orders(id TEXT PRIMARY KEY,qty INTEGER)")
	sess := openSQLDiagnosticWireSession(t, c.server)
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		wireRequireOK(t, wireQueryWithTimeout(t, sess, "INSERT INTO orders(id,qty) VALUES ('"+key+"',1)", 30*time.Second), 'I')
	}
	const attempt = 250 * time.Millisecond
	stall, stallOnRead := new(atomic.Bool), new(atomic.Bool)
	slow, err := NewReplicatedExecutor(slowSQLReadClient{inner: c.replicated.client, delay: 4 * attempt, stall: stall, stallOnRead: stallOnRead}, 2, attempt)
	if err != nil {
		t.Fatal(err)
	}
	store, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{Catalog: c.holder, Executor: slow, Authority: c.userAuth})
	if err != nil {
		t.Fatal(err)
	}
	shards, err := new(DistributedTxSession).tableShards(c.holder.Current(), "orders")
	if err != nil || len(shards) != 1 {
		t.Fatalf("%v %v", shards, err)
	}
	group := shards[0].groupID
	prefix := EncodeDistributedTablePrefix("orders")

	keys, _, err := store.ScanKeyPage(t.Context(), group, prefix, nil, 16)
	if err != nil || len(keys) != 5 {
		t.Fatalf("slow page without a statement deadline: %d keys, %v", len(keys), err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	keys, _, err = store.ScanKeyPage(ctx, group, prefix, nil, 16)
	if err != nil || len(keys) != 5 {
		t.Fatalf("slow page under a 30 s statement deadline: %d keys, %v", len(keys), err)
	}
	short, cancelShort := context.WithTimeout(t.Context(), 2*attempt)
	defer cancelShort()
	if _, _, err := store.ScanKeyPage(short, group, prefix, nil, 16); err == nil {
		t.Fatal("a page longer than its statement deadline succeeded")
	}

	// A leader that stops answering must not hold a page without a
	// statement deadline forever: the leader watch probes it and aborts
	// the page after consecutive missed probes.
	stallOnRead.Store(true)
	done := make(chan error, 1)
	started := time.Now()
	go func() {
		_, _, err := store.ScanKeyPage(t.Context(), group, prefix, nil, 16)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a page against a stalled leader succeeded")
		}
		t.Logf("stalled leader abandoned after %s: %v", time.Since(started).Round(time.Millisecond), err)
	case <-time.After(30 * time.Second):
		t.Fatal("a page against a stalled leader without a statement deadline still waits after 30 s")
	}
}
