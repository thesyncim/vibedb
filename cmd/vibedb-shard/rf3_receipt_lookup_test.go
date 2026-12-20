package main

import (
	"context"
	"crypto/sha256"
	"encoding/asn1"
	"encoding/binary"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/servicetls"
)

func receiptLookupFixture(t testing.TB, allowed, reuse bool) func(bool) (int64, bool) {
	return receiptLookupFixtureWithProbe(t, allowed, reuse, nil)
}

func receiptLookupFixtureWithProbe(t testing.TB, allowed, reuse bool, probeDeadline func(context.Context, *rafttransport.PeerTLS, gateway.ReplicatedEndpoint, raftmember.GroupKey, replicatedstate.SplitReceiptChallenge)) func(bool) (int64, bool) {
	t.Helper()
	domain := rafttransport.TrustDomain{ClusterID: [16]byte{5}, ClusterIncarnation: [16]byte{6}}
	clientNode := rafttransport.NodeID{1}
	serverNode := rafttransport.NodeID{2}
	oid := asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1, 1}
	credentials, roots, err := rf3testfixture.WriteCredentials(
		t.TempDir(), oid, domain, []rafttransport.NodeID{clientNode, serverNode},
	)
	if err != nil {
		t.Fatal(err)
	}
	clientProfile, err := servicetls.LoadProfile(credentials[0].Certificate, credentials[0].Key, roots, oid.String(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	serverProfile, err := servicetls.LoadProfile(credentials[1].Certificate, credentials[1].Key, roots, oid.String(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	capability := serviceauthz.CapabilityTopology
	if allowed {
		capability = serviceauthz.CapabilityTransactionRecovery
	}
	policy, err := serviceauthz.NewPolicy(1, []serviceauthz.Entry{{Node: clientNode, Capabilities: capability}})
	if err != nil {
		t.Fatal(err)
	}
	tlsServer, err := newRF3ServiceTLS(rf3Manifest{}, serverProfile, rafttransport.TrafficShardControl,
		rf3ControlNodes(policy), func() *rafttransport.StaticRegistry { return nil })
	if err != nil {
		t.Fatal(err)
	}
	g := raftmember.GroupKey{ClusterID: domain.ClusterID, ClusterIncarnation: domain.ClusterIncarnation, TopologyRecoveryEpoch: 1, GroupID: [16]byte{3}, ShardIncarnation: [16]byte{4}}
	q, record := testArchiveProof()
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	inv := &rf3AdoptedGroupInventory{root: root}
	t.Cleanup(func() { inv.Close() })
	if err := root.WriteFile(splitReceiptName(g), record[:], 0600); err != nil {
		t.Fatal(err)
	}
	gate, err := serviceauthz.NewGate(policy)
	if err != nil {
		t.Fatal(err)
	}
	var probe rf3ControlRouteProbe
	mux, err := (rf3ControlServices{membership: &probe, observation: &probe, metrics: &probe, receiptLookup: receiptLookupService{inventory: inv, gate: gate, domain: domain}}).mux()
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- tlsServer.Serve(ctx, l, servicetls.Limits{MaxConnections: 8, MaxHandshakes: 4, HandshakeDeadline: func() time.Time { return time.Now().Add(2 * time.Second) }}, func(c context.Context, conn rafttransport.PeerConnection) {
			_ = serveRF3ControlStream(c, mux, conn, time.Second)
		})
	}()
	t.Cleanup(func() { cancel(); l.Close(); <-done })
	peer := gateway.ReplicatedEndpoint{Node: serverNode, ControlAddress: l.Addr().String()}
	var open gatewayruntime.ReceiptOpener
	if reuse {
		raw, err := net.Dial("tcp", peer.ControlAddress)
		if err != nil {
			t.Fatal(err)
		}
		conn, err := clientProfile.Client(ctx, raw, peer.Node, rafttransport.TrafficShardControl, servicetls.FixedDeadline(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		stream := &rf3KeepAliveControlConn{PeerConnection: conn}
		open = func(context.Context, gateway.ReplicatedEndpoint, time.Time) (rafttransport.PeerConnection, error) {
			return stream, nil
		}
	}
	if probeDeadline != nil {
		probeDeadline(ctx, clientProfile, peer, g, q)
	}
	return func(tamper bool) (int64, bool) {
		test := q
		if tamper {
			test.Command[1]++
		}
		return remoteReceiptQuery(ctx, clientProfile, open, peer, g, test)
	}
}
func TestRF3RemoteSplitReceipt(t *testing.T) {
	lookup := receiptLookupFixture(t, true, true)
	if rows, ok := lookup(false); !ok || rows != 17 {
		t.Fatal(rows, ok)
	}
	if _, ok := lookup(true); ok {
		t.Fatal("mismatched logical digest")
	}
	if _, ok := receiptLookupFixture(t, false, false)(false); ok {
		t.Fatal("missing recovery permission")
	}
}
func BenchmarkRemoteSplitReceipt(b *testing.B) {
	for _, name := range []string{"dial", "stream"} {
		b.Run(name, func(b *testing.B) {
			lookup := receiptLookupFixture(b, true, name == "stream")
			b.ReportAllocs()
			for b.Loop() {
				if rows, ok := lookup(false); !ok || rows != 17 {
					b.Fatal(rows, ok)
				}
			}
		})
	}
}

func TestReceiptExchangeCancelJoinsIO(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	b := receiptBuffers.Get().(*receiptLookupBuffers)
	defer receiptBuffers.Put(b)
	b.conn = &splitReceiptTestConn{Conn: client}
	defer func() { b.conn = nil }()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan bool, 1)
	go func() { result <- b.exchange(ctx) }()
	var req receiptLookupFrame
	if _, err := io.ReadFull(server, req[:]); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case ok := <-result:
		if ok {
			t.Fatal("cancelled query returned proof")
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation did not join blocked exchange")
	}
	if err := client.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	go func() {
		if _, err := io.ReadFull(server, req[:]); err == nil {
			_, _ = server.Write(make([]byte, 56))
		}
	}()
	if !b.exchange(t.Context()) {
		t.Fatal("late cancellation interrupted next borrower")
	}
}

func TestReceiptReaderInvalidatesAtArchiveRename(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	inv := &rf3AdoptedGroupInventory{root: root}
	defer inv.Close()
	group := raftmember.GroupKey{GroupID: [16]byte{91}, TopologyRecoveryEpoch: 1}
	var q replicatedstate.SplitReceiptChallenge
	var proof replicatedstate.SplitReceiptProof
	if err := root.WriteFile(splitReceiptName(group), proof[:], 0600); err != nil {
		t.Fatal(err)
	}
	inv.lookupReceipt(group, q, &proof)
	prior := inv.reader(group).f
	if prior == nil {
		t.Fatal("archive handle missing")
	}
	if err := inv.archiveSplitReceipts(group, func(w io.Writer) error { _, err := w.Write(orderedTestReceipts(1)); return err }); err != nil {
		t.Fatal(err)
	}
	if _, err := prior.Stat(); err == nil {
		t.Fatal("replaced archive still pinned")
	}
	inv.lookupReceipt(group, q, &proof)
	if current := inv.reader(group).f; current == nil || current == prior {
		t.Fatal("stale handle after replacement")
	}
}

func testArchiveProof() (replicatedstate.SplitReceiptChallenge, replicatedstate.SplitReceiptProof) {
	var q replicatedstate.SplitReceiptChallenge
	q.Lane[0], q.Binding[0], q.Manifest[0], q.Command[0] = 1, 2, 3, 4
	return q, testArchiveRecord(q)
}

func testArchiveRecord(q replicatedstate.SplitReceiptChallenge) replicatedstate.SplitReceiptProof {
	var record replicatedstate.SplitReceiptProof
	copy(record[:16], q.Lane[:])
	binary.LittleEndian.PutUint64(record[16:24], 17)
	h := sha256.New()
	for _, part := range [][]byte{[]byte("vibedb/split-direct/1"), q.Binding[:], q.Manifest[:], q.Command[:], record[:24]} {
		h.Write(part)
	}
	h.Sum(record[24:24])
	return record
}

func BenchmarkRF3ChangingReceiptLookup(b *testing.B) {
	for _, tc := range []struct {
		name  string
		count uint64
	}{{"31", 31}, {"65536", 65536}} {
		b.Run(tc.name, func(b *testing.B) {
			inv := receiptHistoryDisk(b, b.TempDir())
			g := raftmember.GroupKey{GroupID: [16]byte{1}}
			q, _ := testArchiveProof()
			err := inv.archiveSplitReceipts(g, func(w io.Writer) error {
				var record replicatedstate.SplitReceiptProof
				for i := uint64(1); i <= tc.count; i++ {
					binary.BigEndian.PutUint64(q.Lane[:], i)
					record = testArchiveRecord(q)
					if _, err := w.Write(record[:]); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
			var dst replicatedstate.SplitReceiptProof
			var state uint64 = 1
			read := func() {
				state = state*6364136223846793005 + 1
				binary.BigEndian.PutUint64(q.Lane[:], 1+(state>>32)%tc.count)
				if n, ok := inv.lookupReceipt(g, q, &dst); !ok || n != 17 {
					b.Fatal("missing proof")
				}
			}
			for range 512 {
				read()
			}
			b.ReportAllocs()
			for b.Loop() {
				read()
			}
		})
	}
}

func TestRF3ReceiptSearchMatchesDisk(t *testing.T) {
	inv := receiptHistoryDisk(t, t.TempDir())
	g := raftmember.GroupKey{GroupID: [16]byte{17}}
	q, _ := testArchiveProof()
	for _, rows := range []int{0, 1, 2, 31, 32, 33, 64, 65, 127, 2049, 4097} {
		q.Command[1]++
		err := inv.archiveSplitReceipts(g, func(w io.Writer) error {
			for i := 1; i <= rows; i++ {
				binary.BigEndian.PutUint64(q.Lane[:], uint64(2*i))
				record := testArchiveRecord(q)
				if _, err := w.Write(record[:]); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		f, size := inv.openSplitReceipts(g)
		if f == nil {
			t.Fatal("missing archive")
		}
		h := cacheReceiptFile(f, size)
		var proof, want replicatedstate.SplitReceiptProof
		for i := 2*rows + 1; i > 0; i-- {
			binary.BigEndian.PutUint64(q.Lane[:], uint64(i))
			v, ok := h.lookup(q, &proof)
			expected, found := q.Lookup(f, size, &want)
			if ok != found || found != (i%2 == 0) || v != expected || (ok && proof != want) {
				t.Fatalf("rows=%d lane=%d got %d,%t want %d,%t", rows, i, v, ok, expected, found)
			}
			if !ok {
				continue
			}
			for field := range 3 {
				bad := q
				switch field {
				case 0:
					bad.Manifest[3]++
				case 1:
					bad.Binding[3]++
				case 2:
					bad.Command[3]++
				}
				if _, ok := h.lookup(bad, &proof); ok {
					t.Fatalf("accepted changed field %d", field)
				}
			}
			clear(proof[:])
			if _, ok := h.lookup(q, &proof); !ok || proof != want {
				t.Fatal("retry lost exact proof")
			}
		}
		h.release()
	}
}

func TestRF3ReceiptSearchInvalidatedByRename(t *testing.T) {
	inv := receiptHistoryDisk(t, t.TempDir())
	g := raftmember.GroupKey{GroupID: [16]byte{1}}
	q, record := testArchiveProof()
	var dst replicatedstate.SplitReceiptProof
	for range 2 {
		if err := inv.archiveSplitReceipts(g, func(w io.Writer) error { _, err := w.Write(record[:]); return err }); err != nil {
			t.Fatal(err)
		}
		if _, ok := inv.lookupReceipt(g, q, &dst); !ok || dst != record {
			t.Fatal("new proof unavailable")
		}
		q.Command[2]++
		record = testArchiveRecord(q)
		if _, ok := inv.lookupReceipt(g, q, &dst); ok {
			t.Fatal("unpublished proof accepted")
		}
	}
}

func TestRF3RemoteSplitReceiptPartition(t *testing.T) {
	receiptLookupFixtureWithProbe(t, true, false, func(parent context.Context, tls *rafttransport.PeerTLS, peer gateway.ReplicatedEndpoint, group raftmember.GroupKey, q replicatedstate.SplitReceiptChallenge) {
		ctx, cancel := context.WithTimeout(parent, time.Second)
		defer cancel()
		deadline, _ := ctx.Deadline()
		called := false
		stalled := func(ctx context.Context, _ gateway.ReplicatedEndpoint, until time.Time) (rafttransport.PeerConnection, error) {
			called = true
			if !until.Before(deadline) {
				t.Fatal("first peer monopolized deadline")
			}
			select {
			case <-time.After(time.Until(until)):
			case <-ctx.Done():
				t.Fatal("no time for next voter")
			}
			return nil, context.DeadlineExceeded
		}
		if _, ok := remoteReceiptQuery(ctx, tls, stalled, peer, group, q); ok || !called {
			t.Fatal("missing proof accepted or stalled peer skipped")
		}
		if rows, ok := remoteReceiptQuery(ctx, tls, nil, peer, group, q); !ok || rows != 17 {
			t.Fatal("healthy voter failed", rows, ok)
		}
	})
}
