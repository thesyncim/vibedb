package raftmodel

import (
	"encoding/binary"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "go.etcd.io/raft/v3/raftpb"
)

// digestGroup drives only the digest exchange between three replicas; member
// 1 leads.
type digestGroup struct {
	t     testing.TB
	term  uint64
	nodes [4]*Node
	flip  [4]uint64 // index from which a member's digest is wrong
	bytes int
}

func newDigestGroup(t testing.TB) *digestGroup {
	g := &digestGroup{t: t, term: 5}
	for id := uint64(1); id <= 3; id++ {
		g.nodes[id] = &Node{id: id, published: Publication{Applied: 10, ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}}}}
	}
	return g
}

func (g *digestGroup) digest(member, index uint64) (d [32]byte) {
	binary.BigEndian.PutUint64(d[:], index)
	if g.flip[member] != 0 && index >= g.flip[member] {
		d[8] = byte(member)
	}
	return d
}

func (g *digestGroup) apply(member, last uint64) {
	n := g.nodes[member]
	var digests [][32]byte
	for i := n.published.Applied + 1; i <= last; i++ {
		digests = append(digests, g.digest(member, i))
	}
	if len(digests) != 0 {
		n.published.Applied, n.published.DataChainDigest = last, digests[len(digests)-1]
		n.digests.applied(n, last, digests)
	}
}

func (g *digestGroup) deliver(kind pb.MessageType, from, to uint64, entries []*pb.Entry) {
	m := &pb.Message{Type: &kind, From: &from, To: &to, Term: proto.Uint64(g.term), Entries: entries}
	g.nodes[from].AttachDigest(m)
	if !ValidDigestContext(kind, m.Context) {
		g.t.Fatalf("%v carries an invalid context %x", kind, m.Context)
	}
	g.bytes += len(m.Context)
	g.nodes[to].receiveDigest(m)
}

// round appends entries up to last, applies them everywhere, and lets the
// next append carry the followers' answers.
func (g *digestGroup) round(last uint64, followers ...uint64) {
	entries := []*pb.Entry{{Index: proto.Uint64(last), Term: proto.Uint64(g.term)}}
	for _, id := range followers {
		g.deliver(pb.MsgApp, 1, id, entries)
		g.deliver(pb.MsgAppResp, id, 1, nil)
	}
	g.apply(1, last)
	for _, id := range followers {
		g.apply(id, last)
		g.deliver(pb.MsgAppResp, id, 1, nil)
	}
}

func TestReplicaDigestsAgree(t *testing.T) {
	g := newDigestGroup(t)
	g.round(20, 2, 3)
	if got := g.nodes[1].DigestStatus(); got.Compared != 20 || got.Divergence != nil {
		t.Fatalf("status = %+v", got)
	}
	if g.bytes != 2*(DigestRequestBytes+DigestReportBytes) {
		t.Fatalf("one check cost %d bytes", g.bytes)
	}
	// A busy group checks one entry in digestCheckEntries.
	g.round(20+digestCheckEntries-1, 2, 3)
	if g.bytes != 2*(DigestRequestBytes+DigestReportBytes) {
		t.Fatal("a second check started early")
	}
	g.round(20+digestCheckEntries, 2, 3)
	if got := g.nodes[1].DigestStatus().Compared; got != 20+digestCheckEntries {
		t.Fatalf("compared through %d", got)
	}
}

func TestReplicaDigestsNameTheMinority(t *testing.T) {
	for name, test := range map[string]struct {
		wrong     []uint64
		followers []uint64
		want      []uint64
	}{
		"follower":              {[]uint64{3}, []uint64{2, 3}, []uint64{3}},
		"leader":                {[]uint64{1}, []uint64{2, 3}, []uint64{1}},
		"all differ":            {[]uint64{2, 3}, []uint64{2, 3}, nil},
		"one replica is down":   {[]uint64{2}, []uint64{2}, nil},
		"down, leader is wrong": {[]uint64{1}, []uint64{2}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			g := newDigestGroup(t)
			for _, member := range test.wrong {
				g.flip[member] = 15
			}
			var reported []*ReplicaDivergence
			g.nodes[1].ObserveDivergence(func(d *ReplicaDivergence) { reported = append(reported, d) })
			g.round(20, test.followers...)
			got := g.nodes[1].DigestStatus().Divergence
			if len(test.followers) == 1 {
				// The third voter may still settle it, until the next check.
				if got != nil {
					t.Fatalf("an open check already concluded %+v", got)
				}
				g.round(20+digestCheckEntries, test.followers...)
				got = g.nodes[1].DigestStatus().Divergence
			}
			if got == nil || !slices.Equal(got.Divergent, test.want) || got.FirstIndex != 20 || got.Checks != 1 ||
				len(got.Digests) != 1+len(test.followers) {
				t.Fatalf("divergence = %+v, want %v", got, test.want)
			}
			g.round(20+2*digestCheckEntries, test.followers...)
			got = g.nodes[1].DigestStatus().Divergence
			if got.Checks != 2 || got.FirstIndex != 20 || got.Index == 20 {
				t.Fatalf("second check = %+v", got)
			}
			if len(reported) != 2 || reported[1] != got {
				t.Fatalf("observer saw %d changes", len(reported))
			}
			// The findings belong to the leading term: a new leader starts over.
			heartbeat, from, term := pb.MsgHeartbeat, uint64(2), g.term+1
			g.nodes[1].receiveDigest(&pb.Message{Type: &heartbeat, From: &from, Term: &term})
			if status := g.nodes[1].DigestStatus(); status != (ReplicaDigestStatus{}) || len(reported) != 3 {
				t.Fatalf("a follower still reports %+v", status)
			}
		})
	}
}

// A repaired replica compares equal again, and the report ends.
func TestReplicaDigestsRecover(t *testing.T) {
	g := newDigestGroup(t)
	g.flip[3] = 15
	g.round(20, 2, 3)
	g.flip[3] = 0
	g.round(20+digestCheckEntries, 2, 3)
	if got := g.nodes[1].DigestStatus(); got.Divergence != nil || got.Compared != 20+digestCheckEntries {
		t.Fatalf("status = %+v", got)
	}
}

// Replicas apply in batches of their own and at their own pace. Only the
// digest at the check index counts.
func TestReplicaDigestsIgnoreLagAndBatching(t *testing.T) {
	g := newDigestGroup(t)
	entries := func(last uint64) []*pb.Entry { return []*pb.Entry{{Index: proto.Uint64(last)}} }
	g.deliver(pb.MsgApp, 1, 2, entries(20))
	g.deliver(pb.MsgApp, 1, 3, entries(20))
	g.apply(1, 25)
	g.apply(2, 15)
	g.deliver(pb.MsgAppResp, 2, 1, nil)
	if g.nodes[1].DigestStatus().Compared != 0 || g.bytes != 2*DigestRequestBytes {
		t.Fatal("a replica answered before it applied the index")
	}
	g.apply(3, 40)
	g.deliver(pb.MsgAppResp, 3, 1, nil)
	g.apply(2, 21)
	g.deliver(pb.MsgAppResp, 2, 1, nil)
	if got := g.nodes[1].DigestStatus(); got.Compared != 20 || got.Divergence != nil {
		t.Fatalf("status = %+v", got)
	}
}

func TestReplicaDigestsMissedIndexIsNoVerdict(t *testing.T) {
	g := newDigestGroup(t)
	g.apply(3, 30) // the request reaches it too late
	g.round(20, 2, 3)
	if got := g.nodes[1].DigestStatus(); got.Compared != 0 || got.Divergence != nil {
		t.Fatalf("status = %+v", got)
	}
	g.round(20+digestCheckEntries, 2, 3)
	if got := g.nodes[1].DigestStatus().Compared; got != 20+digestCheckEntries {
		t.Fatalf("compared through %d after a miss", got)
	}
}

func TestReplicaDigestsIgnoreAnotherTerm(t *testing.T) {
	g := newDigestGroup(t)
	g.deliver(pb.MsgApp, 1, 2, []*pb.Entry{{Index: proto.Uint64(20)}})
	g.apply(1, 20)
	g.apply(2, 20)
	g.term++
	before := g.bytes
	g.deliver(pb.MsgAppResp, 2, 1, nil)
	if g.bytes != before {
		t.Fatal("an answer crossed into the next term")
	}
}

func TestReplicaDigestsIdleGroup(t *testing.T) {
	g := newDigestGroup(t)
	g.flip[2] = 12
	for id := uint64(1); id <= 3; id++ {
		g.apply(id, 20)
	}
	for id := uint64(2); id <= 3; id++ {
		digest, ok := g.nodes[id].DigestAt(20)
		if !ok {
			t.Fatal("no digest at the applied index")
		}
		g.nodes[1].ObserveIdleDigest(id, g.term, 20, digest)
	}
	if got := g.nodes[1].DigestStatus().Divergence; got == nil || !slices.Equal(got.Divergent, []uint64{2}) {
		t.Fatalf("divergence = %+v", got)
	}
	if _, ok := g.nodes[2].DigestAt(19); ok {
		t.Fatal("a digest was reported for another index")
	}
}

func BenchmarkReplicaDigestPerEntry(b *testing.B) {
	g := newDigestGroup(b)
	kind, from, to, term, last := pb.MsgApp, uint64(1), uint64(2), g.term, uint64(10)
	entries := []*pb.Entry{{Index: &last}}
	app := &pb.Message{Type: &kind, From: &from, To: &to, Term: &term, Entries: entries}
	respKind := pb.MsgAppResp
	resp := &pb.Message{Type: &respKind, From: &to, To: &from, Term: &term}
	voters := &pb.ConfState{Voters: []uint64{1, 2}}
	g.nodes[1].published.ConfState, g.nodes[2].published.ConfState = voters, voters
	digests := make([][32]byte, 1)
	step := func() {
		last++
		app.Context, resp.Context = nil, nil
		g.nodes[1].AttachDigest(app)
		g.nodes[2].receiveDigest(app)
		for _, n := range g.nodes[1:3] {
			digests[0][0] = byte(last)
			n.published.Applied, n.published.DataChainDigest = last, digests[0]
			n.digests.applied(n, last, digests)
		}
		g.nodes[2].AttachDigest(resp)
		g.nodes[1].receiveDigest(resp)
		g.bytes += len(app.Context) + len(resp.Context)
	}
	for range 200 {
		step()
	}
	if n := testing.AllocsPerRun(1000, step); n != 0 {
		b.Fatalf("%v allocations per entry", n)
	}
	g.bytes = 0
	b.ReportAllocs()
	for b.Loop() {
		step()
	}
	b.ReportMetric(float64(g.bytes)/float64(b.N), "wire-B/entry")
}

// Hosts queue messages after AttachDigest returns; later checks must not
// rewrite them.
func TestReplicaDigestContextOutlivesTheNextCheck(t *testing.T) {
	g := newDigestGroup(t)
	kind, to := pb.MsgApp, uint64(2)
	app := func(last uint64) *pb.Message {
		m := &pb.Message{Type: &kind, To: &to, Term: &g.term, Entries: []*pb.Entry{{Index: &last}}}
		g.nodes[1].AttachDigest(m)
		return m
	}
	first := app(20)
	second := app(20 + digestAbandonEntries)
	if binary.BigEndian.Uint64(first.Context) != 20 || binary.BigEndian.Uint64(second.Context) != 20+digestAbandonEntries {
		t.Fatalf("contexts = %x, %x", first.Context, second.Context)
	}
}

// The transport strips entries the receiver already applied, so a request can
// arrive on an empty append. Across a leader change such a request must
// neither be answered to the old leader nor disturb the new leader's check.
func TestReplicaDigestsStrippedRequestAcrossLeaderChange(t *testing.T) {
	g := newDigestGroup(t)
	request := func(from, to, term, last uint64) *pb.Message {
		kind := pb.MsgApp
		m := &pb.Message{Type: &kind, From: &from, To: &to, Term: &term, Entries: []*pb.Entry{{Index: &last, Term: &term}}}
		g.nodes[from].AttachDigest(m)
		m.Entries = nil
		if len(m.Context) != DigestRequestBytes || !ValidDigestContext(kind, m.Context) {
			t.Fatalf("stripped request carries %x", m.Context)
		}
		return m
	}
	answer := func(from, to, term uint64) *pb.Message {
		kind := pb.MsgAppResp
		m := &pb.Message{Type: &kind, From: &from, To: &to, Term: &term}
		g.nodes[from].AttachDigest(m)
		return m
	}

	late := request(1, 3, 5, 20) // delayed in the network
	g.nodes[2].receiveDigest(request(1, 2, 5, 20))
	for id := uint64(1); id <= 3; id++ {
		g.apply(id, 20)
	}

	// Member 2 leads term 6 while an answer to member 1 is still due, and
	// member 3 has already applied what it is asked about.
	first, second := request(2, 1, 6, 30), request(2, 3, 6, 30)
	g.apply(3, 30)
	g.nodes[1].receiveDigest(first)
	g.nodes[3].receiveDigest(second)
	g.nodes[3].receiveDigest(late)
	if m := answer(3, 1, 5); len(m.Context) != 0 {
		t.Fatalf("answered the old leader: %x", m.Context)
	}
	if m := answer(2, 1, 6); len(m.Context) != 0 {
		t.Fatalf("the new leader answered: %x", m.Context)
	}
	g.apply(1, 30)
	g.apply(2, 30)
	for _, id := range []uint64{1, 3} {
		m := answer(id, 2, 6)
		if len(m.Context) != DigestReportBytes || binary.BigEndian.Uint64(m.Context) != 30 {
			t.Fatalf("member %d answered %x", id, m.Context)
		}
		g.nodes[2].receiveDigest(m)
	}
	if got := g.nodes[2].DigestStatus(); got.Compared != 30 || got.Divergence != nil {
		t.Fatalf("new leader's status = %+v", got)
	}
	if got := g.nodes[1].DigestStatus(); got != (ReplicaDigestStatus{}) {
		t.Fatalf("old leader still reports %+v", got)
	}
}
