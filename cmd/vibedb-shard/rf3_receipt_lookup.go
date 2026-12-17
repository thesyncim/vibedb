package main

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

var receiptLookupMagic = [8]byte{'V', 'B', 'R', 'C', 'P', 'T', 1, 0}

// The trust domain comes from mTLS. The caller must independently verify
// the returned record against the retained command. A zero record is a miss.
type receiptLookupFrame [160]byte

// Each side has one outstanding request. Both buffers are fully overwritten
// before use, including a zero response on an archive miss.
type receiptLookupBuffers struct {
	frame receiptLookupFrame
	proof replicatedstate.SplitReceiptProof
}

var receiptBuffers = sync.Pool{New: func() any { return new(receiptLookupBuffers) }}

func (f *receiptLookupFrame) encode(group raftmember.GroupKey, q replicatedstate.SplitReceiptChallenge) {
	copy(f[:8], receiptLookupMagic[:])
	copy(f[8:24], group.GroupID[:])
	copy(f[24:40], group.ShardIncarnation[:])
	binary.BigEndian.PutUint64(f[40:48], group.TopologyRecoveryEpoch)
	copy(f[48:64], q.Lane[:])
	copy(f[64:96], q.Binding[:])
	copy(f[96:128], q.Manifest[:])
	copy(f[128:], q.Command[:])
}
func (f *receiptLookupFrame) decode(domain rafttransport.TrustDomain) (raftmember.GroupKey, replicatedstate.SplitReceiptChallenge, bool) {
	g := raftmember.GroupKey{ClusterID: domain.ClusterID, ClusterIncarnation: domain.ClusterIncarnation, TopologyRecoveryEpoch: binary.BigEndian.Uint64(f[40:48])}
	copy(g.GroupID[:], f[8:24])
	copy(g.ShardIncarnation[:], f[24:40])
	var q replicatedstate.SplitReceiptChallenge
	copy(q.Lane[:], f[48:64])
	copy(q.Binding[:], f[64:96])
	copy(q.Manifest[:], f[96:128])
	copy(q.Command[:], f[128:])
	return g, q, [8]byte(f[:8]) == receiptLookupMagic && g.GroupID != ([16]byte{}) && g.ShardIncarnation != ([16]byte{}) && g.TopologyRecoveryEpoch != 0
}

type receiptLookupService struct {
	inventory *rf3AdoptedGroupInventory
	gate      *serviceauthz.Gate
	domain    rafttransport.TrustDomain
}

func (s receiptLookupService) Serve(ctx context.Context, conn rafttransport.PeerConnection) error {
	p := conn.PeerIdentity()
	generation := s.gate.Generation()
	if ctx.Err() != nil || conn.TrafficClass() != rafttransport.TrafficShardControl || p.TrustDomain != s.domain ||
		s.gate.Check(p.Node, generation, serviceauthz.CapabilityTransactionRecovery) != serviceauthz.DecisionAllow {
		return errRF3Serving
	}
	if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
		return err
	}
	buf := receiptBuffers.Get().(*receiptLookupBuffers)
	defer receiptBuffers.Put(buf)
	if _, err := io.ReadFull(conn, buf.frame[:]); err != nil {
		return err
	}
	group, q, valid := buf.frame.decode(s.domain)
	if !valid {
		return errRF3Serving
	}
	if !s.lookup(group, q, &buf.proof) || generation != s.gate.Generation() {
		clear(buf.proof[:])
	}
	n, err := conn.Write(buf.proof[:])
	if err == nil && n != len(buf.proof) {
		return io.ErrShortWrite
	}
	return err
}
func (s receiptLookupService) lookup(g raftmember.GroupKey, q replicatedstate.SplitReceiptChallenge, dst *replicatedstate.SplitReceiptProof) bool {
	f, size := s.inventory.openSplitReceipts(g)
	if f == nil {
		return false
	}
	defer f.Close()
	_, ok := q.Lookup(f, size, dst)
	return ok
}

// One bounded point read per certified voter. Never send SQL, mutation
// payloads, or an actionable proposal to a child.
func remoteReceiptLookup(ctx context.Context, tls *rafttransport.PeerTLS, open gatewayruntime.ReceiptOpener, peer gateway.ReplicatedEndpoint, group raftmember.GroupKey, cmd replication.CommandView, manifest [32]byte) (int64, bool) {
	q, ok := replicatedstate.NewSplitReceiptChallenge(cmd, manifest)
	if !ok {
		return 0, false
	}
	return remoteReceiptQuery(ctx, tls, open, peer, group, q)
}

func remoteReceiptQuery(ctx context.Context, tls *rafttransport.PeerTLS, open gatewayruntime.ReceiptOpener, peer gateway.ReplicatedEndpoint, group raftmember.GroupKey, q replicatedstate.SplitReceiptChallenge) (int64, bool) {
	if tls == nil || peer.ControlAddress == "" || peer.Node == (rafttransport.NodeID{}) || tls.LocalIdentity().TrustDomain != (rafttransport.TrustDomain{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation}) {
		return 0, false
	}
	until := time.Now().Add(time.Second)
	caller := ctx
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(until) {
		until = deadline
	} else {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, until)
		defer cancel()
	}
	var conn rafttransport.PeerConnection
	var e error
	if open != nil {
		conn, e = open(ctx, peer)
	} else {
		// Deployments without a control manifest have no shared pool.
		raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", peer.ControlAddress)
		if err != nil {
			return 0, false
		}
		conn, e = tls.Client(ctx, raw, peer.Node, rafttransport.TrafficShardControl, func() time.Time { return until })
	}
	if e != nil {
		return 0, false
	}
	defer conn.Close()
	if conn.PeerIdentity().Node != peer.Node || conn.PeerIdentity().TrustDomain != tls.LocalIdentity().TrustDomain ||
		conn.TrafficClass() != rafttransport.TrafficShardControl || conn.SetDeadline(until) != nil {
		return 0, false
	}
	// The stream deadline already bounds I/O. Only caller cancellation
	// needs to interrupt it earlier.
	stop := context.AfterFunc(caller, func() { _ = conn.SetDeadline(time.Now()) })
	defer stop()
	buf := receiptBuffers.Get().(*receiptLookupBuffers)
	defer receiptBuffers.Put(buf)
	buf.frame.encode(group, q)
	if n, e := conn.Write(buf.frame[:]); e != nil || n != len(buf.frame) {
		return 0, false
	}
	if _, e := io.ReadFull(conn, buf.proof[:]); e != nil || ctx.Err() != nil {
		return 0, false
	}
	return q.Verify(&buf.proof)
}
