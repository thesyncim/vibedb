package gateway

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/raftmember"
)

// One immutable, packed link per earlier split. No keys, endpoints, rows or
// catalog pointers survive here. Normal writes never traverse this path.
const (
	receiptChildOffset = 96
	receiptVoterOffset = receiptChildOffset + 1
	receiptVoterBytes  = 16 + 8
	receiptHopBytes    = receiptVoterOffset + ServingReplicaCount*receiptVoterBytes
)

type splitReceiptPath struct{ raw []byte }

func (p *splitReceiptPath) bytes() []byte {
	if p == nil {
		return nil
	}
	return p.raw
}

func (p *splitReceiptPath) valid() bool {
	if p == nil {
		return true
	}
	if len(p.raw) == 0 || len(p.raw)%receiptHopBytes != 0 {
		return false
	}
	for b := p.raw; len(b) > 0; b = b[receiptHopBytes:] {
		if b[receiptChildOffset] >= 3 || [32]byte(b[:32]) == ([32]byte{}) || [32]byte(b[32:64]) == ([32]byte{}) || [32]byte(b[64:96]) == ([32]byte{}) {
			return false
		}
		for i := receiptVoterOffset; i < receiptHopBytes; i += receiptVoterBytes {
			if [16]byte(b[i:i+16]) == ([16]byte{}) || binary.LittleEndian.Uint64(b[i+16:]) == 0 {
				return false
			}
		}
	}
	return true
}

func receiptParent(group raftmember.GroupKey, manifest [32]byte) [32]byte {
	var b [104]byte
	copy(b[:16], group.ClusterID[:])
	copy(b[16:32], group.ClusterIncarnation[:])
	binary.LittleEndian.PutUint64(b[32:40], group.TopologyRecoveryEpoch)
	copy(b[40:56], group.GroupID[:])
	copy(b[56:72], group.ShardIncarnation[:])
	copy(b[72:], manifest[:])
	return sha256.Sum256(b[:])
}

// InheritReceipts extends a child's proof only across unchanged schema and
// security fences. Voters are hints for finding an existing archive. The
// active catalog must still identify the same node incarnation.
func (o *ReplicatedSplitOrigin) InheritReceipts(source ReplicatedShardDescriptor) {
	o.receipts = nil
	prev := source.SplitOrigin
	if prev == nil || source.Group != o.ParentGroup || prev.RootGroup != o.RootGroup ||
		len(source.Replicas) != ServingReplicaCount || prev.SchemaGeneration != o.SchemaGeneration ||
		source.Command.SchemaGeneration != o.SchemaGeneration || source.Command.RelationManifestDigest != o.RelationManifestDigest ||
		source.Command.ActivePolicyGeneration != o.Creation.Fence.ActivePolicyGeneration ||
		source.Command.ProtectionEpoch != o.Creation.Fence.ProtectionEpoch ||
		prev.Creation.Fence.ActivePolicyGeneration != source.Command.ActivePolicyGeneration ||
		prev.Creation.Fence.ProtectionEpoch != source.Command.ProtectionEpoch ||
		prev.Creation.Fence.RelationManifestDigest != source.Command.RelationManifestDigest {
		return
	}
	prior := prev.receipts.bytes()
	path := make([]byte, len(prior)+receiptHopBytes)
	copy(path, prior)
	b := path[len(prior):]
	key := receiptParent(prev.ParentGroup, prev.RelationManifestDigest)
	copy(b[:32], key[:])
	copy(b[32:64], prev.Operation[:])
	copy(b[64:96], prev.CutoverDigest[:])
	b[receiptChildOffset] = prev.Child
	for i, v := range source.Replicas {
		at := receiptVoterOffset + i*receiptVoterBytes
		copy(b[at:at+16], v.Node[:])
		binary.LittleEndian.PutUint64(b[at+16:], v.NodeIncarnation)
	}
	o.receipts = &splitReceiptPath{raw: path}
}

// Prove each derivation from the retained parent through the live leaf.
// A path by itself cannot certify a receipt, even with a matching group.
func (o *ReplicatedSplitOrigin) receiptAuthority(old ReplicatedRoute, leaf *replicatedCatalogShard) ([]byte, bool) {
	r, l, f := old.RangeIdentity, old.LineageDigest, old.ForwardingRuleDigest
	var voters []byte
	if o.ParentGroup == old.Group {
		if o.RelationManifestDigest != old.Command.RelationManifestDigest {
			return nil, false
		}
	} else {
		path := o.receipts.bytes()
		if len(path) == 0 {
			return nil, false
		}
		key := receiptParent(old.Group, old.Command.RelationManifestDigest)
		for len(path) > 0 && !bytes.Equal(path[:32], key[:]) {
			path = path[receiptHopBytes:]
		}
		if len(path) == 0 {
			return nil, false
		}
		voters = path[receiptVoterOffset:receiptHopBytes]
		for ; len(path) > 0; path = path[receiptHopBytes:] {
			hop := ReplicatedSplitOrigin{Operation: [32]byte(path[32:64]), CutoverDigest: [32]byte(path[64:96]), Child: path[receiptChildOffset]}
			r, l, f = hop.ChildAuthority(r, l, f)
		}
	}
	r, l, f = o.ChildAuthority(r, l, f)
	return voters, r == leaf.rangeIdentity && l == leaf.lineageDigest && f == leaf.forwardingDigest
}

func (s *Snapshot) visitReceiptHolders(hints []byte, visit func(ReplicatedEndpoint) bool) bool {
	for ; len(hints) > 0; hints = hints[receiptVoterBytes:] {
		id := [16]byte(hints[:16])
		inc := binary.LittleEndian.Uint64(hints[16:])
		for _, peer := range s.replicatedReplicas {
			if peer.Node == id && peer.NodeIncarnation == inc {
				if visit(peer) {
					return true
				}
				break
			}
		}
	}
	return false
}
