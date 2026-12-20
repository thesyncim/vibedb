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

// SplitReceiptArchiveDigest binds a file to its exact Raft identity and
// relation manifest. Lookup must still verify the requested operation.
func SplitReceiptArchiveDigest(group raftmember.GroupKey, manifest [32]byte) [32]byte {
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
	key := SplitReceiptArchiveDigest(prev.ParentGroup, prev.RelationManifestDigest)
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
	var suffix []byte
	if o.ParentGroup == old.Group {
		if o.RelationManifestDigest != old.Command.RelationManifestDigest {
			return nil, false
		}
	} else {
		path := o.receipts.bytes()
		if len(path) == 0 {
			return nil, false
		}
		key := SplitReceiptArchiveDigest(old.Group, old.Command.RelationManifestDigest)
		for len(path) > 0 && !bytes.Equal(path[:32], key[:]) {
			path = path[receiptHopBytes:]
		}
		if len(path) == 0 {
			return nil, false
		}
		suffix = path
		for ; len(path) > 0; path = path[receiptHopBytes:] {
			hop := ReplicatedSplitOrigin{Operation: [32]byte(path[32:64]), CutoverDigest: [32]byte(path[64:96]), Child: path[receiptChildOffset]}
			r, l, f = hop.ChildAuthority(r, l, f)
		}
	}
	r, l, f = o.ChildAuthority(r, l, f)
	return suffix, r == leaf.rangeIdentity && l == leaf.lineageDigest && f == leaf.forwardingDigest
}

// The certified suffix starts at the requested parent. Intermediate
// generations may still hold the only available copy of a receipt.
func (s *Snapshot) visitReceiptHolders(suffix []byte, visit func(ReplicatedEndpoint) bool) bool {
	// The pinned directory is immutable. A miss for one incarnation
	// remains a miss across all hops in this suffix. Keep this filter
	// separate so absent voters cannot crowd out the RPC deduplicator.
	var resolved receiptPeers
	var previous []byte
	for ; len(suffix) >= receiptHopBytes; suffix = suffix[receiptHopBytes:] {
		hints := suffix[receiptVoterOffset:receiptHopBytes]
		if bytes.Equal(previous, hints) {
			continue
		}
		previous = hints
		for ; len(hints) > 0; hints = hints[receiptVoterBytes:] {
			id := [16]byte(hints[:16])
			inc := binary.LittleEndian.Uint64(hints[16:])
			if !resolved.firstIdentity(id, inc) {
				continue
			}
			for i := range s.replicatedReplicas {
				peer := &s.replicatedReplicas[i]
				if peer.Node == id && peer.NodeIncarnation == inc {
					if visit(*peer) {
						return true
					}
					break
				}
			}
		}
	}
	return false
}

// Both direct retries and abort recovery search the certified ancestor
// holders before the current voters. Neither search authorizes a write.
func (s *Snapshot) visitReceiptVoters(leaf *replicatedCatalogShard, hints []byte, visit func(ReplicatedEndpoint) bool) bool {
	if s.visitReceiptHolders(hints, visit) {
		return true
	}
	for _, peer := range s.replicatedReplicas[leaf.replicaBase : int(leaf.replicaBase)+int(leaf.replicaCount)] {
		if visit(peer) {
			return true
		}
	}
	return false
}

// A bounded duplicate filter avoids repeated RPCs across overlapping
// voter sets. When full, keep searching without retaining more nodes.
type receiptPeers struct {
	nodes        [12][16]byte
	incarnations [12]uint64
	count        int
}

func (p *receiptPeers) first(peer ReplicatedEndpoint) bool {
	return p.firstIdentity(peer.Node, peer.NodeIncarnation)
}

func (p *receiptPeers) firstIdentity(node [16]byte, incarnation uint64) bool {
	for i, id := range p.nodes[:p.count] {
		if id == node && p.incarnations[i] == incarnation {
			return false
		}
	}
	if p.count < len(p.nodes) {
		p.nodes[p.count] = node
		p.incarnations[p.count] = incarnation
		p.count++
	}
	return true
}

// SplitReceiptArchive identifies a sealed parent on the inherited receipt
// path. Only the immediate parent's full identity survives in the catalog.
type SplitReceiptArchive struct {
	Digest [32]byte
	Parent raftmember.GroupKey
}

// SplitReceiptArchives returns a detached list for a new child adoption.
// Do not carry receipts across changed schema or security fences.
func (s *Snapshot) SplitReceiptArchives(route ReplicatedRoute) []SplitReceiptArchive {
	source, ok := s.replicatedShardAt(route.Distribution, route.Shard)
	if !ok || source.group != route.Group || source.command != route.Command || uint64(source.allocation) != route.AllocationGeneration {
		return nil
	}
	o := source.splitOrigin
	if o == nil || o.SchemaGeneration != source.command.SchemaGeneration ||
		o.Creation.Fence.ProtectionEpoch != source.command.ProtectionEpoch ||
		o.Creation.Fence.ActivePolicyGeneration != source.command.ActivePolicyGeneration ||
		o.Creation.Fence.RelationManifestDigest != source.command.RelationManifestDigest {
		return nil
	}
	path := o.receipts.bytes()
	out := make([]SplitReceiptArchive, 1, 1+len(path)/receiptHopBytes)
	out[0] = SplitReceiptArchive{Digest: SplitReceiptArchiveDigest(o.ParentGroup, o.RelationManifestDigest), Parent: o.ParentGroup}
	for ; len(path) > 0; path = path[receiptHopBytes:] {
		out = append(out, SplitReceiptArchive{Digest: [32]byte(path[:32])})
	}
	return out
}

// visitReceiptDescendants verifies the distribution, schema and entire
// inherited lineage before exposing any voter hints. The caller still
// checks the operation-specific policy and protection witnesses.
func (s *Snapshot) visitReceiptDescendants(old ReplicatedRoute, visit func(*replicatedCatalogShard, []byte) bool) bool {
	for i := range s.replicatedShards {
		leaf := &s.replicatedShards[i]
		o := leaf.splitOrigin
		if o == nil || s.config.Manifests[leaf.manifest].Distribution() != old.Distribution ||
			o.SchemaGeneration != old.Command.SchemaGeneration || leaf.command.SchemaGeneration != old.Command.SchemaGeneration {
			continue
		}
		if hints, ok := o.receiptAuthority(old, leaf); ok && visit(leaf, hints) {
			return true
		}
	}
	return false
}
