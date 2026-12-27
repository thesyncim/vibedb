package rangesplit

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

const (
	childArtifactFormat           = uint16(1)
	childArtifactHeaderFixedBytes = 272
	childArtifactChunkHeaderBytes = 96
	childArtifactFooterBytes      = 160
	childArtifactRowHeaderBytes   = 8

	// DefaultChildArtifactChunkBytes keeps transfer memory bounded while
	// amortizing checksums and durable receiver commits over large blocks.
	DefaultChildArtifactChunkBytes = 4 << 20
	// MinChildArtifactChunkBytes prevents pathological framing overhead.
	MinChildArtifactChunkBytes = 4 << 10
	// MaxChildArtifactChunkBytes holds one maximum admitted row frame. Rows are
	// never fragmented, even when one exceeds the ordinary target.
	MaxChildArtifactChunkBytes = replication.MaxMutationKeyBytes +
		replication.MaxMutationValueBytes + childArtifactRowHeaderBytes
	MaxChildArtifactHeaderBytes = 1 << 20
)

var (
	ErrChildArtifact      = errors.New("rangesplit: corrupt child artifact")
	ErrChildArtifactBound = errors.New("rangesplit: child artifact exceeds its bounded format")

	childArtifactHeaderMagic = [8]byte{'V', 'D', 'B', 'S', 'P', 'L', 'T', 0}
	childArtifactChunkMagic  = [8]byte{'V', 'D', 'B', 'S', 'P', 'C', 'H', 0}
	childArtifactFooterMagic = [8]byte{'V', 'D', 'B', 'S', 'P', 'E', 'N', 0}

	childArtifactHeaderDomain = []byte("vibedb/range-split/child-header\x00")
	childArtifactChunkDomain  = []byte("vibedb/range-split/child-chunk\x00")
	childArtifactFooterDomain = []byte("vibedb/range-split/child-footer\x00")
)

// ChildArtifactSourceCut is the exact immutable source image partitioned into
// a child. It is sufficient to fence later tail translation without copying a
// complete replicated State into every child artifact.
type ChildArtifactSourceCut struct {
	DataChainDigest [sha256.Size]byte
	BaseDigest      [sha256.Size]byte
	EntryDigest     [sha256.Size]byte
	Applied         uint64
	Term            uint64
	RouteGeneration uint64
}

// ChildArtifactManifest certifies one non-serving child image. It grants no
// ownership or routing authority.
type ChildArtifactManifest struct {
	Present              bool
	Child                uint8
	PlanDigest           [sha256.Size]byte
	PlacementDigest      [sha256.Size]byte
	Source               ChildArtifactSourceCut
	TargetRoutingVersion distribution.RoutingVersion
	Descriptor           ChildArtifactDescriptor
	TargetChunkBytes     uint32
	Chunks               uint64
	Rows                 uint64
	RowBytes             uint64
	PayloadBytes         uint64
	EncodedBytes         uint64
	HeaderDigest         [sha256.Size]byte
	LastChunkDigest      [sha256.Size]byte
	Digest               [sha256.Size]byte
}

// ChildArtifactDescriptor is the allocation-free scalar child identity. The
// exact ordered endpoint set remains authenticated by PlanDigest and the
// artifact header; LeaderCount makes accidental plan/header disagreement
// visible without cloning the endpoint slice into every manifest.
type ChildArtifactDescriptor struct {
	Range                distribution.KeyRange
	Shard                distribution.ShardID
	AllocationGeneration distribution.ShardAllocationGeneration
	OwnershipEpoch       distribution.OwnershipEpoch
	LeaderCount          uint16
}

// ChildArtifactSet is the complete result of one source scan. The retained
// child has a zero manifest because its source rows are deliberately not
// copied.
type ChildArtifactSet struct {
	Partition PartitionStats
	Children  [autosplit.MaxSplitChildren]ChildArtifactManifest
}

// ChildArtifactOptions controls deterministic chunk packing. Writers and
// PayloadBuffers are indexed by child ordinal. The retained writer must be nil;
// every non-retained writer must be non-nil. A supplied buffer must have
// capacity through TargetChunkBytes. Capacity through
// MaxChildArtifactChunkBytes also prevents growth for an exceptional max row.
type ChildArtifactOptions struct {
	TargetChunkBytes int
	Writers          [autosplit.MaxSplitChildren]io.Writer
	PayloadBuffers   [autosplit.MaxSplitChildren][]byte
}

// ChildArtifactWorkspace owns the one-pass partition workspace and fixed
// writer callbacks. Reuse it serially and do not copy it after first use.
type ChildArtifactWorkspace struct {
	partition PartitionWorkspace
	writers   [autosplit.MaxSplitChildren]childArtifactWriter
	sinks     [autosplit.MaxSplitChildren]RowSink
	bound     [autosplit.MaxSplitChildren]*childArtifactWriter
}

type childArtifactWriter struct {
	w                io.Writer
	target           int
	payload          []byte
	headerBuffer     []byte
	child            uint8
	relation         replication.RelationID
	multiRelation    bool
	chunkRows        uint32
	chunks           uint64
	rows             uint64
	rowBytes         uint64
	payloadBytes     uint64
	encodedBytes     uint64
	headerDigest     [sha256.Size]byte
	previousDigest   [sha256.Size]byte
	previousKey      [replication.MaxMutationKeyBytes]byte
	previousKeyBytes uint16
	chunkHeader      [childArtifactChunkHeaderBytes]byte
	footer           [childArtifactFooterBytes]byte
	computedDigest   [sha256.Size]byte
	hasher           hash.Hash
}

// WriteChildArtifacts partitions snapshot once and writes one deterministic,
// hash-chained artifact per non-retained child. Any error invalidates every
// partial output; callers must discard or truncate all of them.
func (p *Partitioner) WriteChildArtifacts(
	snapshot *replicatedstate.ReadSnapshot,
	options ChildArtifactOptions,
	workspace *ChildArtifactWorkspace,
) (ChildArtifactSet, error) {
	if p == nil || p.RelationCount() == 0 || snapshot == nil || workspace == nil {
		return ChildArtifactSet{}, ErrInvalidPartition
	}
	if p.bundle != nil {
		fence := snapshot.Fence()
		if !p.MatchesSourceSchema(fence.Binding.SchemaGeneration, fence.RelationManifestDigest) {
			return ChildArtifactSet{}, ErrSourceFence
		}
	}
	if p.RelationCount() == 1 {
		user, ok := snapshot.Table(p.collection)
		if !ok || user == nil {
			return ChildArtifactSet{}, ErrInvalidPartition
		}
		return p.writeChildArtifacts(snapshot.State(), user.RangeDocuments, options, workspace)
	}
	if snapshot.RelationCount() != p.RelationCount() {
		return ChildArtifactSet{}, ErrSourceFence
	}
	return p.writeChildBundleArtifacts(snapshot, options, workspace)
}

func (p *Partitioner) writeChildBundleArtifacts(
	snapshot *replicatedstate.ReadSnapshot,
	options ChildArtifactOptions,
	workspace *ChildArtifactWorkspace,
) (ChildArtifactSet, error) {
	state := snapshot.State()
	if !p.matchesSource(state) {
		return ChildArtifactSet{}, ErrSourceFence
	}
	cut := sourceCut(state)
	if err := p.prepareChildArtifactWriters(&cut, &options, workspace); err != nil {
		return ChildArtifactSet{}, err
	}
	stats := newPartitionStats(p.digest, state)
	for rel := replication.RelationID(1); int(rel) <= p.RelationCount(); rel++ {
		collection, ok := snapshot.Relation(rel)
		if !ok || collection == nil {
			return ChildArtifactSet{}, ErrInvalidPartition
		}
		for child := 0; child < int(p.childCount); child++ {
			if child == int(p.retained) {
				continue
			}
			if err := workspace.writers[child].setRelation(rel); err != nil {
				return ChildArtifactSet{}, err
			}
		}
		if err := p.partitionRelationRows(
			rel, &state, collection.RangeDocuments, workspace.sinks[:p.childCount], &workspace.partition, &stats,
		); err != nil {
			return ChildArtifactSet{}, err
		}
	}
	return p.finishChildArtifactWriters(&cut, &stats, workspace)
}

func (p *Partitioner) writeChildArtifacts(
	state replicatedstate.State,
	rangeRows func(func(key, value []byte) error) error,
	options ChildArtifactOptions,
	workspace *ChildArtifactWorkspace,
) (ChildArtifactSet, error) {
	if p == nil || p.RelationCount() != 1 || rangeRows == nil || workspace == nil || !p.matchesSource(state) {
		return ChildArtifactSet{}, ErrSourceFence
	}
	cut := sourceCut(state)
	if err := p.prepareChildArtifactWriters(&cut, &options, workspace); err != nil {
		return ChildArtifactSet{}, err
	}
	stats, err := p.partitionRows(
		state, rangeRows, workspace.sinks[:p.childCount], &workspace.partition,
	)
	if err != nil {
		return ChildArtifactSet{}, err
	}
	return p.finishChildArtifactWriters(&cut, &stats, workspace)
}

func (p *Partitioner) prepareChildArtifactWriters(
	cut *ChildArtifactSourceCut,
	options *ChildArtifactOptions,
	workspace *ChildArtifactWorkspace,
) error {
	target, err := normalizeChildArtifactTarget(options.TargetChunkBytes)
	if err != nil {
		return err
	}
	for child := 0; child < int(p.childCount); child++ {
		writer := &workspace.writers[child]
		if child == int(p.retained) {
			if options.Writers[child] != nil {
				return ErrInvalidPartition
			}
			workspace.sinks[child] = nil
			*writer = childArtifactWriter{}
			continue
		}
		if options.Writers[child] == nil {
			return ErrInvalidPartition
		}
		if err := writer.prepare(
			p, uint8(child), *cut, target, options.Writers[child],
			options.PayloadBuffers[child],
		); err != nil {
			return err
		}
		if workspace.bound[child] != writer {
			workspace.sinks[child] = writer.accept
			workspace.bound[child] = writer
		}
	}
	for child := 0; child < int(p.childCount); child++ {
		if child == int(p.retained) {
			continue
		}
		if err := workspace.writers[child].writeHeader(); err != nil {
			return err
		}
	}
	return nil
}

func (p *Partitioner) finishChildArtifactWriters(
	cut *ChildArtifactSourceCut,
	stats *PartitionStats,
	workspace *ChildArtifactWorkspace,
) (ChildArtifactSet, error) {
	set := ChildArtifactSet{Partition: *stats}
	for child := 0; child < int(p.childCount); child++ {
		if child == int(p.retained) {
			continue
		}
		writer := &workspace.writers[child]
		if writer.rows != stats.Rows[child] || writer.rowBytes != stats.Bytes[child] {
			return ChildArtifactSet{}, ErrChildArtifact
		}
		manifest, err := writer.finish(p, *cut)
		if err != nil {
			return ChildArtifactSet{}, err
		}
		set.Children[child] = manifest
	}
	return set, nil
}

func sourceCut(state replicatedstate.State) ChildArtifactSourceCut {
	return ChildArtifactSourceCut{
		DataChainDigest: state.DataChainDigest, BaseDigest: state.SnapshotBaseDigest,
		EntryDigest: state.LastEntryDigest,
		Applied:     state.Applied, Term: state.LastTerm,
		RouteGeneration: state.Binding.RouteGeneration,
	}
}

func normalizeChildArtifactTarget(target int) (int, error) {
	if target == 0 {
		target = DefaultChildArtifactChunkBytes
	}
	if target < MinChildArtifactChunkBytes || target > MaxChildArtifactChunkBytes {
		return 0, fmt.Errorf("%w: target chunk bytes %d", ErrChildArtifactBound, target)
	}
	return target, nil
}

func (w *childArtifactWriter) prepare(
	p *Partitioner,
	child uint8,
	cut ChildArtifactSourceCut,
	target int,
	output io.Writer,
	buffer []byte,
) error {
	if output == nil || int(child) >= int(p.childCount) || child == p.retained {
		return ErrInvalidPartition
	}
	reusablePayload, reusableHeader, reusableHasher := w.payload, w.headerBuffer, w.hasher
	if buffer == nil {
		if cap(reusablePayload) >= target {
			buffer = reusablePayload[:0]
		} else {
			buffer = make([]byte, 0, target)
		}
	} else if cap(buffer) < target {
		return fmt.Errorf(
			"%w: child %d payload capacity %d below target %d",
			ErrChildArtifactBound, child, cap(buffer), target,
		)
	} else {
		buffer = buffer[:0]
	}
	*w = childArtifactWriter{
		w: output, target: target, payload: buffer, headerBuffer: reusableHeader, child: child,
		relation: 1, multiRelation: p.RelationCount() > 1,
	}
	if reusableHasher == nil {
		reusableHasher = sha256.New()
	}
	w.hasher = reusableHasher
	header, digest, err := makeChildArtifactHeader(
		p, child, cut, target, w.headerBuffer, w.hasher, &w.computedDigest,
	)
	if err != nil {
		return err
	}
	w.headerBuffer = header
	w.headerDigest = digest
	w.previousDigest = digest
	return nil
}

func (w *childArtifactWriter) writeHeader() error {
	header := w.headerBuffer
	if len(header) < childArtifactHeaderFixedBytes+sha256.Size {
		return ErrChildArtifact
	}
	if err := writeChildArtifactBytes(w.w, header); err != nil {
		return err
	}
	w.encodedBytes = uint64(len(header))
	return nil
}

func (w *childArtifactWriter) setRelation(relation replication.RelationID) error {
	if relation == 0 || relation < w.relation {
		return ErrChildArtifact
	}
	if relation == w.relation {
		return nil
	}
	if err := w.flush(); err != nil {
		return err
	}
	w.relation = relation
	w.previousKeyBytes = 0
	return nil
}

func (w *childArtifactWriter) accept(key, value []byte) error {
	rowFrameBytes, ok := childArtifactRowBytes(key, value)
	if !ok {
		return fmt.Errorf("%w: row", ErrChildArtifactBound)
	}
	if w.previousKeyBytes != 0 &&
		bytes.Compare(w.previousKey[:w.previousKeyBytes], key) >= 0 {
		return fmt.Errorf("%w: source keys are not strictly ordered", ErrChildArtifact)
	}
	if len(w.payload) != 0 && rowFrameBytes > w.target-len(w.payload) {
		if err := w.flush(); err != nil {
			return err
		}
	}
	if w.chunkRows == math.MaxUint32 || w.rows == math.MaxUint64 {
		return fmt.Errorf("%w: row counters", ErrChildArtifactBound)
	}
	rawBytes := uint64(len(key)) + uint64(len(value))
	if w.rowBytes > math.MaxUint64-rawBytes {
		return fmt.Errorf("%w: row bytes", ErrChildArtifactBound)
	}
	w.payload = binary.LittleEndian.AppendUint32(w.payload, uint32(len(key)))
	w.payload = binary.LittleEndian.AppendUint32(w.payload, uint32(len(value)))
	w.payload = append(w.payload, key...)
	w.payload = append(w.payload, value...)
	copy(w.previousKey[:], key)
	w.previousKeyBytes = uint16(len(key))
	w.chunkRows++
	w.rows++
	w.rowBytes += rawBytes
	return nil
}

func childArtifactRowBytes(key, value []byte) (int, bool) {
	if len(key) == 0 || len(key) > replication.MaxMutationKeyBytes ||
		len(value) == 0 || len(value) > replication.MaxMutationValueBytes {
		return 0, false
	}
	rowBytes := childArtifactRowHeaderBytes + len(key) + len(value)
	return rowBytes, rowBytes <= MaxChildArtifactChunkBytes
}

func (w *childArtifactWriter) flush() error {
	if len(w.payload) == 0 {
		if w.chunkRows != 0 {
			return ErrChildArtifact
		}
		return nil
	}
	if w.chunkRows == 0 || len(w.payload) > MaxChildArtifactChunkBytes ||
		w.chunks == math.MaxUint64 {
		return fmt.Errorf("%w: chunk counters", ErrChildArtifactBound)
	}
	total := childArtifactChunkHeaderBytes + len(w.payload) + sha256.Size
	header := w.chunkHeader[:]
	clear(header)
	copy(header[0:8], childArtifactChunkMagic[:])
	binary.LittleEndian.PutUint16(header[8:10], childArtifactFormat)
	binary.LittleEndian.PutUint16(header[10:12], childArtifactChunkHeaderBytes)
	binary.LittleEndian.PutUint32(header[12:16], uint32(total))
	binary.LittleEndian.PutUint64(header[16:24], w.chunks)
	header[24] = w.child
	if w.multiRelation {
		binary.LittleEndian.PutUint16(header[26:28], uint16(w.relation))
	}
	binary.LittleEndian.PutUint32(header[28:32], w.chunkRows)
	binary.LittleEndian.PutUint32(header[32:36], uint32(len(w.payload)))
	copy(header[48:80], w.previousDigest[:])
	childArtifactDigestPartsInto(
		w.hasher, &w.computedDigest, childArtifactChunkDomain, header, w.payload,
	)
	payloadBytes := uint64(len(w.payload))
	if w.payloadBytes > math.MaxUint64-payloadBytes ||
		w.encodedBytes > math.MaxUint64-uint64(total) {
		return fmt.Errorf("%w: artifact counters", ErrChildArtifactBound)
	}
	if err := writeChildArtifactBytes(w.w, header); err != nil {
		return err
	}
	if err := writeChildArtifactBytes(w.w, w.payload); err != nil {
		return err
	}
	if err := writeChildArtifactBytes(w.w, w.computedDigest[:]); err != nil {
		return err
	}
	w.payloadBytes += payloadBytes
	w.encodedBytes += uint64(total)
	w.chunks++
	w.previousDigest = w.computedDigest
	w.payload = w.payload[:0]
	w.chunkRows = 0
	return nil
}

func (w *childArtifactWriter) finish(
	p *Partitioner,
	cut ChildArtifactSourceCut,
) (ChildArtifactManifest, error) {
	if err := w.flush(); err != nil {
		return ChildArtifactManifest{}, err
	}
	if w.encodedBytes > math.MaxUint64-childArtifactFooterBytes {
		return ChildArtifactManifest{}, fmt.Errorf("%w: encoded bytes", ErrChildArtifactBound)
	}
	manifest := ChildArtifactManifest{
		Present: true, Child: w.child, PlanDigest: p.digest,
		PlacementDigest: p.program.Digest(), Source: cut,
		TargetRoutingVersion: p.target, Descriptor: p.artifactDescriptor(w.child),
		TargetChunkBytes: uint32(w.target), Chunks: w.chunks, Rows: w.rows,
		RowBytes: w.rowBytes, PayloadBytes: w.payloadBytes,
		EncodedBytes: w.encodedBytes + childArtifactFooterBytes, HeaderDigest: w.headerDigest,
		LastChunkDigest: w.previousDigest,
	}
	putChildArtifactFooter(&w.footer, &manifest)
	childArtifactDigestPartsInto(
		w.hasher, &w.computedDigest, childArtifactFooterDomain, w.footer[:128], nil,
	)
	manifest.Digest = w.computedDigest
	copy(w.footer[128:], manifest.Digest[:])
	if err := writeChildArtifactBytes(w.w, w.footer[:]); err != nil {
		return ChildArtifactManifest{}, err
	}
	w.encodedBytes = manifest.EncodedBytes
	return manifest, nil
}

// putChildArtifactFooter writes the authenticated prefix. Both the writer and
// the staging check use the final encoded size, including the footer itself.
func putChildArtifactFooter(footer *[childArtifactFooterBytes]byte, manifest *ChildArtifactManifest) {
	copy(footer[:], childArtifactFooterMagic[:])
	// Format (u16), header size (u16), record size (u32).
	const layout = uint64(childArtifactFormat) | childArtifactFooterBytes<<16 | childArtifactFooterBytes<<32
	binary.LittleEndian.PutUint64(footer[8:], layout)
	binary.LittleEndian.PutUint64(footer[16:], manifest.Chunks)
	binary.LittleEndian.PutUint64(footer[24:], manifest.Rows)
	binary.LittleEndian.PutUint64(footer[32:], manifest.RowBytes)
	binary.LittleEndian.PutUint64(footer[40:], manifest.PayloadBytes)
	binary.LittleEndian.PutUint64(footer[48:], manifest.EncodedBytes)
	binary.LittleEndian.PutUint64(footer[56:], uint64(manifest.Child))
	copy(footer[64:96], manifest.LastChunkDigest[:])
	copy(footer[96:128], manifest.HeaderDigest[:])
}

func (p *Partitioner) artifactDescriptor(child uint8) ChildArtifactDescriptor {
	descriptor := p.children[child]
	return ChildArtifactDescriptor{
		Range: descriptor.Range, Shard: descriptor.Shard,
		AllocationGeneration: descriptor.AllocationGeneration,
		OwnershipEpoch:       descriptor.OwnershipEpoch,
		LeaderCount:          uint16(len(descriptor.Leaders)),
	}
}

func makeChildArtifactHeader(
	p *Partitioner,
	child uint8,
	cut ChildArtifactSourceCut,
	target int,
	buffer []byte,
	hasher hash.Hash,
	computed *[sha256.Size]byte,
) ([]byte, [sha256.Size]byte, error) {
	if p == nil || int(child) >= int(p.childCount) || child == p.retained ||
		cut.Applied == 0 || cut.Term == 0 || cut.RouteGeneration == 0 ||
		cut.DataChainDigest == ([sha256.Size]byte{}) ||
		cut.BaseDigest == ([sha256.Size]byte{}) ||
		cut.EntryDigest == ([sha256.Size]byte{}) {
		return nil, [sha256.Size]byte{}, ErrInvalidPartition
	}
	descriptor := p.children[child]
	if len(descriptor.Shard) == 0 || len(descriptor.Shard) > math.MaxUint16 ||
		len(p.collection) == 0 || len(p.collection) > math.MaxUint16 ||
		len(descriptor.Leaders) == 0 || len(descriptor.Leaders) > math.MaxUint16 {
		return nil, [sha256.Size]byte{}, fmt.Errorf("%w: header identity", ErrChildArtifactBound)
	}
	total := childArtifactHeaderFixedBytes + len(descriptor.Shard) + len(p.collection) + sha256.Size
	for _, endpoint := range descriptor.Leaders {
		if len(endpoint) == 0 || len(endpoint) > math.MaxUint16 ||
			total > MaxChildArtifactHeaderBytes-2-len(endpoint) {
			return nil, [sha256.Size]byte{}, fmt.Errorf("%w: endpoint identity", ErrChildArtifactBound)
		}
		total += 2 + len(endpoint)
	}
	if total > MaxChildArtifactHeaderBytes {
		return nil, [sha256.Size]byte{}, fmt.Errorf("%w: header bytes", ErrChildArtifactBound)
	}
	var header []byte
	if cap(buffer) < total {
		header = make([]byte, total)
	} else {
		header = buffer[:total]
		clear(header)
	}
	copy(header[0:8], childArtifactHeaderMagic[:])
	binary.LittleEndian.PutUint16(header[8:10], childArtifactFormat)
	binary.LittleEndian.PutUint16(header[10:12], childArtifactHeaderFixedBytes)
	binary.LittleEndian.PutUint32(header[12:16], uint32(total))
	binary.LittleEndian.PutUint32(header[16:20], uint32(target))
	binary.LittleEndian.PutUint32(header[20:24], MaxChildArtifactChunkBytes)
	header[24], header[25], header[26] = child, p.childCount, p.source.BucketBits
	binary.LittleEndian.PutUint16(header[28:30], uint16(len(descriptor.Shard)))
	binary.LittleEndian.PutUint16(header[30:32], uint16(len(p.collection)))
	binary.LittleEndian.PutUint16(header[32:34], uint16(len(descriptor.Leaders)))
	binary.LittleEndian.PutUint64(header[40:48], cut.Applied)
	binary.LittleEndian.PutUint64(header[48:56], cut.Term)
	binary.LittleEndian.PutUint64(header[56:64], cut.RouteGeneration)
	binary.LittleEndian.PutUint64(header[64:72], uint64(descriptor.AllocationGeneration))
	binary.LittleEndian.PutUint64(header[72:80], uint64(descriptor.OwnershipEpoch))
	binary.LittleEndian.PutUint64(header[80:88], uint64(p.target))
	copy(header[88:96], descriptor.Range.Start[:])
	copy(header[96:104], descriptor.Range.End.Point[:])
	if descriptor.Range.End.Max {
		header[104] = 1
	}
	copy(header[112:144], p.digest[:])
	placement := p.program.Digest()
	copy(header[144:176], placement[:])
	copy(header[176:208], cut.DataChainDigest[:])
	copy(header[208:240], cut.BaseDigest[:])
	copy(header[240:272], cut.EntryDigest[:])
	cursor := childArtifactHeaderFixedBytes
	cursor += copy(header[cursor:], descriptor.Shard)
	cursor += copy(header[cursor:], p.collection)
	for _, endpoint := range descriptor.Leaders {
		binary.LittleEndian.PutUint16(header[cursor:cursor+2], uint16(len(endpoint)))
		cursor += 2
		cursor += copy(header[cursor:], endpoint)
	}
	childArtifactDigestPartsInto(
		hasher, computed, childArtifactHeaderDomain, header[:cursor], nil,
	)
	digest := *computed
	copy(header[cursor:], digest[:])
	return header, digest, nil
}

func childArtifactDigestPartsInto(
	hasher hash.Hash,
	digest *[sha256.Size]byte,
	domain, first, second []byte,
) {
	hasher.Reset()
	_, _ = hasher.Write(domain)
	_, _ = hasher.Write(first)
	_, _ = hasher.Write(second)
	_ = hasher.Sum(digest[:0])
}

func writeChildArtifactBytes(w io.Writer, src []byte) error {
	for len(src) != 0 {
		n, err := w.Write(src)
		if n < 0 || n > len(src) {
			return io.ErrShortWrite
		}
		src = src[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}
