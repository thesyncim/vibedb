package rangesplit

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replication"
)

var ErrSplitControlRecord = errors.New("rangesplit: invalid split control record")

const (
	splitControlFormat            = uint16(0)
	captureControlHeaderBytes     = 360
	tailControlBytes              = 360
	artifactControlHeaderBytes    = 224
	artifactControlManifestBytes  = 376
	MaxArtifactControlRecordBytes = artifactControlHeaderBytes +
		autosplit.MaxSplitChildren*(artifactControlManifestBytes+replication.MaxTableBytes) + sha256.Size
)

var (
	captureControlMagic   = [8]byte{'V', 'D', 'B', 'S', 'C', 'A', 'P', 0}
	artifactControlMagic  = [8]byte{'V', 'D', 'B', 'S', 'A', 'R', 'T', 0}
	tailControlMagic      = [8]byte{'V', 'D', 'B', 'S', 'T', 'A', 'I', 'L'}
	captureControlDomain  = []byte("vibedb/range-split/capture-control\x00")
	artifactControlDomain = []byte("vibedb/range-split/artifact-control\x00")
	tailControlDomain     = []byte("vibedb/range-split/tail-control\x00")
)

// SourceCaptureDescriptor is the bounded durable identity and progress record
// for a source capture. It contains no captured row or document bytes.
type SourceCaptureDescriptor struct {
	PlanDigest      [sha256.Size]byte
	PlacementDigest [sha256.Size]byte
	Table           string
	Base            ChildArtifactSourceCut
	Head            ChildArtifactSourceCut
	Coordinates     TailSourceCoordinates
}

// SplitControlRecordWorkspace retains checksum state for allocation-free warm
// appends. Reuse it serially; it contains no record bytes or authority.
type SplitControlRecordWorkspace struct {
	hasher hash.Hash
	digest [sha256.Size]byte
}

// Descriptor returns a detached control record only at a fully published
// capture boundary. A pending transition is deliberately not representable.
func (c *SourceCapture) Descriptor() (SourceCaptureDescriptor, error) {
	if c == nil {
		return SourceCaptureDescriptor{}, ErrSourceCapture
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.begun.Load() || c.pending != 0 {
		return SourceCaptureDescriptor{}, ErrSourceCapture
	}
	return SourceCaptureDescriptor{
		PlanDigest: c.partitioner.digest, PlacementDigest: c.placement,
		Table: c.partitioner.collection, Base: c.base,
		Head: ChildArtifactSourceCut{
			DataChainDigest: c.current.dataChainDigest, BaseDigest: c.base.BaseDigest,
			EntryDigest: c.current.entryDigest, Applied: c.current.applied,
			Term: c.current.term, RouteGeneration: c.current.routeGeneration,
		},
		Coordinates: TailSourceCoordinates{
			OwnershipEpoch:  c.current.ownershipEpoch,
			RoutingVersion:  c.current.routingVersion,
			RouteGeneration: c.current.routeGeneration,
		},
	}, nil
}

// ValidateSourceCaptureDescriptor binds a decoded descriptor to the exact
// immutable partition plan. It performs no I/O and grants no authority.
func (p *Partitioner) ValidateSourceCaptureDescriptor(d SourceCaptureDescriptor) error {
	if p == nil || !validSourceCaptureDescriptor(d) || d.PlanDigest != p.digest ||
		d.PlacementDigest != p.program.Digest() || d.Table != p.collection {
		return ErrSplitControlRecord
	}
	return nil
}

func visitCaptureDescriptor(c *frameCodec, d *SourceCaptureDescriptor) {
	c.at(24)
	c.digest(&d.PlanDigest)
	c.digest(&d.PlacementDigest)
	c.digest(&d.Base.DataChainDigest)
	c.digest(&d.Base.BaseDigest)
	c.digest(&d.Base.EntryDigest)
	c.digest(&d.Head.DataChainDigest)
	c.digest(&d.Head.BaseDigest)
	c.digest(&d.Head.EntryDigest)
	c.u64(&d.Base.Applied)
	c.u64(&d.Base.Term)
	c.u64(&d.Base.RouteGeneration)
	c.u64(&d.Head.Applied)
	c.u64(&d.Head.Term)
	c.u64(&d.Head.RouteGeneration)
	c.u64(&d.Coordinates.OwnershipEpoch)
	c.u64(&d.Coordinates.RoutingVersion)
	c.u64(&d.Coordinates.RouteGeneration)
}

func AppendSourceCaptureDescriptor(dst []byte, d SourceCaptureDescriptor) ([]byte, error) {
	return AppendSourceCaptureDescriptorWithWorkspace(dst, d, &SplitControlRecordWorkspace{})
}

func AppendSourceCaptureDescriptorWithWorkspace(dst []byte, d SourceCaptureDescriptor, workspace *SplitControlRecordWorkspace) ([]byte, error) {
	if workspace == nil || !validSourceCaptureDescriptor(d) {
		return dst, ErrSplitControlRecord
	}
	total := captureControlHeaderBytes + len(d.Table) + sha256.Size
	dst, f := allocFrame(dst, total)
	putFrameHeader(f, captureControlMagic, splitControlFormat, captureControlHeaderBytes, uint32(total))
	clear(f[16:24])
	c := newEncoder(f)
	visitCaptureDescriptor(&c, &d)
	binary.LittleEndian.PutUint32(f[352:356], uint32(len(d.Table)))
	clear(f[356:360])
	copy(f[captureControlHeaderBytes:], d.Table)
	sealFrameDigest(&workspace.hasher, &workspace.digest, captureControlDomain, f[:total-sha256.Size])
	copy(f[total-sha256.Size:], workspace.digest[:])
	return dst, nil
}

func OpenSourceCaptureDescriptor(raw []byte) (SourceCaptureDescriptor, error) {
	if !validControlEnvelope(raw, captureControlMagic, captureControlHeaderBytes,
		captureControlHeaderBytes+sha256.Size, captureControlHeaderBytes+replication.MaxTableBytes+sha256.Size,
		captureControlDomain) || binary.LittleEndian.Uint32(raw[356:360]) != 0 {
		return SourceCaptureDescriptor{}, ErrSplitControlRecord
	}
	collectionBytes := int(binary.LittleEndian.Uint32(raw[352:356]))
	if collectionBytes == 0 || collectionBytes > replication.MaxTableBytes ||
		captureControlHeaderBytes+collectionBytes+sha256.Size != len(raw) {
		return SourceCaptureDescriptor{}, ErrSplitControlRecord
	}
	d := SourceCaptureDescriptor{Table: string(raw[captureControlHeaderBytes : len(raw)-sha256.Size])}
	c := newDecoder(raw)
	visitCaptureDescriptor(&c, &d)
	if !validSourceCaptureDescriptor(d) {
		return SourceCaptureDescriptor{}, ErrSplitControlRecord
	}
	return d, nil
}

func visitArtifactPartition(c *frameCodec, p *PartitionStats) {
	c.at(24)
	c.digest(&p.PlanDigest)
	c.digest(&p.SourceDigest)
	c.digest(&p.SourceBase)
	c.digest(&p.SourceEntry)
	c.u64(&p.SourceApplied)
	c.u64(&p.SourceTerm)
	c.u64(&p.RouteGeneration)
	for i := range p.Rows {
		c.u64(&p.Rows[i])
	}
	for i := range p.Bytes {
		c.u64(&p.Bytes[i])
	}
}

// AppendChildArtifactSet appends the complete bounded artifact manifest set.
// Artifact payloads remain in their independently durable repositories.
func AppendChildArtifactSet(dst []byte, set ChildArtifactSet) ([]byte, error) {
	return AppendChildArtifactSetWithWorkspace(dst, set, &SplitControlRecordWorkspace{})
}

func AppendChildArtifactSetWithWorkspace(dst []byte, set ChildArtifactSet, workspace *SplitControlRecordWorkspace) ([]byte, error) {
	if workspace == nil || !validChildArtifactSetControl(set) {
		return dst, ErrSplitControlRecord
	}
	total := artifactControlHeaderBytes + sha256.Size
	for child := range set.Children {
		if set.Children[child].Present {
			total += artifactControlManifestBytes + len(set.Children[child].Descriptor.Shard)
		}
	}
	if total > MaxArtifactControlRecordBytes {
		return dst, ErrSplitControlRecord
	}
	dst, f := allocFrame(dst, total)
	putFrameHeader(f, artifactControlMagic, splitControlFormat, artifactControlHeaderBytes, uint32(total))
	clear(f[16:24])
	c := newEncoder(f)
	visitArtifactPartition(&c, &set.Partition)
	at := artifactControlHeaderBytes
	for child := range set.Children {
		m := set.Children[child]
		if !m.Present {
			continue
		}
		frame := f[at : at+artifactControlManifestBytes+len(m.Descriptor.Shard)]
		frame[0], frame[1] = 1, m.Child
		binary.LittleEndian.PutUint16(frame[2:4], uint16(len(m.Descriptor.Shard)))
		binary.LittleEndian.PutUint32(frame[4:8], uint32(len(frame)))
		mc := newEncoder(frame)
		visitArtifactManifest(&mc, &m)
		copy(frame[artifactControlManifestBytes:], m.Descriptor.Shard)
		at += len(frame)
	}
	if at != total-sha256.Size {
		panic("rangesplit: artifact control size diverged")
	}
	sealFrameDigest(&workspace.hasher, &workspace.digest, artifactControlDomain, f[:total-sha256.Size])
	copy(f[total-sha256.Size:], workspace.digest[:])
	return dst, nil
}

func OpenChildArtifactSet(raw []byte) (ChildArtifactSet, error) {
	if !validControlEnvelope(raw, artifactControlMagic, artifactControlHeaderBytes,
		artifactControlHeaderBytes+sha256.Size, MaxArtifactControlRecordBytes, artifactControlDomain) {
		return ChildArtifactSet{}, ErrSplitControlRecord
	}
	var set ChildArtifactSet
	c := newDecoder(raw)
	visitArtifactPartition(&c, &set.Partition)
	at := artifactControlHeaderBytes
	previous := -1
	for at < len(raw)-sha256.Size {
		if len(raw)-sha256.Size-at < artifactControlManifestBytes {
			return ChildArtifactSet{}, ErrSplitControlRecord
		}
		frameBytes := int(binary.LittleEndian.Uint32(raw[at+4 : at+8]))
		shardBytes := int(binary.LittleEndian.Uint16(raw[at+2 : at+4]))
		child := int(raw[at+1])
		if raw[at] != 1 || child <= previous || child >= autosplit.MaxSplitChildren ||
			frameBytes != artifactControlManifestBytes+shardBytes || shardBytes == 0 ||
			frameBytes > len(raw)-sha256.Size-at {
			return ChildArtifactSet{}, ErrSplitControlRecord
		}
		frame := raw[at : at+frameBytes]
		m := ChildArtifactManifest{Present: true, Child: frame[1]}
		mc := newDecoder(frame)
		visitArtifactManifest(&mc, &m)
		if !mc.ok {
			return ChildArtifactSet{}, ErrSplitControlRecord
		}
		m.Descriptor.Shard = distribution.ShardID(string(frame[artifactControlManifestBytes:]))
		set.Children[child] = m
		previous, at = child, at+frameBytes
	}
	if at != len(raw)-sha256.Size || !validChildArtifactSetControl(set) {
		return ChildArtifactSet{}, ErrSplitControlRecord
	}
	return set, nil
}

// ValidateChildArtifactSet binds a decoded manifest set to this partitioner.
func (p *Partitioner) ValidateChildArtifactSet(set ChildArtifactSet) error {
	if p == nil {
		return ErrSplitControlRecord
	}
	_, err := p.InitialTailCursor(set)
	if err != nil {
		return errors.Join(ErrSplitControlRecord, err)
	}
	return nil
}

func visitTailControl(c *frameCodec, tc *TailCursor) {
	c.at(24)
	c.digest(&tc.planDigest)
	c.digest(&tc.placementDigest)
	c.digest(&tc.dataChainDigest)
	c.digest(&tc.baseDigest)
	c.digest(&tc.entryDigest)
	for i := range tc.childBaseDigests {
		c.digest(&tc.childBaseDigests[i])
	}
	c.u64(&tc.applied)
	c.u64(&tc.term)
	c.u64(&tc.ownershipEpoch)
	c.u64(&tc.routingVersion)
	c.u64(&tc.routeGeneration)
	c.boolByte(&tc.sealed)
	c.zero(7)
}

func AppendTailCursor(dst []byte, c TailCursor) ([]byte, error) {
	return AppendTailCursorWithWorkspace(dst, c, &SplitControlRecordWorkspace{})
}

func AppendTailCursorWithWorkspace(dst []byte, tc TailCursor, workspace *SplitControlRecordWorkspace) ([]byte, error) {
	if workspace == nil || !validTailControl(tc) {
		return dst, ErrSplitControlRecord
	}
	dst, f := allocFrame(dst, tailControlBytes)
	putFrameHeader(f, tailControlMagic, splitControlFormat, tailControlBytes-sha256.Size, tailControlBytes)
	clear(f[16:24])
	c := newEncoder(f)
	visitTailControl(&c, &tc)
	sealFrameDigest(&workspace.hasher, &workspace.digest, tailControlDomain, f[:tailControlBytes-sha256.Size])
	copy(f[tailControlBytes-sha256.Size:], workspace.digest[:])
	return dst, nil
}

func OpenTailCursor(raw []byte) (TailCursor, error) {
	if !validControlEnvelope(raw, tailControlMagic, tailControlBytes-sha256.Size,
		tailControlBytes, tailControlBytes, tailControlDomain) {
		return TailCursor{}, ErrSplitControlRecord
	}
	var tc TailCursor
	c := newDecoder(raw)
	visitTailControl(&c, &tc)
	if !c.ok || !validTailControl(tc) {
		return TailCursor{}, ErrSplitControlRecord
	}
	return tc, nil
}

func validSourceCaptureDescriptor(d SourceCaptureDescriptor) bool {
	return d.PlanDigest != ([sha256.Size]byte{}) && d.PlacementDigest != ([sha256.Size]byte{}) &&
		d.Table != "" && len(d.Table) <= replication.MaxTableBytes && utf8.ValidString(d.Table) &&
		validControlCut(d.Base) && validControlCut(d.Head) && d.Head.Applied >= d.Base.Applied &&
		d.Head.Term >= d.Base.Term && d.Head.BaseDigest == d.Base.BaseDigest &&
		validSourceCoordinates(d.Coordinates) && d.Coordinates.RouteGeneration == d.Head.RouteGeneration
}

func validTailControl(c TailCursor) bool {
	if c.planDigest == ([sha256.Size]byte{}) || c.placementDigest == ([sha256.Size]byte{}) ||
		c.dataChainDigest == ([sha256.Size]byte{}) || c.baseDigest == ([sha256.Size]byte{}) ||
		c.entryDigest == ([sha256.Size]byte{}) || !validAppliedTerm(c.applied, c.term) ||
		!validSourceCoordinates(c.coordinates()) {
		return false
	}
	// Every split has two children; only a ternary split has the third base.
	// The partitioner validator remains the authority for the exact geometry.
	return c.childBaseDigests[0] != ([sha256.Size]byte{}) &&
		c.childBaseDigests[1] != ([sha256.Size]byte{})
}

func validChildArtifactSetControl(set ChildArtifactSet) bool {
	p := set.Partition
	if p.PlanDigest == ([sha256.Size]byte{}) || p.SourceDigest == ([sha256.Size]byte{}) ||
		p.SourceBase == ([sha256.Size]byte{}) || p.SourceEntry == ([sha256.Size]byte{}) ||
		!validAppliedTerm(p.SourceApplied, p.SourceTerm) || p.RouteGeneration == 0 {
		return false
	}
	present := 0
	for child, m := range set.Children {
		if !m.Present {
			if m != (ChildArtifactManifest{}) {
				return false
			}
			continue
		}
		present++
		if int(m.Child) != child || m.PlanDigest != p.PlanDigest || m.PlacementDigest == ([sha256.Size]byte{}) ||
			m.Source.DataChainDigest != p.SourceDigest || m.Source.BaseDigest != p.SourceBase ||
			m.Source.EntryDigest != p.SourceEntry || m.Source.Applied != p.SourceApplied ||
			m.Source.Term != p.SourceTerm || m.Source.RouteGeneration != p.RouteGeneration ||
			m.TargetRoutingVersion == 0 || !m.Descriptor.Range.Valid() || m.Descriptor.Shard == "" ||
			len(m.Descriptor.Shard) > replication.MaxTableBytes || !utf8.ValidString(string(m.Descriptor.Shard)) ||
			m.Descriptor.AllocationGeneration == 0 || m.Descriptor.OwnershipEpoch == 0 || m.Descriptor.LeaderCount == 0 ||
			m.TargetChunkBytes < MinChildArtifactChunkBytes || m.TargetChunkBytes > MaxChildArtifactChunkBytes ||
			m.EncodedBytes == 0 || m.HeaderDigest == ([sha256.Size]byte{}) ||
			m.LastChunkDigest == ([sha256.Size]byte{}) || m.Digest == ([sha256.Size]byte{}) ||
			m.Rows != p.Rows[child] || m.RowBytes != p.Bytes[child] {
			return false
		}
	}
	return present >= 1 && present < autosplit.MaxSplitChildren
}

func visitArtifactManifest(c *frameCodec, m *ChildArtifactManifest) {
	c.at(8)
	c.digest(&m.PlanDigest)
	c.digest(&m.PlacementDigest)
	c.digest(&m.Source.DataChainDigest)
	c.digest(&m.Source.BaseDigest)
	c.digest(&m.Source.EntryDigest)
	c.digest(&m.HeaderDigest)
	c.digest(&m.LastChunkDigest)
	c.digest(&m.Digest)
	c.u64(&m.Source.Applied)
	c.u64(&m.Source.Term)
	c.u64(&m.Source.RouteGeneration)
	rv := uint64(m.TargetRoutingVersion)
	ag := uint64(m.Descriptor.AllocationGeneration)
	oe := uint64(m.Descriptor.OwnershipEpoch)
	c.u64(&rv)
	c.u64(&ag)
	c.u64(&oe)
	if !c.encode {
		m.TargetRoutingVersion = distribution.RoutingVersion(rv)
		m.Descriptor.AllocationGeneration = distribution.ShardAllocationGeneration(ag)
		m.Descriptor.OwnershipEpoch = distribution.OwnershipEpoch(oe)
	}
	c.u64(&m.Chunks)
	c.u64(&m.Rows)
	c.u64(&m.RowBytes)
	c.u64(&m.PayloadBytes)
	c.u64(&m.EncodedBytes)
	if c.encode {
		copy(c.buf[352:360], m.Descriptor.Range.Start[:])
		copy(c.buf[360:368], m.Descriptor.Range.End.Point[:])
	} else {
		copy(m.Descriptor.Range.Start[:], c.buf[352:360])
		copy(m.Descriptor.Range.End.Point[:], c.buf[360:368])
	}
	c.at(368)
	c.boolByte(&m.Descriptor.Range.End.Max)
	c.zero(1)
	c.u16(&m.Descriptor.LeaderCount)
	c.u32(&m.TargetChunkBytes)
}

func validControlEnvelope(raw []byte, magic [8]byte, header, minimum, maximum int, domain []byte) bool {
	return validFrameHeader(raw, magic, splitControlFormat, uint16(header), minimum, maximum) &&
		allChildArtifactZero(raw[16:24]) && verifyFrameDigestOneshot(domain, raw)
}
