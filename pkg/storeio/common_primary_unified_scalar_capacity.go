package storeio

import (
	"unsafe"

	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibejson"
)

// NewCompactPrimaryPatchBuilder returns an initially modest builder for the
// compact column-patch lane. Unlike the retired scalar-body patcher, this lane
// parses replacement JSON and replans complete scalar streams, so it must use
// the general builder rather than claiming the strict two-slice working set.
func NewCompactPrimaryPatchBuilder() *UnifiedPrimaryLeafBuilder {
	return NewUnifiedPrimaryLeafBuilder()
}

// CompactPatchCapacityBytes reports the retained backing storage reachable
// from a builder after compact column patching. Borrowed records, replacement
// values, and stream dictionary spellings are represented by slice descriptors
// below but their external byte storage is deliberately not double-counted.
func (b *UnifiedPrimaryLeafBuilder) CompactPatchCapacityBytes() uint64 {
	if b == nil {
		return 0
	}
	bytes := uint64(unsafe.Sizeof(*b)) + b.planner.CapacityBytes()
	bytes += uint64(cap(b.plannerRecords)) * uint64(unsafe.Sizeof(b.plannerRecords[0]))
	bytes += uint64(cap(b.compactSummaryPointers)) *
		uint64(unsafe.Sizeof(vibejson.CompiledPointer{}))
	bytes += uint64(cap(b.compactSummaryMin)+cap(b.compactSummaryMax)) *
		uint64(unsafe.Sizeof([]byte{}))
	for i := range b.compactSummaryMin {
		bytes += uint64(cap(b.compactSummaryMin[i]))
	}
	for i := range b.compactSummaryMax {
		bytes += uint64(cap(b.compactSummaryMax[i]))
	}
	bytes += uint64(cap(b.compactSummaryValid)) * uint64(unsafe.Sizeof(bool(false)))
	bytes += uint64(cap(b.compactSummaryProbe))
	bytes += b.compact.capacityBytes() + b.merge.capacityBytes()
	return bytes
}

func (s *compactPrimaryBuildScratch) capacityBytes() uint64 {
	if s == nil {
		return 0
	}
	bytes := uint64(cap(s.payload)) + uint64(cap(s.shapeCodes)) +
		uint64(cap(s.patchHeap)) + uint64(cap(s.patchStreams))
	bytes += uint64(cap(s.shapeOrder)) * uint64(unsafe.Sizeof(uint16(0)))
	bytes += uint64(cap(s.shapeEnds)) * uint64(unsafe.Sizeof(uint16(0)))
	bytes += uint64(cap(s.counts)) * uint64(unsafe.Sizeof(uint16(0)))
	bytes += uint64(cap(s.streamValues)) * uint64(unsafe.Sizeof([]byte{}))
	bytes += uint64(cap(s.patchEnds)) * uint64(unsafe.Sizeof(uint32(0)))
	bytes += uint64(cap(s.patchValues)) * uint64(unsafe.Sizeof([]byte{}))
	bytes += uint64(cap(s.patchMods)) *
		uint64(unsafe.Sizeof(compactPrimaryReplacementPatch{}))
	bytes += uint64(cap(s.patchGroups)) *
		uint64(unsafe.Sizeof(compactPrimaryStreamPatch{}))
	bytes += uint64(cap(s.shapeDeltas)) * uint64(unsafe.Sizeof(int(0)))
	if s.bulkShapeHints != nil {
		bytes += uint64(unsafe.Sizeof(bulkShapeStorage{}))
	}
	bytes += s.stream.capacityBytes()
	return bytes
}

func (s *compactStreamScratch) capacityBytes() uint64 {
	if s == nil {
		return 0
	}
	var bytes uint64
	for index := range s.data {
		bytes += uint64(cap(s.data[index]))
		bytes += uint64(cap(s.dict[index])) * uint64(unsafe.Sizeof([]byte{}))
	}
	bytes += uint64(cap(s.integers)) * uint64(unsafe.Sizeof(int64(0)))
	bytes += uint64(cap(s.dates)) * uint64(unsafe.Sizeof(int32(0)))
	return bytes
}

func (m *compactPrimaryMergeScratch) capacityBytes() uint64 {
	return compactprimary.MergeScratchCapacityBytes(
		0, 0, // plannerRecords already accounts for merge records
		cap(m.source), cap(m.first), cap(m.mapped), cap(m.keyEnds),
		cap(m.shapeOf), cap(m.ordinal), cap(m.keys),
	)
}
