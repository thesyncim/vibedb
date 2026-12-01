package storeio

import (
	"fmt"
	"os"
)

type GenerationMigrationStagingGrowFunc func(
	minimumDataBytes, minimumLogicalIDs uint64,
) (UnrootedGenerationReservation, GenerationMigrationManifest, error)

// GenerationMigrationChainedSink streams graph/index/catalog pages across
// independently admitted staging extents. It holds one max-page scratch window
// and one bounded current extent; it never sizes an arena from source FileEnd.
type GenerationMigrationChainedSink struct {
	file                        *os.File
	storeID                     [16]byte
	generation                  uint64
	pageSize, maxChunkBytes     uint32
	nextChunkBytes              uint64
	logicalIDsPerChunk          uint64
	grow                        GenerationMigrationStagingGrowFunc
	scratch                     []byte
	writer                      *UnrootedGenerationWriter
	nextLogicalID, finalFileEnd uint64
	allocatedBytes              uint64
	scratchUsed                 int
	// unreachable records every page the sink writes that the target never
	// references: external-sort runs and extent padding. They go on the
	// migration's retirement list.
	unreachable []FreeExtent
}

// UnreachableExtents returns the run and padding pages written so far, in
// write order with adjacent pages merged.
func (s *GenerationMigrationChainedSink) UnreachableExtents() []FreeExtent {
	return s.unreachable
}

func (s *GenerationMigrationChainedSink) recordUnreachable(offset, length uint64) {
	if n := len(s.unreachable); n != 0 && s.unreachable[n-1].Offset+s.unreachable[n-1].Length == offset {
		s.unreachable[n-1].Length += length
		return
	}
	s.unreachable = append(s.unreachable, FreeExtent{Offset: offset, Length: length})
}

func NewGenerationMigrationChainedSink(
	file *os.File, storeID [16]byte, generation uint64,
	pageSize, chunkBytes uint32, logicalIDsPerChunk uint64,
	scratch []byte, grow GenerationMigrationStagingGrowFunc,
) (*GenerationMigrationChainedSink, error) {
	if file == nil || storeID == ([16]byte{}) || generation == 0 ||
		!validPhysicalPageSize(pageSize) || chunkBytes < pageSize ||
		uint64(chunkBytes)%uint64(pageSize) != 0 || logicalIDsPerChunk == 0 ||
		len(scratch) < int(pageSize) || grow == nil {
		return nil, fmt.Errorf("%w: migration chained sink", ErrInvalidWrite)
	}
	return &GenerationMigrationChainedSink{
		file: file, storeID: storeID, generation: generation,
		pageSize: pageSize, maxChunkBytes: chunkBytes,
		nextChunkBytes:     min(uint64(chunkBytes), max(uint64(pageSize), uint64(64<<10))),
		logicalIDsPerChunk: logicalIDsPerChunk,
		scratch:            scratch, grow: grow,
	}, nil
}

type generationMigrationChainedPage struct {
	owner *GenerationMigrationChainedSink
	ref   PageRef
	image []byte
}

func (p *generationMigrationChainedPage) Bytes() []byte { return p.image }
func (p *generationMigrationChainedPage) Ref() PageRef  { return p.ref }
func (p *generationMigrationChainedPage) Stage() error {
	if p == nil || p.owner == nil || p.owner.writer == nil ||
		p.ref.Offset != p.owner.writer.reservation.Offset+p.owner.writer.written {
		return ErrBatchState
	}
	if err := p.owner.writer.Append(p.ref, p.image); err != nil {
		return err
	}
	if p.owner.writer.written == p.owner.allocatedBytes {
		p.owner.scratchUsed = 0
	}
	return nil
}

func (s *GenerationMigrationChainedSink) AllocatePage(
	kind PageKind, length uint32, logicalID uint64,
) (PrimaryGraphBuildPage, error) {
	if s == nil || length == 0 || int(length) > len(s.scratch)-s.scratchUsed ||
		length%physicalPageQuantum != 0 {
		return nil, ErrBatchState
	}
	if err := s.EnsureContiguousBuildBytes(uint64(length)); err != nil {
		return nil, err
	}
	if logicalID == 0 {
		logicalID = s.nextLogicalID
		s.nextLogicalID++
	} else if logicalID >= s.nextLogicalID {
		return nil, fmt.Errorf("%w: migration replacement logical id", ErrInvalidWrite)
	}
	ref := PageRef{
		Offset:    s.writer.reservation.Offset + s.allocatedBytes,
		LogicalID: logicalID, Generation: s.generation,
		Length: length, Kind: kind,
	}
	image := s.scratch[s.scratchUsed : s.scratchUsed+int(length) : s.scratchUsed+int(length)]
	clear(image)
	if kind == PageMigrationExactRun {
		s.recordUnreachable(ref.Offset, uint64(length))
	}
	s.scratchUsed += int(length)
	s.allocatedBytes += uint64(length)
	return &generationMigrationChainedPage{owner: s, ref: ref, image: image}, nil
}

func (s *GenerationMigrationChainedSink) EnsureContiguousBuildBytes(minimum uint64) error {
	if s == nil || minimum == 0 || minimum%uint64(s.pageSize) != 0 {
		return ErrBatchState
	}
	if s.writer != nil && minimum <= s.writer.reservation.Length-s.allocatedBytes {
		return nil
	}
	if s.writer != nil && s.allocatedBytes != s.writer.written {
		return ErrBatchState
	}
	if s.writer != nil {
		if err := s.sealCurrentExtent(); err != nil {
			return err
		}
	}
	request := max(minimum, s.nextChunkBytes)
	request = min(request, uint64(s.maxChunkBytes))
	request = max(request, minimum)
	logicalIDs := max(s.logicalIDsPerChunk, request/uint64(s.pageSize))
	reservation, manifest, err := s.grow(request, logicalIDs)
	if err != nil {
		return err
	}
	if reservation.Length < request || reservation.Offset == 0 ||
		reservation.FirstLogicalID == 0 || reservation.LogicalIDCount < logicalIDs {
		return fmt.Errorf("%w: migration chained growth witness", ErrInvalidWrite)
	}
	writer, err := NewUnrootedGenerationWriter(
		s.file, reservation, s.storeID, s.generation, 0,
	)
	if err != nil {
		return err
	}
	s.writer = writer
	s.allocatedBytes = 0
	s.scratchUsed = 0
	s.nextLogicalID = reservation.FirstLogicalID
	s.finalFileEnd = manifest.TargetFileEnd
	if s.nextChunkBytes < uint64(s.maxChunkBytes) {
		s.nextChunkBytes = min(uint64(s.maxChunkBytes), s.nextChunkBytes<<1)
	}
	return nil
}

func (s *GenerationMigrationChainedSink) sealCurrentExtent() error {
	if s == nil || s.writer == nil || s.allocatedBytes != s.writer.written {
		return ErrBatchState
	}
	page := s.scratch[:s.pageSize]
	for s.writer.written < s.writer.reservation.Length {
		clear(page)
		ref := PageRef{
			Offset:    s.writer.reservation.Offset + s.writer.written,
			LogicalID: s.nextLogicalID, Generation: s.generation,
			Length: s.pageSize, Kind: PageMigrationPadding,
		}
		if _, err := InitPage(page, PageHeader{
			StoreID: s.storeID, Generation: s.generation,
			LogicalID: ref.LogicalID, PageSize: s.pageSize,
			Kind: PageMigrationPadding,
		}); err != nil {
			return err
		}
		if _, err := SealPage(page); err != nil {
			return err
		}
		if err := s.writer.Append(ref, page); err != nil {
			return err
		}
		s.recordUnreachable(ref.Offset, uint64(s.pageSize))
		s.nextLogicalID++
	}
	s.allocatedBytes = s.writer.written
	s.scratchUsed = 0
	return nil
}

func (s *GenerationMigrationChainedSink) StoreIdentity() [16]byte    { return s.storeID }
func (s *GenerationMigrationChainedSink) BuildGeneration() uint64    { return s.generation }
func (s *GenerationMigrationChainedSink) BuildFileEnd() uint64       { return s.finalFileEnd }
func (s *GenerationMigrationChainedSink) BuildNextLogicalID() uint64 { return s.nextLogicalID }
func (s *GenerationMigrationChainedSink) MaxBuildPageBytes() int     { return len(s.scratch) }
func (s *GenerationMigrationChainedSink) Sync() error {
	if s == nil || s.writer != nil && s.allocatedBytes != s.writer.written {
		return ErrBatchState
	}
	if s.writer == nil {
		return nil
	}
	if err := s.sealCurrentExtent(); err != nil {
		return err
	}
	return s.writer.Sync()
}
