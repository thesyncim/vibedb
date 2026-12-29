package store

import (
	"github.com/thesyncim/vibejson"
	vmarena "github.com/thesyncim/vibemem/arena"
)

type segmentArenaPools struct {
	src   vmarena.GenPool[byte]
	entry vmarena.GenPool[vibejson.IndexEntry]
}

// Arena chunks grow geometrically between fixed bounds: small sets stay small,
// large ones amortize allocation, and a document larger than the maximum still
// gets a chunk of its own.
const (
	segmentMinSrcChunk   = 8 << 10
	segmentMaxSrcChunk   = 1 << 20
	segmentMinEntryChunk = 512
	segmentMaxEntryChunk = 64 << 10
)

func (s *Segment) sourceChunkMinimum() int {
	if s.arenaMinSrc > 0 {
		return int(s.arenaMinSrc)
	}
	return segmentMinSrcChunk
}

func (s *Segment) entryChunkMinimum() int {
	if s.arenaMinEntries > 0 {
		return int(s.arenaMinEntries)
	}
	return segmentMinEntryChunk
}

func (s *Segment) ensurePools() *segmentArenaPools {
	if s.pools == nil {
		s.pools = &segmentArenaPools{}
	}
	return s.pools
}

func (s *Segment) takeSrcChunk(need, prevCap, minCap, maxCap int) []byte {
	if s.pools != nil {
		return s.pools.src.Take(need, prevCap, minCap, maxCap)
	}
	return make([]byte, 0, segmentChunkCap(prevCap, need, minCap, maxCap))
}

func (s *Segment) retireSrcChunk(chunk []byte) {
	if cap(chunk) == 0 {
		return
	}
	s.ensurePools().src.Retire(chunk)
}

func (s *Segment) takeEntryChunk(need, prevCap, minCap, maxCap int) []vibejson.IndexEntry {
	if s.pools != nil {
		return s.pools.entry.Take(need, prevCap, minCap, maxCap)
	}
	return make([]vibejson.IndexEntry, 0, segmentChunkCap(prevCap, need, minCap, maxCap))
}

func (s *Segment) retireEntryChunk(chunk []vibejson.IndexEntry) {
	if cap(chunk) == 0 {
		return
	}
	s.ensurePools().entry.Retire(chunk)
}

func segmentChunkCap(prev, need, minCap, maxCap int) int {
	return vmarena.ChunkCap(prev, need, minCap, maxCap)
}
