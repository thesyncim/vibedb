package query

import (
	"hash/maphash"
)

func (b *joinBuild) admitChunk(
	bloomOn bool,
	bloomSkipLeft *int,
	n int,
	sc *joinProbeScratch,
	pr *joinProbe,
) []uint32 {
	if bloomOn && *bloomSkipLeft == 0 {
		admitted := b.bloom.selectAdmitted(sc.hashes[:n], sc.admittedIdx[:n], pr)
		if n >= 64 && len(admitted)*100 > n*joinProbeBloomSkipPct {
			*bloomSkipLeft = joinProbeBloomRecheckEvery - 1
		}
		return admitted
	}
	if *bloomSkipLeft > 0 {
		*bloomSkipLeft--
	}
	for j := range n {
		sc.admittedIdx[j] = uint32(j)
	}
	pr.tested += uint64(n)
	pr.admitted += uint64(n)
	return sc.admittedIdx[:n]
}

func (b *joinBuild) prepareScalarChunk(
	keys []scalar,
	base, chunkLen int,
	sc *joinProbeScratch,
) int {
	nn := 0
	for j := range chunkLen {
		cell := keys[base+j]
		if cell.kind == kindNull {
			continue
		}
		sc.hashes[nn] = b.canonicalHash(cell)
		sc.nonNullIdx[nn] = uint32(j)
		nn++
	}
	return nn
}

// probePairsMorsel evaluates [start, end) of keys for INNER or LEFT join using
// SIMD Bloom pre-filter pushdown and appends deterministic pairs into dst.
func (b *joinBuild) probePairsMorsel(
	dst []joinProbePair,
	keys []scalar,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
) []joinProbePair {
	return b.probePairsMorselYield(dst, keys, start, end, kind, useBloom, sc, nil)
}

func (b *joinBuild) finishScalarPairsChunk(
	dst []joinProbePair,
	keys []scalar,
	base, chunkLen int,
	kind joinProbeKind,
	admitted []uint32,
	sc *joinProbeScratch,
) []joinProbePair {
	if kind == joinProbeInner {
		for _, ai := range admitted {
			probeIdx := uint32(base) + sc.nonNullIdx[ai]
			var found int
			dst, found = b.appendMatchesPairHash(dst, probeIdx, keys[probeIdx], sc.hashes[ai])
			sc.stats.Probed++
			sc.stats.Matched += uint64(found)
		}
		return dst
	}
	cursor := 0
	for j := range chunkLen {
		probeIdx := uint32(base + j)
		if cursor < len(admitted) {
			ai := admitted[cursor]
			if sc.nonNullIdx[ai] == uint32(j) {
				cursor++
				var found int
				dst, found = b.appendMatchesPairHash(dst, probeIdx, keys[probeIdx], sc.hashes[ai])
				sc.stats.Probed++
				if found > 0 {
					sc.stats.Matched += uint64(found)
					continue
				}
			}
		}
		dst = append(dst, makeJoinProbeUnmatched(probeIdx))
	}
	return dst
}

// probePairsMorselYield is like probePairsMorsel and checks yield at each
// joinProbeChunkSize boundary when yield is non-nil.
func (b *joinBuild) probePairsMorselYield(
	dst []joinProbePair,
	keys []scalar,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
	yield *CooperativeYield,
) []joinProbePair {
	bloomOn := useBloom && b.bloom.active
	bloomSkipLeft := 0
	var pr joinProbe
	for base := start; base < end; base += joinProbeChunkSize {
		if yield != nil {
			yield.Check()
		}
		chunkLen := min(base+joinProbeChunkSize, end) - base
		nn := b.prepareScalarChunk(keys, base, chunkLen, sc)
		admitted := b.admitChunk(bloomOn, &bloomSkipLeft, nn, sc, &pr)
		dst = b.finishScalarPairsChunk(dst, keys, base, chunkLen, kind, admitted, sc)
	}
	sc.stats.Tested += pr.tested
	sc.stats.Admitted += pr.admitted
	return dst
}

// probeRowsMorsel evaluates [start, end) of keys for SEMI or ANTI join using
// SIMD Bloom pre-filter pushdown and appends deterministic probe indices into dst.
func (b *joinBuild) probeRowsMorsel(
	dst []uint32,
	keys []scalar,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
) []uint32 {
	return b.probeRowsMorselYield(dst, keys, start, end, kind, useBloom, sc, nil)
}

func (b *joinBuild) finishScalarRowsChunk(
	dst []uint32,
	keys []scalar,
	base, chunkLen int,
	kind joinProbeKind,
	admitted []uint32,
	sc *joinProbeScratch,
) []uint32 {
	if kind == joinProbeSemi {
		for _, idx := range admitted {
			probeIdx := uint32(base) + sc.nonNullIdx[idx]
			sc.stats.Probed++
			if b.hasHash(keys[probeIdx], sc.hashes[idx]) {
				dst = append(dst, probeIdx)
				sc.stats.Matched++
			}
		}
		return dst
	}
	var matched [4]uint64
	for _, idx := range admitted {
		localIdx := sc.nonNullIdx[idx]
		probeIdx := uint32(base) + localIdx
		sc.stats.Probed++
		if b.hasHash(keys[probeIdx], sc.hashes[idx]) {
			matched[localIdx>>6] |= uint64(1) << (localIdx & 63)
			sc.stats.Matched++
		}
	}
	return appendUnmatchedRows(dst, base, chunkLen, &matched)
}

// probeRowsMorselYield is like probeRowsMorsel and checks yield at each
// joinProbeChunkSize boundary when yield is non-nil.
func (b *joinBuild) probeRowsMorselYield(
	dst []uint32,
	keys []scalar,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
	yield *CooperativeYield,
) []uint32 {
	bloomOn := useBloom && b.bloom.active
	bloomSkipLeft := 0
	var pr joinProbe
	for base := start; base < end; base += joinProbeChunkSize {
		if yield != nil {
			yield.Check()
		}
		chunkLen := min(base+joinProbeChunkSize, end) - base
		nn := b.prepareScalarChunk(keys, base, chunkLen, sc)
		admitted := b.admitChunk(bloomOn, &bloomSkipLeft, nn, sc, &pr)
		dst = b.finishScalarRowsChunk(dst, keys, base, chunkLen, kind, admitted, sc)
	}
	sc.stats.Tested += pr.tested
	sc.stats.Admitted += pr.admitted
	return dst
}

func appendUnmatchedRows(dst []uint32, base, chunkLen int, matched *[4]uint64) []uint32 {
	for j := range chunkLen {
		if matched[j>>6]&(uint64(1)<<(j&63)) == 0 {
			dst = append(dst, uint32(base+j))
		}
	}
	return dst
}

// probeInt64PairsMorsel evaluates [start, end) of typed int64 keys for INNER or
// LEFT join with zero scalar decoding overhead.
func (b *joinBuild) probeInt64PairsMorsel(
	dst []joinProbePair,
	keys []int64,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
) []joinProbePair {
	bloomOn := useBloom && b.bloom.active
	bloomSkipLeft := 0
	var pr joinProbe
	seed := b.seed
	for base := start; base < end; base += joinProbeChunkSize {
		hi := min(base+joinProbeChunkSize, end)
		chunkLen := hi - base
		hashInt64Chunk(seed, keys[base:hi], sc.hashes[:chunkLen])
		admitted := b.admitChunk(bloomOn, &bloomSkipLeft, chunkLen, sc, &pr)
		if kind == joinProbeInner && b.allInt64 {
			dst = b.appendAllInt64Matches(dst, keys, base, admitted, sc)
			continue
		}
		dst = b.finishInt64PairsChunk(dst, keys, base, chunkLen, kind, admitted, sc)
	}
	sc.stats.Tested += pr.tested
	sc.stats.Admitted += pr.admitted
	return dst
}

func (b *joinBuild) finishInt64PairsChunk(
	dst []joinProbePair,
	keys []int64,
	base, chunkLen int,
	kind joinProbeKind,
	admitted []uint32,
	sc *joinProbeScratch,
) []joinProbePair {
	if kind == joinProbeInner {
		for _, ai := range admitted {
			probeIdx := uint32(base) + ai
			var found int
			dst, found = b.appendMatchesInt64PairHash(dst, probeIdx, keys[probeIdx], sc.hashes[ai])
			sc.stats.Probed++
			sc.stats.Matched += uint64(found)
		}
		return dst
	}
	cursor := 0
	for j := range chunkLen {
		probeIdx := uint32(base + j)
		if cursor < len(admitted) && admitted[cursor] == uint32(j) {
			cursor++
			var found int
			dst, found = b.appendMatchesInt64PairHash(dst, probeIdx, keys[probeIdx], sc.hashes[j])
			sc.stats.Probed++
			if found > 0 {
				sc.stats.Matched += uint64(found)
				continue
			}
		}
		dst = append(dst, makeJoinProbeUnmatched(probeIdx))
	}
	return dst
}

func (b *joinBuild) appendAllInt64Matches(
	dst []joinProbePair,
	keys []int64,
	base int,
	admitted []uint32,
	sc *joinProbeScratch,
) []joinProbePair {
	buckets := b.buckets
	entries := b.int64Entries
	rows := b.rows
	mask := b.mask
	if b.packedLocs {
		for _, localIdx := range admitted {
			probeIdx := uint32(base) + localIdx
			want := keys[probeIdx]
			var found int
			for i := buckets[uint32(sc.hashes[localIdx])&mask]; i != joinBuildEmpty; {
				ent := entries[i]
				if ent.key == want {
					dst = append(dst, joinProbePair{probeIdx: probeIdx, buildChunk: ent.buildLoc >> 8, buildSlot: uint8(ent.buildLoc)})
					found++
				}
				i = ent.next
			}
			sc.stats.Probed++
			sc.stats.Matched += uint64(found)
		}
		return dst
	}
	for _, localIdx := range admitted {
		probeIdx := uint32(base) + localIdx
		want := keys[probeIdx]
		var found int
		for i := buckets[uint32(sc.hashes[localIdx])&mask]; i != joinBuildEmpty; {
			ent := entries[i]
			if ent.key == want {
				dst = append(dst, makeJoinProbePair(probeIdx, rows[i]))
				found++
			}
			i = ent.next
		}
		sc.stats.Probed++
		sc.stats.Matched += uint64(found)
	}
	return dst
}

func (b *joinBuild) finishInt64RowsChunk(
	dst []uint32,
	keys []int64,
	base, chunkLen int,
	kind joinProbeKind,
	admitted []uint32,
	sc *joinProbeScratch,
) []uint32 {
	if kind == joinProbeSemi {
		if b.allInt64 {
			buckets := b.buckets
			entries := b.int64Entries
			mask := b.mask
			for _, localIdx := range admitted {
				probeIdx := uint32(base) + localIdx
				want := keys[probeIdx]
				sc.stats.Probed++
				for i := buckets[uint32(sc.hashes[localIdx])&mask]; i != joinBuildEmpty; {
					ent := entries[i]
					if ent.key == want {
						dst = append(dst, probeIdx)
						sc.stats.Matched++
						break
					}
					i = ent.next
				}
			}
			return dst
		}
		for _, localIdx := range admitted {
			probeIdx := uint32(base) + localIdx
			sc.stats.Probed++
			if b.hasInt64Hash(keys[probeIdx], sc.hashes[localIdx]) {
				dst = append(dst, probeIdx)
				sc.stats.Matched++
			}
		}
		return dst
	}
	var matched [4]uint64
	for _, localIdx := range admitted {
		probeIdx := uint32(base) + localIdx
		sc.stats.Probed++
		if b.hasInt64Hash(keys[probeIdx], sc.hashes[localIdx]) {
			matched[localIdx>>6] |= uint64(1) << (localIdx & 63)
			sc.stats.Matched++
		}
	}
	return appendUnmatchedRows(dst, base, chunkLen, &matched)
}

// probeInt64RowsMorsel evaluates [start, end) of typed int64 keys for SEMI or
// ANTI join with zero scalar decoding overhead.
func (b *joinBuild) probeInt64RowsMorsel(
	dst []uint32,
	keys []int64,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
) []uint32 {
	bloomOn := useBloom && b.bloom.active
	bloomSkipLeft := 0
	var pr joinProbe
	seed := b.seed
	for base := start; base < end; base += joinProbeChunkSize {
		hi := min(base+joinProbeChunkSize, end)
		chunkLen := hi - base
		hashInt64Chunk(seed, keys[base:hi], sc.hashes[:chunkLen])
		admitted := b.admitChunk(bloomOn, &bloomSkipLeft, chunkLen, sc, &pr)
		dst = b.finishInt64RowsChunk(dst, keys, base, chunkLen, kind, admitted, sc)
	}
	sc.stats.Tested += pr.tested
	sc.stats.Admitted += pr.admitted
	return dst
}

func hashInt64Chunk(seed maphash.Seed, keys []int64, hashes []uint64) {
	for i, k := range keys {
		hashes[i] = hashExactJoinInt64(seed, k)
	}
}
