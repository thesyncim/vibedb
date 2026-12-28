package query

import (
	"hash/maphash"
)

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
		hi := base + joinProbeChunkSize
		if hi > end {
			hi = end
		}
		chunkLen := hi - base
		nn := 0
		for j := 0; j < chunkLen; j++ {
			cell := keys[base+j]
			if cell.kind == kindNull {
				continue
			}
			sc.hashes[nn] = b.canonicalHash(cell)
			sc.nonNullIdx[nn] = uint32(j)
			nn++
		}
		var admitted []uint32
		if bloomOn && bloomSkipLeft == 0 {
			admitted = b.bloom.selectAdmitted(sc.hashes[:nn], sc.admittedIdx[:nn], &pr)
			if nn >= 64 && len(admitted)*100 > nn*joinProbeBloomSkipPct {
				bloomSkipLeft = joinProbeBloomRecheckEvery - 1
			}
		} else {
			if bloomSkipLeft > 0 {
				bloomSkipLeft--
			}
			for j := 0; j < nn; j++ {
				sc.admittedIdx[j] = uint32(j)
			}
			admitted = sc.admittedIdx[:nn]
			pr.tested += uint64(nn)
			pr.admitted += uint64(nn)
		}
		if kind == joinProbeInner {
			for _, ai := range admitted {
				localIdx := sc.nonNullIdx[ai]
				probeIdx := uint32(base) + localIdx
				h := sc.hashes[ai]
				var found int
				dst, found = b.appendMatchesPairHash(dst, probeIdx, keys[probeIdx], h)
				sc.stats.Probed++
				sc.stats.Matched += uint64(found)
			}
			continue
		}
		// LEFT outer join: two-pointer merge over [0, chunkLen) and strictly
		// ascending admitted indices preserves exact probeIdx order while
		// touching the hash table only for Bloom-admitted non-null keys.
		cursor := 0
		for j := 0; j < chunkLen; j++ {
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
		hi := base + joinProbeChunkSize
		if hi > end {
			hi = end
		}
		chunkLen := hi - base
		nn := 0
		for j := 0; j < chunkLen; j++ {
			cell := keys[base+j]
			if cell.kind == kindNull {
				continue
			}
			sc.hashes[nn] = b.canonicalHash(cell)
			sc.nonNullIdx[nn] = uint32(j)
			nn++
		}
		var admitted []uint32
		if bloomOn && bloomSkipLeft == 0 {
			admitted = b.bloom.selectAdmitted(sc.hashes[:nn], sc.admittedIdx[:nn], &pr)
			if nn >= 64 && len(admitted)*100 > nn*joinProbeBloomSkipPct {
				bloomSkipLeft = joinProbeBloomRecheckEvery - 1
			}
		} else {
			if bloomSkipLeft > 0 {
				bloomSkipLeft--
			}
			for j := 0; j < nn; j++ {
				sc.admittedIdx[j] = uint32(j)
			}
			admitted = sc.admittedIdx[:nn]
			pr.tested += uint64(nn)
			pr.admitted += uint64(nn)
		}
		if kind == joinProbeSemi {
			for _, ai := range admitted {
				localIdx := sc.nonNullIdx[ai]
				probeIdx := uint32(base) + localIdx
				sc.stats.Probed++
				if b.hasHash(keys[probeIdx], sc.hashes[ai]) {
					dst = append(dst, probeIdx)
					sc.stats.Matched++
				}
			}
			continue
		}
		// ANTI join: 32-byte stack bitset tracks matched probe rows in the chunk.
		var matched [4]uint64
		for _, ai := range admitted {
			localIdx := sc.nonNullIdx[ai]
			probeIdx := uint32(base) + localIdx
			sc.stats.Probed++
			if b.hasHash(keys[probeIdx], sc.hashes[ai]) {
				matched[localIdx>>6] |= uint64(1) << (localIdx & 63)
				sc.stats.Matched++
			}
		}
		for j := 0; j < chunkLen; j++ {
			if matched[j>>6]&(uint64(1)<<(j&63)) == 0 {
				dst = append(dst, uint32(base+j))
			}
		}
	}
	sc.stats.Tested += pr.tested
	sc.stats.Admitted += pr.admitted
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
		hi := base + joinProbeChunkSize
		if hi > end {
			hi = end
		}
		chunkLen := hi - base
		hashInt64Chunk(seed, keys[base:hi], sc.hashes[:chunkLen])
		var admitted []uint32
		if bloomOn && bloomSkipLeft == 0 {
			admitted = b.bloom.selectAdmitted(sc.hashes[:chunkLen], sc.admittedIdx[:chunkLen], &pr)
			if chunkLen >= 64 && len(admitted)*100 > chunkLen*joinProbeBloomSkipPct {
				bloomSkipLeft = joinProbeBloomRecheckEvery - 1
			}
		} else {
			if bloomSkipLeft > 0 {
				bloomSkipLeft--
			}
			for j := 0; j < chunkLen; j++ {
				sc.admittedIdx[j] = uint32(j)
			}
			admitted = sc.admittedIdx[:chunkLen]
			pr.tested += uint64(chunkLen)
			pr.admitted += uint64(chunkLen)
		}
		if kind == joinProbeInner {
			if b.allInt64 {
				buckets := b.buckets
				entries := b.int64Entries
				rows := b.rows
				mask := b.mask
				packed := b.packedLocs
				nAdm := len(admitted)
				ai := 0
				if packed {
					// 4-way batched bucket lookup with inline packed Location
					// avoids touching b.rows completely on every match.
					for ; ai+4 <= nAdm; ai += 4 {
						li0, li1, li2, li3 := admitted[ai], admitted[ai+1], admitted[ai+2], admitted[ai+3]
						i0 := buckets[uint32(sc.hashes[li0])&mask]
						i1 := buckets[uint32(sc.hashes[li1])&mask]
						i2 := buckets[uint32(sc.hashes[li2])&mask]
						i3 := buckets[uint32(sc.hashes[li3])&mask]
						p0, p1, p2, p3 := uint32(base)+li0, uint32(base)+li1, uint32(base)+li2, uint32(base)+li3
						k0, k1, k2, k3 := keys[p0], keys[p1], keys[p2], keys[p3]
						var found int
						for i := i0; i != joinBuildEmpty; {
							ent := entries[i]
							if ent.key == k0 {
								dst = append(dst, joinProbePair{probeIdx: p0, buildChunk: ent.buildLoc >> 8, buildSlot: uint8(ent.buildLoc)})
								found++
							}
							i = ent.next
						}
						for i := i1; i != joinBuildEmpty; {
							ent := entries[i]
							if ent.key == k1 {
								dst = append(dst, joinProbePair{probeIdx: p1, buildChunk: ent.buildLoc >> 8, buildSlot: uint8(ent.buildLoc)})
								found++
							}
							i = ent.next
						}
						for i := i2; i != joinBuildEmpty; {
							ent := entries[i]
							if ent.key == k2 {
								dst = append(dst, joinProbePair{probeIdx: p2, buildChunk: ent.buildLoc >> 8, buildSlot: uint8(ent.buildLoc)})
								found++
							}
							i = ent.next
						}
						for i := i3; i != joinBuildEmpty; {
							ent := entries[i]
							if ent.key == k3 {
								dst = append(dst, joinProbePair{probeIdx: p3, buildChunk: ent.buildLoc >> 8, buildSlot: uint8(ent.buildLoc)})
								found++
							}
							i = ent.next
						}
						sc.stats.Probed += 4
						sc.stats.Matched += uint64(found)
					}
					for ; ai < nAdm; ai++ {
						localIdx := admitted[ai]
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
					continue
				}
				// Fallback when any row Chunk >= 1<<24.
				for ; ai < nAdm; ai++ {
					localIdx := admitted[ai]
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
				continue
			}
			for _, localIdx := range admitted {
				probeIdx := uint32(base) + localIdx
				var found int
				dst, found = b.appendMatchesInt64PairHash(dst, probeIdx, keys[probeIdx], sc.hashes[localIdx])
				sc.stats.Probed++
				sc.stats.Matched += uint64(found)
			}
			continue
		}
		cursor := 0
		for j := 0; j < chunkLen; j++ {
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
	}
	sc.stats.Tested += pr.tested
	sc.stats.Admitted += pr.admitted
	return dst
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
		hi := base + joinProbeChunkSize
		if hi > end {
			hi = end
		}
		chunkLen := hi - base
		hashInt64Chunk(seed, keys[base:hi], sc.hashes[:chunkLen])
		var admitted []uint32
		if bloomOn && bloomSkipLeft == 0 {
			admitted = b.bloom.selectAdmitted(sc.hashes[:chunkLen], sc.admittedIdx[:chunkLen], &pr)
			if chunkLen >= 64 && len(admitted)*100 > chunkLen*joinProbeBloomSkipPct {
				bloomSkipLeft = joinProbeBloomRecheckEvery - 1
			}
		} else {
			if bloomSkipLeft > 0 {
				bloomSkipLeft--
			}
			for j := 0; j < chunkLen; j++ {
				sc.admittedIdx[j] = uint32(j)
			}
			admitted = sc.admittedIdx[:chunkLen]
			pr.tested += uint64(chunkLen)
			pr.admitted += uint64(chunkLen)
		}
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
				continue
			}
			for _, localIdx := range admitted {
				probeIdx := uint32(base) + localIdx
				sc.stats.Probed++
				if b.hasInt64Hash(keys[probeIdx], sc.hashes[localIdx]) {
					dst = append(dst, probeIdx)
					sc.stats.Matched++
				}
			}
			continue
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
		for j := 0; j < chunkLen; j++ {
			if matched[j>>6]&(uint64(1)<<(j&63)) == 0 {
				dst = append(dst, uint32(base+j))
			}
		}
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
