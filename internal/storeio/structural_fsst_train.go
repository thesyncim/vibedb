package storeio

import (
	"cmp"
	"encoding/binary"
	"slices"
)

type fsstByteCount struct {
	b byte
	c uint32
}

const (
	fsstSampleCap      = 16 << 10 // 16 KiB training sample (matches FSST paper)
	fsstGenerations    = 5
	fsstDirectBits     = 11
	fsstDirectSize     = 1 << fsstDirectBits // 2048 slots (1024 2-way sets = 32 KiB L1-resident)
	fsstSubsampleFloor = 2048
	fsstMaxGen         = (1 << 28) - 1
)

type fsstCountSlot struct {
	val    uint64
	count  uint32
	genLen uint32 // gen<<4 | uint32(len)
}

// fsstDirectCountTable keeps two counters per set. On a collision it
// decrements or replaces the weaker counter without growing the table.
type fsstDirectCountTable struct {
	slots     [fsstDirectSize]fsstCountSlot
	active    [fsstDirectSize]uint16
	activeLen int
	gen       uint32
}

func (t *fsstDirectCountTable) reset() {
	if t.gen == 0 || t.gen >= fsstMaxGen {
		clear(t.slots[:])
		t.gen = 1
	} else {
		t.gen++
	}
	t.activeLen = 0
}

func (t *fsstDirectCountTable) incFast(val uint64, symLen uint8) {
	gen := t.gen
	gl := (gen << 4) | uint32(symLen)
	// 2-instruction Fibonacci hash -> 2-way set inside one 64-byte cache line.
	i := uint32(((val^(uint64(symLen)<<56))*0x9e3779b97f4a7c15)>>(64-fsstDirectBits)) &^ 1
	s0 := &t.slots[i]
	if s0.genLen == gl && s0.val == val {
		s0.count++
		return
	}
	if s0.genLen>>4 != gen {
		s0.val = val
		s0.count = 1
		s0.genLen = gl
		t.active[t.activeLen] = uint16(i)
		t.activeLen++
		return
	}
	s1 := &t.slots[i+1]
	if s1.genLen == gl && s1.val == val {
		s1.count++
		return
	}
	if s1.genLen>>4 != gen {
		s1.val = val
		s1.count = 1
		s1.genLen = gl
		t.active[t.activeLen] = uint16(i + 1)
		t.activeLen++
		return
	}
	// Replace weaker slot in the 2-way set (keeps heavy hitters in L1).
	victim := s0
	if s1.count < s0.count {
		victim = s1
	}
	if victim.count <= 1 {
		victim.val = val
		victim.count = 1
		victim.genLen = gl
		return
	}
	victim.count--
}

func buildFSSTSampleInto(dst [][]byte, rows [][]byte) [][]byte {
	total := 0
	for _, r := range rows {
		total += len(r)
	}
	if total <= fsstSampleCap {
		return append(dst[:0], rows...)
	}
	dst = dst[:0]
	step := max(1, len(rows)/512)
	// Avoid power-of-two strides aliasing with cyclic column values (e.g. hosts[i%4] at 2048 rows).
	if step > 1 && step&1 == 0 {
		step--
	}
	used := 0
	for i := 0; i < len(rows) && used < fsstSampleCap; i += step {
		r := rows[i]
		if len(r) == 0 {
			continue
		}
		if len(r) > 512 {
			r = r[:512]
		}
		dst = append(dst, r)
		used += len(r)
	}
	return dst
}

type fsstCand struct {
	sym  fsstSymbol
	gain uint64
}

func fsstCandBetter(a, b fsstCand) bool {
	if a.gain != b.gain {
		return a.gain > b.gain
	}
	if a.sym.len != b.sym.len {
		return a.sym.len > b.sym.len
	}
	return a.sym.val < b.sym.val
}

// fsstMinHeapSiftDown restores the min-heap invariant (worst candidate at [0])
// over the top-K selection heap used by trainFSSTInto.
func fsstMinHeapSiftDown(h []fsstCand, i int) {
	n := len(h)
	for {
		l := i*2 + 1
		if l >= n {
			return
		}
		worst := l
		if r := l + 1; r < n && fsstCandBetter(h[worst], h[r]) {
			worst = r
		}
		if !fsstCandBetter(h[i], h[worst]) {
			return
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}

func trainFSSTInto(sample [][]byte, sc *fsstScratch) *fsstTable {
	table := &sc.table
	table.reset()
	var byteCount [256]uint32
	sampleBytes := 0
	for _, r := range sample {
		if sampleBytes >= fsstSampleCap {
			break
		}
		for _, b := range r {
			byteCount[b]++
		}
		sampleBytes += len(r)
	}
	bytesList := sc.bytesList[:0]
	for b, c := range byteCount {
		if c > 0 {
			bytesList = append(bytesList, fsstByteCount{byte(b), c})
		}
	}
	slices.SortFunc(bytesList, func(a, b fsstByteCount) int {
		if a.c != b.c {
			return cmp.Compare(b.c, a.c)
		}
		return cmp.Compare(a.b, b.b)
	})
	sc.bytesList = bytesList
	flatHighAlphabet := false
	if sampleBytes >= fsstSubsampleFloor && len(bytesList) >= 64 {
		var top16 uint64
		for i := range 16 {
			top16 += uint64(bytesList[i].c)
		}
		flatHighAlphabet = top16*4 < uint64(sampleBytes)
	}
	for _, e := range bytesList {
		if table.count >= fsstMaxSymbols {
			break
		}
		table.add(fsstSymbol{val: uint64(e.b), len: 1})
	}
	directPairs := &sc.directPairs
	next := &sc.next
	// Progressive contiguous byte cap across generations: early generations
	// stay hot in L1 on the first 4–8 KiB; final generation scans up to 16 KiB.
	genCaps := [fsstGenerations]int{4096, 4096, 8192, 8192, fsstSampleCap}

	for gen := range fsstGenerations {
		var singleCount [256]uint32
		directPairs.reset()
		genCap := fsstSampleCap
		if sampleBytes >= fsstSubsampleFloor {
			genCap = genCaps[gen]
		}
		scannedBytes := 0
		if gen == 0 {
			for ri := 0; ri < len(sample) && scannedBytes < genCap; ri++ {
				r := sample[ri]
				nr := len(r)
				if nr < 2 {
					continue
				}
				scannedBytes += nr
				prevVal := uint64(r[0])
				for i := 1; i < nr; i++ {
					curVal := uint64(r[i])
					directPairs.incFast(prevVal|(curVal<<8), 2)
					prevVal = curVal
				}
			}
			// Scale single-byte counts down to the sub-sampled byte count so
			// gen-0 2-byte pairs compete fairly against 1-byte symbols.
			if sampleBytes > 0 && scannedBytes < sampleBytes {
				for code := range table.count {
					c := uint64(byteCount[byte(table.vals[code])])
					singleCount[code] = uint32((c * uint64(scannedBytes)) / uint64(sampleBytes))
				}
			} else {
				for code := range table.count {
					singleCount[code] = byteCount[byte(table.vals[code])]
				}
			}
		} else {
			for ri := 0; ri < len(sample) && scannedBytes < genCap; ri++ {
				r := sample[ri]
				i := 0
				nr := len(r)
				scannedBytes += nr
				prevSym := fsstSymbol{}
				for i < nr {
					var code uint8
					var n int
					if i+8 <= nr {
						first := r[i]
						lm := table.lenMask[first]
						if lm == 0 {
							code, n = fsstEscapeCode, 1
						} else {
							code = fsstEscapeCode
							if lm >= 0x04 {
								word := binary.LittleEndian.Uint64(r[i : i+8])
								if lm >= 0x20 {
									for c := table.hash6[fsstHash6(word)]; c != fsstEscapeCode; c = table.next[c] {
										if (word & table.masks[c]) == table.vals[c] {
											code = c
											n = int(table.lens[c])
											break
										}
									}
								}
								if code == fsstEscapeCode && lm&0x10 != 0 {
									w5 := word & 0xFFFFFFFFFF
									for c := table.hash5[fsstHash5(word)]; c != fsstEscapeCode; c = table.next[c] {
										if table.vals[c] == w5 {
											code, n = c, 5
											break
										}
									}
								}
								if code == fsstEscapeCode && lm&0x08 != 0 {
									w4 := uint32(word)
									for c := table.hash4[fsstHash4(word)]; c != fsstEscapeCode; c = table.next[c] {
										if uint32(table.vals[c]) == w4 {
											code, n = c, 4
											break
										}
									}
								}
								if code == fsstEscapeCode && lm&0x04 != 0 {
									w3 := uint32(word & 0xFFFFFF)
									for c := table.hash3[fsstHash3(word)]; c != fsstEscapeCode; c = table.next[c] {
										if uint32(table.vals[c]) == w3 {
											code, n = c, 3
											break
										}
									}
								}
							}
							if code == fsstEscapeCode && lm&0x02 != 0 {
								if c := table.short2[binary.LittleEndian.Uint16(r[i:i+2])]; c != fsstEscapeCode {
									code, n = c, 2
								}
							}
							if code == fsstEscapeCode && lm&0x01 != 0 {
								if c := table.short1[first]; c != fsstEscapeCode {
									code, n = c, 1
								}
							}
							if code == fsstEscapeCode {
								n = 1
							}
						}
					} else {
						code, n = table.findLongest(r[i:])
					}
					var curSym fsstSymbol
					if code == fsstEscapeCode {
						curSym = fsstSymbol{val: uint64(r[i]), len: 1}
						i++
					} else {
						singleCount[code]++
						curSym = fsstSymbol{val: table.vals[code], len: table.lens[code]}
						i += n
					}
					if prevSym.len > 0 && prevSym.len+curSym.len <= fsstMaxSymLen {
						directPairs.incFast(
							prevSym.val|(curSym.val<<(uint(prevSym.len)*8)),
							prevSym.len+curSym.len,
						)
					}
					prevSym = curSym
				}
			}
		}

		if gen == 0 && flatHighAlphabet {
			var maxPair uint32
			for ai := range directPairs.activeLen {
				if cnt := directPairs.slots[directPairs.active[ai]].count; cnt > maxPair {
					maxPair = cnt
				}
			}
			// Uniform high-alphabet noise has negligible byte skew and almost
			// no repeated 2-byte pairs, so skip multi-generation FSST training.
			if scannedBytes > 0 && uint64(maxPair)*256 < uint64(scannedBytes) {
				table.count = 0
				return table
			}
		}

		// Keep the best symbols in a bounded heap, pruning by the lowest gain.
		var topHeap [fsstMaxSymbols]fsstCand
		heapLen := 0
		var minGain uint64
		pushCand := func(val uint64, symLen uint8, gain uint64) {
			if heapLen == fsstMaxSymbols && gain < minGain {
				return
			}
			cand := fsstCand{sym: fsstSymbol{val: val, len: symLen}, gain: gain}
			if heapLen < fsstMaxSymbols {
				topHeap[heapLen] = cand
				i := heapLen
				heapLen++
				for i > 0 {
					p := (i - 1) >> 1
					if !fsstCandBetter(topHeap[p], topHeap[i]) {
						break
					}
					topHeap[p], topHeap[i] = topHeap[i], topHeap[p]
					i = p
				}
				minGain = topHeap[0].gain
				return
			}
			if fsstCandBetter(cand, topHeap[0]) {
				topHeap[0] = cand
				fsstMinHeapSiftDown(topHeap[:], 0)
				minGain = topHeap[0].gain
			}
		}
		for code := range table.count {
			cnt := uint64(singleCount[code])
			if cnt == 0 {
				continue
			}
			symLen := table.lens[code]
			pushCand(table.vals[code], symLen, cnt*uint64(symLen))
		}
		for ai := range directPairs.activeLen {
			s := directPairs.slots[directPairs.active[ai]]
			if s.count < 2 {
				continue
			}
			symLen := uint8(s.genLen & 0xf)
			pushCand(s.val, symLen, uint64(s.count)*uint64(symLen))
		}
		// Pop min-heap in reverse order to yield winners best-first.
		var ordered [fsstMaxSymbols]fsstCand
		rem := heapLen
		for k := heapLen - 1; k >= 0; k-- {
			ordered[k] = topHeap[0]
			rem--
			if rem > 0 {
				topHeap[0] = topHeap[rem]
				fsstMinHeapSiftDown(topHeap[:rem], 0)
			}
		}
		next.reset()
		for k := range heapLen {
			if next.count >= fsstMaxSymbols {
				break
			}
			if !next.contains(ordered[k].sym) {
				next.add(ordered[k].sym)
			}
		}
		for _, e := range bytesList {
			if next.count >= fsstMaxSymbols {
				break
			}
			if next.short1[e.b] == fsstEscapeCode {
				next.add(fsstSymbol{val: uint64(e.b), len: 1})
			}
		}
		table, next = next, table
	}
	return table
}
