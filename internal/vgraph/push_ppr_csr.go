package vgraph

// pushCSR processes one direction of an unfiltered sealed graph without hub
// substitution. Prefetch up to eight CSR ranges at a time, but apply each
// push in FIFO order. As in the general path, growth remaps queued slots.
func (scratch *PushPPRScratch) pushCSR(
	csrOffsets []uint64, csrEdges []CSREdge, baseNodeCount, n uint32,
	slots []pushPPRSlot, touched []uint32, probe pushProbe, fifo pushFIFO,
	alpha, eps uint64, maxPushes int, cfg *PushPPRConfig, dst []PPRScore,
) []PPRScore {
	typeWeights := cfg.TypeWeights
	maxHubDeg := uint64(cfg.MaxHubDegree)
	var pushes int
	var touches, danglingAbsorbed, hubMass, lost uint64
	hasCSR := len(csrOffsets) > 0
	const batchCap = 8
	var bStart [batchCap]uint64
	var bEnd [batchCap]uint64
	var bFirst [batchCap]CSREdge
	var bNeed [batchCap]bool
	var wTargets [8]uint32
	var wWeights [8]uint32

	for fifo.count > 0 && pushes < maxPushes {
		batch := int(fifo.count)
		if batch > batchCap {
			batch = batchCap
		}
		// Phase 1: issue parallel CSR offset loads for next batch FIFO items.
		if hasCSR {
			for k := range batch {
				bNeed[k] = false
				si := scratch.queue[(fifo.head+uint32(k))&fifo.mask]
				slk := &slots[si]
				ru := uint64(slk.r)
				u := slk.nodePlusOne - 1
				if ru >= eps && u < baseNodeCount {
					s := csrOffsets[u]
					e := csrOffsets[u+1]
					bStart[k] = s
					bEnd[k] = e
					deg := e - s
					isSeedUnpushed := (slk.degFlags&pprFlagSeed) != 0 && (slk.degFlags&pprFlagPushed) == 0
					if deg > 0 && (isSeedUnpushed || maxHubDeg == 0 || deg <= maxHubDeg) {
						if isSeedUnpushed || ru >= deg*eps {
							bNeed[k] = true
						}
					}
				} else if u < baseNodeCount {
					bStart[k] = csrOffsets[u]
					bEnd[k] = csrOffsets[u+1]
				} else {
					bStart[k] = 0
					bEnd[k] = 0
				}
			}
			// Phase 2: issue parallel first-edge loads ONLY for nodes likely to push.
			for k := range batch {
				if bNeed[k] {
					bFirst[k] = csrEdges[bStart[k]]
				}
			}
		} else {
			for k := range batch {
				bNeed[k] = false
				bStart[k] = 0
				bEnd[k] = 0
			}
		}

		// Phase 3: process each item in exact FIFO order.
		for k := 0; k < batch && pushes < maxPushes; k++ {
			uIdx := fifo.pop(scratch.queue)

			sl := &slots[uIdx]
			df := sl.degFlags &^ pprFlagQueued
			sl.degFlags = df
			ru := uint64(sl.r)
			if ru < eps {
				continue
			}
			isSeedUnpushed := (df&pprFlagSeed) != 0 && (df&pprFlagPushed) == 0
			start := bStart[k]
			end := bEnd[k]
			edges := csrEdges[start:end]

			if typeWeights == nil {
				deg := end - start
				if deg <= pprMaxDegStor {
					df = (df &^ pprDegMask) | (uint32(deg) + 1)
					sl.degFlags = df
				}
				if deg == 0 {
					sl.p += uint32(ru)
					sl.r = 0
					sl.degFlags = df | pprFlagPushed
					danglingAbsorbed += ru
					pushes++
					continue
				}
				if !isSeedUnpushed && maxHubDeg > 0 && deg > maxHubDeg {
					stay := (ru * alpha) >> pprShift
					if stay == 0 {
						stay = 1
					}
					sl.p += uint32(stay)
					sl.r = 0
					sl.degFlags = df | pprFlagPushed | pprFlagHub
					hubMass += ru
					lost += ru - stay
					pushes++
					continue
				}
				if !isSeedUnpushed && ru < deg*eps {
					continue
				}
				stay := (ru * alpha) >> pprShift
				if stay == 0 {
					stay = 1
				}
				rem := ru - stay
				q := rem / deg
				if q == 0 {
					if rem == 0 {
						sl.p += uint32(stay)
						sl.r = 0
						sl.degFlags = df | pprFlagPushed
						pushes++
					}
					continue
				}
				q32 := uint32(q)
				leftover := rem - q*deg
				sl.p += uint32(stay)
				sl.r = uint32(leftover)
				sl.degFlags = df | pprFlagPushed
				pushes++

				var selfHit bool
				for i := range edges {
					var v uint32
					if i == 0 && bNeed[k] {
						v = bFirst[k].Target
					} else {
						v = edges[i].Target
					}
					if v >= n {
						slots[uIdx].r += q32
						continue
					}
					h := probe.find(slots, v)
					if slots[h].nodePlusOne == 0 {
						if len(touched) >= probe.limit {
							slots, touched, probe, uIdx = growPushPPRSlots(slots, touched, scratch.queue, fifo, uIdx)
							h = probe.find(slots, v)
						}
						slots[h] = pushPPRSlot{nodePlusOne: v + 1}
						touched = append(touched, h)
					}
					slots[h].r += q32
					touches++
					if h == uIdx {
						selfHit = true
					} else if slots[h].ready(eps, maxHubDeg) {
						fifo.enqueue(scratch, slots, h)
					}
				}
				if selfHit {
					vsl := &slots[uIdx]
					if nr := uint64(vsl.r); nr >= eps && vsl.degFlags&pprFlagQueued == 0 {
						if (maxHubDeg > 0 && deg > maxHubDeg) || nr >= deg*eps {
							fifo.enqueue(scratch, slots, uIdx)
						}
					}
				}
				continue
			}

			// Sealed single-direction weighted fast path.
			var deg, totalW, maxW uint64
			var minW uint64 = ^uint64(0)
			small := len(edges) <= len(wTargets)
			for i := range edges {
				var e CSREdge
				if i == 0 && bNeed[k] {
					e = bFirst[k]
				} else {
					e = edges[i]
				}
				w32 := typeWeights[e.Type]
				if w32 > 0 {
					if small {
						wTargets[deg] = e.Target
						wWeights[deg] = w32
					}
					w := uint64(w32)
					deg++
					totalW += w
					if w > maxW {
						maxW = w
					}
					if w < minW {
						minW = w
					}
				}
			}
			if deg <= pprMaxDegStor {
				df = (df &^ pprDegMask) | (uint32(deg) + 1)
				sl.degFlags = df
			}
			if deg == 0 || totalW == 0 {
				sl.p += uint32(ru)
				sl.r = 0
				sl.degFlags = df | pprFlagPushed
				danglingAbsorbed += ru
				pushes++
				continue
			}
			if !isSeedUnpushed && maxHubDeg > 0 && deg > maxHubDeg {
				stay := (ru * alpha) >> pprShift
				if stay == 0 {
					stay = 1
				}
				sl.p += uint32(stay)
				sl.r = 0
				sl.degFlags = df | pprFlagPushed | pprFlagHub
				hubMass += ru
				lost += ru - stay
				pushes++
				continue
			}
			if !isSeedUnpushed && ru < deg*eps {
				continue
			}
			stay := (ru * alpha) >> pprShift
			if stay == 0 {
				stay = 1
			}
			rem := ru - stay
			if rem == 0 {
				sl.p += uint32(stay)
				sl.r = 0
				sl.degFlags = df | pprFlagPushed
				pushes++
				continue
			}
			if (rem*maxW)/totalW == 0 {
				continue
			}
			sl.p += uint32(stay)
			sl.r = 0
			sl.degFlags = df | pprFlagPushed
			pushes++

			uniformW := minW == maxW
			var uniformShare uint64
			if uniformW {
				uniformShare = rem / deg
			}
			var distributed uint64
			var selfHit bool
			if small {
				for i := uint64(0); i < deg; i++ {
					var share uint64
					if uniformW {
						share = uniformShare
					} else {
						share = (rem * uint64(wWeights[i])) / totalW
					}
					if share == 0 {
						continue
					}
					v := wTargets[i]
					if v >= n {
						continue
					}
					distributed += share
					sh32 := uint32(share)
					h := probe.find(slots, v)
					if slots[h].nodePlusOne == 0 {
						if len(touched) >= probe.limit {
							slots, touched, probe, uIdx = growPushPPRSlots(slots, touched, scratch.queue, fifo, uIdx)
							h = probe.find(slots, v)
						}
						slots[h] = pushPPRSlot{nodePlusOne: v + 1}
						touched = append(touched, h)
					}
					slots[h].r += sh32
					touches++
					if h == uIdx {
						selfHit = true
					} else if slots[h].ready(eps, maxHubDeg) {
						fifo.enqueue(scratch, slots, h)
					}
				}
			} else {
				for i := range edges {
					var e CSREdge
					if i == 0 && bNeed[k] {
						e = bFirst[k]
					} else {
						e = edges[i]
					}
					w := uint64(typeWeights[e.Type])
					if w == 0 {
						continue
					}
					var share uint64
					if uniformW {
						share = uniformShare
					} else {
						share = (rem * w) / totalW
					}
					if share == 0 {
						continue
					}
					v := e.Target
					if v >= n {
						continue
					}
					distributed += share
					sh32 := uint32(share)
					h := probe.find(slots, v)
					if slots[h].nodePlusOne == 0 {
						if len(touched) >= probe.limit {
							slots, touched, probe, uIdx = growPushPPRSlots(slots, touched, scratch.queue, fifo, uIdx)
							h = probe.find(slots, v)
						}
						slots[h] = pushPPRSlot{nodePlusOne: v + 1}
						touched = append(touched, h)
					}
					slots[h].r += sh32
					touches++
					if h == uIdx {
						selfHit = true
					} else if slots[h].ready(eps, maxHubDeg) {
						fifo.enqueue(scratch, slots, h)
					}
				}
			}
			if leftover := rem - distributed; leftover > 0 {
				slots[uIdx].r += uint32(leftover)
			}
			if selfHit {
				vsl := &slots[uIdx]
				if nr := uint64(vsl.r); nr >= eps && vsl.degFlags&pprFlagQueued == 0 {
					if (maxHubDeg > 0 && deg > maxHubDeg) || nr >= deg*eps {
						fifo.enqueue(scratch, slots, uIdx)
					}
				}
			}
		}
	}
	return scratch.finishPush(slots, touched, dst, cfg.TopK, PPRStats{
		Pushes: pushes, Touches: touches, DanglingAbsorbed: danglingAbsorbed,
		HubMass: hubMass, Lost: lost,
	})
}
