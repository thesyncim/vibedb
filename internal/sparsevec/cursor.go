package sparsevec

import "github.com/thesyncim/vibedb/internal/filterset"

type listCursor struct {
	pl             *postingList
	qVal           float32
	listMax        float32
	curDoc         uint32
	pos            int
	blkIdx         int
	blkEnd         int
	curBlockScale  float32
	curBlockMaxDoc uint32
}

func (c *listCursor) init(pl *postingList, qVal float32) {
	c.pl = pl
	c.qVal = qVal
	c.listMax = qVal * pl.maxWeight
	c.pos = 0
	c.blkIdx = 0
	n := len(pl.docIDs)
	if n == 0 {
		c.curDoc = sentinelDoc
		c.blkEnd = 0
		return
	}
	c.curDoc = pl.docIDs[0]
	if n < BlockSize {
		c.blkEnd = n
	} else {
		c.blkEnd = BlockSize
	}
	c.curBlockScale = pl.blockScale[0]
	c.curBlockMaxDoc = pl.blockMaxDoc[0]
}

// curScore returns the dequantized weighted contribution qVal * weight[pos].
func (c *listCursor) curScore(quant Quantization) float32 {
	if c.pl.wF32 != nil {
		return c.qVal * c.pl.wF32[c.pos]
	}
	if quant == QuantU8 {
		return c.qVal * float32(c.pl.w8[c.pos]) * c.curBlockScale
	}
	return c.qVal * float32(c.pl.w16[c.pos]) * c.curBlockScale
}

// next advances the cursor by one posting.
func (c *listCursor) next() {
	c.pos++
	if c.pos < c.blkEnd {
		c.curDoc = c.pl.docIDs[c.pos]
		return
	}
	n := len(c.pl.docIDs)
	if c.pos >= n {
		c.curDoc = sentinelDoc
		return
	}
	c.blkIdx++
	c.blkEnd = (c.blkIdx + 1) * BlockSize
	if c.blkEnd > n {
		c.blkEnd = n
	}
	c.curBlockScale = c.pl.blockScale[c.blkIdx]
	c.curBlockMaxDoc = c.pl.blockMaxDoc[c.blkIdx]
	c.curDoc = c.pl.docIDs[c.pos]
}

// jumpToBlock moves the cursor directly to the first posting of nextBlk.
func (c *listCursor) jumpToBlock(nextBlk int) {
	numBlocks := len(c.pl.blockMaxDoc)
	if nextBlk >= numBlocks {
		c.blkIdx = numBlocks
		c.pos = len(c.pl.docIDs)
		c.blkEnd = c.pos
		c.curDoc = sentinelDoc
		return
	}
	c.blkIdx = nextBlk
	c.pos = nextBlk * BlockSize
	c.blkEnd = c.pos + BlockSize
	if n := len(c.pl.docIDs); c.blkEnd > n {
		c.blkEnd = n
	}
	c.curBlockScale = c.pl.blockScale[nextBlk]
	c.curBlockMaxDoc = c.pl.blockMaxDoc[nextBlk]
	c.curDoc = c.pl.docIDs[c.pos]
}

// advanceGE advances the cursor to the first posting with docID >= target.
func (c *listCursor) advanceGE(target uint32) {
	if c.curDoc >= target || c.curDoc == sentinelDoc {
		return
	}
	if target > c.curBlockMaxDoc {
		bMax := c.pl.blockMaxDoc
		nb := len(bMax)
		b := c.blkIdx + 1
		if b >= nb {
			c.jumpToBlock(nb)
			return
		}
		if bMax[b] < target {
			b = gallopGE(bMax, b, target)
			if b >= nb {
				c.jumpToBlock(nb)
				return
			}
		}
		c.jumpToBlock(b)
		if c.curDoc >= target {
			return
		}
	}
	ids := c.pl.docIDs[:c.blkEnd]
	p := gallopGE(ids, c.pos, target)
	c.pos = p
	if p < c.blkEnd {
		c.curDoc = ids[p]
		return
	}
	c.jumpToBlock(c.blkIdx + 1)
}

// windowMaxUpper returns a tight upper bound on this list's contribution to any
// docID in [wStart, wEnd) by inspecting ONLY block-level metadata, and advances
// block pointer past blocks completely below wStart.
func (c *listCursor) windowMaxUpper(wStart, wEnd uint32) float32 {
	if c.curDoc == sentinelDoc || c.curDoc >= wEnd {
		return 0
	}
	if c.curBlockMaxDoc < wStart {
		bMax := c.pl.blockMaxDoc
		nb := len(bMax)
		b := c.blkIdx + 1
		if b >= nb {
			c.jumpToBlock(nb)
			return 0
		}
		if bMax[b] < wStart {
			b = gallopGE(bMax, b, wStart)
			if b >= nb {
				c.jumpToBlock(nb)
				return 0
			}
		}
		c.jumpToBlock(b)
		if c.curDoc >= wEnd {
			return 0
		}
	}
	if c.curBlockMaxDoc >= wEnd-1 {
		return c.qVal * c.pl.blockMaxW[c.blkIdx]
	}
	bMaxW := c.pl.blockMaxW
	bMaxDoc := c.pl.blockMaxDoc
	ids := c.pl.docIDs
	nb := len(bMaxDoc)
	var maxW float32
	for b := c.blkIdx; b < nb; b++ {
		if ids[b*BlockSize] >= wEnd {
			break
		}
		if w := bMaxW[b]; w > maxW {
			maxW = w
		}
		if bMaxDoc[b] >= wEnd-1 {
			break
		}
	}
	return c.qVal * maxW
}

// blockUpperAt advances at block-metadata level to the block covering target
// and returns qVal * blockMaxW, or 0 if target is outside any block.
func (c *listCursor) blockUpperAt(target uint32) float32 {
	if c.curDoc == sentinelDoc {
		return 0
	}
	if target > c.curBlockMaxDoc {
		bMax := c.pl.blockMaxDoc
		nb := len(bMax)
		b := c.blkIdx + 1
		if b >= nb {
			c.jumpToBlock(nb)
			return 0
		}
		if bMax[b] < target {
			b = gallopGE(bMax, b, target)
			if b >= nb {
				c.jumpToBlock(nb)
				return 0
			}
		}
		c.jumpToBlock(b)
	}
	if target < c.curDoc {
		return 0
	}
	return c.qVal * c.pl.blockMaxW[c.blkIdx]
}

// seekInCurrentBlock finds target inside the current 128-doc block.
func (c *listCursor) seekInCurrentBlock(target uint32) bool {
	if c.curDoc == target {
		return true
	}
	if c.curDoc > target || c.curDoc == sentinelDoc {
		return false
	}
	ids := c.pl.docIDs[:c.blkEnd]
	p := gallopGE(ids, c.pos, target)
	c.pos = p
	if p < c.blkEnd {
		c.curDoc = ids[p]
		return c.curDoc == target
	}
	c.jumpToBlock(c.blkIdx + 1)
	return false
}

// scatterWindowFiltered accumulates all postings of c with docID in [wStart, wEnd)
// directly into L1-resident scores[docID - wStart], skipping whole 128-doc blocks
// whose max contribution <= blkSkipEps (0 in exact mode), and advances c >= wEnd.
func (c *listCursor) scatterWindowFiltered(wStart, wEnd uint32, scores []float32, quant Quantization, blkSkipEps float32) {
	if c.curDoc == sentinelDoc || c.curDoc >= wEnd {
		return
	}
	if c.curDoc < wStart {
		c.advanceGE(wStart)
		if c.curDoc == sentinelDoc || c.curDoc >= wEnd {
			return
		}
	}
	pl := c.pl
	docIDs := pl.docIDs
	bMaxW := pl.blockMaxW
	if quant == QuantU8 {
		w8 := pl.w8
		for c.curDoc < wEnd {
			if blkSkipEps > 0 && c.qVal*bMaxW[c.blkIdx] <= blkSkipEps {
				if c.curBlockMaxDoc < wEnd {
					c.jumpToBlock(c.blkIdx + 1)
					continue
				}
				c.advanceGE(wEnd)
				return
			}
			qScale := c.qVal * c.curBlockScale
			if c.curBlockMaxDoc < wEnd {
				ids := docIDs[c.pos:c.blkEnd]
				ws := w8[c.pos:c.blkEnd]
				n := len(ids)
				if n > 0 {
					ws = ws[:n]
					if wEnd-wStart == searchWinSize && len(scores) >= int(searchWinSize) {
						sc := scores[:searchWinSize]
						const mask = searchWinSize - 1
						for len(ids) >= 4 && len(ws) >= 4 {
							sc[(ids[0]-wStart)&mask] += float32(ws[0]) * qScale
							sc[(ids[1]-wStart)&mask] += float32(ws[1]) * qScale
							sc[(ids[2]-wStart)&mask] += float32(ws[2]) * qScale
							sc[(ids[3]-wStart)&mask] += float32(ws[3]) * qScale
							if len(ids) <= 4 || len(ws) <= 4 {
								ids, ws = nil, nil
								break
							}
							ids = ids[4:]
							ws = ws[4:]
						}
						for i, d := range ids {
							sc[(d-wStart)&mask] += float32(ws[i]) * qScale
						}
					} else {
						for len(ids) >= 4 && len(ws) >= 4 {
							scores[ids[0]-wStart] += float32(ws[0]) * qScale
							scores[ids[1]-wStart] += float32(ws[1]) * qScale
							scores[ids[2]-wStart] += float32(ws[2]) * qScale
							scores[ids[3]-wStart] += float32(ws[3]) * qScale
							if len(ids) <= 4 || len(ws) <= 4 {
								ids, ws = nil, nil
								break
							}
							ids = ids[4:]
							ws = ws[4:]
						}
						for i, d := range ids {
							scores[d-wStart] += float32(ws[i]) * qScale
						}
					}
				}
				c.jumpToBlock(c.blkIdx + 1)
				continue
			}
			p := c.pos
			end := c.blkEnd
			winLen := uint32(len(scores))
			if span := wEnd - wStart; span < winLen {
				winLen = span
			}
			ids := docIDs[p:end]
			ws := w8[p:end]
			if len(ws) >= len(ids) {
				ws = ws[:len(ids)]
				for i, d := range ids {
					off := d - wStart
					if off >= winLen {
						break
					}
					scores[off] += float32(ws[i]) * qScale
					p++
				}
			}
			c.pos = p
			if p < end {
				c.curDoc = docIDs[p]
			} else {
				c.jumpToBlock(c.blkIdx + 1)
			}
			return
		}
		return
	}

	// QuantU16 (default).
	w16 := pl.w16
	for c.curDoc < wEnd {
		if blkSkipEps > 0 && c.qVal*bMaxW[c.blkIdx] <= blkSkipEps {
			if c.curBlockMaxDoc < wEnd {
				c.jumpToBlock(c.blkIdx + 1)
				continue
			}
			c.advanceGE(wEnd)
			return
		}
		qScale := c.qVal * c.curBlockScale
		if c.curBlockMaxDoc < wEnd {
			ids := docIDs[c.pos:c.blkEnd]
			ws := w16[c.pos:c.blkEnd]
			n := len(ids)
			if n > 0 {
				ws = ws[:n]
				if wEnd-wStart == searchWinSize && len(scores) >= int(searchWinSize) {
					sc := scores[:searchWinSize]
					const mask = searchWinSize - 1
					for len(ids) >= 4 && len(ws) >= 4 {
						sc[(ids[0]-wStart)&mask] += float32(ws[0]) * qScale
						sc[(ids[1]-wStart)&mask] += float32(ws[1]) * qScale
						sc[(ids[2]-wStart)&mask] += float32(ws[2]) * qScale
						sc[(ids[3]-wStart)&mask] += float32(ws[3]) * qScale
						if len(ids) <= 4 || len(ws) <= 4 {
							ids, ws = nil, nil
							break
						}
						ids = ids[4:]
						ws = ws[4:]
					}
					for i, d := range ids {
						sc[(d-wStart)&mask] += float32(ws[i]) * qScale
					}
				} else {
					for len(ids) >= 4 && len(ws) >= 4 {
						scores[ids[0]-wStart] += float32(ws[0]) * qScale
						scores[ids[1]-wStart] += float32(ws[1]) * qScale
						scores[ids[2]-wStart] += float32(ws[2]) * qScale
						scores[ids[3]-wStart] += float32(ws[3]) * qScale
						if len(ids) <= 4 || len(ws) <= 4 {
							ids, ws = nil, nil
							break
						}
						ids = ids[4:]
						ws = ws[4:]
					}
					for i, d := range ids {
						scores[d-wStart] += float32(ws[i]) * qScale
					}
				}
			}
			c.jumpToBlock(c.blkIdx + 1)
			continue
		}
		p := c.pos
		end := c.blkEnd
		winLen := uint32(len(scores))
		if span := wEnd - wStart; span < winLen {
			winLen = span
		}
		ids := docIDs[p:end]
		ws := w16[p:end]
		if len(ws) >= len(ids) {
			ws = ws[:len(ids)]
			for i, d := range ids {
				off := d - wStart
				if off >= winLen {
					break
				}
				scores[off] += float32(ws[i]) * qScale
				p++
			}
		}
		c.pos = p
		if p < end {
			c.curDoc = docIDs[p]
		} else {
			c.jumpToBlock(c.blkIdx + 1)
		}
		return
	}
}

// scatterWindowFilterSet accumulates only postings of c with docID in [wStart, wEnd)
// whose ordinal is set in fs, skipping whole 128-doc blocks that contain zero
// filter survivors (filter-as-lead-cursor via fs.AnyInRange + fs.NextSet) or
// whose max contribution <= blkSkipEps, and advances c >= wEnd.
func (c *listCursor) scatterWindowFilterSet(wStart, wEnd uint32, scores []float32, quant Quantization, blkSkipEps float32, fs *filterset.FilterSet) {
	if c.curDoc == sentinelDoc || c.curDoc >= wEnd {
		return
	}
	if c.curDoc < wStart {
		c.advanceGE(wStart)
		if c.curDoc == sentinelDoc || c.curDoc >= wEnd {
			return
		}
	}
	pl := c.pl
	docIDs := pl.docIDs
	bMaxW := pl.blockMaxW
	numBlocks := len(pl.blockMaxDoc)
	if pl.wF32 != nil {
		wF32 := pl.wF32
		for c.curDoc < wEnd {
			if blkSkipEps > 0 && c.qVal*bMaxW[c.blkIdx] <= blkSkipEps {
				if c.curBlockMaxDoc < wEnd {
					c.jumpToBlock(c.blkIdx + 1)
					continue
				}
				c.advanceGE(wEnd)
				return
			}
			blkHi := c.curBlockMaxDoc + 1
			if blkHi == 0 || blkHi > wEnd {
				blkHi = wEnd
			}
			if !fs.AnyInRange(c.curDoc, blkHi) {
				nextSet, ok := fs.NextSet(blkHi)
				if !ok {
					c.jumpToBlock(numBlocks)
					return
				}
				if nextSet >= wEnd {
					c.advanceGE(nextSet)
					return
				}
				c.advanceGE(nextSet)
				continue
			}
			qVal := c.qVal
			if c.curBlockMaxDoc < wEnd {
				ids := docIDs[c.pos:c.blkEnd]
				ws := wF32[c.pos:c.blkEnd]
				for i, d := range ids {
					if fs.Has(d) {
						scores[d-wStart] += ws[i] * qVal
					}
				}
				c.jumpToBlock(c.blkIdx + 1)
				continue
			}
			p := c.pos
			end := c.blkEnd
			for p < end {
				d := docIDs[p]
				if d >= wEnd {
					break
				}
				if fs.Has(d) {
					scores[d-wStart] += wF32[p] * qVal
				}
				p++
			}
			c.pos = p
			if p < end {
				c.curDoc = docIDs[p]
			} else {
				c.jumpToBlock(c.blkIdx + 1)
			}
			return
		}
		return
	}
	if quant == QuantU8 {
		w8 := pl.w8
		for c.curDoc < wEnd {
			if blkSkipEps > 0 && c.qVal*bMaxW[c.blkIdx] <= blkSkipEps {
				if c.curBlockMaxDoc < wEnd {
					c.jumpToBlock(c.blkIdx + 1)
					continue
				}
				c.advanceGE(wEnd)
				return
			}
			blkHi := c.curBlockMaxDoc + 1
			if blkHi == 0 || blkHi > wEnd {
				blkHi = wEnd
			}
			if !fs.AnyInRange(c.curDoc, blkHi) {
				nextSet, ok := fs.NextSet(blkHi)
				if !ok {
					c.jumpToBlock(numBlocks)
					return
				}
				if nextSet >= wEnd {
					c.advanceGE(nextSet)
					return
				}
				c.advanceGE(nextSet)
				continue
			}
			qScale := c.qVal * c.curBlockScale
			if c.curBlockMaxDoc < wEnd {
				ids := docIDs[c.pos:c.blkEnd]
				ws := w8[c.pos:c.blkEnd]
				for i, d := range ids {
					if fs.Has(d) {
						scores[d-wStart] += float32(ws[i]) * qScale
					}
				}
				c.jumpToBlock(c.blkIdx + 1)
				continue
			}
			p := c.pos
			end := c.blkEnd
			for p < end {
				d := docIDs[p]
				if d >= wEnd {
					break
				}
				if fs.Has(d) {
					scores[d-wStart] += float32(w8[p]) * qScale
				}
				p++
			}
			c.pos = p
			if p < end {
				c.curDoc = docIDs[p]
			} else {
				c.jumpToBlock(c.blkIdx + 1)
			}
			return
		}
		return
	}

	// QuantU16 (default).
	w16 := pl.w16
	for c.curDoc < wEnd {
		if blkSkipEps > 0 && c.qVal*bMaxW[c.blkIdx] <= blkSkipEps {
			if c.curBlockMaxDoc < wEnd {
				c.jumpToBlock(c.blkIdx + 1)
				continue
			}
			c.advanceGE(wEnd)
			return
		}
		blkHi := c.curBlockMaxDoc + 1
		if blkHi == 0 || blkHi > wEnd {
			blkHi = wEnd
		}
		if !fs.AnyInRange(c.curDoc, blkHi) {
			nextSet, ok := fs.NextSet(blkHi)
			if !ok {
				c.jumpToBlock(numBlocks)
				return
			}
			if nextSet >= wEnd {
				c.advanceGE(nextSet)
				return
			}
			c.advanceGE(nextSet)
			continue
		}
		qScale := c.qVal * c.curBlockScale
		if c.curBlockMaxDoc < wEnd {
			ids := docIDs[c.pos:c.blkEnd]
			ws := w16[c.pos:c.blkEnd]
			for i, d := range ids {
				if fs.Has(d) {
					scores[d-wStart] += float32(ws[i]) * qScale
				}
			}
			c.jumpToBlock(c.blkIdx + 1)
			continue
		}
		p := c.pos
		end := c.blkEnd
		for p < end {
			d := docIDs[p]
			if d >= wEnd {
				break
			}
			if fs.Has(d) {
				scores[d-wStart] += float32(w16[p]) * qScale
			}
			p++
		}
		c.pos = p
		if p < end {
			c.curDoc = docIDs[p]
		} else {
			c.jumpToBlock(c.blkIdx + 1)
		}
		return
	}
}
