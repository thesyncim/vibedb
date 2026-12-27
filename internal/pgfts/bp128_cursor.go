package pgfts

type bp128Cursor struct {
	termIdx    int
	idf        float64
	blockStart int
	blockEnd   int
	blockIdx   int
	docIdx     int
	docCount   int
	curDoc     uint32
	curTF      uint32
	blockMax   float64
	termMax    float64
	positive   bool
	exhausted  bool
	docs       [bp128BlockDocs]uint32
	tfs        [bp128BlockDocs]uint32
}

func (idx *BP128Index) loadBlock(c *bp128Cursor, blockIdx int, avg float64) {
	blk := idx.blockMeta[blockIdx]
	cnt := int(blk.count)
	var prev uint32
	hasPrev := blockIdx > c.blockStart
	if hasPrev {
		prev = idx.blockMeta[blockIdx-1].lastDocID
	}
	rawDocs, rawTFs := idx.blockStreams(blk)
	if cnt == bp128BlockDocs {
		bp128Unpack128Delta1(rawDocs, blk.docBits, hasPrev, prev, &c.docs)
		bp128Unpack128Add1(rawTFs, blk.tfBits, &c.tfs)
	} else {
		bp128UnpackBlockScalar(rawDocs, cnt, blk.docBits, c.docs[:cnt])
		bp128UnpackBlockScalar(rawTFs, cnt, blk.tfBits, c.tfs[:cnt])
		restorePostingTail(c.docs[:cnt], c.tfs[:cnt], hasPrev, prev)
	}
	c.blockIdx = blockIdx
	c.docIdx = 0
	c.docCount = cnt
	c.curDoc = c.docs[0]
	c.curTF = c.tfs[0]
	c.blockMax = bm25Score(c.idf, uint32(blk.maxTF), uint32(blk.minDocLen), avg)
}

// nextBlock skips whole posting blocks using only their last IDs.
// It is called after the current block has fallen behind target.
func (idx *BP128Index) nextBlock(c *bp128Cursor, target uint32) int {
	next := c.blockIdx + 1
	for next < c.blockEnd && idx.blockMeta[next].lastDocID < target {
		next++
	}
	return next
}

// scanDoc advances a decoded block in order. The common step is one ID.
func scanDoc(docs []uint32, i int, target uint32) int {
	for i < len(docs) && docs[i] < target {
		i++
	}
	return i
}

func (idx *BP128Index) advanceCursor(c *bp128Cursor, target uint32, avg float64) {
	if c.exhausted || c.curDoc >= target {
		return
	}
	if idx.blockMeta[c.blockIdx].lastDocID < target {
		next := idx.nextBlock(c, target)
		if next >= c.blockEnd {
			c.exhausted = true
			return
		}
		idx.loadBlock(c, next, avg)
	}
	c.docIdx = scanDoc(c.docs[:c.docCount], c.docIdx, target)
	if c.docIdx >= c.docCount {
		next := c.blockIdx + 1
		if next >= c.blockEnd {
			c.exhausted = true
			return
		}
		idx.loadBlock(c, next, avg)
		c.docIdx = scanDoc(c.docs[:c.docCount], 0, target)
		if c.docIdx >= c.docCount {
			c.exhausted = true
			return
		}
	}
	c.curDoc = c.docs[c.docIdx]
	c.curTF = c.tfs[c.docIdx]
}

func (idx *BP128Index) loadBlockDocs(c *bp128Cursor, blockIdx int) {
	blk := idx.blockMeta[blockIdx]
	cnt := int(blk.count)
	var prev uint32
	hasPrev := blockIdx > c.blockStart
	if hasPrev {
		prev = idx.blockMeta[blockIdx-1].lastDocID
	}
	docBytes := bp128PackedBytes(cnt, blk.docBits)
	rawDocs := idx.postings[blk.dataOff : blk.dataOff+uint32(docBytes)]
	if cnt == bp128BlockDocs {
		bp128Unpack128Delta1(rawDocs, blk.docBits, hasPrev, prev, &c.docs)
	} else {
		bp128UnpackBlockScalar(rawDocs, cnt, blk.docBits, c.docs[:cnt])
		var next uint32
		if hasPrev {
			next = prev + 1
		}
		for i, gap := range c.docs[:cnt] {
			c.docs[i] = next + gap
			next = c.docs[i] + 1
		}
	}
	c.blockIdx = blockIdx
	c.docIdx = 0
	c.docCount = cnt
	c.curDoc = c.docs[0]
}

func (idx *BP128Index) advanceCursorDocs(c *bp128Cursor, target uint32) {
	if c.exhausted || c.curDoc >= target {
		return
	}
	if idx.blockMeta[c.blockIdx].lastDocID < target {
		next := idx.nextBlock(c, target)
		if next >= c.blockEnd {
			c.exhausted = true
			return
		}
		idx.loadBlockDocs(c, next)
	}
	c.docIdx = scanDoc(c.docs[:c.docCount], c.docIdx, target)
	if c.docIdx >= c.docCount {
		next := c.blockIdx + 1
		if next >= c.blockEnd {
			c.exhausted = true
			return
		}
		idx.loadBlockDocs(c, next)
		c.docIdx = scanDoc(c.docs[:c.docCount], 0, target)
		if c.docIdx >= c.docCount {
			c.exhausted = true
			return
		}
	}
	c.curDoc = c.docs[c.docIdx]
}
