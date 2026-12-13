package tin

import "hash/maphash"

const (
	// portWordCacheMaxWord is the longest folded word, in bytes, a
	// PortWordCache remembers. Longer words are analysed every time.
	portWordCacheMaxWord = 64
	// portWordCacheMaxWords and portWordCacheMaxBytes bound a PortWordCache.
	// A cache that reaches either is emptied and refilled, so one cache never
	// holds more than about half a mebibyte however much text it has seen.
	portWordCacheMaxWords = 1 << 13
	portWordCacheMaxBytes = 1 << 18

	portWordCacheMinSlots = 1 << 8
)

// portWordCacheSeed keys the lookup hash. The hash only decides where a word
// is stored, never what analysis returns, so a per-process seed is sound.
var portWordCacheSeed = maphash.MakeSeed()

// PortWordCache remembers how words a tokenizer has already analysed came
// out: whether the word is a stopword, and its stem and the stem's hash.
// Analysis is a pure function of the folded word and running text repeats its
// vocabulary, so a tokenizer given a cache checks and stems each distinct word
// once instead of once per occurrence. Tokens produced with a cache are
// identical to tokens produced without one.
//
// The zero value is ready to use. A cache is caller-owned scratch like the
// token and arena slices passed beside it: it holds no pointers, must not be
// used from two goroutines at once, and may be kept across documents.
type PortWordCache struct {
	slots []uint32 // open addressing over words, index+1; len is a power of two
	words []portCachedWord
	raw   []byte // folded spellings of the cached words
	stems []byte // stems of the cached words that have been stemmed
}

type portCachedWord struct {
	stemHash uint64
	rawOff   uint32
	stemOff  uint32
	hash     uint32 // lookup hash: slot of origin and collision filter
	rawLen   uint8
	stemLen  uint8
	stop     bool // the folded word is a stopword
	stemmed  bool // stemOff, stemLen and stemHash are set
}

// analyze returns the stem of the folded word w and the stem's hash. When
// removeStop is set and w is a stopword it returns stop instead. w must be at
// most portWordCacheMaxWord bytes and is scratch: analysis may rewrite it. The
// returned stem is valid until the next call.
func (c *PortWordCache) analyze(w []byte, removeStop bool) (stem []byte, stemHash uint64, stop bool) {
	h := uint32(maphash.Bytes(portWordCacheSeed, w))
	if len(c.slots) == 0 {
		c.slots = make([]uint32, portWordCacheMinSlots)
	}
	mask := uint32(len(c.slots) - 1)
	slot := h & mask
	for ; c.slots[slot] != 0; slot = (slot + 1) & mask {
		e := &c.words[c.slots[slot]-1]
		if e.hash != h || int(e.rawLen) != len(w) ||
			string(c.raw[e.rawOff:e.rawOff+uint32(e.rawLen)]) != string(w) {
			continue
		}
		if removeStop && e.stop {
			return nil, 0, true
		}
		if !e.stemmed {
			// Cached as a dropped stopword; this caller keeps stopwords.
			c.setStem(e, stemPortugueseInPlace(w))
		}
		return c.stems[e.stemOff : e.stemOff+uint32(e.stemLen)], e.stemHash, false
	}

	switch {
	case len(c.words) >= portWordCacheMaxWords || len(c.raw)+len(c.stems) >= portWordCacheMaxBytes:
		clear(c.slots)
		c.words = c.words[:0]
		c.raw = c.raw[:0]
		c.stems = c.stems[:0]
		slot = h & mask
	case 2*(len(c.words)+1) > len(c.slots):
		c.grow()
		mask = uint32(len(c.slots) - 1)
		for slot = h & mask; c.slots[slot] != 0; slot = (slot + 1) & mask {
		}
	}

	e := portCachedWord{hash: h, rawOff: uint32(len(c.raw)), rawLen: uint8(len(w))}
	c.raw = append(c.raw, w...)
	e.stop = IsPortugueseStopword(w)
	drop := removeStop && e.stop
	if !drop {
		c.setStem(&e, stemPortugueseInPlace(w))
	}
	c.words = append(c.words, e)
	c.slots[slot] = uint32(len(c.words))
	if drop {
		return nil, 0, true
	}
	return c.stems[e.stemOff : e.stemOff+uint32(e.stemLen)], e.stemHash, false
}

func (c *PortWordCache) setStem(e *portCachedWord, stem []byte) {
	e.stemOff = uint32(len(c.stems))
	e.stemLen = uint8(len(stem))
	e.stemHash = hashBytesFNV1a(stem)
	e.stemmed = true
	c.stems = append(c.stems, stem...)
}

// grow doubles the slot table and re-places every cached word.
func (c *PortWordCache) grow() {
	slots := make([]uint32, 2*len(c.slots))
	mask := uint32(len(slots) - 1)
	for i := range c.words {
		slot := c.words[i].hash & mask
		for slots[slot] != 0 {
			slot = (slot + 1) & mask
		}
		slots[slot] = uint32(i) + 1
	}
	c.slots = slots
}
