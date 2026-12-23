package storeio

// Shard-local open-addressed table, eviction, and ghost-queue operations.
// Callers must hold sh.mu (RLock for lookupLocked; Lock for mutators).

func (sh *s3fifoShard) lookupLocked(key, h uint64) (uint32, bool) {
	pos := h & sh.tableMask
	for range len(sh.table) {
		e := sh.table[pos]
		if e == s3TableEmpty {
			return 0, false
		}
		if e != s3TableTomb {
			idx := e - 1
			if sh.slots[idx].state == s3SlotLive && sh.slots[idx].key == key {
				return idx, true
			}
		}
		pos = (pos + 1) & sh.tableMask
	}
	return 0, false
}

func (sh *s3fifoShard) tableInsertLocked(key, h uint64, idx uint32) {
	if sh.tombCount > len(sh.table)/4 {
		sh.tableRehashLocked()
	}
	pos := h & sh.tableMask
	firstTomb := -1
	for range len(sh.table) {
		e := sh.table[pos]
		if e == s3TableEmpty {
			if firstTomb >= 0 {
				sh.table[firstTomb] = idx + 1
				sh.tombCount--
			} else {
				sh.table[pos] = idx + 1
			}
			return
		}
		if e == s3TableTomb && firstTomb < 0 {
			firstTomb = int(pos)
		}
		pos = (pos + 1) & sh.tableMask
	}
	if firstTomb >= 0 {
		sh.table[firstTomb] = idx + 1
		sh.tombCount--
	}
}

func (sh *s3fifoShard) tableRemoveLocked(key, h uint64) {
	pos := h & sh.tableMask
	for range len(sh.table) {
		e := sh.table[pos]
		if e == s3TableEmpty {
			return
		}
		if e != s3TableTomb && sh.slots[e-1].key == key {
			sh.table[pos] = s3TableTomb
			sh.tombCount++
			return
		}
		pos = (pos + 1) & sh.tableMask
	}
}

func (sh *s3fifoShard) tableRehashLocked() {
	clear(sh.table)
	sh.tombCount = 0
	for i := range sh.slots {
		if sh.slots[i].state != s3SlotLive {
			continue
		}
		pos := s3MixHash(sh.slots[i].key) & sh.tableMask
		for sh.table[pos] != s3TableEmpty {
			pos = (pos + 1) & sh.tableMask
		}
		sh.table[pos] = uint32(i + 1)
	}
}

func (sh *s3fifoShard) evictLocked() (uint64, uint32, bool) {
	for {
		if sh.small.count > sh.small.maxLen || (sh.small.count > 0 && sh.main.count == 0) {
			if k, v, ok := sh.evictSmallStepLocked(); ok {
				return k, v, true
			}
			continue
		}
		if sh.main.count > 0 {
			if k, v, ok := sh.evictMainStepLocked(); ok {
				return k, v, true
			}
			continue
		}
		if sh.small.count > 0 {
			if k, v, ok := sh.evictSmallStepLocked(); ok {
				return k, v, true
			}
			continue
		}
		return 0, 0, false
	}
}

func (sh *s3fifoShard) evictSmallStepLocked() (uint64, uint32, bool) {
	gen, idx, ok := sh.small.pop()
	if !ok {
		return 0, 0, false
	}
	sl := &sh.slots[idx]
	if sl.state != s3SlotLive || sl.gen != gen || sl.queue != s3QueueSmall {
		return 0, 0, false
	}
	if sl.freq.Load() > 1 {
		sl.freq.Store(0)
		sl.queue = s3QueueMain
		sh.pushRingLocked(&sh.main, s3QueueMain, sl.gen, idx)
		sh.promotions.Add(1)
		// If Main exceeded its quota, evict from Main right away.
		if sh.main.count > sh.main.maxLen {
			return sh.evictMainStepLocked()
		}
		return 0, 0, false
	}
	// Evict one-hit wonder from Small into metadata-only Ghost FIFO.
	evKey, evVal := sl.key, sl.val
	h := s3MixHash(evKey)
	sh.tableRemoveLocked(evKey, h)
	sh.ghostPushLocked(evKey, h)
	sl.state = s3SlotFree
	sl.queue = s3QueueNone
	sl.gen++
	sh.freeList = append(sh.freeList, idx)
	sh.live--
	sh.evictions.Add(1)
	sh.smallEvicts.Add(1)
	return evKey, evVal, true
}

func (sh *s3fifoShard) evictMainStepLocked() (uint64, uint32, bool) {
	for sh.main.count > 0 {
		gen, idx, ok := sh.main.pop()
		if !ok {
			return 0, 0, false
		}
		sl := &sh.slots[idx]
		if sl.state != s3SlotLive || sl.gen != gen || sl.queue != s3QueueMain {
			continue
		}
		if f := sl.freq.Load(); f > 0 {
			sl.freq.Store(f - 1)
			sh.main.push(sl.gen, idx)
			continue
		}
		evKey, evVal := sl.key, sl.val
		h := s3MixHash(evKey)
		sh.tableRemoveLocked(evKey, h)
		sl.state = s3SlotFree
		sl.queue = s3QueueNone
		sl.gen++
		sh.freeList = append(sh.freeList, idx)
		sh.live--
		sh.evictions.Add(1)
		sh.mainEvicts.Add(1)
		return evKey, evVal, true
	}
	return 0, 0, false
}

func (sh *s3fifoShard) ghostPushLocked(key, h uint64) {
	if len(sh.ghostKeys) == 0 {
		return
	}
	if sh.ghostContainsLocked(key, h) {
		return
	}
	if sh.ghostTombs > len(sh.ghostTable)/4 {
		sh.ghostRehashLocked()
	}
	slot := sh.ghostHead
	if sh.ghostLive[slot] != 0 {
		oldKey := sh.ghostKeys[slot]
		sh.ghostTableRemoveLocked(oldKey, s3MixHash(oldKey), uint32(slot))
		sh.ghostLive[slot] = 0
		sh.ghostCount--
	}
	sh.ghostKeys[slot] = key
	sh.ghostLive[slot] = 1
	sh.ghostCount++
	sh.ghostTableInsertLocked(key, h, uint32(slot))
	sh.ghostHead++
	if sh.ghostHead == len(sh.ghostKeys) {
		sh.ghostHead = 0
	}
}

func (sh *s3fifoShard) ghostContainsLocked(key, h uint64) bool {
	pos := h & sh.ghostMask
	for range len(sh.ghostTable) {
		e := sh.ghostTable[pos]
		if e == s3TableEmpty {
			return false
		}
		if e != s3TableTomb {
			slot := e - 1
			if sh.ghostLive[slot] != 0 && sh.ghostKeys[slot] == key {
				return true
			}
		}
		pos = (pos + 1) & sh.ghostMask
	}
	return false
}

func (sh *s3fifoShard) ghostPopLocked(key, h uint64) bool {
	pos := h & sh.ghostMask
	for range len(sh.ghostTable) {
		e := sh.ghostTable[pos]
		if e == s3TableEmpty {
			return false
		}
		if e != s3TableTomb {
			slot := e - 1
			if sh.ghostLive[slot] != 0 && sh.ghostKeys[slot] == key {
				sh.ghostTable[pos] = s3TableTomb
				sh.ghostTombs++
				sh.ghostLive[slot] = 0
				sh.ghostCount--
				return true
			}
		}
		pos = (pos + 1) & sh.ghostMask
	}
	return false
}

func (sh *s3fifoShard) ghostTableInsertLocked(key, h uint64, slot uint32) {
	pos := h & sh.ghostMask
	firstTomb := -1
	for range len(sh.ghostTable) {
		e := sh.ghostTable[pos]
		if e == s3TableEmpty {
			if firstTomb >= 0 {
				sh.ghostTable[firstTomb] = slot + 1
				sh.ghostTombs--
			} else {
				sh.ghostTable[pos] = slot + 1
			}
			return
		}
		if e == s3TableTomb && firstTomb < 0 {
			firstTomb = int(pos)
		}
		pos = (pos + 1) & sh.ghostMask
	}
	if firstTomb >= 0 {
		sh.ghostTable[firstTomb] = slot + 1
		sh.ghostTombs--
	}
}

func (sh *s3fifoShard) ghostTableRemoveLocked(key, h uint64, slot uint32) {
	pos := h & sh.ghostMask
	for range len(sh.ghostTable) {
		e := sh.ghostTable[pos]
		if e == s3TableEmpty {
			return
		}
		if e != s3TableTomb && e-1 == slot {
			sh.ghostTable[pos] = s3TableTomb
			sh.ghostTombs++
			return
		}
		pos = (pos + 1) & sh.ghostMask
	}
}

func (sh *s3fifoShard) ghostRehashLocked() {
	clear(sh.ghostTable)
	sh.ghostTombs = 0
	for i := range sh.ghostKeys {
		if sh.ghostLive[i] == 0 {
			continue
		}
		pos := s3MixHash(sh.ghostKeys[i]) & sh.ghostMask
		for sh.ghostTable[pos] != s3TableEmpty {
			pos = (pos + 1) & sh.ghostMask
		}
		sh.ghostTable[pos] = uint32(i + 1)
	}
}
