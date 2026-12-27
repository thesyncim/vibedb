package requestledger

// EvictExpired performs an incremental, lock-minimal sweep across all shards,
// reclaiming up to maxPerShard expired in-flight, acked, and completed entries
// per shard without holding more than one shard lock at a time.
func (l *Ledger) EvictExpired(nowUnixNano int64, maxPerShard int) int {
	if maxPerShard <= 0 {
		maxPerShard = l.maxEvictSteps
	}
	scanLimit := maxPerShard * 4
	total := 0
	for i := range l.shards {
		shard := &l.shards[i]
		shard.mu.Lock()
		evicted := 0
		// In-flight and acknowledged entries are ordered by insertion.
		// Stop at the first unexpired entry of each list.
		for _, list := range [...]*ledgerList{&shard.inFlight, &shard.acked} {
			for evicted < maxPerShard && list.headPlusOne != 0 {
				head := &shard.slab[list.headPlusOne-1]
				if !head.expired(nowUnixNano) {
					break
				}
				l.deleteEntryLocked(shard, head, true)
				evicted++
			}
		}
		// completed is LRU-ordered; scan a bounded prefix from head so
		// expired entries behind recently accessed items are still reaped.
		scanned := 0
		for curIdx := shard.completed.headPlusOne; curIdx != 0 && evicted < maxPerShard && scanned < scanLimit; scanned++ {
			cur := &shard.slab[curIdx-1]
			nextIdx := cur.nextPlusOne
			if cur.expired(nowUnixNano) {
				l.deleteEntryLocked(shard, cur, true)
				evicted++
			}
			curIdx = nextIdx
		}
		shard.mu.Unlock()
		total += evicted
	}
	return total
}

func (l *Ledger) deleteEntryLocked(shard *ledgerShard, entry *ledgerEntry, expired bool) {
	shard.indexDelete(entry.keyDigest)
	switch entry.status {
	case EntryInFlight:
		shard.inFlight.remove(shard.slab, entry)
		addShardInt64(&shard.inFlightCount, -1)
		entry.notifyWaiters()
	case EntryAcked:
		shard.acked.remove(shard.slab, entry)
		addShardInt64(&shard.ackedCount, -1)
	default:
		shard.completed.remove(shard.slab, entry)
		addShardInt64(&shard.committedCount, -1)
	}
	freed := entry.bytes
	addShardInt64(&shard.entries, -1)
	addShardInt64(&shard.bytes, -freed)
	if expired {
		addShardUint64(&shard.expirations, 1)
	}
	shard.freeEntry(entry)
}

func (l *Ledger) evictFromShardLocked(
	shard *ledgerShard,
	nowUnixNano int64,
	needEntries, needBytes int64,
	maxSteps int,
) {
	// In-flight work is pinned until expiry. Prefer acknowledged tombstones
	// to completed results, which are evicted in least-recently-used order.
	for _, list := range [...]*ledgerList{&shard.inFlight, &shard.acked, &shard.completed} {
		for maxSteps > 0 && list.headPlusOne != 0 {
			head := &shard.slab[list.headPlusOne-1]
			expired := head.expired(nowUnixNano)
			if list == &shard.inFlight && !expired {
				break
			}
			needBytes -= head.bytes
			needEntries--
			maxSteps--
			l.deleteEntryLocked(shard, head, expired)
			if !expired {
				addShardUint64(&shard.evictions, 1)
			}
			if needEntries <= 0 && needBytes <= 0 {
				return
			}
		}
	}
}

func (l *Ledger) tryReserveShardLocked(shard *ledgerShard, addEntries, addBytes int64) bool {
	curE := shard.entries.Load()
	curB := shard.bytes.Load()
	needE := curE + addEntries - shard.quotaE
	needB := curB + addBytes - shard.quotaB
	if needE <= 0 && needB <= 0 {
		return true
	}
	needE = max(needE, 0)
	needB = max(needB, 0)
	// Try borrowing a small batch first so growth amortizes global atomic ops.
	wantE := needE
	if wantE > 0 {
		wantE = max(min(l.maxEntries/ledgerShardCount, ledgerQuotaBatchEntries), needE)
	}
	wantB := needB
	if wantB > 0 {
		wantB = max(min(l.maxBytes/ledgerShardCount, ledgerQuotaBatchBytes), needB)
	}
	if l.tryReserveGlobal(wantE, wantB) {
		shard.quotaE += wantE
		shard.quotaB += wantB
		return true
	}
	if (wantE != needE || wantB != needB) && l.tryReserveGlobal(needE, needB) {
		shard.quotaE += needE
		shard.quotaB += needB
		return true
	}
	return false
}

func (l *Ledger) releaseUnusedQuotaLocked(shard *ledgerShard) {
	if freeE := shard.quotaE - shard.entries.Load(); freeE > 0 {
		shard.quotaE -= freeE
		l.reservedEntries.Add(-freeE)
	}
	if freeB := shard.quotaB - shard.bytes.Load(); freeB > 0 {
		shard.quotaB -= freeB
		l.reservedBytes.Add(-freeB)
	}
}

func (l *Ledger) evictAcrossShardsAndReserve(startShard uint32, nowUnixNano int64, needEntries, needBytes int64) bool {
	stepsPerShard := l.maxEvictSteps
	if est := int(needBytes/LedgerEntryOverheadBytes) + 1; est > stepsPerShard {
		stepsPerShard = min(est, 256)
	}
	// First reclaim any unused reserved quota without evicting live entries,
	// starting with startShard itself so local slack is returned before touching
	// any live idempotency entry.
	for probe := uint32(0); probe < ledgerShardCount; probe++ {
		idx := (startShard + probe) & (ledgerShardCount - 1)
		shard := &l.shards[idx]
		shard.mu.Lock()
		l.releaseUnusedQuotaLocked(shard)
		shard.mu.Unlock()
		if l.tryReserveGlobal(needEntries, needBytes) {
			return true
		}
	}
	// Next evict incrementally across shards, holding at most one shard lock at a time.
	for probe := uint32(0); probe < ledgerShardCount; probe++ {
		idx := (startShard + probe) & (ledgerShardCount - 1)
		shard := &l.shards[idx]
		shard.mu.Lock()
		l.evictFromShardLocked(shard, nowUnixNano, needEntries, needBytes, stepsPerShard)
		l.releaseUnusedQuotaLocked(shard)
		shard.mu.Unlock()
		if l.tryReserveGlobal(needEntries, needBytes) {
			return true
		}
	}
	return false
}

func (l *Ledger) tryReserveGlobal(addEntries, addBytes int64) bool {
	if addEntries > 0 {
		for {
			cur := l.reservedEntries.Load()
			if cur+addEntries > l.maxEntries {
				return false
			}
			if l.reservedEntries.CompareAndSwap(cur, cur+addEntries) {
				break
			}
		}
	}
	if addBytes > 0 {
		for {
			cur := l.reservedBytes.Load()
			if cur+addBytes > l.maxBytes {
				if addEntries > 0 {
					l.reservedEntries.Add(-addEntries)
				}
				return false
			}
			if l.reservedBytes.CompareAndSwap(cur, cur+addBytes) {
				break
			}
		}
	}
	return true
}
