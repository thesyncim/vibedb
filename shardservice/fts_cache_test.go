package shardservice

func (c *ftsIndexCache) putIfGen(key ftsCacheKey, gen uint64, entry *ftsCacheEntry) *ftsCacheEntry {
	if c == nil {
		return entry
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.putIfGenLocked(key, gen, entry)
}

// generation returns the current shard FTS cache mutation generation.
func (c *ftsIndexCache) generation() uint64 {
	if c == nil {
		return 0
	}
	if snap := c.snap.Load(); snap != nil {
		return snap.gen
	}
	return 0
}

// tableGeneration returns the effective mutation generation for table.
func (c *ftsIndexCache) tableGeneration(table string) uint64 {
	if c == nil {
		return 0
	}
	return c.snap.Load().effectiveGen(table)
}

// entryCount returns the number of currently cached FTS entries.
func (c *ftsIndexCache) entryCount() int {
	if c == nil {
		return 0
	}
	if snap := c.snap.Load(); snap != nil {
		return len(snap.entries)
	}
	return 0
}

// approxBytes returns the approximate retained byte footprint of cached entries.
func (c *ftsIndexCache) approxBytes() int64 {
	if c == nil {
		return 0
	}
	if snap := c.snap.Load(); snap != nil {
		return snap.totalBytes
	}
	return 0
}

// buildCount returns the cumulative number of full table scans performed to
// populate the cache.
func (c *ftsIndexCache) buildCount() uint64 {
	if c == nil {
		return 0
	}
	return c.builds.Load()
}
