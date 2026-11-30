package durable

// TinBuildStateForTest reports, for snap's cached generation build, whether
// tin index name is served by a streaming sidecar reader and whether its
// postings were hydrated into an in-memory index. cached is false when no
// build exists for the generation yet.
func TinBuildStateForTest(c *Collection, snap *Snapshot, name string) (streaming, hydrated, cached bool) {
	c.tinMu.Lock()
	build := c.tinBuilds[snap.Generation()]
	c.tinMu.Unlock()
	if build == nil {
		return false, false, false
	}
	build.materializeMu.Lock()
	defer build.materializeMu.Unlock()
	return build.readers[name] != nil || build.layers[name] != nil, build.indexes[name] != nil, true
}
