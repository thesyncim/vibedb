package driver

import (
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/pkg/s3fifo"
)

const (
	defaultSharedPlanCacheBytes = 64 << 20 // 64 MiB S3-FIFO budget per database
	sharedPlanMaxSQLBytes       = 8 << 10
	maxIdleStmtsPerPlan         = 4
	sharedPlanBaseEntryBytes    = 256
)

type sharedPlanKey struct {
	epochVersion   uint64
	partialAgg     bool
	paramTypesHash uint64
	sql            string
	paramTypes     []ParamType
}

func hashSharedPlanKey(epochVersion uint64, partialAgg bool, sql string, paramTypes []ParamType) (uint64, uint64) {
	var ptHash uint64 = 14695981039346656037
	for _, pt := range paramTypes {
		ptHash ^= uint64(pt)
		ptHash *= 1099511628211
	}
	var h uint64 = 14695981039346656037
	h ^= epochVersion
	h *= 1099511628211
	if partialAgg {
		h ^= 1
		h *= 1099511628211
	}
	h ^= ptHash
	h *= 1099511628211
	for i := range len(sql) {
		h ^= uint64(sql[i])
		h *= 1099511628211
	}
	return h, ptHash
}

type sharedPlanEntry struct {
	epoch          *catalogLayoutEpoch
	key            sharedPlanKey
	mu             sync.Mutex
	closed         bool
	idle           []*stmt
	idleBytes      int64
	accountedBytes int64
}

func (e *sharedPlanEntry) closeAll() {
	e.mu.Lock()
	e.closed = true
	idle := e.idle
	e.idle = nil
	e.idleBytes = 0
	e.mu.Unlock()
	for _, s := range idle {
		if s != nil {
			_ = s.Close()
		}
	}
}

// sharedPlanCache pools reset, pre-compiled *stmt values keyed by
// (layoutEpoch.version, partialAgg, paramTypes, sql) across all connections in
// one database, eliminating redundant SQL parsing and lowering under high
// distinct-query concurrency.
type sharedPlanCache struct {
	cache  *s3fifo.Cache[sharedPlanKey, *sharedPlanEntry]
	hits   atomic.Uint64
	misses atomic.Uint64
}

func newSharedPlanCache(maxBytes int64) *sharedPlanCache {
	if maxBytes <= 0 {
		maxBytes = defaultSharedPlanCacheBytes
	}
	return &sharedPlanCache{
		cache: s3fifo.New[sharedPlanKey, *sharedPlanEntry](maxBytes, func(_ sharedPlanKey, e *sharedPlanEntry) {
			if e != nil {
				e.closeAll()
			}
		}),
	}
}

func (d *database) ensurePlanCache() *sharedPlanCache {
	if d == nil {
		return nil
	}
	if pc := d.planCache.Load(); pc != nil {
		return pc
	}
	pc := newSharedPlanCache(defaultSharedPlanCacheBytes)
	if d.planCache.CompareAndSwap(nil, pc) {
		return pc
	}
	return d.planCache.Load()
}

func (c *sharedPlanCache) clear() {
	if c == nil {
		return
	}
	c.cache.Clear()
}

func (c *sharedPlanCache) Stats() (hits, misses uint64) {
	if c == nil {
		return 0, 0
	}
	return c.hits.Load(), c.misses.Load()
}

func canPoolSharedStmt(s *stmt) bool {
	if s == nil || s.closed || s.poolKeySQL == "" || len(s.poolKeySQL) > sharedPlanMaxSQLBytes {
		return false
	}
	if s.tempOp || s.hasTempDep || s.explain || s.mutationCTE || s.virtualCatalog ||
		s.portal != nil || s.sqlPrepare != nil || s.sqlCursor != nil ||
		s.views != nil || s.seqDDL != nil || s.extDDL != nil || s.funcDDL != nil ||
		s.hnswDDL != nil || s.triggerPlan != nil || s.returningCTE != nil ||
		s.insertSource != nil || s.sidecar != nil || s.hnswPlan != nil ||
		s.joinScan != nil || s.computed != nil || s.tree == nil || s.tree.ClockBound {
		return false
	}
	if s.query != nil {
		return true
	}
	return s.mutation != nil && s.serialMutationSafe
}

const estimatedStmtBytes = 768

func estimateSharedStmtBytes(s *stmt) int64 {
	n := int64(estimatedStmtBytes) + int64(len(s.poolKeySQL)) + int64(len(s.text)) + int64(len(s.origText)) + 1024
	if s.query != nil {
		n += 1024
	}
	if s.mutation != nil {
		n += 1024
	}
	if s.direct != nil {
		n += 256
	}
	if s.directPoint != nil {
		n += 256
	}
	if s.directColScan != nil {
		n += 512
	}
	return n
}

func (s *stmt) resetForSharedPool(epoch *catalogLayoutEpoch) {
	if p := s.projection; p != nil && s.conn != nil && s.conn.temps != nil {
		p.schema = nil
		clear(p.cells)
		clear(p.result.Columns)
		s.conn.temps.spareProjection = p
	}
	s.projection = nil
	if s.parser != nil {
		s.parser.SetCancellationCheck(nil)
	}
	if s.query != nil {
		s.query.DetachArgs()
	}
	if s.mutation != nil {
		s.mutation.DetachArgs()
	}
	if d := s.direct; d != nil {
		if d.epoch != epoch {
			s.direct = nil
		} else {
			d.out = nil
			d.oids = nil
			d.formats = nil
			d.start = 0
			d.rows = 0
			d.doc = d.doc[:0]
			d.text = d.text[:0]
			d.lower = d.lower[:0]
			d.upper = d.upper[:0]
			if d.col != nil && d.col.point != nil {
				d.col.point.batch.Reset()
			}
		}
	}
	if fp := s.fastPoint; fp != nil && fp.epoch != epoch {
		s.fastPoint = nil
	} else if fp != nil && fp.columnar {
		fp.colPlan.batch.Reset()
	}
	if dp := s.directPoint; dp != nil && dp.epoch != epoch {
		s.directPoint = nil
	} else if dp != nil {
		dp.text = dp.text[:0]
		if dp.columnar {
			dp.colPlan.batch.Reset()
		}
	}
	if sc := s.directColScan; sc != nil {
		if sc.epoch != epoch || sc.arrayNeedsReplan {
			s.directColScan = nil
		} else {
			sc.selBuf = sc.selBuf[:0]
			sc.boundBuf = sc.boundBuf[:0]
			clear(sc.strTargetBuf[:])
			if sc.point != nil {
				sc.point.plan.batch.Reset()
			}
			if sc.prefixRange != nil {
				sc.prefixRange.batch.Reset()
			}
		}
	}
	if sp := s.sharedPoint.Load(); sp != nil && sp.epoch != epoch {
		s.sharedPoint.Store(nil)
	}
	s.rowKeys = rowKeys{}
	s.conn = nil
	s.closed = false
}

type sharedPlanProbe struct {
	epochVersion   uint64
	partialAgg     bool
	paramTypesHash uint64
	sql            string
	paramTypes     []ParamType
}

func matchSharedPlanKey(cand sharedPlanKey, q sharedPlanProbe) bool {
	return cand.epochVersion == q.epochVersion &&
		cand.partialAgg == q.partialAgg &&
		cand.paramTypesHash == q.paramTypesHash &&
		cand.sql == q.sql &&
		slices.Equal(cand.paramTypes, q.paramTypes)
}

func (c *sharedPlanCache) checkout(
	epoch *catalogLayoutEpoch,
	origSrc string,
	partialAgg bool,
	paramTypes []ParamType,
) *stmt {
	if c == nil || epoch == nil || len(origSrc) == 0 || len(origSrc) > sharedPlanMaxSQLBytes {
		return nil
	}
	hash, ptHash := hashSharedPlanKey(epoch.version, partialAgg, origSrc, paramTypes)
	q := sharedPlanProbe{
		epochVersion:   epoch.version,
		partialAgg:     partialAgg,
		paramTypesHash: ptHash,
		sql:            origSrc,
		paramTypes:     paramTypes,
	}
	entry, ok := s3fifo.GetMatch(c.cache, hash, q, matchSharedPlanKey)
	if !ok || entry == nil || entry.epoch != epoch {
		c.misses.Add(1)
		return nil
	}
	entry.mu.Lock()
	n := len(entry.idle)
	if entry.closed || n == 0 {
		entry.mu.Unlock()
		c.misses.Add(1)
		return nil
	}
	s := entry.idle[n-1]
	entry.idle[n-1] = nil
	entry.idle = entry.idle[:n-1]
	sz := estimateSharedStmtBytes(s)
	entry.idleBytes = max(0, entry.idleBytes-sz)
	entry.mu.Unlock()

	c.hits.Add(1)
	return s
}

func (c *sharedPlanCache) checkin(epoch *catalogLayoutEpoch, s *stmt) bool {
	if c == nil || epoch == nil || !canPoolSharedStmt(s) {
		return false
	}
	origSrc := s.poolKeySQL
	partialAgg := s.poolPartialAgg
	paramTypes := s.poolParamTypes
	hash, ptHash := hashSharedPlanKey(epoch.version, partialAgg, origSrc, paramTypes)
	eq := func(cand sharedPlanKey) bool {
		return cand.epochVersion == epoch.version &&
			cand.partialAgg == partialAgg &&
			cand.paramTypesHash == ptHash &&
			cand.sql == origSrc &&
			slices.Equal(cand.paramTypes, paramTypes)
	}
	entry, _, stored := c.cache.GetOrInsert(hash, eq, func() (sharedPlanKey, *sharedPlanEntry, int64) {
		k := sharedPlanKey{
			epochVersion:   epoch.version,
			partialAgg:     partialAgg,
			paramTypesHash: ptHash,
			sql:            origSrc,
			paramTypes:     slices.Clone(paramTypes),
		}
		baseBytes := sharedPlanBaseEntryBytes + int64(len(k.sql))
		e := &sharedPlanEntry{
			epoch:          epoch,
			key:            k,
			accountedBytes: baseBytes,
		}
		return k, e, baseBytes
	})
	if !stored || entry == nil || entry.epoch != epoch {
		return false
	}
	sz := estimateSharedStmtBytes(s)
	s.resetForSharedPool(epoch)
	entry.mu.Lock()
	if entry.closed || len(entry.idle) >= maxIdleStmtsPerPlan {
		entry.mu.Unlock()
		return false
	}
	entry.idle = append(entry.idle, s)
	entry.idleBytes += sz
	newTotal := sharedPlanBaseEntryBytes + int64(len(entry.key.sql)) + entry.idleBytes
	needResize := newTotal > entry.accountedBytes
	if needResize {
		entry.accountedBytes = newTotal
	}
	entry.mu.Unlock()

	if needResize {
		c.cache.UpdateSize(hash, eq, newTotal)
	}
	return true
}
