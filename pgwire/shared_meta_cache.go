package pgwire

import (
	"encoding/binary"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/pkg/s3fifo"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const (
	defaultWireMetaCacheBytes = 32 << 20 // 32 MiB server-wide S3-FIFO budget
	wireMetaMaxSQLBytes       = 8 << 10
	shapeFreqShards           = 256
	shapeFreqSlotsPerShard    = 64
)

// shapeFreqTable is a fixed 128 KiB (256 x 64 atomic uint64) lock-free frequency
// sketch shared across all sessions on a Server so 10,000+ distinct ad-hoc
// Simple Query shapes promote cleanly on their 2nd occurrence from any connection.
type shapeFreqTable struct {
	shards [shapeFreqShards]struct {
		slots [shapeFreqSlotsPerShard]atomic.Uint64
		next  atomic.Uint32
		_     [64]byte
	}
}

func (t *shapeFreqTable) seenOrMark(h uint64) bool {
	if h == 0 {
		h = 1
	}
	shIdx := (h ^ (h >> 32)) & (shapeFreqShards - 1)
	sh := &t.shards[shIdx]
	for i := range shapeFreqSlotsPerShard {
		if sh.slots[i].Load() == h {
			return true
		}
	}
	slot := int(sh.next.Add(1)-1) & (shapeFreqSlotsPerShard - 1)
	sh.slots[slot].Store(h)
	return false
}

type wireMetaKey struct {
	db           string
	epoch        uint64
	typedResults bool
	isShape      bool
	sql          string
	oidHash      uint64
	declaredOIDs []int32
}

const (
	metaFNVOffset64 = uint64(14695981039346656037)
	metaFNVPrime64  = uint64(1099511628211)
)

func hashWireMetaPrefix(db string, epoch uint64, typedResults, isShape bool, sql string) uint64 {
	h := metaFNVOffset64
	for i := range len(db) {
		h ^= uint64(db[i])
		h *= metaFNVPrime64
	}
	h ^= epoch
	h *= metaFNVPrime64
	var flags uint64
	if typedResults {
		flags |= 1
	}
	if isShape {
		flags |= 2
	}
	h ^= flags
	h *= metaFNVPrime64
	for i := range len(sql) {
		h ^= uint64(sql[i])
		h *= metaFNVPrime64
	}
	return h
}

func hashWireMetaKey(db string, epoch uint64, typedResults, isShape bool, sql string, oids []int32) (hash, oidHash uint64) {
	oidHash = metaFNVOffset64
	oidHash ^= uint64(len(oids))
	oidHash *= metaFNVPrime64
	for _, oid := range oids {
		oidHash ^= uint64(uint32(oid))
		oidHash *= metaFNVPrime64
	}
	h := hashWireMetaPrefix(db, epoch, typedResults, isShape, sql)
	h ^= oidHash
	h *= metaFNVPrime64
	return h, oidHash
}

// hashWireMetaKeyWire matches hashWireMetaKey bit-for-bit using raw PGv3 Parse
// parameter-type bytes: [count u16][oid0 u32 BE]...[oidN-1 u32 BE].
func hashWireMetaKeyWire(db string, epoch uint64, typedResults, isShape bool, sql string, wireTypes []byte) (hash, oidHash uint64, nOIDs int, ok bool) {
	if len(wireTypes) < 2 {
		return 0, 0, 0, false
	}
	nOIDs = int(binary.BigEndian.Uint16(wireTypes[:2]))
	if len(wireTypes) != 2+4*nOIDs {
		return 0, 0, 0, false
	}
	oidHash = metaFNVOffset64
	oidHash ^= uint64(nOIDs)
	oidHash *= metaFNVPrime64
	for i := range nOIDs {
		oid := binary.BigEndian.Uint32(wireTypes[2+4*i:])
		oidHash ^= uint64(oid)
		oidHash *= metaFNVPrime64
	}
	h := hashWireMetaPrefix(db, epoch, typedResults, isShape, sql)
	h ^= oidHash
	h *= metaFNVPrime64
	return h, oidHash, nOIDs, true
}

// sharedWireMeta is immutable once published into Server.wireMeta (except for
// sync.Once-initialized pre-encoded RowDescription / ParameterDescription frames).
type sharedWireMeta struct {
	sql                 string
	lowered             string
	kind                statementKind
	pipelineSpec        directPipelineSpec
	pubEpoch            uint64
	catalogEpoch        uint64
	typedResults        bool
	isShape             bool
	paramOrder          []int
	wireParams          int
	paramOIDs           []int32
	colParamOIDs        []int32
	dmlValueParams      []bool
	paramKinds          []sqldriver.ParamKind
	paramTypes          []sqldriver.ParamType
	paramTypePositions  []int
	paramPositions      []int
	cols                []column
	directColOIDs       []int32
	directSeqParamCount int8
	tag                 string
	sharedPoint         *sqldriver.SharedPointPlan
	shapeArgKinds       []byte
	retainedBytes       int64

	textOnce     sync.Once
	rowDescText  []byte
	binOnce      sync.Once
	rowDescBin   []byte
	paramOnce    sync.Once
	paramDescBuf []byte
	statBind     atomic.Pointer[sharedStatBind]
}

type sharedStatBind struct {
	tbl   *stmtStatsTable
	entry *stmtStatsEntry
	db    string
	user  string
}

func (m *sharedWireMeta) rowDescription(formats []int16) ([]byte, error) {
	if len(formats) == 0 || allFormat(formats, formatText) {
		var err error
		m.textOnce.Do(func() {
			m.rowDescText, err = encodeRowDescriptionFrame(nil, m.cols, nil)
		})
		if err != nil {
			return nil, err
		}
		if m.rowDescText == nil {
			return encodeRowDescriptionFrame(nil, m.cols, nil)
		}
		return m.rowDescText, nil
	}
	if allFormat(formats, formatBinary) {
		var err error
		m.binOnce.Do(func() {
			m.rowDescBin, err = encodeRowDescriptionFrame(nil, m.cols, formats)
		})
		if err != nil {
			return nil, err
		}
		if m.rowDescBin == nil {
			return encodeRowDescriptionFrame(nil, m.cols, formats)
		}
		return m.rowDescBin, nil
	}
	return encodeRowDescriptionFrame(nil, m.cols, formats)
}

const estimatedSharedWireMetaBytes = 512

func (m *sharedWireMeta) estimateBytes() int64 {
	n := int64(estimatedSharedWireMetaBytes) + int64(len(m.sql)) + int64(len(m.lowered)) + int64(len(m.tag))
	n += int64(len(m.paramOrder)) * 8
	n += int64(len(m.paramOIDs)+len(m.colParamOIDs)+len(m.directColOIDs)) * 4
	n += int64(len(m.dmlValueParams)) + int64(len(m.shapeArgKinds))
	n += int64(len(m.paramKinds)+len(m.paramTypes)) * 4
	n += int64(len(m.paramTypePositions)+len(m.paramPositions)) * 8
	n += int64(len(m.cols)) * 64
	if len(m.rowDescText) > 0 {
		n += int64(len(m.rowDescText))
	}
	if len(m.rowDescBin) > 0 {
		n += int64(len(m.rowDescBin))
	}
	if n < 128 {
		n = 128
	}
	m.retainedBytes = n
	return n
}

func (m *sharedWireMeta) applyTo(p *prepared) {
	p.lowered = m.lowered
	p.kind = m.kind
	p.pipelineSpec = m.pipelineSpec
	p.catalogEpoch = m.catalogEpoch
	p.typedResults = m.typedResults
	p.paramOrder = m.paramOrder
	p.wireParams = m.wireParams
	p.paramOIDs = m.paramOIDs
	p.colParamOIDs = m.colParamOIDs
	p.dmlValueParams = m.dmlValueParams
	p.paramKinds = m.paramKinds
	p.paramTypes = m.paramTypes
	p.paramTypePositions = m.paramTypePositions
	p.paramPositions = m.paramPositions
	p.cols = m.cols
	p.directColOIDs = m.directColOIDs
	p.directSeqParamCount = m.directSeqParamCount
	p.tag = m.tag
	p.sharedPoint = m.sharedPoint
	p.sharedMeta = m
	if len(m.cols) > 0 {
		if frame, err := m.rowDescription(nil); err == nil {
			p.rowDescText = frame
		}
	}
}

func newSharedWireMeta(p *prepared, pubEpoch uint64, isShape bool, shapeArgKinds []byte) *sharedWireMeta {
	var sp *sqldriver.SharedPointPlan
	if prov, ok := p.runtime.(BackendSharedPointProvider); ok {
		sp = prov.SharedPointPlan()
	}
	m := &sharedWireMeta{
		sql:                 p.sql,
		lowered:             p.lowered,
		kind:                p.kind,
		pipelineSpec:        p.pipelineSpec,
		pubEpoch:            pubEpoch,
		catalogEpoch:        p.catalogEpoch,
		typedResults:        p.typedResults,
		isShape:             isShape,
		paramOrder:          slices.Clone(p.paramOrder),
		wireParams:          p.wireParams,
		paramOIDs:           slices.Clone(p.paramOIDs),
		colParamOIDs:        slices.Clone(p.colParamOIDs),
		dmlValueParams:      slices.Clone(p.dmlValueParams),
		paramKinds:          slices.Clone(p.paramKinds),
		paramTypes:          slices.Clone(p.paramTypes),
		paramTypePositions:  slices.Clone(p.paramTypePositions),
		paramPositions:      slices.Clone(p.paramPositions),
		cols:                slices.Clone(p.cols),
		directColOIDs:       slices.Clone(p.directColOIDs),
		directSeqParamCount: p.directSeqParamCount,
		tag:                 p.tag,
		sharedPoint:         sp,
		shapeArgKinds:       slices.Clone(shapeArgKinds),
	}
	if len(m.cols) > 0 {
		_, _ = m.rowDescription(nil)
	}
	m.estimateBytes()
	return m
}

type wireMetaCache struct {
	cache *s3fifo.Cache[wireMetaKey, *sharedWireMeta]
}

func newWireMetaCache(maxBytes int64) *wireMetaCache {
	if maxBytes <= 0 {
		maxBytes = defaultWireMetaCacheBytes
	}
	return &wireMetaCache{
		cache: s3fifo.New[wireMetaKey, *sharedWireMeta](maxBytes, nil),
	}
}

func (c *wireMetaCache) clear() {
	if c == nil {
		return
	}
	c.cache.Clear()
}

type wireMetaProbe struct {
	db           string
	epoch        uint64
	typedResults bool
	isShape      bool
	sql          string
	oidHash      uint64
	declaredOIDs []int32
	wireTypes    []byte
	nOIDs        int
}

func matchWireMetaSlice(cand wireMetaKey, q wireMetaProbe) bool {
	return cand.epoch == q.epoch &&
		cand.typedResults == q.typedResults &&
		cand.isShape == q.isShape &&
		cand.oidHash == q.oidHash &&
		cand.db == q.db &&
		cand.sql == q.sql &&
		slices.Equal(cand.declaredOIDs, q.declaredOIDs)
}

func matchWireMetaWire(cand wireMetaKey, q wireMetaProbe) bool {
	return cand.epoch == q.epoch &&
		cand.typedResults == q.typedResults &&
		cand.isShape == q.isShape &&
		cand.oidHash == q.oidHash &&
		cand.db == q.db &&
		cand.sql == q.sql &&
		len(cand.declaredOIDs) == q.nOIDs &&
		wireParamTypesEqual(cand.declaredOIDs, q.wireTypes)
}

func (c *wireMetaCache) get(db string, epoch uint64, typedResults, isShape bool, sql string, declaredOIDs []int32) *sharedWireMeta {
	if c == nil || epoch == 0 || len(sql) == 0 || len(sql) > wireMetaMaxSQLBytes {
		return nil
	}
	h, oidHash := hashWireMetaKey(db, epoch, typedResults, isShape, sql, declaredOIDs)
	q := wireMetaProbe{
		db:           db,
		epoch:        epoch,
		typedResults: typedResults,
		isShape:      isShape,
		sql:          sql,
		oidHash:      oidHash,
		declaredOIDs: declaredOIDs,
	}
	m, ok := s3fifo.GetMatch(c.cache, h, q, matchWireMetaSlice)
	if !ok {
		return nil
	}
	return m
}

func (c *wireMetaCache) getWire(db string, epoch uint64, typedResults, isShape bool, sql string, wireTypes []byte) *sharedWireMeta {
	if c == nil || epoch == 0 || len(sql) == 0 || len(sql) > wireMetaMaxSQLBytes {
		return nil
	}
	h, oidHash, nOIDs, ok := hashWireMetaKeyWire(db, epoch, typedResults, isShape, sql, wireTypes)
	if !ok {
		return nil
	}
	q := wireMetaProbe{
		db:           db,
		epoch:        epoch,
		typedResults: typedResults,
		isShape:      isShape,
		sql:          sql,
		oidHash:      oidHash,
		wireTypes:    wireTypes,
		nOIDs:        nOIDs,
	}
	m, hit := s3fifo.GetMatch(c.cache, h, q, matchWireMetaWire)
	if !hit {
		return nil
	}
	return m
}

func (c *wireMetaCache) put(db string, epoch uint64, typedResults, isShape bool, sql string, declaredOIDs []int32, m *sharedWireMeta) bool {
	if c == nil || m == nil || epoch == 0 || len(sql) == 0 || len(sql) > wireMetaMaxSQLBytes {
		return false
	}
	h, oidHash := hashWireMetaKey(db, epoch, typedResults, isShape, sql, declaredOIDs)
	key := wireMetaKey{
		db:           db,
		epoch:        epoch,
		typedResults: typedResults,
		isShape:      isShape,
		sql:          sql,
		oidHash:      oidHash,
		declaredOIDs: slices.Clone(declaredOIDs),
	}
	return c.cache.Put(h, key, m, m.retainedBytes, func(cand wireMetaKey) bool {
		return cand.epoch == epoch &&
			cand.typedResults == typedResults &&
			cand.isShape == isShape &&
			cand.oidHash == oidHash &&
			cand.db == db &&
			cand.sql == sql &&
			slices.Equal(cand.declaredOIDs, declaredOIDs)
	})
}
