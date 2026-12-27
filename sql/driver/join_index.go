package driver

import (
	"fmt"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// driverJoinIndexSource is a connection-owned, zero-alloc IndexedJoinSource and
// JoinTableSourceProvider bound to one coherent pinned durable catalog or
// transaction cut for the duration of a single SQL join execution.
type driverJoinIndexSource struct {
	catalog *durable.DatabaseSnapshot
	tx      *tx
	probers []*driverDurableJoinProber
	count   int
}

var (
	_ query.IndexedJoinSource       = (*driverJoinIndexSource)(nil)
	_ query.JoinTableSourceProvider = (*driverJoinIndexSource)(nil)
)

func (c *conn) ensureJoinIndexSource() *driverJoinIndexSource {
	if c.joinIndexSource == nil {
		c.joinIndexSource = new(driverJoinIndexSource)
	}
	return c.joinIndexSource
}

// prepareJoinIndexSourceMetaLocked records immutable per-table primary-key and
// size metadata while c.db.mu is already held for reading, before capturing the
// coherent durable snapshot cut. Warm reuse performs zero heap allocations.
func (c *conn) prepareJoinIndexSourceMetaLocked(dependencies []physicalDependency) {
	src := c.ensureJoinIndexSource()
	src.catalog = nil
	src.tx = nil
	need := len(dependencies)
	for len(src.probers) < need {
		p := new(driverDurableJoinProber)
		p.visitDocFn = p.visitDoc
		p.visitTxDocFn = p.visitTxDoc
		p.visitProjBatchFn = p.visitProjBatch
		p.visitProjRawFn = p.visitProjRaw
		src.probers = append(src.probers, p)
	}
	src.count = 0
	for i := range dependencies {
		name := dependencies[i].name
		t, ok := c.db.tables[name]
		if !ok || t == nil || t.meta == nil {
			continue
		}
		p := src.probers[src.count]
		p.resetBinding()
		p.name = name
		p.columnar = t.isColumnar()
		p.primaryCount = copyTablePrimaryKeyPointers(t.meta, &p.primaryCols)
		if limits, err := tableMutationLimits(t); err == nil {
			p.maxKeyBytes = limits.MaxKeyBytes
		}
		var rows uint64
		if t.collection != nil {
			rows = t.collection.Len()
		}
		p.estBytes = estimateTableMaterializedBytes(t, rows)
		src.count++
	}
}

// bindDurableJoinIndexSource attaches the pinned durable catalog snapshots to
// the pre-registered table probers. Every probe reads exclusively from catalog.
func (c *conn) bindDurableJoinIndexSource(catalog *durable.DatabaseSnapshot) *driverJoinIndexSource {
	src := c.ensureJoinIndexSource()
	src.catalog = catalog
	src.tx = nil
	for i := 0; i < src.count; i++ {
		p := src.probers[i]
		snap, ok := catalog.Table(p.name)
		if !ok {
			p.snapshot = nil
			p.indexSession.Reset(nil)
			p.indexes = p.indexes[:0]
			continue
		}
		p.snapshot = snap
		p.indexSession.Reset(snap)
		if snap != nil {
			p.indexes = snap.AppendIndexes(p.indexes[:0])
		} else {
			p.indexes = p.indexes[:0]
		}
	}
	return src
}

// bindTransactionJoinIndexSource binds the probers directly to transaction's
// coherent pinned snapshots and staged write overlays (preserving exact MVCC
// isolation and read-your-writes without full-table heap materialization).
func (c *conn) bindTransactionJoinIndexSource(
	transaction *tx,
	dependencies []physicalDependency,
) *driverJoinIndexSource {
	src := c.ensureJoinIndexSource()
	src.catalog = nil
	src.tx = transaction
	need := len(dependencies)
	for len(src.probers) < need {
		p := new(driverDurableJoinProber)
		p.visitDocFn = p.visitDoc
		p.visitTxDocFn = p.visitTxDoc
		p.visitProjBatchFn = p.visitProjBatch
		p.visitProjRawFn = p.visitProjRaw
		src.probers = append(src.probers, p)
	}
	src.count = 0
	for i := range dependencies {
		name := dependencies[i].name
		state, ok := transaction.tables[name]
		if !ok || state == nil || state.incarnation == nil || state.incarnation.meta == nil {
			continue
		}
		p := src.probers[src.count]
		p.resetBinding()
		p.name = name
		p.columnar = state.incarnation.isColumnar()
		p.txState = state
		p.snapshot = state.snapshot
		p.maxKeyBytes = state.limits.MaxKeyBytes
		p.primaryCount = copyTablePrimaryKeyPointers(state.incarnation.meta, &p.primaryCols)
		var rows uint64
		if state.snapshot != nil && !state.truncated {
			rows = state.snapshot.Len()
		}
		p.estBytes = estimateTableMaterializedBytes(state.incarnation, rows)
		if !state.truncated && state.snapshot != nil {
			p.indexSession.Reset(state.snapshot)
			p.indexes = state.snapshot.AppendIndexes(p.indexes[:0])
		}
		src.count++
	}
	return src
}

func (c *conn) unbindJoinIndexSource() {
	if c == nil || c.joinIndexSource == nil {
		return
	}
	src := c.joinIndexSource
	src.catalog = nil
	src.tx = nil
	for i := 0; i < src.count; i++ {
		src.probers[i].resetBinding()
	}
	src.count = 0
}

func (c *conn) releaseJoinIndexSource() {
	if c == nil || c.joinIndexSource == nil {
		return
	}
	src := c.joinIndexSource
	for i := range src.probers {
		src.probers[i].release()
	}
	src.probers = nil
	src.count = 0
	src.catalog = nil
	src.tx = nil
	c.joinIndexSource = nil
}

func (s *driverJoinIndexSource) JoinProber(tableName string) (query.JoinKeyProber, bool) {
	for i := 0; i < s.count; i++ {
		if s.probers[i].name == tableName {
			if s.probers[i].columnar {
				return nil, false
			}
			return s.probers[i], true
		}
	}
	return nil, false
}

func (s *driverJoinIndexSource) TableSource(tableName string) (query.Source, error) {
	if s.tx != nil {
		return s.tx.querySource(tableName)
	}
	if s.catalog != nil {
		return query.FromFileDatabase(*s.catalog, tableName), nil
	}
	return query.Source{}, fmt.Errorf("%w: %q is absent from the join source", ErrTableNotFound, tableName)
}

type driverDurableJoinProber struct {
	name             string
	primaryCols      [store.MaxIndexColumns]string
	primaryCount     uint8
	maxKeyBytes      int
	estBytes         int64
	columnar         bool
	snapshot         *durable.Snapshot
	txState          *txTable
	indexSession     durable.IndexSession
	indexes          []store.IndexInfo
	masks            []store.Mask
	keyBuf           []byte
	needleText       []byte
	entries          [store.MaxIndexColumns]vibejson.IndexEntry
	needles          [store.MaxIndexColumns]vibejson.Index
	scanScratch      []byte
	curDst           *query.JoinProbeResult
	visitDocFn       func(key, value []byte) error
	visitTxDocFn     func(key, value []byte) error
	batchProbe       durable.BatchProbeScratch
	batchSession     durable.BatchProbeSession
	batchActive      bool
	projVals         [query.MaxProjectedJoinFields]durable.PointFieldValue
	manyKeys         []byte
	manyEnds         []int
	manyVals         []durable.PointFieldValue
	manyText         []byte
	prefixBitset     durable.ExactPrefixBitsetScratch
	curRecv          query.IndexMaskBatchReceiver
	visitProjBatchFn func(sc *storeio.MaskProjectScratch) error
	visitProjRawFn   func(key, value []byte) error
	vrtBuf           []byte
}

func (p *driverDurableJoinProber) visitProjBatch(sc *storeio.MaskProjectScratch) error {
	return p.curRecv.OnIndexProjectedBatch(sc)
}

func (p *driverDurableJoinProber) visitProjRaw(_, value []byte) error {
	if p.snapshot != nil && durable.IsTypedTuple(value) {
		if vrt := p.snapshot.TypedTupleSchema(); vrt != nil {
			var err error
			p.vrtBuf, err = durable.AppendVRT1AsCanonicalJSON(p.vrtBuf[:0], vrt, value)
			if err != nil {
				return err
			}
			value = p.vrtBuf
		}
	}
	return p.curRecv.OnIndexProjectedRaw(value)
}

func (p *driverDurableJoinProber) resetBinding() {
	p.EndPrimaryBatch()
	p.name = ""
	p.primaryCount = 0
	p.maxKeyBytes = 0
	p.estBytes = 0
	p.columnar = false
	p.snapshot = nil
	p.txState = nil
	p.indexSession.Reset(nil)
	p.indexes = p.indexes[:0]
	p.curDst = nil
	p.curRecv = nil
}

func (p *driverDurableJoinProber) release() {
	p.resetBinding()
	p.indexSession.Release()
	p.indexes = nil
	p.masks = nil
	p.keyBuf = nil
	p.needleText = nil
	p.scanScratch = nil
}

func (p *driverDurableJoinProber) visitDoc(_, value []byte) error {
	if p.snapshot != nil && durable.IsTypedTuple(value) {
		if vrt := p.snapshot.TypedTupleSchema(); vrt != nil {
			var err error
			p.vrtBuf, err = durable.AppendVRT1AsCanonicalJSON(p.vrtBuf[:0], vrt, value)
			if err != nil {
				return err
			}
			value = p.vrtBuf
		}
	}
	p.curDst.AppendDocument(value)
	return nil
}

func (p *driverDurableJoinProber) visitTxDoc(key, value []byte) error {
	if shadowed := p.txState.writes.has(byteview.String(key)); shadowed {
		return nil
	}
	if !p.txState.Keep(key) {
		return nil
	}
	if p.txState.snapshot != nil && durable.IsTypedTuple(value) {
		if vrt := p.txState.snapshot.TypedTupleSchema(); vrt != nil {
			var err error
			p.vrtBuf, err = durable.AppendVRT1AsCanonicalJSON(p.vrtBuf[:0], vrt, value)
			if err != nil {
				return err
			}
			value = p.vrtBuf
		}
	}
	p.curDst.AppendDocument(value)
	return nil
}

func (p *driverDurableJoinProber) TableName() string { return p.name }

func (p *driverDurableJoinProber) RowCount() uint64 {
	if p.txState != nil {
		if p.txState.truncated {
			var live uint64
			for wi := range p.txState.writes.count() {
				if _, m := p.txState.writes.at(wi); !m.remove {
					live++
				}
			}
			return live
		}
		var base uint64
		if p.txState.snapshot != nil {
			base = p.txState.snapshot.Len()
		}
		if delta := p.txState.LenDelta(); delta >= 0 {
			return base + uint64(delta)
		} else if uint64(-delta) >= base {
			return 0
		} else {
			return base - uint64(-delta)
		}
	}
	if p.snapshot == nil {
		return 0
	}
	return p.snapshot.Len()
}

func (p *driverDurableJoinProber) EstimatedBytes() int64 { return p.estBytes }

func (p *driverDurableJoinProber) ExactPrimaryKeyMatch() bool { return true }

func (p *driverDurableJoinProber) BeginPrimaryBatch() {
	if p.txState != nil || p.snapshot == nil || p.columnar || p.primaryCount == 0 {
		p.batchActive = false
		return
	}
	p.batchSession = p.snapshot.BeginBatchProbe(&p.batchProbe)
	p.batchActive = true
}

func (p *driverDurableJoinProber) EndPrimaryBatch() {
	if p.batchActive {
		p.batchSession.End()
		p.batchActive = false
	}
}

func (p *driverDurableJoinProber) ProbePrimaryBatchInto(
	keys []query.JoinKeyValue,
	dst *query.JoinProbeResult,
) (bool, error) {
	if !p.batchActive || p.txState != nil || p.columnar || p.primaryCount == 0 || len(keys) != int(p.primaryCount) {
		return p.ProbePrimaryInto(keys, dst)
	}
	maxBytes := p.maxKeyBytes
	if maxBytes <= 0 {
		maxBytes = int(^uint(0) >> 1)
	}
	p.keyBuf = p.keyBuf[:0]
	for i := range keys {
		var ok bool
		p.keyBuf, ok = appendJoinKeyOrdered(p.keyBuf, keys[i], maxBytes-len(p.keyBuf))
		if !ok {
			return false, nil
		}
	}
	start := len(dst.Data)
	data, found, err := p.batchSession.ProbeDocument(p.keyBuf, dst.Data)
	if err != nil || !found {
		dst.Data = data[:start]
		return false, err
	}
	dst.Data = data
	dst.Ends = append(dst.Ends, len(dst.Data))
	return true, nil
}

func (p *driverDurableJoinProber) ProbePrimaryProjectedBatch(
	keys []query.JoinKeyValue,
	projKeys []string,
	dst []query.JoinProjectedValue,
) (found, projected bool, err error) {
	if !p.batchActive || p.txState != nil || p.columnar || p.primaryCount == 0 ||
		len(keys) != int(p.primaryCount) || len(projKeys) == 0 ||
		len(projKeys) > query.MaxProjectedJoinFields || len(dst) < len(projKeys) {
		return false, false, nil
	}
	maxBytes := p.maxKeyBytes
	if maxBytes <= 0 {
		maxBytes = int(^uint(0) >> 1)
	}
	p.keyBuf = p.keyBuf[:0]
	for i := range keys {
		var ok bool
		p.keyBuf, ok = appendJoinKeyOrdered(p.keyBuf, keys[i], maxBytes-len(p.keyBuf))
		if !ok {
			return false, false, nil
		}
	}
	n := len(projKeys)
	if p.snapshot != nil {
		if vrt := p.snapshot.TypedTupleSchema(); vrt != nil {
			raw, ok, rerr := p.batchSession.ProbeDocument(p.keyBuf, p.vrtBuf[:0])
			if rerr != nil {
				return false, false, rerr
			}
			p.vrtBuf = raw
			if !ok {
				return false, true, nil
			}
			if !durable.IsTypedTuple(raw) {
				return false, false, nil
			}
			for i := 0; i < n; i++ {
				colIdx := vrt.ColumnIndex(projKeys[i])
				if colIdx < 0 {
					dst[i] = query.JoinProjectedValue{Missing: true}
					continue
				}
				kind, kerr := vrt.ColumnKind(colIdx)
				if kerr != nil {
					return false, false, nil
				}
				switch kind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					v, isNull, err := durable.ReadTypedInt64(vrt, raw, colIdx)
					if err != nil {
						return false, false, nil
					}
					if isNull {
						dst[i] = query.JoinProjectedValue{Kind: query.TypeNull}
					} else {
						dst[i] = query.JoinProjectedValue{Kind: query.TypeNumber, Int64: v}
					}
				case durable.TypedColBool:
					b, isNull, err := durable.ReadTypedBool(vrt, raw, colIdx)
					if err != nil {
						return false, false, nil
					}
					if isNull {
						dst[i] = query.JoinProjectedValue{Kind: query.TypeNull}
					} else {
						dst[i] = query.JoinProjectedValue{Kind: query.TypeBool, Bool: b}
					}
				case durable.TypedColText:
					t, isNull, err := durable.ReadTypedText(vrt, raw, colIdx)
					if err != nil {
						return false, false, nil
					}
					if isNull {
						dst[i] = query.JoinProjectedValue{Kind: query.TypeNull}
					} else {
						dst[i] = query.JoinProjectedValue{Kind: query.TypeString, Text: t}
					}
				default:
					return false, false, nil
				}
			}
			return true, true, nil
		}
	}
	found, projected, err = p.batchSession.ProbeProjected(p.keyBuf, projKeys, p.projVals[:n])
	if err != nil || !projected || !found {
		return found, projected, err
	}
	return true, joinProjectedValues(dst, p.projVals[:n]), nil
}

// joinProjectedValues reports false when a value is not a scalar.
func joinProjectedValues(dst []query.JoinProjectedValue, values []durable.PointFieldValue) bool {
	for i := range values {
		v := &values[i]
		switch v.Kind {
		case durable.PointFieldMissing:
			dst[i] = query.JoinProjectedValue{Missing: true}
		case durable.PointFieldNull:
			dst[i] = query.JoinProjectedValue{Kind: query.TypeNull}
		case durable.PointFieldBool:
			dst[i] = query.JoinProjectedValue{Kind: query.TypeBool, Bool: v.BoolVal}
		case durable.PointFieldInt64:
			dst[i] = query.JoinProjectedValue{Kind: query.TypeNumber, Int64: v.IntVal}
		case durable.PointFieldString:
			dst[i] = query.JoinProjectedValue{Kind: query.TypeString, Text: v.Text}
		default:
			return false
		}
	}
	return true
}

// ProbePrimaryProjectedMany implements [query.BatchJoinKeyProber].
func (p *driverDurableJoinProber) ProbePrimaryProjectedMany(
	keys []query.JoinKeyValue, projKeys []string,
	dst []query.JoinProjectedValue, found []bool,
) (bool, error) {
	arity, fields := int(p.primaryCount), len(projKeys)
	if !p.batchActive || p.txState != nil || p.columnar || arity == 0 ||
		fields == 0 || fields > query.MaxProjectedJoinFields {
		return false, nil
	}
	if p.snapshot.TypedTupleSchema() != nil {
		p.manyText = p.manyText[:0]
		for i := range len(keys) / arity {
			values := dst[i*fields : (i+1)*fields]
			ok, projected, err := p.ProbePrimaryProjectedBatch(keys[i*arity:(i+1)*arity], projKeys, values)
			if err != nil || !projected {
				return false, err
			}
			found[i] = ok
			for f := range values {
				if ok && len(values[f].Text) != 0 {
					from := len(p.manyText)
					p.manyText = append(p.manyText, values[f].Text...)
					values[f].Text = p.manyText[from:len(p.manyText):len(p.manyText)]
				}
			}
		}
		return true, nil
	}
	maxBytes := p.maxKeyBytes
	if maxBytes <= 0 {
		maxBytes = int(^uint(0) >> 1)
	}
	p.manyKeys, p.manyEnds = p.manyKeys[:0], p.manyEnds[:0]
	var ends [store.MaxIndexColumns]int // of the previous key's columns, from its start
	previous := 0
	for i := range len(keys) / arity {
		start := len(p.manyKeys)
		row := keys[i*arity : (i+1)*arity]
		same := 0
		if i != 0 {
			for same < arity && sameJoinKey(&row[same], &keys[(i-1)*arity+same]) {
				same++
			}
			if same != 0 {
				p.manyKeys = append(p.manyKeys, p.manyKeys[previous:previous+ends[same-1]]...)
			}
		}
		previous = start
		for c := same; c < arity; c++ {
			key := row[c]
			var ok bool
			if p.manyKeys, ok = appendJoinKeyOrdered(p.manyKeys, key, maxBytes-(len(p.manyKeys)-start)); !ok {
				return false, nil
			}
			ends[c] = len(p.manyKeys) - start
		}
		p.manyEnds = append(p.manyEnds, len(p.manyKeys))
	}
	rows := len(p.manyEnds)
	p.manyVals = slices.Grow(p.manyVals[:0], rows*fields)[:rows*fields]
	projected, err := p.batchSession.ProbeProjectedMany(p.manyKeys, p.manyEnds, projKeys, p.manyVals, found)
	if err != nil || !projected {
		return false, err
	}
	for i := range rows {
		if found[i] && !joinProjectedValues(dst[i*fields:], p.manyVals[i*fields:(i+1)*fields]) {
			return false, nil
		}
	}
	return true, nil
}

func (p *driverDurableJoinProber) AppendJoinIndexes(dst []query.JoinIndexInfo) []query.JoinIndexInfo {
	if p.columnar {
		return dst
	}
	if p.primaryCount > 0 {
		dst = append(dst, query.JoinIndexInfo{
			Primary:     true,
			Unique:      true,
			Columns:     p.primaryCols,
			ColumnCount: p.primaryCount,
			Prefixable:  false,
		})
	}
	for i := range p.indexes {
		info := &p.indexes[i]
		if info.Kind != store.IndexExact || info.State != store.IndexReady || info.ColumnCount == 0 {
			continue
		}
		dst = append(dst, query.JoinIndexInfo{
			Name:        info.Name,
			Primary:     false,
			Unique:      info.Unique,
			Columns:     info.Columns,
			ColumnCount: info.ColumnCount,
			Prefixable:  true,
		})
	}
	return dst
}

func (p *driverDurableJoinProber) ProbePrimaryInto(
	keys []query.JoinKeyValue,
	dst *query.JoinProbeResult,
) (bool, error) {
	if p.columnar || p.primaryCount == 0 || len(keys) != int(p.primaryCount) {
		return false, nil
	}
	maxBytes := p.maxKeyBytes
	if maxBytes <= 0 {
		maxBytes = int(^uint(0) >> 1)
	}
	p.keyBuf = p.keyBuf[:0]
	for i := range keys {
		var ok bool
		p.keyBuf, ok = appendJoinKeyOrdered(p.keyBuf, keys[i], maxBytes-len(p.keyBuf))
		if !ok {
			return false, nil
		}
	}
	if p.txState != nil {
		if !p.txState.Keep(p.keyBuf) {
			return false, nil
		}
		if mut, shadowed := p.txState.writes.get(byteview.String(p.keyBuf)); shadowed {
			if mut.remove {
				return false, nil
			}
			dst.AppendDocument(mut.document())
			return true, nil
		}
		if p.txState.truncated || p.txState.snapshot == nil {
			return false, nil
		}
		start := len(dst.Data)
		data, found, err := p.txState.snapshot.AppendDocument(dst.Data, p.keyBuf)
		if err != nil || !found {
			dst.Data = data[:start]
			return false, err
		}
		dst.Data = data
		dst.Ends = append(dst.Ends, len(dst.Data))
		return true, nil
	}
	if p.snapshot == nil {
		return false, nil
	}
	start := len(dst.Data)
	data, found, err := p.snapshot.AppendDocument(dst.Data, p.keyBuf)
	if err != nil || !found {
		dst.Data = data[:start]
		return false, err
	}
	dst.Data = data
	dst.Ends = append(dst.Ends, len(dst.Data))
	return true, nil
}

func (p *driverDurableJoinProber) buildNeedles(keys []query.JoinKeyValue) (int, bool) {
	if len(keys) == 0 || len(keys) > store.MaxIndexColumns {
		return 0, false
	}
	p.needleText = p.needleText[:0]
	var starts, ends [store.MaxIndexColumns]int
	for i, k := range keys {
		starts[i] = len(p.needleText)
		switch k.Kind {
		case query.TypeBool:
			if k.Bool {
				p.needleText = append(p.needleText, "true"...)
			} else {
				p.needleText = append(p.needleText, "false"...)
			}
		case query.TypeNumber:
			if k.IsInt {
				p.needleText = strconv.AppendInt(p.needleText, k.Int64, 10)
			} else if len(k.Number) > 0 {
				p.needleText = append(p.needleText, k.Number...)
			} else {
				return 0, false
			}
		case query.TypeString:
			p.needleText = appendDriverJSONString(p.needleText, k.String)
		default:
			return 0, false
		}
		ends[i] = len(p.needleText)
	}
	for i := range keys {
		src := p.needleText[starts[i]:ends[i]:ends[i]]
		idx, err := vibejson.BuildIndex(src, p.entries[i:i+1:i+1])
		if err != nil {
			return 0, false
		}
		p.needles[i] = idx
	}
	return len(keys), true
}

func (p *driverDurableJoinProber) ProbeIndexInto(
	indexName string,
	keys []query.JoinKeyValue,
	dst *query.JoinProbeResult,
) error {
	if p.columnar {
		return nil
	}
	n, ok := p.buildNeedles(keys)
	if !ok {
		return nil
	}
	if p.txState != nil {
		if !p.txState.truncated && p.txState.snapshot != nil {
			if err := p.probeSnapshotIndex(p.txState.snapshot, indexName, n, dst, p.visitTxDocFn); err != nil {
				return err
			}
		}
		for wi := range p.txState.writes.count() {
			_, mut := p.txState.writes.at(wi)
			if mut.remove {
				continue
			}
			dst.AppendDocument(mut.document())
		}
		return nil
	}
	if p.snapshot == nil {
		return nil
	}
	return p.probeSnapshotIndex(p.snapshot, indexName, n, dst, p.visitDocFn)
}

func (p *driverDurableJoinProber) probeSnapshotIndex(
	snap *durable.Snapshot,
	indexName string,
	arity int,
	dst *query.JoinProbeResult,
	visit func(key, value []byte) error,
) error {
	colCount := 0
	for i := range p.indexes {
		if p.indexes[i].Name == indexName {
			colCount = int(p.indexes[i].ColumnCount)
			break
		}
	}
	if colCount == 0 {
		return fmt.Errorf("vibedb: join index %q not found on %q", indexName, p.name)
	}
	var err error
	if arity == colCount {
		p.masks, err = p.indexSession.AppendIndexCandidateMasks(p.masks[:0], indexName, p.needles[:arity]...)
		if err != nil {
			return err
		}
	} else {
		var bounded bool
		p.masks, bounded, err = snap.AppendIndexPrefixCandidateMasksUnboundedInto(p.masks[:0], &p.prefixBitset, indexName, p.needles[:arity]...)
		if err != nil {
			return err
		}
		if !bounded {
			p.curDst = dst
			p.scanScratch, err = snap.RangeRawBuffer(p.scanScratch[:0], visit)
			p.curDst = nil
			return err
		}
	}
	if len(p.masks) == 0 {
		return nil
	}
	p.curDst = dst
	p.scanScratch, err = snap.RangeMasksRawBuffer(p.masks, p.scanScratch[:0], visit)
	p.curDst = nil
	return err
}

func (p *driverDurableJoinProber) ProbeIndexProjectedInto(
	indexName string,
	keys []query.JoinKeyValue,
	projKeys []string,
	sc *storeio.MaskProjectScratch,
	recv query.IndexMaskBatchReceiver,
) error {
	if p.columnar || p.txState != nil || p.snapshot == nil || p.snapshot.TypedTupleSchema() != nil || len(projKeys) == 0 || sc == nil || recv == nil {
		// Fall back cleanly to raw document delivery (preserving tx MVCC overlays).
		var rawBuf query.JoinProbeResult
		if err := p.ProbeIndexInto(indexName, keys, &rawBuf); err != nil {
			return err
		}
		for i := 0; i < rawBuf.Count(); i++ {
			if err := recv.OnIndexProjectedRaw(rawBuf.Document(i)); err != nil {
				return err
			}
		}
		return nil
	}
	n, ok := p.buildNeedles(keys)
	if !ok {
		return nil
	}
	colCount := 0
	for i := range p.indexes {
		if p.indexes[i].Name == indexName {
			colCount = int(p.indexes[i].ColumnCount)
			break
		}
	}
	if colCount == 0 {
		return fmt.Errorf("vibedb: join index %q not found on %q", indexName, p.name)
	}
	var err error
	if n == colCount {
		p.masks, err = p.indexSession.AppendIndexCandidateMasks(p.masks[:0], indexName, p.needles[:n]...)
		if err != nil {
			return err
		}
	} else {
		var bounded bool
		p.masks, bounded, err = p.snapshot.AppendIndexPrefixCandidateMasksUnboundedInto(p.masks[:0], &p.prefixBitset, indexName, p.needles[:n]...)
		if err != nil {
			return err
		}
		if !bounded {
			p.curRecv = recv
			p.scanScratch, err = p.snapshot.RangeRawBuffer(p.scanScratch[:0], p.visitProjRawFn)
			p.curRecv = nil
			return err
		}
	}
	if len(p.masks) == 0 {
		return nil
	}
	p.curRecv = recv
	p.scanScratch, err = p.snapshot.VisitMasksProjectedBounds(
		p.masks, projKeys, nil, nil, false, false, sc, p.scanScratch[:0],
		p.visitProjBatchFn, p.visitProjRawFn,
	)
	p.curRecv = nil
	return err
}

// sameJoinKey reports whether two keys have the same encoding. It may miss
// some that do.
func sameJoinKey(a, b *query.JoinKeyValue) bool {
	if a.Kind != b.Kind {
		return false
	}
	switch a.Kind {
	case query.TypeNumber:
		return a.IsInt && b.IsInt && a.Int64 == b.Int64
	case query.TypeString:
		return a.String == b.String
	}
	return false
}

func appendJoinKeyOrdered(dst []byte, k query.JoinKeyValue, remaining int) ([]byte, bool) {
	if remaining <= 0 {
		return dst, false
	}
	switch k.Kind {
	case query.TypeBool:
		out, ok := orderedkey.AppendBool(dst, k.Bool, orderedkey.Ascending)
		return out, ok
	case query.TypeString:
		// Each byte expands to at most 2 bytes plus 3 bytes of tag/terminator.
		// Pre-check exact size only when the worst-case bound could exceed remaining.
		if remaining < 3 || len(k.String) > (remaining-3)/2 {
			size, ok := orderedkey.StringEncodedSize(byteview.Bytes(k.String))
			if !ok || size > remaining {
				return dst, false
			}
		}
		return orderedkey.AppendStringString(dst, k.String, orderedkey.Ascending)
	case query.TypeNumber:
		if k.IsInt {
			if remaining >= 15 {
				return orderedkey.AppendInt64Ascending(dst, k.Int64), true
			}
			var encBuf [16]byte
			enc := orderedkey.AppendInt64Ascending(encBuf[:0], k.Int64)
			if len(enc) > remaining {
				return dst, false
			}
			return append(dst, enc...), true
		}
		num := k.Number
		size, ok := orderedkey.NumberEncodedSize(num)
		if !ok || size > remaining {
			return dst, false
		}
		return orderedkey.AppendNumber(dst, num, orderedkey.Ascending)
	default:
		return dst, false
	}
}
