package query

import (
	"fmt"
	"strconv"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

// --- Built-in zero-alloc snapshot adapter for direct query callers ----------

var rootJSONPointer = func() vibejson.CompiledPointer {
	p, err := vibejson.CompilePointer("")
	if err != nil {
		panic(err)
	}
	return p
}()

type snapshotJoinIndexAdapter struct {
	src     Source
	probers []*snapshotJoinProber
	count   int
}

func (a *snapshotJoinIndexAdapter) bind(src Source) {
	a.src = src
	for i := 0; i < a.count; i++ {
		a.probers[i].unbind()
	}
	a.count = 0
}

func (a *snapshotJoinIndexAdapter) unbind() {
	a.src = Source{}
	for i := 0; i < a.count; i++ {
		a.probers[i].unbind()
	}
	a.count = 0
}

func (a *snapshotJoinIndexAdapter) release() {
	for i := range a.probers {
		a.probers[i].release()
	}
	a.probers = nil
	a.count = 0
	a.src = Source{}
}

func (a *snapshotJoinIndexAdapter) JoinProber(tableName string) (JoinKeyProber, bool) {
	for i := 0; i < a.count; i++ {
		if a.probers[i].name == tableName {
			return a.probers[i], true
		}
	}
	switch a.src.kind {
	case sourceDatabase:
		snap, ok := a.src.catalog.Table(tableName)
		if !ok {
			return nil, false
		}
		p := a.allocProber()
		p.bindHeap(tableName, snap)
		return p, true
	case sourceFileDatabase:
		snap, ok := a.src.files.Table(tableName)
		if !ok {
			return nil, false
		}
		p := a.allocProber()
		p.bindFile(tableName, snap)
		return p, true
	default:
		return nil, false
	}
}

func (a *snapshotJoinIndexAdapter) allocProber() *snapshotJoinProber {
	if a.count < len(a.probers) {
		p := a.probers[a.count]
		a.count++
		return p
	}
	p := new(snapshotJoinProber)
	p.visitDocFn = p.visitDoc
	a.probers = append(a.probers, p)
	a.count++
	return p
}

type snapshotJoinProber struct {
	name         string
	isFile       bool
	heap         store.Snapshot
	file         *durable.Snapshot
	indexSession durable.IndexSession
	indexes      []store.IndexInfo
	masks        []store.Mask
	rows         []store.Location
	raws         []vibejson.RawValue
	needleText   []byte
	entries      [store.MaxIndexColumns]vibejson.IndexEntry
	needles      [store.MaxIndexColumns]vibejson.Index
	scanScratch  []byte
	vrtJSONBuf   []byte
	curDst       *JoinProbeResult
	visitDocFn   func(key, value []byte) error
}

func (p *snapshotJoinProber) visitDoc(_, value []byte) error {
	if vrtSchema := p.file.TypedTupleSchema(); vrtSchema != nil && durable.IsTypedTuple(value) {
		var err error
		p.vrtJSONBuf, err = durable.AppendVRT1AsCanonicalJSON(p.vrtJSONBuf[:0], vrtSchema, value)
		if err != nil {
			return err
		}
		value = p.vrtJSONBuf
	}
	p.curDst.AppendDocument(value)
	return nil
}

func (p *snapshotJoinProber) bindHeap(name string, snap store.Snapshot) {
	p.name = name
	p.isFile = false
	p.heap = snap
	p.file = nil
	p.indexSession.Reset(nil)
	p.indexes = snap.AppendIndexes(p.indexes[:0])
}

func (p *snapshotJoinProber) bindFile(name string, snap *durable.Snapshot) {
	p.name = name
	p.isFile = true
	p.heap = store.Snapshot{}
	p.file = snap
	p.indexSession.Reset(snap)
	if snap != nil {
		p.indexes = snap.AppendIndexes(p.indexes[:0])
	} else {
		p.indexes = p.indexes[:0]
	}
}

func (p *snapshotJoinProber) unbind() {
	p.name = ""
	p.heap = store.Snapshot{}
	p.file = nil
	p.indexSession.Reset(nil)
	p.curDst = nil
	p.indexes = p.indexes[:0]
}

func (p *snapshotJoinProber) release() {
	p.unbind()
	p.indexSession.Release()
	p.indexes = nil
	p.masks = nil
	p.rows = nil
	p.raws = nil
	p.needleText = nil
	p.scanScratch = nil
}

func (p *snapshotJoinProber) TableName() string { return p.name }

func (p *snapshotJoinProber) RowCount() uint64 {
	if p.isFile {
		if p.file == nil {
			return 0
		}
		return p.file.Len()
	}
	return uint64(p.heap.Len())
}

func (p *snapshotJoinProber) EstimatedBytes() int64 {
	// Conservative per-row estimate for raw query snapshots.
	return int64(p.RowCount()) * 256
}

func (p *snapshotJoinProber) AppendJoinIndexes(dst []JoinIndexInfo) []JoinIndexInfo {
	for i := range p.indexes {
		info := &p.indexes[i]
		if info.Kind != store.IndexExact || info.State != store.IndexReady || info.ColumnCount == 0 {
			continue
		}
		dst = append(dst, JoinIndexInfo{
			Name:        info.Name,
			Primary:     false,
			Unique:      info.Unique,
			Columns:     info.Columns,
			ColumnCount: info.ColumnCount,
			Prefixable:  p.isFile,
		})
	}
	return dst
}

func (p *snapshotJoinProber) ProbePrimaryInto(_ []JoinKeyValue, _ *JoinProbeResult) (bool, error) {
	return false, nil
}

func (p *snapshotJoinProber) buildNeedles(keys []JoinKeyValue) (int, bool) {
	if len(keys) == 0 || len(keys) > store.MaxIndexColumns {
		return 0, false
	}
	p.needleText = p.needleText[:0]
	var starts, ends [store.MaxIndexColumns]int
	for i, k := range keys {
		starts[i] = len(p.needleText)
		switch k.Kind {
		case TypeBool:
			if k.Bool {
				p.needleText = append(p.needleText, "true"...)
			} else {
				p.needleText = append(p.needleText, "false"...)
			}
		case TypeNumber:
			if k.IsInt {
				p.needleText = strconv.AppendInt(p.needleText, k.Int64, 10)
			} else if len(k.Number) > 0 {
				p.needleText = append(p.needleText, k.Number...)
			} else {
				return 0, false
			}
		case TypeString:
			p.needleText = appendJSONString(p.needleText, k.String)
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

func (p *snapshotJoinProber) ProbeIndexInto(
	indexName string,
	keys []JoinKeyValue,
	dst *JoinProbeResult,
) error {
	n, ok := p.buildNeedles(keys)
	if !ok {
		return nil
	}
	if !p.isFile {
		var err error
		p.rows, err = p.heap.AppendIndexRows(p.rows[:0], indexName, p.needles[:n]...)
		if err != nil {
			return err
		}
		if len(p.rows) == 0 {
			return nil
		}
		p.raws, err = p.heap.AppendPointerRows(p.raws[:0], p.rows, rootJSONPointer)
		if err != nil {
			return err
		}
		for i := range p.raws {
			dst.AppendDocument(p.raws[i].Bytes())
		}
		return nil
	}
	if p.file == nil {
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
		return fmt.Errorf("query: join index %q not found on %q", indexName, p.name)
	}
	var err error
	if n == colCount {
		p.masks, err = p.indexSession.AppendIndexCandidateMasks(p.masks[:0], indexName, p.needles[:n]...)
		if err != nil {
			return err
		}
	} else {
		var bounded bool
		p.masks, bounded, err = p.indexSession.AppendIndexPrefixCandidateMasks(p.masks[:0], indexName, p.needles[:n]...)
		if err != nil {
			return err
		}
		if !bounded {
			p.curDst = dst
			p.scanScratch, err = p.file.RangeRawBuffer(p.scanScratch[:0], p.visitDocFn)
			p.curDst = nil
			return err
		}
	}
	if len(p.masks) == 0 {
		return nil
	}
	p.curDst = dst
	p.scanScratch, err = p.file.RangeMasksRawBuffer(p.masks, p.scanScratch[:0], p.visitDocFn)
	p.curDst = nil
	return err
}
