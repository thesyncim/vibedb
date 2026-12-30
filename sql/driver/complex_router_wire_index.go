package driver

import (
	sqldriver "database/sql/driver"
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibetin/pgfts"
)

const sqlFieldBool = 1 << 4 // matches store.SchemaBool bit without importing extra helpers

type complexByteSpan struct {
	off uint32
	len uint32
}

type complexInternedStr struct {
	s string
	v sqldriver.Value
}

type complexSpanKVDecoder struct {
	arena     []byte
	spans     []complexKVSpan
	tmp       []byte
	allowNull bool
}

func (d *complexSpanKVDecoder) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	if err := c.BeginObject("flat"); err != nil {
		return c, err
	}
	for first := true; ; first = false {
		k, ok, err := c.NextField(first)
		if err != nil {
			return c, err
		}
		if !ok {
			break
		}
		rv, rerr := c.Raw()
		if rerr != nil {
			return c, rerr
		}
		kOff := uint32(len(d.arena))
		d.arena = append(d.arena, k...)
		kLen := uint32(len(k))
		vOff := uint32(len(d.arena))
		switch rv.Kind() {
		case jsondoc.String:
			var okText bool
			var terr error
			d.tmp, okText, terr = rv.AppendText(d.tmp[:0])
			if terr != nil || !okText {
				return c, errors.New("invalid string")
			}
			d.arena = append(d.arena, d.tmp...)
		case jsondoc.Bool:
			b, _ := rv.Bool()
			if b {
				d.arena = append(d.arena, "true"...)
			} else {
				d.arena = append(d.arena, "false"...)
			}
		case jsondoc.Number:
			f, okF := rv.Float64()
			if !okF {
				return c, errors.New("invalid number")
			}
			d.arena = strconv.AppendFloat(d.arena, f, 'g', -1, 64)
		case jsondoc.Null:
			if !d.allowNull {
				return c, errors.New("null not allowed")
			}
		default:
			return c, errors.New("unsupported nested value")
		}
		d.spans = append(d.spans, complexKVSpan{
			kOff: kOff,
			kLen: kLen,
			vOff: vOff,
			vLen: uint32(len(d.arena)) - vOff,
		})
	}
	return c, nil
}

func appendComplexRawBytes(dst []byte, rv vibejson.RawValue) []byte {
	dst = dst[:0]
	switch rv.Kind() {
	case jsondoc.String:
		var ok bool
		dst, ok, _ = rv.AppendText(dst)
		if !ok {
			return dst[:0]
		}
		return dst
	case jsondoc.Number:
		if i, ok := rv.Int64(); ok {
			return strconv.AppendInt(dst, i, 10)
		}
		if f, ok := rv.Float64(); ok {
			return strconv.AppendInt(dst, int64(f), 10)
		}
		return dst[:0]
	case jsondoc.Bool:
		b, _ := rv.Bool()
		if b {
			return append(dst, "true"...)
		}
		return append(dst, "false"...)
	default:
		return dst[:0]
	}
}

func asComplexRawInt64(rv vibejson.RawValue) (int64, bool) {
	if rv.Kind() != jsondoc.Number {
		return 0, false
	}
	if i, ok := rv.Int64(); ok {
		return i, true
	}
	if f, ok := rv.Float64(); ok {
		return int64(f), true
	}
	return 0, false
}

func readComplexTSVField(c *vibejson.DecodeCursor, dst []byte) ([]byte, error) {
	rv, err := c.Raw()
	if err != nil {
		return dst, err
	}
	if rv.Kind() != jsondoc.String {
		return dst, nil
	}
	out, ok, _ := rv.AppendText(dst[:0])
	if !ok {
		return dst[:0], nil
	}
	return out, nil
}

func appendTSVSpans(tsv *pgfts.TSVector, raw []byte, arena []byte, spans []complexByteSpan) ([]byte, []complexByteSpan, uint32, uint32) {
	if len(raw) == 0 {
		return arena, spans, 0, 0
	}
	if perr := pgfts.ParseTSVectorInto(tsv, byteview.String(raw)); perr != nil || len(tsv.Entries) == 0 {
		return arena, spans, 0, 0
	}
	start := uint32(len(spans))
	for i := range tsv.Entries {
		lex := tsv.LexemeBytes(i)
		off := uint32(len(arena))
		arena = append(arena, lex...)
		spans = append(spans, complexByteSpan{off: off, len: uint32(len(lex))})
	}
	return arena, spans, start, uint32(len(tsv.Entries))
}

type complexParentRowDecoder struct {
	plan         *complexRouterPlan
	boolIdx      *bytemap.Table[int]
	scopeIntern  *bytemap.Table[string]
	tmp          []byte
	scopeBuf     []byte
	pkArena      []byte
	tsvBuf       []byte
	scope        string
	t1           int64
	t2           int64
	boolMask     uint64
	flatDec      complexSpanKVDecoder
	pkOff        uint32
	pkLen        uint32
	kvStart      uint32
	kvEnd        uint32
	deleted      bool
	ok1          bool
	ok2          bool
	hasComplexJS bool
}

func readComplexRawBytesField(c *vibejson.DecodeCursor, dst []byte) ([]byte, error) {
	rv, err := c.Raw()
	if err != nil {
		return dst, err
	}
	return appendComplexRawBytes(dst, rv), nil
}

func (d *complexParentRowDecoder) reset() {
	d.scope = ""
	d.pkOff = 0
	d.pkLen = 0
	d.deleted = false
	d.t1 = 0
	d.ok1 = false
	d.t2 = 0
	d.ok2 = false
	d.boolMask = 0
	d.kvStart = 0
	d.kvEnd = 0
	d.hasComplexJS = false
	d.tsvBuf = d.tsvBuf[:0]
}

func (d *complexParentRowDecoder) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	if err := c.BeginObject("parent"); err != nil {
		return c, err
	}
	p := d.plan
	for first := true; ; first = false {
		k, ok, err := c.NextField(first)
		if err != nil {
			return c, err
		}
		if !ok {
			break
		}
		if k == p.scopeCol {
			var rerr error
			if d.scopeBuf, rerr = readComplexRawBytesField(&c, d.scopeBuf); rerr != nil {
				return c, rerr
			}
			if s, found := d.scopeIntern.Get(d.scopeBuf); found {
				d.scope = s
			} else {
				s := string(d.scopeBuf)
				d.scopeIntern.Put(d.scopeBuf, s)
				d.scope = s
			}
			continue
		}
		if k == p.pkCol {
			var rerr error
			if d.tmp, rerr = readComplexRawBytesField(&c, d.tmp); rerr != nil {
				return c, rerr
			}
			d.pkOff = uint32(len(d.pkArena))
			d.pkLen = uint32(len(d.tmp))
			d.pkArena = append(d.pkArena, d.tmp...)
			continue
		}
		if p.delCol != "" && k == p.delCol {
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			if !rv.IsNull() {
				d.deleted = true
			}
			continue
		}
		if k == p.ts1Col {
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			d.t1, d.ok1 = asComplexRawInt64(rv)
			continue
		}
		if k == p.ts2Col {
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			d.t2, d.ok2 = asComplexRawInt64(rv)
			continue
		}
		if p.jsonCol != "" && k == p.jsonCol {
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			if rv.Kind() == jsondoc.Object {
				saveArena := len(d.flatDec.arena)
				saveSpans := len(d.flatDec.spans)
				d.flatDec.tmp = d.tmp
				d.flatDec.allowNull = true
				if uerr := vibejson.Unmarshal(rv.Src, &d.flatDec); uerr != nil {
					d.flatDec.arena = d.flatDec.arena[:saveArena]
					d.flatDec.spans = d.flatDec.spans[:saveSpans]
					d.hasComplexJS = true
				} else {
					d.kvStart = uint32(saveSpans)
					d.kvEnd = uint32(len(d.flatDec.spans))
				}
				d.tmp = d.flatDec.tmp
			}
			continue
		}
		if p.parentTSVCol != "" && k == p.parentTSVCol {
			var rerr error
			if d.tsvBuf, rerr = readComplexTSVField(&c, d.tsvBuf); rerr != nil {
				return c, rerr
			}
			continue
		}
		if bi, isBool := d.boolIdx.GetString(k); isBool {
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			if bv, bok := rv.Bool(); bok && bv {
				d.boolMask |= uint64(1) << uint(bi)
			}
			continue
		}
		if err := c.Skip(); err != nil {
			return c, err
		}
	}
	return c, nil
}

type complexAcctRowDecoder struct {
	plan    *complexRouterPlan
	tmp     []byte
	tsvBuf  []byte
	scope   string
	acctKey string
}

func (d *complexAcctRowDecoder) reset() {
	d.scope = ""
	d.acctKey = ""
	d.tsvBuf = d.tsvBuf[:0]
}

func readComplexStringField(c *vibejson.DecodeCursor, tmp []byte) (string, []byte, error) {
	rv, err := c.Raw()
	if err != nil {
		return "", tmp, err
	}
	tmp = appendComplexRawBytes(tmp, rv)
	if len(tmp) == 0 {
		return "", tmp, nil
	}
	return string(tmp), tmp, nil
}

func (d *complexAcctRowDecoder) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	if err := c.BeginObject("acct"); err != nil {
		return c, err
	}
	p := d.plan
	for first := true; ; first = false {
		k, ok, err := c.NextField(first)
		if err != nil {
			return c, err
		}
		if !ok {
			break
		}
		switch k {
		case p.scopeCol:
			var rerr error
			if d.scope, d.tmp, rerr = readComplexStringField(&c, d.tmp); rerr != nil {
				return c, rerr
			}
		case p.acctKeyCol:
			var rerr error
			if d.acctKey, d.tmp, rerr = readComplexStringField(&c, d.tmp); rerr != nil {
				return c, rerr
			}
		case p.acctTSVCol:
			var rerr error
			if d.tsvBuf, rerr = readComplexTSVField(&c, d.tsvBuf); rerr != nil {
				return c, rerr
			}
		default:
			if err := c.Skip(); err != nil {
				return c, err
			}
		}
	}
	return c, nil
}

type complexMemberRowDecoder struct {
	plan     *complexRouterPlan
	scopeBuf []byte
	pkBuf    []byte
	memBuf   []byte
	deleted  bool
}

func (d *complexMemberRowDecoder) reset() {
	d.scopeBuf = d.scopeBuf[:0]
	d.pkBuf = d.pkBuf[:0]
	d.memBuf = d.memBuf[:0]
	d.deleted = false
}

func (d *complexMemberRowDecoder) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	if err := c.BeginObject("member"); err != nil {
		return c, err
	}
	p := d.plan
	for first := true; ; first = false {
		k, ok, err := c.NextField(first)
		if err != nil {
			return c, err
		}
		if !ok {
			break
		}
		if p.memberDelCol != "" && k == p.memberDelCol {
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			if !rv.IsNull() {
				d.deleted = true
			}
			continue
		}
		switch k {
		case p.scopeCol:
			var rerr error
			if d.scopeBuf, rerr = readComplexRawBytesField(&c, d.scopeBuf); rerr != nil {
				return c, rerr
			}
		case p.pkCol:
			var rerr error
			if d.pkBuf, rerr = readComplexRawBytesField(&c, d.pkBuf); rerr != nil {
				return c, rerr
			}
		case p.memberKeyCol:
			var rerr error
			if d.memBuf, rerr = readComplexRawBytesField(&c, d.memBuf); rerr != nil {
				return c, rerr
			}
		default:
			if err := c.Skip(); err != nil {
				return c, err
			}
		}
	}
	return c, nil
}

type complexRawParent struct {
	scope     string
	sortTS    int64
	boolMask  uint64
	pkOff     uint32
	pkLen     uint32
	kvStart   uint32
	kvEnd     uint32
	tsvStart  uint32
	tsvCount  uint32
	deleted   bool
	sortValid bool
}

func appendComplexPosting(tbl *bytemap.Table[[]uint32], key []byte, rk uint32, dedupTail bool) {
	if ptr, ok := tbl.GetPtr(key); ok {
		pl := *ptr
		if !dedupTail || len(pl) == 0 || pl[len(pl)-1] != rk {
			*ptr = append(pl, rk)
		}
		return
	}
	tbl.Put(key, []uint32{rk})
}

func (plan *complexRouterPlan) collectComplexBoolCols(pMeta *tableMeta) []string {
	var boolNames []string
	if pMeta != nil && pMeta.Schema != nil {
		for _, f := range pMeta.Schema.Fields {
			if f.Types == sqlFieldBool || containsFoldASCII(f.Path, "disabled") ||
				containsFoldASCII(f.Path, "hidden") || f.Path == "/"+plan.publicBoolCol {
				name := strings.TrimPrefix(f.Path, "/")
				if !strings.Contains(name, "/") && !slices.Contains(boolNames, name) {
					boolNames = append(boolNames, name)
				}
			}
		}
	}
	for _, bn := range plan.notTrueBoolCols {
		if !slices.Contains(boolNames, bn) {
			boolNames = append(boolNames, bn)
		}
	}
	if plan.publicBoolCol != "" && !slices.Contains(boolNames, plan.publicBoolCol) {
		boolNames = append(boolNames, plan.publicBoolCol)
	}
	if len(boolNames) > 64 {
		boolNames = boolNames[:64]
	}
	return boolNames
}

func (plan *complexRouterPlan) loadComplexAcctTerms(aSnap *durable.Snapshot, tsv *pgfts.TSVector, scratch, keyBuf []byte) (*bytemap.Table[complexByteSpan], []byte, []complexByteSpan, []byte, []byte, error) {
	if aSnap == nil || plan.acctKeyCol == "" || plan.acctTSVCol == "" {
		return nil, nil, nil, scratch, keyBuf, nil
	}
	acctTerms := bytemap.NewTable[complexByteSpan](0)
	var acctTermArena []byte
	var acctTermSpans []complexByteSpan
	aDec := complexAcctRowDecoder{plan: plan}
	var err error
	scratch, err = aSnap.RangeRawBuffer(scratch[:0], func(_, val []byte) error {
		aDec.reset()
		if err := vibejson.Unmarshal(val, &aDec); err != nil {
			return err
		}
		var start, count uint32
		acctTermArena, acctTermSpans, start, count = appendTSVSpans(tsv, aDec.tsvBuf, acctTermArena, acctTermSpans)
		if count > 0 {
			keyBuf = appendComplexPairKey(keyBuf, aDec.scope, aDec.acctKey)
			acctTerms.Put(keyBuf, complexByteSpan{off: start, len: count})
		}
		return nil
	})
	return acctTerms, acctTermArena, acctTermSpans, scratch, keyBuf, err
}

func (plan *complexRouterPlan) indexComplexMembers(mSnap *durable.Snapshot, idx *complexSnapIndex, pkToRank *bytemap.Table[uint32], acctTerms *bytemap.Table[complexByteSpan], acctTermArena []byte, acctTermSpans []complexByteSpan, scratch, keyBuf []byte) error {
	var memIntern bytemap.Table[complexInternedStr]
	mDec := complexMemberRowDecoder{plan: plan}
	_, err := mSnap.RangeRawBuffer(scratch[:0], func(_, val []byte) error {
		mDec.reset()
		if err := vibejson.Unmarshal(val, &mDec); err != nil {
			return err
		}
		if mDec.deleted {
			return nil
		}
		sc, pk, mk := mDec.scopeBuf, mDec.pkBuf, mDec.memBuf
		keyBuf = appendComplexPairKey(keyBuf, byteview.String(sc), byteview.String(pk))
		rk, ok := pkToRank.Get(keyBuf)
		if !ok || idx.deleted[rk] {
			return nil
		}
		if !idx.hasMinMem[rk] || string(mk) < idx.minMember[rk] {
			interned, found := memIntern.Get(mk)
			if !found {
				s := string(mk)
				interned = complexInternedStr{s: s, v: s}
				memIntern.Put(mk, interned)
			}
			idx.minMember[rk], idx.minMemVals[rk], idx.hasMinMem[rk] = interned.s, interned.v, true
		}
		keyBuf = appendComplexPairKey(keyBuf, byteview.String(sc), byteview.String(mk))
		appendComplexPosting(idx.memberLists, keyBuf, rk, false)
		if acctTerms != nil {
			if rng, found := acctTerms.Get(keyBuf); found {
				for ti := rng.off; ti < rng.off+rng.len; ti++ {
					sp := acctTermSpans[ti]
					keyBuf = appendComplexPairKey(keyBuf, byteview.String(sc), byteview.String(acctTermArena[sp.off:sp.off+sp.len]))
					appendComplexPosting(idx.acctTSVList, keyBuf, rk, false)
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, tbl := range [2]*bytemap.Table[[]uint32]{idx.memberLists, idx.acctTSVList} {
		tbl.Iterate(func(k []byte, pl []uint32) bool {
			tbl.Put(k, sortUniqueUint32(pl))
			return true
		})
	}
	return nil
}

func (plan *complexRouterPlan) scanComplexParents(pSnap *durable.Snapshot, boolNames []string, tsv *pgfts.TSVector) ([]complexRawParent, complexParentRowDecoder, []byte, []complexByteSpan, []byte, bool, error) {
	var tsvArena []byte
	var tsvSpans []complexByteSpan
	var rows []complexRawParent
	hasComplexJS := false
	var scratch []byte
	var boolIdx bytemap.Table[int]
	boolIdx.Reserve(len(boolNames))
	for bi, bn := range boolNames {
		boolIdx.PutString(bn, bi)
	}
	var scopeIntern bytemap.Table[string]
	pDec := complexParentRowDecoder{
		plan:        plan,
		boolIdx:     &boolIdx,
		scopeIntern: &scopeIntern,
	}
	var err error
	scratch, err = pSnap.RangeRawBuffer(scratch, func(_, val []byte) error {
		pDec.reset()
		if err := vibejson.Unmarshal(val, &pDec); err != nil {
			return err
		}
		if pDec.hasComplexJS {
			hasComplexJS = true
		}
		rp := complexRawParent{
			scope:    pDec.scope,
			pkOff:    pDec.pkOff,
			pkLen:    pDec.pkLen,
			deleted:  pDec.deleted,
			kvStart:  pDec.kvStart,
			kvEnd:    pDec.kvEnd,
			boolMask: pDec.boolMask,
		}
		switch {
		case pDec.ok1 && pDec.ok2:
			rp.sortValid = true
			rp.sortTS = max(pDec.t1, pDec.t2)
		case pDec.ok1:
			rp.sortValid = true
			rp.sortTS = pDec.t1
		case pDec.ok2:
			rp.sortValid = true
			rp.sortTS = pDec.t2
		}
		tsvArena, tsvSpans, rp.tsvStart, rp.tsvCount = appendTSVSpans(tsv, pDec.tsvBuf, tsvArena, tsvSpans)
		rows = append(rows, rp)
		return nil
	})
	return rows, pDec, tsvArena, tsvSpans, scratch, hasComplexJS, err
}

func (plan *complexRouterPlan) buildSnapIndex(pMeta, mMeta, aMeta *tableMeta,
	pTok, mTok, aTok complexTableToken,
	pSnap, mSnap, aSnap *durable.Snapshot,
) (*complexSnapIndex, error) {
	_ = mMeta
	_ = aMeta
	boolNames := plan.collectComplexBoolCols(pMeta)
	var tsv pgfts.TSVector
	rows, pDec, tsvArena, tsvSpans, scratch, hasComplexJS, err := plan.scanComplexParents(pSnap, boolNames, &tsv)
	if err != nil {
		return nil, err
	}

	pkArena := string(pDec.pkArena)
	// Sort once by exact ORDER BY GREATEST(ts1, ts2) DESC NULLS LAST, pk ASC.
	slices.SortFunc(rows, func(a, b complexRawParent) int {
		if a.sortValid != b.sortValid {
			if a.sortValid {
				return -1
			}
			return 1
		}
		if a.sortValid && a.sortTS != b.sortTS {
			if a.sortTS > b.sortTS {
				return -1
			}
			return 1
		}
		return strings.Compare(pkArena[a.pkOff:a.pkOff+a.pkLen], pkArena[b.pkOff:b.pkOff+b.pkLen])
	})

	n := len(rows)
	words := (n + 63) / 64
	idx := &complexSnapIndex{
		parentTok:      pTok,
		memberTok:      mTok,
		acctTok:        aTok,
		scopeCol:       plan.scopeCol,
		pkCol:          plan.pkCol,
		ts1Col:         plan.ts1Col,
		ts2Col:         plan.ts2Col,
		delCol:         plan.delCol,
		memberKeyCol:   plan.memberKeyCol,
		memberDelCol:   plan.memberDelCol,
		acctKeyCol:     plan.acctKeyCol,
		acctTSVCol:     plan.acctTSVCol,
		parentTSVCol:   plan.parentTSVCol,
		publicBoolCol:  plan.publicBoolCol,
		jsonCol:        plan.jsonCol,
		hasComplexJS:   hasComplexJS,
		numRows:        n,
		pkArena:        pkArena,
		pks:            make([]string, n),
		pkVals:         make([]sqldriver.Value, n),
		deleted:        make([]bool, n),
		boolNames:      boolNames,
		boolWordStride: words,
		boolWords:      make([]uint64, len(boolNames)*words),
		attrOffs:       make([]uint32, n+1),
		attrArena:      pDec.flatDec.arena,
		attrKV:         make([]complexKVSpan, 0, len(pDec.flatDec.spans)),
		minMember:      make([]string, n),
		minMemVals:     make([]sqldriver.Value, n),
		hasMinMem:      make([]bool, n),
		memberLists:    bytemap.NewTable[[]uint32](0),
		publicLists:    bytemap.NewTable[[]uint32](0),
		parentTSVList:  bytemap.NewTable[[]uint32](0),
		acctTSVList:    bytemap.NewTable[[]uint32](0),
	}
	rawSpans := pDec.flatDec.spans
	pkToRank := bytemap.NewTable[uint32](n)
	var keyBuf []byte
	pubColIdx := idx.boolColIdx(plan.publicBoolCol)

	for r := range n {
		rp := &rows[r]
		rk := uint32(r)
		pk := pkArena[rp.pkOff : rp.pkOff+rp.pkLen]
		idx.pks[r] = pk
		idx.pkVals[r] = pk
		idx.deleted[r] = rp.deleted
		keyBuf = appendComplexPairKey(keyBuf, rp.scope, pk)
		pkToRank.Put(keyBuf, rk)
		for bi := range boolNames {
			if rp.boolMask&(uint64(1)<<uint(bi)) != 0 {
				idx.boolWords[bi*words+(r>>6)] |= uint64(1) << (uint(r) & 63)
			}
		}
		if pubColIdx >= 0 && !rp.deleted && rp.boolMask&(uint64(1)<<uint(pubColIdx)) != 0 {
			appendComplexPosting(idx.publicLists, byteview.Bytes(rp.scope), rk, false)
		}
		idx.attrOffs[r] = uint32(len(idx.attrKV))
		if rp.kvEnd > rp.kvStart {
			idx.attrKV = append(idx.attrKV, rawSpans[rp.kvStart:rp.kvEnd]...)
		}
		if !rp.deleted {
			for ti := rp.tsvStart; ti < rp.tsvStart+rp.tsvCount; ti++ {
				sp := tsvSpans[ti]
				keyBuf = appendComplexPairKey(keyBuf, rp.scope, byteview.String(tsvArena[sp.off:sp.off+sp.len]))
				appendComplexPosting(idx.parentTSVList, keyBuf, rk, true)
			}
		}
	}
	idx.attrOffs[n] = uint32(len(idx.attrKV))

	acctTerms, acctTermArena, acctTermSpans, scratch, keyBuf, err := plan.loadComplexAcctTerms(aSnap, &tsv, scratch, keyBuf)
	if err != nil {
		return nil, err
	}
	if err := plan.indexComplexMembers(mSnap, idx, pkToRank, acctTerms, acctTermArena, acctTermSpans, scratch, keyBuf); err != nil {
		return nil, err
	}
	return idx, nil
}

func sortUniqueUint32(s []uint32) []uint32 {
	if len(s) <= 1 {
		return s
	}
	slices.Sort(s)
	w := 1
	for i := 1; i < len(s); i++ {
		if s[i] != s[w-1] {
			s[w] = s[i]
			w++
		}
	}
	return s[:w]
}
