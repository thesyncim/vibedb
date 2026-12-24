package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/fastconv"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

const (
	gatewayDirectOIDBool    int32 = 16
	gatewayDirectOIDName    int32 = 19
	gatewayDirectOIDInt8    int32 = 20
	gatewayDirectOIDInt2    int32 = 21
	gatewayDirectOIDInt4    int32 = 23
	gatewayDirectOIDText    int32 = 25
	gatewayDirectOIDBPChar  int32 = 1042
	gatewayDirectOIDVarchar int32 = 1043

	gatewayDirectMaxDataRowBytes = 16 << 20
	gatewayDirectFlushThreshold  = 1 << 16
)

// Compile-time check that *postgresStatement satisfies pgwire.BackendDirectPGv3Writer.
var _ pgwire.BackendDirectPGv3Writer = (*postgresStatement)(nil)

// WriteDirectPGv3 executes an eligible idle, non-locking distributed SELECT
// whose shard reply arrives as a single colwire batch and emits standard
// PostgreSQL v3 DataRow ('D') frames directly into dst, bypassing query.Cell
// materialization and cursor iteration.
//
// Returns handled=false (with dst restored to its original length and zero
// bytes flushed) whenever the statement, session state, column OIDs, formats,
// or decoded values require the standard QueryInto/cursor path — including
// float, numeric, JSON, mixed-kind, or multi-batch replies.
func (p *postgresStatement) WriteDirectPGv3(
	ctx context.Context,
	dst []byte,
	colOIDs []int32,
	formats []int16,
	args []any,
	flush func([]byte) error,
) (written []byte, rows int64, handled bool, err error) {
	if p == nil || p.session == nil || p.local || p.explain || p.txDDLLocal || len(p.virtualCatalogDeps) != 0 {
		return dst, 0, false, nil
	}
	s := p.session
	if s.state != driver.SessionIdle || s.distTx != nil || s.txDDL != nil ||
		s.backend == nil || s.backend.Executor == nil {
		return dst, 0, false, nil
	}
	if p.tree != nil && p.tree.LockMode != sqlast.RowLockNone {
		return dst, 0, false, nil
	}
	width := len(colOIDs)
	if width == 0 || width > 1664 {
		return dst, 0, false, nil
	}
	if len(formats) != 0 && len(formats) != 1 && len(formats) != width {
		return dst, 0, false, nil
	}
	if 2+4*width > gatewayDirectMaxDataRowBytes {
		return dst, 0, false, nil
	}
	for i := range width {
		switch colOIDs[i] {
		case gatewayDirectOIDBool, gatewayDirectOIDInt8, gatewayDirectOIDInt4, gatewayDirectOIDInt2,
			gatewayDirectOIDText, gatewayDirectOIDVarchar, gatewayDirectOIDName, gatewayDirectOIDBPChar:
		default:
			// Fall back cleanly on float, numeric, JSON, and any other OID so
			// standard pgwire encoders preserve exact formatting parity.
			return dst, 0, false, nil
		}
		f := gatewayDirectFormatFor(formats, i)
		if f != 0 && f != 1 {
			return dst, 0, false, nil
		}
	}
	if s.flag.Canceled() {
		return dst, 0, true, query.ErrCanceled
	}
	if err := s.checkSelectRBAC(ctx, p.rbacChecks); err != nil {
		return dst, 0, true, err
	}
	if args, err = coerceStatementArgs(ctx, args, p.columnTypes); err != nil {
		return dst, 0, true, err
	}
	ctx, err = s.beginStatement(ctx)
	if err != nil {
		return dst, 0, true, err
	}
	defer func() {
		if err != nil {
			err = s.statementError(err)
		}
		s.endStatement()
	}()

	params, paramErr := s.encodeQueryParams(args)
	if paramErr != nil {
		return dst, 0, true, paramErr
	}
	defer clear(s.params)

	profile := s.backend.Executor.profileFor(ClassBatch)
	if s.readPolicy != shardservice.ReadStrong {
		profile.ReadPolicy, profile.Staleness = s.readPolicy, s.staleness
	}
	if s.mutationReads {
		profile.ReadPolicy = profile.mutationReadPolicy()
	}
	profile.MaxConcurrency = min(profile.MaxConcurrency, 16)
	profile.WorkMemBytes, profile.TempFileLimitBytes = max(s.intermediate, -1), max(s.tempFileLimit, -1)
	profile.GlobalDeadline, profile.PerShardDeadline = statementDeadline(ctx)
	if s.rows > 0 {
		profile.MaxAggregateRows = min(profile.MaxAggregateRows, uint64(s.rows))
		profile.PerShardRows = min(profile.PerShardRows, profile.MaxAggregateRows)
	}
	if s.bytes > 0 {
		profile.MaxAggregateBytes = min(profile.MaxAggregateBytes, uint64(s.bytes))
		profile.PerShardBytes = min(profile.PerShardBytes, profile.MaxAggregateBytes)
	}

	s.rawColwire.Populated = false
	s.rawColwire.IsCWPT = false
	s.rawColwire.Buf = s.rawColwire.Buf[:0]
	s.directTarget = shardservice.DirectSQLTarget{
		Result:     &s.materialized,
		Arena:      &s.materializedArena,
		RawColwire: &s.rawColwire,
	}

	_, qErr := s.backend.Executor.queryPreparedWithProfileInto(ctx, Query{
		SQL:        p.compiled.SQL(),
		Params:     params,
		ParamTypes: p.paramTypes,
		Class:      ClassBatch,
	}, profile, p.compiled.NumParams(), &p.execution, &s.directTarget)
	if qErr != nil {
		if s.rawColwire.Populated {
			_ = s.releaseRawColwire()
		}
		if s.directTarget.Populated {
			_ = s.releaseMaterialized()
		}
		if materializedReadBound(qErr) {
			return dst, 0, false, nil
		}
		s.backend.Executor.noteSchemaRefusal(qErr)
		return dst, 0, true, postgresReadFailure(ctx, qErr)
	}

	baseLen := len(dst)
	if !s.rawColwire.Populated || s.rawColwire.IsCWPT {
		if s.rawColwire.Populated {
			_ = s.releaseRawColwire()
		}
		if s.directTarget.Populated {
			// Avoid re-executing the query when materialized storage is ready.
			out, nRows, ok, encErr := encodeMaterializedDirectPGv3(dst, &s.materialized, colOIDs, formats, flush)
			_ = s.releaseMaterialized()
			if encErr != nil {
				return out, nRows, true, encErr
			}
			if !ok {
				return dst[:baseLen], 0, false, nil
			}
			return out, nRows, true, nil
		}
		return dst[:baseLen], 0, false, nil
	}
	if s.directTarget.Populated {
		_ = s.releaseMaterialized()
	}
	raw := &s.rawColwire
	if s.rows > 0 && raw.RowCount > s.rows ||
		s.bytes > 0 && retainedResultBytes(raw.RowCount, raw.Columns, raw.WireBytes) > s.bytes {
		_ = s.releaseRawColwire()
		return dst[:baseLen], 0, false, nil
	}
	if raw.RowCount == 0 {
		_ = s.releaseRawColwire()
		return dst, 0, true, nil
	}
	s.colwireDec.MaxRows = raw.Limits.Rows
	s.colwireDec.MaxBytes = raw.Limits.Bytes
	rest, decErr := s.colwireDec.Decode(raw.Buf)
	if decErr != nil {
		_ = s.releaseRawColwire()
		return dst[:baseLen], 0, true, decErr
	}
	if len(rest) != 0 {
		// Multi-batch colwire stream: defer to QueryInto's streaming path.
		_ = s.releaseRawColwire()
		return dst[:baseLen], 0, false, nil
	}
	out, nRows, ok, encErr := encodeColwireDirectPGv3(dst, &s.colwireDec, colOIDs, formats, flush)
	_ = s.releaseRawColwire()
	if encErr != nil {
		return out, nRows, true, encErr
	}
	if !ok {
		return dst[:baseLen], 0, false, nil
	}
	return out, nRows, true, nil
}

func gatewayDirectFormatFor(formats []int16, i int) int16 {
	if len(formats) == 0 {
		return 0
	}
	if len(formats) == 1 {
		return formats[0]
	}
	return formats[i]
}

type colwireDirectKind uint8

const (
	cwDirectAllNull colwireDirectKind = iota
	cwDirectInt
	cwDirectBool
	cwDirectStr
)

func classifyColwireView(v *colwire.View, oid int32) (colwireDirectKind, bool) {
	if v == nil {
		return 0, false
	}
	if v.AllNull() {
		return cwDirectAllNull, true
	}
	if v.Kinds() != nil || v.JSON() != nil || v.Spelled().Len() != 0 {
		return 0, false
	}
	mant, _ := v.Decimals()
	if len(mant) != 0 {
		return 0, false
	}
	hasInt := len(v.Ints()) != 0
	hasBool := len(v.Bools()) != 0
	hasStr := v.Strings().Len() != 0
	switch {
	case hasInt && !hasBool && !hasStr:
		switch oid {
		case gatewayDirectOIDInt8, gatewayDirectOIDInt4, gatewayDirectOIDInt2:
			return cwDirectInt, true
		}
	case hasBool && !hasInt && !hasStr:
		if oid == gatewayDirectOIDBool {
			return cwDirectBool, true
		}
	case hasStr && !hasInt && !hasBool:
		switch oid {
		case gatewayDirectOIDText, gatewayDirectOIDVarchar, gatewayDirectOIDName, gatewayDirectOIDBPChar:
			return cwDirectStr, true
		}
	}
	return 0, false
}

// encodeColwireDirectPGv3 validates column homogeneity up front (so handled=false
// never leaves flushed partial bytes), then streams standard PG v3 DataRow ('D')
// frames straight from colwire.View typed slices with zero query.Cell boxing
// and 0 allocs/op warm.
func encodeColwireDirectPGv3(
	dst []byte,
	dec *colwire.Decoder,
	colOIDs []int32,
	formats []int16,
	flush func([]byte) error,
) ([]byte, int64, bool, error) {
	width := len(colOIDs)
	if dec.Columns() != width {
		return dst, 0, false, nil
	}
	rows := dec.Rows()
	var kindsStack [32]colwireDirectKind
	var kinds []colwireDirectKind
	if width <= len(kindsStack) {
		kinds = kindsStack[:width]
	} else {
		kinds = make([]colwireDirectKind, width)
	}
	var nullIdxStack [32]int
	var valIdxStack [32]int
	var valIdx []int
	if width <= len(valIdxStack) {
		valIdx = valIdxStack[:width]
		clear(nullIdxStack[:width])
	} else {
		valIdx = make([]int, width)
	}
	_ = nullIdxStack

	// Up-front validation guarantees zero partial flushes on fallback.
	for c := range width {
		v := dec.View(c)
		k, ok := classifyColwireView(v, colOIDs[c])
		if !ok {
			return dst, 0, false, nil
		}
		kinds[c] = k
		if k == cwDirectInt && (colOIDs[c] == gatewayDirectOIDInt2 || colOIDs[c] == gatewayDirectOIDInt4) {
			lo, hi := int64(math.MinInt32), int64(math.MaxInt32)
			if colOIDs[c] == gatewayDirectOIDInt2 {
				lo, hi = math.MinInt16, math.MaxInt16
			}
			for _, iv := range v.Ints() {
				if iv < lo || iv > hi {
					return dst, 0, false, nil
				}
			}
		}
		if k == cwDirectStr {
			strs := v.Strings()
			for i := range strs.Len() {
				// JSON string contents containing backslash escapes defer to
				// the standard encoder so unescaping matches PGv3 exactly.
				if bytes.IndexByte(strs.At(i), '\\') >= 0 {
					return dst, 0, false, nil
				}
			}
		}
	}

	baseLen := len(dst)
	for r := range rows {
		if flush != nil && len(dst) >= gatewayDirectFlushThreshold {
			if err := flush(dst); err != nil {
				return dst[:0], int64(r), true, err
			}
			dst = dst[:0]
		}
		start := len(dst)
		dst = append(dst, 'D', 0, 0, 0, 0, byte(width>>8), byte(width))
		for c := range width {
			k := kinds[c]
			if k == cwDirectAllNull {
				dst = append(dst, 0xff, 0xff, 0xff, 0xff)
				continue
			}
			v := dec.View(c)
			if nulls := v.Nulls(); nulls != nil && (nulls[r>>3]&(1<<uint(r&7))) != 0 {
				dst = append(dst, 0xff, 0xff, 0xff, 0xff)
				continue
			}
			vi := valIdx[c]
			valIdx[c] = vi + 1
			oid := colOIDs[c]
			fmtCode := gatewayDirectFormatFor(formats, c)
			switch k {
			case cwDirectInt:
				dst = appendGatewayDirectInt(dst, v.Ints()[vi], oid, fmtCode)
			case cwDirectBool:
				dst = appendGatewayDirectBool(dst, v.Bools()[vi] != 0, fmtCode)
			case cwDirectStr:
				raw := v.Strings().At(vi)
				dst = binary.BigEndian.AppendUint32(dst, uint32(len(raw)))
				dst = append(dst, raw...)
			}
		}
		rowLen := len(dst) - start - 1
		if rowLen > gatewayDirectMaxDataRowBytes {
			return dst[:baseLen], 0, false, nil
		}
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(rowLen))
	}
	return dst, int64(rows), true, nil
}

// encodeMaterializedDirectPGv3 encodes an already-materialized query.Result
// directly into PG v3 DataRow frames without cursor creation or double execution.
func encodeMaterializedDirectPGv3(
	dst []byte,
	res *query.Result,
	colOIDs []int32,
	formats []int16,
	flush func([]byte) error,
) ([]byte, int64, bool, error) {
	if res == nil || len(res.Columns) != len(colOIDs) {
		return dst, 0, false, nil
	}
	width := len(colOIDs)
	rows := res.RowCount
	// Pre-validate every cell so fallback never emits partial frames.
	for r := range rows {
		for c := range width {
			cell := res.Columns[c].Cells[r]
			if cell.Kind() == query.TypeNull {
				continue
			}
			switch colOIDs[c] {
			case gatewayDirectOIDBool:
				if cell.Kind() != query.TypeBool {
					return dst, 0, false, nil
				}
			case gatewayDirectOIDInt8, gatewayDirectOIDInt4, gatewayDirectOIDInt2:
				iv, ok := cell.Int64()
				if !ok {
					return dst, 0, false, nil
				}
				if colOIDs[c] == gatewayDirectOIDInt4 && (iv < math.MinInt32 || iv > math.MaxInt32) {
					return dst, 0, false, nil
				}
				if colOIDs[c] == gatewayDirectOIDInt2 && (iv < math.MinInt16 || iv > math.MaxInt16) {
					return dst, 0, false, nil
				}
			case gatewayDirectOIDText, gatewayDirectOIDVarchar, gatewayDirectOIDName, gatewayDirectOIDBPChar:
				if cell.Kind() != query.TypeString {
					return dst, 0, false, nil
				}
			default:
				return dst, 0, false, nil
			}
		}
	}
	baseLen := len(dst)
	for r := range rows {
		if flush != nil && len(dst) >= gatewayDirectFlushThreshold {
			if err := flush(dst); err != nil {
				return dst[:0], int64(r), true, err
			}
			dst = dst[:0]
		}
		start := len(dst)
		dst = append(dst, 'D', 0, 0, 0, 0, byte(width>>8), byte(width))
		for c := range width {
			cell := res.Columns[c].Cells[r]
			if cell.Kind() == query.TypeNull {
				dst = append(dst, 0xff, 0xff, 0xff, 0xff)
				continue
			}
			oid := colOIDs[c]
			fmtCode := gatewayDirectFormatFor(formats, c)
			switch oid {
			case gatewayDirectOIDBool:
				bv, _ := cell.Bool()
				dst = appendGatewayDirectBool(dst, bv, fmtCode)
			case gatewayDirectOIDInt8, gatewayDirectOIDInt4, gatewayDirectOIDInt2:
				iv, _ := cell.Int64()
				dst = appendGatewayDirectInt(dst, iv, oid, fmtCode)
			default:
				txt, _ := cell.Text()
				dst = binary.BigEndian.AppendUint32(dst, uint32(len(txt)))
				dst = append(dst, txt...)
			}
		}
		rowLen := len(dst) - start - 1
		if rowLen > gatewayDirectMaxDataRowBytes {
			return dst[:baseLen], 0, false, nil
		}
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(rowLen))
	}
	return dst, int64(rows), true, nil
}

func appendGatewayDirectInt(dst []byte, v int64, oid int32, format int16) []byte {
	if format == 1 {
		switch oid {
		case gatewayDirectOIDInt2:
			return binary.BigEndian.AppendUint16(append(dst, 0, 0, 0, 2), uint16(int16(v)))
		case gatewayDirectOIDInt4:
			return binary.BigEndian.AppendUint32(append(dst, 0, 0, 0, 4), uint32(int32(v)))
		default:
			return binary.BigEndian.AppendUint64(append(dst, 0, 0, 0, 8), uint64(v))
		}
	}
	at := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	dst = fastconv.AppendInt64(dst, v)
	binary.BigEndian.PutUint32(dst[at:at+4], uint32(len(dst)-at-4))
	return dst
}

func appendGatewayDirectBool(dst []byte, v bool, format int16) []byte {
	b := byte(0)
	if v {
		b = 1
	}
	if format == 0 {
		b = "ft"[b]
	}
	return append(dst, 0, 0, 0, 1, b)
}
