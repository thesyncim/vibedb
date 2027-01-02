package pgwire

import (
	"bytes"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// fusedSelect resolves the unnamed portal against the prepared statement.
// A burst may reuse its preceding statement only for an identical name.
func (s *session) fusedSelect(body []byte, view *pgBindView, cachedName []byte, cached *prepared) ([]byte, *prepared) {
	if !parseBindZeroCopy(body, view) || view.portalLen != 0 {
		return nil, nil
	}
	name := view.stmtName(body)
	if cached != nil && bytes.Equal(name, cachedName) {
		return name, cached
	}
	stmt, ok := s.statements.getBytes(name)
	if !ok || stmt == nil || stmt.runtime == nil || len(stmt.directColOIDs) == 0 ||
		!stmt.runtime.ReturnsRows() || stmt.runtime.Kind() != sqlast.KindSelect {
		return nil, nil
	}
	return name, stmt
}

func (s *session) resolveFusedSelectStmt(
	body []byte, view *pgBindView, cachedName []byte, cachedStmt *prepared,
) (name []byte, stmt *prepared, params [2]int64, nParams int, resultFormats []int16, ok bool) {
	name, stmt = s.fusedSelect(body, view, cachedName, cachedStmt)
	if stmt == nil || stmt.directWriter == nil {
		return nil, nil, params, 0, nil, false
	}
	nParams = int(view.paramCount)
	if nParams != stmt.wireParams || nParams > 2 {
		return nil, nil, params, 0, nil, false
	}
	if !view.resultFormatsValidFor(len(stmt.cols)) {
		return nil, nil, params, 0, nil, false
	}
	args := stmt.directArgs()
	if args > len(params) {
		return nil, nil, params, 0, nil, false
	}
	var values [2]int64
	for i := range nParams {
		if i < len(stmt.paramKinds) && stmt.paramKinds[i] != sqldriver.ParamScalar {
			return nil, nil, params, 0, nil, false
		}
		if i < len(stmt.paramTypes) &&
			stmt.paramTypes[i] != sqldriver.ParamTypeUnspecified &&
			!stmt.paramTypes[i].Unlike() {
			return nil, nil, params, 0, nil, false
		}
		declaredOID := stmt.parameterOID(i)
		v, isNull, parsed := view.decodeFusedInt64Strict(body, i, declaredOID)
		if !parsed || isNull {
			return nil, nil, params, 0, nil, false
		}
		values[i] = v
	}
	for i := range args {
		params[i] = values[stmt.directParam(i)]
	}
	resultFormats, ok = view.copyResultFormats(s.fusedFlusher.resultFmts[:], body)
	if !ok || !validResultFormats(resultFormats) {
		return nil, nil, params, 0, nil, false
	}
	return name, stmt, params, args, resultFormats, true
}

func (s *session) resolveFusedParamsSelectStmt(
	body []byte, view *pgBindView, cachedName []byte, cachedStmt *prepared,
	outParams *[sqldriver.DirectWireMaxParams]sqldriver.DirectWireParam,
) (name []byte, stmt *prepared, nArgs int, resultFormats []int16, ok bool) {
	name, stmt = s.fusedSelect(body, view, cachedName, cachedStmt)
	if stmt == nil || stmt.paramsWriter == nil {
		return nil, nil, 0, nil, false
	}
	nParams := int(view.paramCount)
	if nParams == 0 || nParams != stmt.wireParams || nParams > sqldriver.DirectWireMaxParams {
		return nil, nil, 0, nil, false
	}
	if !view.resultFormatsValidFor(len(stmt.cols)) {
		return nil, nil, 0, nil, false
	}
	nArgs = stmt.directArgs()
	if nArgs <= 0 || nArgs > sqldriver.DirectWireMaxParams {
		return nil, nil, 0, nil, false
	}
	for i := range nParams {
		if i < len(stmt.paramKinds) && stmt.paramKinds[i] != sqldriver.ParamScalar {
			return nil, nil, 0, nil, false
		}
	}
	for i := range nArgs {
		pIdx := stmt.directParam(i)
		if pIdx < 0 || pIdx >= nParams {
			return nil, nil, 0, nil, false
		}
		sp := view.params[pIdx]
		declaredOID := stmt.parameterOID(pIdx)
		fmtCode := view.paramFormat(body, pIdx)
		if fmtCode != formatText && (fmtCode != formatBinary || declaredOID == 0) {
			return nil, nil, 0, nil, false
		}
		var raw []byte
		if !sp.IsNull {
			raw = body[sp.Off : sp.Off+sp.Len : sp.Off+sp.Len]
			if fmtCode == formatText && !isValidPGUTF8(raw) {
				return nil, nil, 0, nil, false
			}
		}
		outParams[i] = sqldriver.DirectWireParam{
			OID:    declaredOID,
			Format: fmtCode,
			IsNull: sp.IsNull,
			Raw:    raw,
		}
	}
	resultFormats, ok = view.copyResultFormats(s.fusedFlusher.resultFmts[:], body)
	if !ok || !validResultFormats(resultFormats) {
		return nil, nil, 0, nil, false
	}
	return name, stmt, nArgs, resultFormats, true
}

func (view *pgBindView) decodeFusedInt64Strict(body []byte, i int, declaredOID int32) (int64, bool, bool) {
	fmtCode := view.paramFormat(body, i)
	switch fmtCode {
	case formatBinary:
		if declaredOID == 0 {
			return 0, false, false
		}
	case formatText:
		switch declaredOID {
		case 0, oidUnknown, oidInt2, oidInt4, oidInt8:
		default:
			return 0, false, false
		}
	default:
		return 0, false, false
	}
	v, isNull, parsed := view.decodeInt64(body, i, declaredOID)
	if !parsed || isNull {
		return 0, isNull, false
	}
	if fmtCode == formatText {
		switch declaredOID {
		case oidInt2:
			if v != int64(int16(v)) {
				return 0, false, false
			}
		case oidInt4:
			if v != int64(int32(v)) {
				return 0, false, false
			}
		}
	}
	return v, false, true
}

func (view *pgBindView) decodeFusedInsertArg(body []byte, i int, declaredOID int32, out *sqldriver.DirectInsertArg) bool {
	if i < 0 || i >= int(view.paramCount) {
		return false
	}
	sp := view.params[i]
	if sp.IsNull {
		return false
	}
	fmtCode := view.paramFormat(body, i)
	if fmtCode != formatText && (fmtCode != formatBinary || declaredOID == 0) {
		return false
	}
	if declaredOID == oidInt2 || declaredOID == oidInt4 || declaredOID == oidInt8 {
		v, ok := decodeFusedInt64Span(body, sp, fmtCode, declaredOID)
		if !ok {
			return false
		}
		if fmtCode == formatText && ((declaredOID == oidInt2 && v != int64(int16(v))) || (declaredOID == oidInt4 && v != int64(int32(v)))) {
			return false
		}
		out.IntVal = v
		out.TextVal = nil
		out.IsText = false
		return true
	}
	if declaredOID == oidText || declaredOID == oidVarchar || declaredOID == 0 {
		raw := body[sp.Off : sp.Off+sp.Len : sp.Off+sp.Len]
		if !isValidPGUTF8(raw) {
			return false
		}
		out.IntVal = 0
		out.TextVal = raw
		out.IsText = true
		return true
	}
	return false
}
