package pgwire

import (
	"bytes"
	"encoding/binary"
	"math"
	"time"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

// tryInlineSharedParseBindExec handles an unnamed Parse("")+Bind("")+[Describe]+
// Execute(0)+Sync burst on an L1 parseAgain miss by resolving the immutable plan
// metadata from Server.wireMeta and executing its SharedPointPlan directly into
// dst with 0 heap allocations.
func (s *session) tryInlineSharedParseBindExec(data, dst []byte) ([]byte, int, bool) {
	if !s.fusedIdle(false, true) || len(data) < 5 || data[0] != msgParse {
		return dst, 0, false
	}
	pubEpoch := s.publishedCatalogEpoch()
	if pubEpoch == 0 {
		return dst, 0, false
	}
	exec, ok := s.sql.(BackendSharedPointExecutor)
	if !ok {
		return dst, 0, false
	}
	pSize := int(binary.BigEndian.Uint32(data[1:5]))
	if pSize < 4+1+1+2 || 1+pSize >= len(data) {
		return dst, 0, false
	}
	pBody := data[5 : 1+pSize]
	if pBody[0] != 0 {
		return dst, 0, false
	}
	qEnd := bytes.IndexByte(pBody[1:], 0)
	if qEnd < 0 {
		return dst, 0, false
	}
	queryText := byteview.String(pBody[1 : 1+qEnd])
	wireTypes := pBody[2+qEnd:]
	if len(wireTypes) < 2 || len(wireTypes) != 2+4*int(binary.BigEndian.Uint16(wireTypes)) {
		return dst, 0, false
	}
	pos := 1 + pSize
	if pos+5 > len(data) || data[pos] != msgBind {
		return dst, 0, false
	}
	bSize := int(binary.BigEndian.Uint32(data[pos+1 : pos+5]))
	if bSize < 4 || pos+1+bSize > len(data) {
		return dst, 0, false
	}
	bindBody := data[pos+5 : pos+1+bSize]
	bindEnd := pos + 1 + bSize
	tailLen, describe := fusedSelectTail(data[bindEnd:])
	if tailLen == 0 {
		return dst, 0, false
	}
	meta := s.server.wireMeta.getWire(s.database, pubEpoch, s.typedResults, false, queryText, wireTypes)
	if meta == nil || meta.sharedPoint == nil || len(meta.directColOIDs) == 0 {
		return dst, 0, false
	}
	var view pgBindView
	if !parseBindZeroCopy(bindBody, &view) || view.StmtLen != 0 || view.PortalLen != 0 {
		return dst, 0, false
	}
	nParams := int(view.ParamCount)
	if nParams != meta.wireParams || nParams > sqldriver.DirectWireMaxParams {
		return dst, 0, false
	}
	if !view.ResultFormatsValidFor(len(meta.cols)) {
		return dst, 0, false
	}
	resultFormats, ok := view.CopyResultFormats(s.fusedFlusher.resultFmts[:], bindBody)
	if !ok {
		return dst, 0, false
	}
	s.beginCancelable()
	defer s.endCancelable()
	if s.takeCancel() {
		return dst, 0, false
	}
	out := append(dst, frameParseComplete[:]...)
	out = append(out, pipelineBindComplete[:]...)
	if describe {
		desc, derr := meta.rowDescription(resultFormats)
		if derr != nil {
			_ = s.takeCancel()
			return dst, 0, false
		}
		out = append(out, desc...)
	}
	stats, execStart := s.stmtStatsStart()
	var (
		rows    int64
		handled bool
		err     error
	)
	if nParams <= 2 && (meta.directSeqParamCount == -1 || int(meta.directSeqParamCount) == nParams) {
		var ip [2]int64
		allInt := true
		for i := range nParams {
			if i < len(meta.paramKinds) && meta.paramKinds[i] != sqldriver.ParamScalar {
				allInt = false
				break
			}
			if i < len(meta.paramTypes) && meta.paramTypes[i] != sqldriver.ParamTypeUnspecified && !meta.paramTypes[i].Unlike() {
				allInt = false
				break
			}
			var declaredOID int32
			if i < len(meta.paramOIDs) {
				declaredOID = meta.paramOIDs[i]
			}
			v, isNull, parsed := decodeFusedInt64Strict(&view, bindBody, i, declaredOID)
			if !parsed || isNull {
				allInt = false
				break
			}
			if declaredOID == 0 {
				var pt sqldriver.ParamType
				if i < len(meta.paramTypes) {
					pt = meta.paramTypes[i]
				}
				var colOID int32
				if i < len(meta.colParamOIDs) {
					colOID = meta.colParamOIDs[i]
				}
				if (pt == sqldriver.ParamTypeInt2 || colOID == oidInt2) && (v < math.MinInt16 || v > math.MaxInt16) {
					_ = s.takeCancel()
					return dst, 0, false
				}
				if (pt == sqldriver.ParamTypeInt4 || colOID == oidInt4) && (v < math.MinInt32 || v > math.MaxInt32) {
					_ = s.takeCancel()
					return dst, 0, false
				}
			}
			ip[i] = v
		}
		if allInt {
			out, rows, handled, err = exec.ExecSharedPointPGv3Int64(
				s.operationContext(), meta.sharedPoint, out, meta.directColOIDs, resultFormats, ip, nParams,
			)
		}
	}
	if !handled && err == nil {
		nArgs := nParams
		if meta.paramOrder != nil {
			nArgs = len(meta.paramOrder)
			if nArgs > sqldriver.DirectWireMaxParams {
				_ = s.takeCancel()
				return dst, 0, false
			}
		}
		wireParams := &s.fusedFlusher.wireParams
		defer clear(wireParams[:nArgs])
		for a := range nArgs {
			wi := a
			if meta.paramOrder != nil {
				wi = meta.paramOrder[a] - 1
				if wi < 0 || wi >= nParams {
					_ = s.takeCancel()
					return dst, 0, false
				}
			}
			if wi < len(meta.paramKinds) && meta.paramKinds[wi] != sqldriver.ParamScalar {
				_ = s.takeCancel()
				return dst, 0, false
			}
			sp := view.Params[wi]
			var declaredOID int32
			if wi < len(meta.paramOIDs) {
				declaredOID = meta.paramOIDs[wi]
			} else if wi < len(meta.colParamOIDs) {
				declaredOID = meta.colParamOIDs[wi]
			}
			fmtCode := view.ParamFormat(bindBody, wi)
			var raw []byte
			if !sp.IsNull {
				raw = bindBody[sp.Off : sp.Off+sp.Len]
			}
			wireParams[a] = sqldriver.DirectWireParam{
				OID:    declaredOID,
				Format: fmtCode,
				IsNull: sp.IsNull,
				Raw:    raw,
			}
		}
		out, rows, handled, err = exec.ExecSharedPointPGv3Params(
			s.operationContext(), meta.sharedPoint, out, meta.directColOIDs, resultFormats, wireParams, nArgs,
		)
	}
	_ = s.takeCancel()
	if !handled || err != nil {
		return dst, 0, false
	}
	if !s.setSharedUnnamed(meta) {
		return dst, 0, false
	}
	s.replaceUnnamedPortal()
	if stats != nil {
		s.server.recordStatementStatForSharedMeta(meta, s.database, s.user, uint64(s.pid), time.Since(execStart), rows)
	}
	out = appendFusedCommandCompleteSelect(out, rows)
	return appendReadyForQuery(out, s.transactionStatus()), bindEnd + tailLen, true
}
