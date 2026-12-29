package pgwire

import "github.com/thesyncim/vibekit/pgproto"

const pgMaxBindParamSpans = pgproto.MaxBindParamSpans

type pgParamSpan = pgproto.ParamSpan

type pgBindView struct {
	inner pgproto.BindView

	portalOff, portalLen uint32
	stmtOff, stmtLen     uint32
	paramFmtCount        uint16
	paramFmtOff          uint32
	paramCount           uint16
	params               [pgMaxBindParamSpans]pgParamSpan
	resultFmtCount       uint16
	resultFmtOff         uint32
}

func parseBindZeroCopy(body []byte, dst *pgBindView) bool {
	if dst == nil || !pgproto.ParseBindView(body, &dst.inner) {
		return false
	}
	dst.portalOff = dst.inner.PortalOff
	dst.portalLen = dst.inner.PortalLen
	dst.stmtOff = dst.inner.StmtOff
	dst.stmtLen = dst.inner.StmtLen
	dst.paramFmtCount = dst.inner.ParamFmtCount
	dst.paramFmtOff = dst.inner.ParamFmtOff
	dst.paramCount = dst.inner.ParamCount
	dst.params = dst.inner.Params
	dst.resultFmtCount = dst.inner.ResultFmtCount
	dst.resultFmtOff = dst.inner.ResultFmtOff
	return true
}

func (v *pgBindView) portal(body []byte) []byte { return v.inner.Portal(body) }
func (v *pgBindView) stmtName(body []byte) []byte {
	return v.inner.StmtName(body)
}
func (v *pgBindView) paramFormat(body []byte, i int) int16 {
	return v.inner.ParamFormat(body, i)
}
func (v *pgBindView) resultFormatsValidFor(nCols int) bool {
	return v.inner.ResultFormatsValidFor(nCols)
}
func (v *pgBindView) copyResultFormats(dst []int16, body []byte) ([]int16, bool) {
	return v.inner.CopyResultFormats(dst, body)
}
func (v *pgBindView) decodeInt64(body []byte, i int, declaredOID int32) (int64, bool, bool) {
	return v.inner.DecodeInt64(body, i, declaredOID)
}
func parseFusedInt64Param(raw []byte, format int16, declaredOID int32) (int64, bool) {
	return pgproto.ParseFusedInt64Param(raw, format, declaredOID)
}

func decodeFusedInt64Span(body []byte, sp pgParamSpan, format int16, declaredOID int32) (int64, bool) {
	if sp.IsNull {
		return 0, false
	}
	return pgproto.ParseFusedInt64Param(body[sp.Off:sp.Off+sp.Len], format, declaredOID)
}
