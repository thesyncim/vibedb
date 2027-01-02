package pgwire

import "github.com/thesyncim/vibekit/pgproto"

const pgMaxBindParamSpans = pgproto.MaxBindParamSpans

type pgParamSpan = pgproto.ParamSpan

type pgBindView = pgproto.BindView

func parseBindZeroCopy(body []byte, dst *pgBindView) bool {
	return dst != nil && pgproto.ParseBindView(body, dst)
}

func decodeFusedInt64Span(body []byte, sp pgParamSpan, format int16, declaredOID int32) (int64, bool) {
	if sp.IsNull {
		return 0, false
	}
	return pgproto.ParseFusedInt64Param(body[sp.Off:sp.Off+sp.Len], format, declaredOID)
}
