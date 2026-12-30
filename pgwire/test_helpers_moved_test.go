package pgwire

import (
	_ "embed"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/pgcopy"
	"github.com/thesyncim/vibekit/pgproto"
	"github.com/thesyncim/vibekit/pgstat"
)

// classify reports what kind of statement src is, from its leading keyword.
// The second result is a specific refusal or syntax-error message when one is
// available.
func classify(src string) (statementKind, string) {
	kind, reason, _ := classifyCancelable(src, nil)
	return kind, reason
}

// tryBinaryExecInline executes one complete VDB1 binOpExecInt64 read-only
// SELECT directly on the reactor goroutine into dst with zero allocations and
// zero bufio overhead.
func (s *session) tryBinaryExecInline(in, dst []byte) (out []byte, consumed int, ok bool) {
	out, consumed = s.execBinaryInlineFrames(in, dst, 1)
	return out, consumed, consumed > 0
}

func appendCopyCell(dst, cellScratch []byte, cell query.Cell, cmd *copyCommand) ([]byte, []byte) {
	return appendCopyCellTyped(dst, cellScratch, cell, copyBinText, cmd)
}

// parseFixedSelect recognizes a SELECT with no FROM whose every item is a
// literal or one of the niladic expressions above, and returns its result.
//
// The second result reports whether the statement was one of those. A false
// means "not mine", not "invalid": the caller hands it to the SQL front end,
// which is the thing that knows how to reject it accurately.
func (fn shimFunctions) parseFixedSelect(src string) (fixedResult, bool, error) {
	return fn.parseFixedSelectCancelable(src, nil)
}

// deliverLocal fans out (pid, channel, payload) to current local listeners.
func (h *notifyHub) publish(pid int32, channel, payload string) int {
	subs := h.snap.Load().lookup(channel)
	if len(subs) == 0 {
		return 0
	}
	n := notification{pid: pid, channel: channel, payload: payload}
	delivered := 0
	for _, sub := range subs {
		if sub.enqueueNotification(n) {
			delivered++
		}
	}
	return delivered
}
func swarFindAny4(src []byte, a, b, c, d byte) int {
	return pgcopy.FindAny4(src, a, b, c, d)
}

func appendPGTimestampMicrosCached(dst, raw []byte, withTZ bool, cache *pgTimestampCache) ([]byte, error) {
	out, err := pgcopy.AppendPGTimestampMicrosCached(dst, raw, withTZ, cache)
	if err != nil {
		return out, mapPGProtoError(err)
	}
	return out, nil
}

// detachBoundArgs returns an owned copy of portal-bound arguments safe to read
// concurrently after the portal is rebound by a subsequent pipelined Bind
// message. Portal-bound scalars point into portal.valueSlots and alias
// portal.argStore / portal.decodeStore via byteview.String, so a shallow
// slices.Clone(p.args) races with the next Bind on the unnamed portal.
//
// All scalar boxes and byte payloads are packed into at most two contiguous
// backing allocations (one []boundValueSlot and one []byte arena) so heap
// allocations remain O(1) regardless of parameter count while preserving the
// exact pointer-shaped scalar types expected by the SQL runtime.
func detachBoundArgs(args []any) []any {
	var out []any
	var slots []boundValueSlot
	var buf []byte
	return detachBoundArgsInto(args, &out, &slots, &buf)
}

// recognizeCatalogQuery matches one failed statement against every shape.
// It runs only after a parse failure, so its cost is one walk of a small
// table on a path that has already lost; it allocates nothing on a miss.
func recognizeCatalogQuery(text string) (*catalogShape, string, bool) {
	shape, capture, ok, _ := recognizeCatalogQueryCancelable(text, nil)
	return shape, capture, ok
}

func normalizeSQLForStats(dst []byte, raw string) (int64, []byte) {
	return pgstat.NormalizeSQL(dst, raw)
}

func hashNormalizedSQL(raw string) (int64, bool) {
	return pgstat.HashNormalizedSQL(raw)
}

// appendBlitBatch encodes nRows of already-columnar binary stripes directly
// into PostgreSQL binary DataRow messages via BlitBinaryDataRowsInto (zero
// intermediate cell boxing or staging copies).
func (e *rowEncoder) appendBlitBatch(dst []byte, cols []BlitColumn, nRows int) ([]byte, error) {
	return BlitBinaryDataRowsInto(dst, cols, nRows)
}

func buildVirtualCatalogRows(
	tableName, database, user string,
	tables []sqldriver.TableInfo,
	views []sqldriver.ViewInfo,
) ([]column, fixedRows) {
	return buildVirtualCatalogRowsWithMeta(tableName, database, user, tables, views, nil)
}

func buildVirtualCatalogRowsWithMeta(
	tableName, database, user string,
	tables []sqldriver.TableInfo,
	views []sqldriver.ViewInfo,
	meta *catalogMetadataSnapshot,
) ([]column, fixedRows) {
	cols, b := buildVirtualCatalogTableWithMeta(tableName, database, user, tables, views, meta)
	return cols, b.materialize()
}

func parseFusedInt64Param(raw []byte, format int16, declaredOID int32) (int64, bool) {
	return pgproto.ParseFusedInt64Param(raw, format, declaredOID)
}

func isNullAt(nulls []byte, row int) bool {
	return len(nulls) != 0 && (nulls[row>>3]>>(uint(row)&7))&1 != 0
}
