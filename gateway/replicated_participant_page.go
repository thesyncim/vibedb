package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Use a strict, parameterized keyset seek. OFFSET could skip unvisited rows
// when a concurrent transaction deletes a previously returned key.
func bindParticipantPage(req *shardservice.ShardRequest, table string, cols []string, after []byte, limit int) error {
	names := make([]string, len(cols))
	for i, col := range cols {
		names[i] = quoteSQLIdentifier(col)
	}
	list := strings.Join(names, ", ")
	var q strings.Builder
	q.WriteString("SELECT " + list + " FROM " + quoteSQLIdentifier(table))
	if len(after) > 0 {
		q.WriteString(" WHERE ")
		var values []shardservice.Param
		var raw []byte
		off := 0
		for i, name := range names {
			c, out, end, err := orderedkey.DecodeComponent(raw, after, off)
			if err != nil || c.Descending {
				return orderedkey.ErrMalformedKey
			}
			raw, off = out, end
			p := shardservice.Param{Bytes: raw[c.PayloadStart:c.PayloadEnd]}
			switch c.Kind {
			case orderedkey.KindString:
				p.Kind = shardservice.ParamString
			case orderedkey.KindNumber:
				p.Kind = shardservice.ParamNumber
			default:
				return orderedkey.ErrMalformedKey
			}
			values = append(values, p)
			if i != 0 {
				q.WriteString(" OR ")
			}
			q.WriteByte('(')
			for _, prev := range names[:i] {
				q.WriteString(prev + " = ? AND ")
			}
			q.WriteString(name + " > ?)")
			req.Params = append(req.Params, values...)
		}
		if off != len(after) {
			return orderedkey.ErrMalformedKey
		}
	}
	q.WriteString(" ORDER BY " + list + " LIMIT " + strconv.Itoa(limit))
	req.SQL = q.String()
	req.MaxRows = uint64(limit)
	return nil
}

type participantPageKey struct {
	key   []byte
	order []byte
}

func participantPageRow(table string, n int, rows *colwire.Rows, row int) (participantPageKey, error) {
	if rows.Columns() != n || n == 0 {
		return participantPageKey{}, ErrReplicatedTransaction
	}
	var out participantPageKey
	for c := range n {
		cell := &rows.Column(c)[row]
		pk, number, err := decodeJSONPrimaryKeyCell(cell.JSON())
		if err != nil || cell.IsNull() {
			return participantPageKey{}, ErrReplicatedTransaction
		}
		var ok bool
		if number {
			out.order, ok = orderedkey.AppendNumberString(out.order, pk, orderedkey.Ascending)
		} else {
			out.order, ok = orderedkey.AppendStringString(out.order, pk, orderedkey.Ascending)
		}
		if !ok {
			return participantPageKey{}, orderedkey.ErrMalformedKey
		}
	}
	out.key = EncodeDistributedOrderedKey(table, out.order)
	return out, nil
}

// ScanKeyPage merges a bounded strong read with local MVCC candidates, which
// can include keys already deleted on the shard. Resume from the last emitted
// tuple, including when a historical key displaces a live row from this page.
func (s *ReplicatedShardParticipantStore) ScanKeyPage(ctx context.Context, groupID uint64, prefix, after []byte, limit int) ([][]byte, []byte, error) {
	if limit <= 0 {
		return nil, nil, ErrReplicatedTransaction
	}
	limit = min(limit, s.maxScanRows)
	scan, err := s.scanParticipant(ctx, groupID, prefix, after, limit)
	if err != nil {
		return nil, nil, err
	}
	if scan.resp.Rows.Len() > limit {
		return nil, nil, ErrReplicatedTransaction
	}
	page := make([]participantPageKey, 0, min(limit, scan.resp.Rows.Len()+32))
	last := after
	for row := range scan.resp.Rows.Len() {
		k, err := participantPageRow(scan.table, len(scan.pkCols), &scan.resp.Rows, row)
		if err != nil {
			return nil, nil, err
		}
		if bytes.Compare(k.order, last) <= 0 {
			return nil, nil, ErrReplicatedTransaction
		}
		page = append(page, k)
		last = k.order
	}
	g := s.getOrCreateGroup(groupID)
	g.mu.RLock()
	defer g.mu.RUnlock()
	page, err = g.mergePageHistory(ctx, page, string(prefix), after, limit)
	if err != nil {
		return nil, nil, err
	}
	keys := make([][]byte, len(page))
	for i, k := range page {
		keys[i] = k.key
	}
	if len(page) == limit {
		return keys, page[limit-1].order, nil
	}
	return keys, nil, nil
}

// Caller holds g.mu, shared or exclusive. Keep only the lowest limit keys beyond the seek fence.
// An unseeded negative point lookup has no historical value to recover.
func (g *replicatedParticipantGroup) mergePageHistory(ctx context.Context, page []participantPageKey, prefix string, after []byte, limit int) ([]participantPageKey, error) {
	cur := g.seekHistory(prefix, after)
	for ks := cur.next(g, prefix); ks != nil; ks = cur.next(g, prefix) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key := ks.history.key
		order := ks.historyOrder()
		if len(page) == limit && byteview.String(page[limit-1].order) <= order {
			break
		}
		pos, found := slices.BinarySearchFunc(page, order, func(k participantPageKey, order string) int { return strings.Compare(byteview.String(k.order), order) })
		if found {
			continue
		}
		var slot participantPageKey
		if len(page) == limit {
			slot = page[limit-1]
			page = page[:limit-1]
		} else if len(page) < cap(page) {
			slot = page[:len(page)+1][len(page)]
		}
		slot.order = append(slot.order[:0], order...)
		slot.key = append(slot.key[:0], key...)
		page = slices.Insert(page, pos, slot)
	}
	return page, nil
}

// columnPagePayload owns the reusable scratch buffers for one stream's
// single-round-trip paged column scans.
type columnPagePayload struct {
	rows         *colwire.Rows
	colNames     []string
	colIdx       []int
	pkCols       []string
	extraCols    []string
	table        string
	sqlBase      string
	sqlSeek      string
	lastLimit    int
	sqlBaseBound string
	sqlSeekBound string
	orderBuf     []byte
	keySpans     [][2]int
	params       []shardservice.Param
	raw          []byte
	req          shardservice.ShardRequest
	docBuf       []byte
	colKeyJSON   []string // pre-quoted `"name":` prefixes matching colNames
}

func (p *columnPagePayload) prepareSQL(table string, pkCols, liveCols []string, limit int) {
	same := p.table == table && slices.Equal(p.pkCols, pkCols) && slices.Equal(p.colNames, liveCols)
	if !same {
		p.table = table
		p.pkCols = append(p.pkCols[:0], pkCols...)
		p.colNames = append(p.colNames[:0], liveCols...)
		p.extraCols = p.extraCols[:0]
		p.colIdx = slices.Grow(p.colIdx[:0], len(liveCols))[:len(liveCols)]
		p.colKeyJSON = slices.Grow(p.colKeyJSON[:0], len(liveCols))[:len(liveCols)]
		for i, name := range liveCols {
			p.colKeyJSON[i] = strconv.Quote(name) + ":"
			if idx := slices.Index(pkCols, name); idx >= 0 {
				p.colIdx[i] = idx
			} else {
				p.colIdx[i] = len(pkCols) + len(p.extraCols)
				p.extraCols = append(p.extraCols, name)
			}
		}
		var b strings.Builder
		b.WriteString("SELECT ")
		for i, col := range pkCols {
			if i != 0 {
				b.WriteString(", ")
			}
			b.WriteString(quoteSQLIdentifier(col))
		}
		for _, col := range p.extraCols {
			b.WriteString(", ")
			b.WriteString(quoteSQLIdentifier(col))
		}
		b.WriteString(" FROM ")
		b.WriteString(quoteSQLIdentifier(table))
		base := b.String()
		var order strings.Builder
		order.WriteString(" ORDER BY ")
		for i, col := range pkCols {
			if i != 0 {
				order.WriteString(", ")
			}
			order.WriteString(quoteSQLIdentifier(col))
		}
		order.WriteString(" LIMIT ")
		p.sqlBase = base + order.String()
		var where strings.Builder
		where.WriteString(base)
		where.WriteString(" WHERE ")
		for i, col := range pkCols {
			if i != 0 {
				where.WriteString(" OR ")
			}
			where.WriteByte('(')
			for _, prev := range pkCols[:i] {
				where.WriteString(quoteSQLIdentifier(prev))
				where.WriteString(" = ? AND ")
			}
			where.WriteString(quoteSQLIdentifier(col))
			where.WriteString(" > ?)")
		}
		where.WriteString(order.String())
		p.sqlSeek = where.String()
		p.lastLimit = 0
	}
	if p.lastLimit != limit {
		suffix := strconv.Itoa(limit)
		p.sqlBaseBound = p.sqlBase + suffix
		p.sqlSeekBound = p.sqlSeek + suffix
		p.lastLimit = limit
	}
}

func bindParticipantColumnPage(p *columnPagePayload, after []byte, limit int) error {
	p.req.Params = p.req.Params[:0]
	p.raw = p.raw[:0]
	if len(after) == 0 {
		p.req.SQL = p.sqlBaseBound
		p.req.MaxRows = uint64(limit)
		return nil
	}
	n := len(p.pkCols)
	p.params = p.params[:0]
	off := 0
	for range n {
		c, out, end, err := orderedkey.DecodeComponent(p.raw, after, off)
		if err != nil || c.Descending {
			return orderedkey.ErrMalformedKey
		}
		p.raw, off = out, end
		param := shardservice.Param{Bytes: p.raw[c.PayloadStart:c.PayloadEnd]}
		switch c.Kind {
		case orderedkey.KindString:
			param.Kind = shardservice.ParamString
		case orderedkey.KindNumber:
			param.Kind = shardservice.ParamNumber
		default:
			return orderedkey.ErrMalformedKey
		}
		p.params = append(p.params, param)
		p.req.Params = append(p.req.Params, p.params...)
	}
	if off != len(after) {
		return orderedkey.ErrMalformedKey
	}
	p.req.SQL = p.sqlSeekBound
	p.req.MaxRows = uint64(limit)
	return nil
}

// appendColumnRowJSON encodes one typed column row into a minimal JSON object
// containing only the requested live columns, reusing dst's backing storage.
func appendColumnRowJSON(dst []byte, p *columnPagePayload, row int) []byte {
	rows := p.rows
	dst = append(dst, '{')
	for i, keyPrefix := range p.colKeyJSON {
		if i != 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, keyPrefix...)
		cell := &rows.Column(p.colIdx[i])[row]
		dst = cell.AppendJSON(dst)
	}
	return append(dst, '}')
}

// ScanColumnPageInto reads one ordered page of primary keys and live projected
// columns in a single strong shard read round trip. Rows that hit local MVCC
// state or active intents are marked in dst.NeedsRead so only those keys fall
// back to ReadBatchInto; any historical MVCC key in the page range or a floor
// restart returns ErrColumnPageFallback.
func (s *ReplicatedShardParticipantStore) ScanColumnPageInto(
	ctx context.Context,
	groupID uint64,
	prefix, after []byte,
	columns []string,
	cut hlc.ReadCut,
	readerTxnID uint64,
	limit int,
	dst *distributedtxn.ColumnPage,
) ([]byte, error) {
	if limit <= 0 || len(columns) == 0 || dst == nil {
		return nil, distributedtxn.ErrColumnPageFallback
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return nil, err
	}
	table := strings.TrimSuffix(string(prefix), "\x00")
	if table == "" {
		return nil, fmt.Errorf("gateway: invalid table scan prefix %q", prefix)
	}
	snap := s.catalog.Current()
	if snap == nil {
		return nil, ErrNoCatalog
	}
	limit = min(limit, s.maxScanRows)
	pld, ok := dst.Payload.(*columnPagePayload)
	if !ok || pld == nil {
		pld = &columnPagePayload{}
		dst.Payload = pld
	}

	var (
		resp   *shardservice.ShardResponse
		pkCols []string
	)
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			return nil, routeErr
		}
		profile, _, _, profErr := s.resolveTableProfile(snap, table)
		if profErr != nil {
			return nil, profErr
		}
		pkCols = tablePrimaryKeyColumns(profile.PrimaryKeys)
		if len(pkCols) == 0 {
			pkCols = []string{"id"}
		}
		pld.prepareSQL(table, pkCols, columns, limit)
		pld.req.Distribution = route.Distribution
		pld.req.Shard = route.Shard
		pld.req.AllocationGeneration = distribution.ShardAllocationGeneration(route.AllocationGeneration)
		pld.req.RoutingVersion = distribution.RoutingVersion(route.Command.RoutingVersion)
		pld.req.OwnershipEpoch = distribution.OwnershipEpoch(route.Command.OwnershipEpoch)
		pld.req.ExecutionMode = shardservice.ExecutionReadOnly
		pld.req.ReadPolicy = shardservice.ReadStrong
		pld.req.MaxResultBytes = uint64(s.maxScanBytes)
		pld.req.Deadline, _ = statementDeadline(ctx)
		if err := bindParticipantColumnPage(pld, after, limit); err != nil {
			return nil, err
		}
		var queryErr error
		if s.scanHook != nil {
			s.scanHook(false)
		}
		resp, queryErr = s.executor.QuerySQL(authCtx, route, &pld.req)
		if s.scanHook != nil {
			s.scanHook(true)
		}
		if queryErr != nil {
			if next, ok := s.maybeRefresh(authCtx, snap, queryErr); ok {
				snap = next
				continue
			}
			if errors.Is(queryErr, ErrReplicatedReadIntentActive) {
				s.settleIntentConflict(ctx, groupID, queryErr)
				return nil, &distributedtxn.WriteConflictError{
					GroupID: groupID,
					Key:     bytes.Clone(prefix),
				}
			}
			return nil, queryErr
		}
		break
	}
	if resp == nil {
		return nil, ErrStaleGeneration
	}
	if resp.Kind == shardservice.ResponseError {
		return nil, shardError(resp)
	}
	rowCount := resp.Rows.Len()
	wantCols := len(pld.pkCols) + len(pld.extraCols)
	if rowCount > limit || (rowCount > 0 && resp.Rows.Columns() != wantCols) {
		return nil, ErrReplicatedTransaction
	}

	pld.rows = &resp.Rows
	pld.orderBuf = pld.orderBuf[:0]
	pld.keySpans = pld.keySpans[:0]
	dst.KeyArena = dst.KeyArena[:0]
	dst.Skip = slices.Grow(dst.Skip[:0], rowCount)[:rowCount]
	clear(dst.Skip)
	dst.NeedsRead = slices.Grow(dst.NeedsRead[:0], rowCount)[:rowCount]
	clear(dst.NeedsRead)
	dst.RowCount = rowCount

	prevOrderStart, prevOrderEnd := -1, -1
	for row := range rowCount {
		orderStart := len(pld.orderBuf)
		for c := range len(pld.pkCols) {
			cell := &resp.Rows.Column(c)[row]
			pk, number, err := decodeJSONPrimaryKeyCell(cell.JSON())
			if err != nil || cell.IsNull() {
				return nil, ErrReplicatedTransaction
			}
			var ok bool
			if number {
				pld.orderBuf, ok = orderedkey.AppendNumberString(pld.orderBuf, pk, orderedkey.Ascending)
			} else {
				pld.orderBuf, ok = orderedkey.AppendStringString(pld.orderBuf, pk, orderedkey.Ascending)
			}
			if !ok {
				return nil, orderedkey.ErrMalformedKey
			}
		}
		orderEnd := len(pld.orderBuf)
		curOrder := pld.orderBuf[orderStart:orderEnd]
		if prevOrderStart >= 0 {
			if bytes.Compare(curOrder, pld.orderBuf[prevOrderStart:prevOrderEnd]) <= 0 {
				return nil, ErrReplicatedTransaction
			}
		} else if len(after) > 0 && bytes.Compare(curOrder, after) <= 0 {
			return nil, ErrReplicatedTransaction
		}
		prevOrderStart, prevOrderEnd = orderStart, orderEnd

		keyStart := len(dst.KeyArena)
		dst.KeyArena = append(dst.KeyArena, prefix...)
		// EncodeDistributedOrderedKey places a second NUL byte between prefix and ordered tuple.
		dst.KeyArena = append(dst.KeyArena, 0)
		dst.KeyArena = append(dst.KeyArena, curOrder...)
		keyEnd := len(dst.KeyArena)
		pld.keySpans = append(pld.keySpans, [2]int{keyStart, keyEnd})
	}
	dst.Keys = slices.Grow(dst.Keys[:0], rowCount)[:rowCount]
	for i, sp := range pld.keySpans {
		dst.Keys[i] = dst.KeyArena[sp[0]:sp[1]:sp[1]]
	}

	g := s.getOrCreateGroup(groupID)
	g.mu.RLock()
	defer g.mu.RUnlock()
	if _, restart := g.floorRestartLocked(cut); restart {
		return nil, distributedtxn.ErrColumnPageFallback
	}
	cur := g.seekHistory(string(prefix), after)
	if ks := cur.next(g, string(prefix)); ks != nil {
		if rowCount < limit || byteview.String(pld.orderBuf[prevOrderStart:prevOrderEnd]) >= ks.historyOrder() {
			return nil, distributedtxn.ErrColumnPageFallback
		}
	}
	for i, key := range dst.Keys {
		if ks := g.lookupKey(key); ks != nil {
			if (ks.activeIntentTxn != 0 && ks.activeIntentTxn != readerTxnID &&
				cut.Classify(ks.activeIntentTS) != hlc.ReadInvisible) ||
				!ks.latestCommitted.IsEmpty() {
				dst.NeedsRead[i] = true
			}
		}
	}
	if rowCount == limit {
		return pld.orderBuf[prevOrderStart:prevOrderEnd], nil
	}
	return nil, nil
}
