package gateway

import (
	"bytes"
	"context"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/shardservice"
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
	kind  replicatedKeyKind
}

func participantPageRow(table string, n int, row []shardservice.Cell) (participantPageKey, error) {
	if len(row) != n || n == 0 {
		return participantPageKey{}, ErrReplicatedTransaction
	}
	var out participantPageKey
	for _, cell := range row {
		pk, kind, err := decodeJSONPrimaryKeyCell(cell.Bytes)
		if err != nil || cell.Null {
			return participantPageKey{}, ErrReplicatedTransaction
		}
		var ok bool
		if kind == replicatedKeyKindNumber {
			out.order, ok = orderedkey.AppendNumberString(out.order, pk, orderedkey.Ascending)
		} else {
			out.order, ok = orderedkey.AppendStringString(out.order, pk, orderedkey.Ascending)
		}
		if !ok {
			return participantPageKey{}, orderedkey.ErrMalformedKey
		}
		if n == 1 {
			out.key = EncodeDistributedKey(table, pk)
			out.kind = kind
		}
	}
	if n > 1 {
		out.key = EncodeDistributedOrderedKey(table, out.order)
	}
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
	if len(scan.resp.Rows) > limit {
		return nil, nil, ErrReplicatedTransaction
	}
	page := make([]participantPageKey, 0, min(limit, len(scan.resp.Rows)+32))
	last := after
	for _, row := range scan.resp.Rows {
		k, err := participantPageRow(scan.table, len(scan.pkCols), row)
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
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, k := range page {
		if k.kind != replicatedKeyKindUnknown {
			g.getOrCreateKey(k.key).scalarKind = k.kind
		}
	}
	page, err = g.mergePageHistory(ctx, page, string(prefix), after, limit, len(scan.pkCols) > 1)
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

// Caller holds g.mu. Keep only the lowest limit keys beyond the seek fence.
// An unseeded negative point lookup has no historical value to recover.
func (g *replicatedParticipantGroup) mergePageHistory(ctx context.Context, page []participantPageKey, prefix string, after []byte, limit int, composite bool) ([]participantPageKey, error) {
	buf := g.pageOrder[:0]
	defer func() {
		if cap(buf) <= 1024 {
			g.pageOrder = buf[:0]
		}
	}()
	count := 0
	for key, idx := range g.keyIdx {
		count++
		if count%256 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		ks := &g.keyStates[idx]
		if (ks.chain.Len() == 0 && ks.activeIntentTxn == 0) || !strings.HasPrefix(key, prefix) {
			continue
		}
		pk := key[len(prefix):]
		if composite {
			if len(pk) < 2 || pk[0] != 0 {
				continue
			}
			buf = append(buf[:0], pk[1:]...)
		} else {
			var ok bool
			if ks.scalarKind != replicatedKeyKindString {
				buf, ok = orderedkey.AppendNumberString(buf[:0], pk, orderedkey.Ascending)
			}
			if !ok {
				buf, ok = orderedkey.AppendStringString(buf[:0], pk, orderedkey.Ascending)
			}
			if !ok {
				return nil, orderedkey.ErrMalformedKey
			}
		}
		if bytes.Compare(buf, after) <= 0 || len(page) == limit && bytes.Compare(buf, page[limit-1].order) >= 0 {
			continue
		}
		pos, found := slices.BinarySearchFunc(page, buf, func(k participantPageKey, order []byte) int { return bytes.Compare(k.order, order) })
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
		slot.order = append(slot.order[:0], buf...)
		slot.key = append(slot.key[:0], key...)
		slot.kind = ks.scalarKind
		page = slices.Insert(page, pos, slot)
	}
	return page, nil
}
