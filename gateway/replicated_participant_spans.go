package gateway

import (
	"bytes"
	"context"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
)

// Read spans on RF3.
//
// A span is validated on the shard by range checks
// (distributedtxn.RangeCheck): at the check's apply point no other
// transaction's intent lies in the range, and the range's rows, except the
// transaction's own keys, are exactly the rows it read, with the values it
// read. The expected rows come from the transaction's read log on this
// gateway: a scan reads every key its pages list, and a row present on the
// shard but absent from the log, or a value that differs, fails the check.
// The check is about state, not timestamps, so it catches an insert into
// the range whatever its commit timestamp: MarkReadSpan needs no timestamp
// cache and only checks the context.
//
// A span splits into checks of at most maxRangeCheckRows expected rows, so
// one check's apply work is bounded; checks are packed
// distributedtxn.MaxRangeChecks to a command. In two-phase commit the
// commands apply after the transaction's intents are staged, so the
// intents order every concurrent writer of a key it writes and a later
// command still validates a serializable point. A one-phase commit carries
// all its checks in its single command, or hands off to two-phase commit.

var (
	_ distributedtxn.ReadSpanValidator        = (*ReplicatedShardParticipantStore)(nil)
	_ distributedtxn.SingleGroupSpanCommitter = (*ReplicatedShardParticipantStore)(nil)
)

// maxRangeCheckRows bounds the rows one range check expects, so one check
// hashes at most this many rows plus the writer's own keys in its range.
const maxRangeCheckRows = 1024

// MarkReadSpan implements distributedtxn.ReadSpanValidator. Range checks
// compare row state, so a write into the span after the scan fails
// validation whatever its timestamp; there is nothing to mark.
func (s *ReplicatedShardParticipantStore) MarkReadSpan(ctx context.Context, _ uint64, _ []byte, _ hlc.Timestamp) error {
	return ctx.Err()
}

// ValidateReadSpans implements distributedtxn.ReadSpanValidator. It runs
// after the group's intents are staged and before its point reads are
// validated, which consume the read log.
func (s *ReplicatedShardParticipantStore) ValidateReadSpans(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS hlc.Timestamp,
	_ hlc.Timestamp,
	spans distributedtxn.ReadSpanSet,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if spans == nil || spans.Len() == 0 {
		return nil
	}
	g := s.getOrCreateGroup(groupID)
	g.mu.Lock()
	if readTS.Less(g.commitFloor) {
		g.mu.Unlock()
		return distributedtxn.ErrSerializationFailure
	}
	reads := g.cloneTxnReadsLocked(txnID)
	g.mu.Unlock()
	defer releaseTxnReadLog(reads)

	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return err
	}
	snap := s.catalog.Current()
	if snap == nil {
		return ErrNoCatalog
	}
	owner := s.deriveTxnID(txnID)
	baseID := s.deriveDomainTxnID("read-span-validate", txnID)
	written := func(_ []byte, obs observedKeySnapshot) bool { return obs.written }
	// validated counts commands already applied, so a refresh retry
	// resumes after them.
	validated := 0
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			return routeErr
		}
		checks, buildErr := s.buildRangeChecks(snap, route, g, reads, spans, owner, written)
		if buildErr != nil {
			return buildErr
		}
		refreshed := false
		for ; validated*distributedtxn.MaxRangeChecks < len(checks); validated++ {
			start := validated * distributedtxn.MaxRangeChecks
			end := min(start+distributedtxn.MaxRangeChecks, len(checks))
			payload, encErr := distributedtxn.AppendRangeChecks(nil, checks[start:end])
			if encErr != nil {
				return encErr
			}
			id := readValidatePageID(baseID, validated)
			retry, pageErr := s.validateReadPage(authCtx, &snap, groupID, route, id, nil, 0, nil, txnBeginWall(readTS, hlc.Timestamp{}), payload)
			if pageErr != nil {
				return pageErr
			}
			if retry {
				refreshed = true
				break
			}
		}
		if !refreshed {
			return nil
		}
	}
	return ErrStaleGeneration
}

// CommitSingleGroupSpans implements distributedtxn.SingleGroupSpanCommitter:
// the one-phase commit carries the span checks in its single command, or
// hands off to two-phase commit when they do not fit one.
func (s *ReplicatedShardParticipantStore) CommitSingleGroupSpans(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS hlc.Timestamp,
	commitTS hlc.Timestamp,
	readKeys [][]byte,
	spans distributedtxn.ReadSpanSet,
	intents []distributedtxn.WriteIntent,
) error {
	return s.commitSingleGroup(ctx, groupID, txnID, readTS, commitTS, readKeys, spans, intents)
}

// spanRows is one span's expected rows while range checks are built.
type spanRows struct {
	relation       replication.RelationID
	after, through []byte
	rows           []spanRow
}

type spanRow struct {
	order  []byte
	length uint64
	hash   [32]byte
}

// buildRangeChecks turns spans into range checks: each span's observed
// present rows, except the keys written reports, sorted and cut into
// checks of at most maxRangeCheckRows rows. Work is O(E log S) over E
// observations and S spans, plus sorting the rows inside spans.
func (s *ReplicatedShardParticipantStore) buildRangeChecks(
	snap *Snapshot,
	route ReplicatedRoute,
	g *replicatedParticipantGroup,
	reads *txnReadLog,
	spans distributedtxn.ReadSpanSet,
	owner distributedtxn.ID,
	written func(key []byte, obs observedKeySnapshot) bool,
) ([]distributedtxn.RangeCheck, error) {
	if err := reads.err(); err != nil {
		return nil, err
	}
	type tableSpans struct {
		relation replication.RelationID
		spec     distribution.DistributionSpec
		manifest *distribution.Manifest
		spans    []spanRows
	}
	tables := make(map[string]*tableSpans, 1)
	err := spans.Range(func(span distributedtxn.ReadSpan) error {
		table := string(bytes.TrimSuffix(span.Prefix, []byte{0}))
		if table == "" || len(span.Prefix) != len(table)+1 {
			return ErrReplicatedTransaction
		}
		ts := tables[table]
		if ts == nil {
			profile, spec, manifest, err := s.resolveTableProfile(snap, table)
			if err != nil {
				return err
			}
			ts = &tableSpans{relation: profile.Relation, spec: spec, manifest: manifest}
			tables[table] = ts
		}
		ts.spans = append(ts.spans, spanRows{
			relation: ts.relation,
			after:    bytes.Clone(span.After),
			through:  bytes.Clone(span.Through),
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, ts := range tables {
		// Spans of one prefix never overlap, so they sort by lower bound.
		slices.SortFunc(ts.spans, func(a, b spanRows) int {
			if a.after == nil || b.after == nil {
				return boolCompare(a.after != nil, b.after != nil)
			}
			return bytes.Compare(a.after, b.after)
		})
	}
	var orderBuf [replication.MaxMutationKeyBytes]byte
	err = reads.forEach(func(key []byte, obs observedKeySnapshot) error {
		if !obs.found || written(key, obs) || isDistributedGlobalIndexKey(key) {
			return nil
		}
		table, raw, isOrdered, ok := DecodeDistributedKeyAny(key)
		if !ok {
			return nil
		}
		ts := tables[table]
		if ts == nil {
			return nil
		}
		order := raw
		if !isOrdered {
			hint := obs.scalarKind
			if hint == replicatedKeyKindUnknown {
				g.mu.RLock()
				if ks := g.lookupKey(key); ks != nil {
					hint = ks.scalarKind
				}
				g.mu.RUnlock()
			}
			scalar, fallback, err := s.resolveScalarForKey(ts.spec, ts.manifest, route, string(raw), hint)
			if err != nil {
				return err
			}
			if fallback != nil {
				// The row's key kind is ambiguous; its order is unknown.
				return distributedtxn.ErrSerializationFailure
			}
			var appended bool
			order, appended = appendReplicatedSQLScalarKey(orderBuf[:0], scalar)
			if !appended || len(order) == 0 {
				return ErrReplicatedTransaction
			}
		}
		// The last span whose lower bound is below order is the only one
		// that can hold it.
		i, _ := slices.BinarySearchFunc(ts.spans, order, func(sp spanRows, o []byte) int {
			if sp.after == nil {
				return -1
			}
			return bytes.Compare(sp.after, o)
		})
		if i == 0 {
			return nil
		}
		sp := &ts.spans[i-1]
		if sp.after != nil && bytes.Compare(order, sp.after) <= 0 ||
			sp.through != nil && bytes.Compare(order, sp.through) > 0 {
			return nil
		}
		sp.rows = append(sp.rows, spanRow{order: bytes.Clone(order), length: obs.length, hash: obs.hash})
		return nil
	})
	if err != nil {
		return nil, err
	}
	var checks []distributedtxn.RangeCheck
	for _, ts := range tables {
		for i := range ts.spans {
			sp := &ts.spans[i]
			slices.SortFunc(sp.rows, func(a, b spanRow) int { return bytes.Compare(a.order, b.order) })
			after := sp.after
			for start := 0; ; start += maxRangeCheckRows {
				end := min(start+maxRangeCheckRows, len(sp.rows))
				check := distributedtxn.RangeCheck{
					Relation: uint16(sp.relation), Owner: owner, After: after, Through: sp.through,
				}
				if end < len(sp.rows) {
					check.Through = sp.rows[end-1].order
				}
				for _, row := range sp.rows[start:end] {
					check.Rows.AddRow(row.order, row.length, row.hash)
				}
				checks = append(checks, check)
				if end == len(sp.rows) {
					break
				}
				after = check.Through
			}
		}
	}
	return checks, nil
}

func boolCompare(a, b bool) int {
	switch {
	case a == b:
		return 0
	case !a:
		return -1
	default:
		return 1
	}
}

// markTxnWritesLocked flags the keys a staged transaction writes in its
// read log, so its read spans exempt them as the shard does.
func (g *replicatedParticipantGroup) markTxnWritesLocked(txnID uint64, intents []distributedtxn.WriteIntent) {
	if txnID == 0 || g.txnReads == nil {
		return
	}
	reads := g.txnReads[txnID]
	if reads == nil {
		return
	}
	for i := range intents {
		reads.markWritten(intents[i].Key)
	}
}

func (l *txnReadLog) markWritten(key []byte) {
	if l == nil {
		return
	}
	if l.spill != nil {
		l.spill.markWritten(key)
		return
	}
	if l.index != nil {
		if idx, ok := l.index[string(key)]; ok {
			l.entries[idx].obs.written = true
		}
		return
	}
	for i := range l.entries {
		e := &l.entries[i]
		if int(e.keyLen) == len(key) && bytes.Equal(l.keyBuf[e.keyOff:e.keyOff+e.keyLen], key) {
			e.obs.written = true
			return
		}
	}
}

// forEach visits every observation. The key is valid during fn.
func (l *txnReadLog) forEach(fn func(key []byte, obs observedKeySnapshot) error) error {
	if l == nil {
		return nil
	}
	if l.spill != nil {
		return l.spill.forEach(fn)
	}
	for i := range l.entries {
		e := &l.entries[i]
		if err := fn(l.keyBuf[e.keyOff:e.keyOff+e.keyLen:e.keyOff+e.keyLen], e.obs); err != nil {
			return err
		}
	}
	return nil
}
