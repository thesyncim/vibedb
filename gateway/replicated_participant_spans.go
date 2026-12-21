package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"strings"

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
// Checks are paced into commands by apply work, not counted: a command's
// checks may cost the shard rangeCheckCommandWork rows visited, a check
// costing rangeCheckSeekWork (its seeks and the row past its range) plus
// its expected rows, and a span is cut wherever a command fills. A span set of any size
// therefore validates as a sequence of commands of predictable apply time,
// with no limit on checks per command, rows per check or commands per
// transaction. In two-phase commit the commands apply after the
// transaction's intents are staged, so the intents order every concurrent
// writer of a key it writes and a later command still validates a
// serializable point. A one-phase commit carries all its checks in its
// single command when they fit one command's work, or hands off to
// two-phase commit.

var (
	_ distributedtxn.ReadSpanValidator        = (*ReplicatedShardParticipantStore)(nil)
	_ distributedtxn.SingleGroupSpanCommitter = (*ReplicatedShardParticipantStore)(nil)
)

// rangeCheckCommandWork is the apply work, in rows visited, that one
// command's range checks may cost the shard. It paces validation into
// commands of bounded apply time (about 16K row hashes); it limits nothing,
// since any span set validates as a sequence of such commands.
const rangeCheckCommandWork = 1 << 14

// rangeCheckSeekWork is a check's fixed apply cost in row units: an intent
// seek and a row seek, each decoding up to a leaf before its bound, and
// the row past the range. Measured on the shard, 8,000 one-row checks cost
// about 25 times one 16,383-row check (44 µs a check, 0.9 µs a row), so a
// check is charged 64 rows and a command of small checks takes no longer
// to apply than a command of one large check.
const rangeCheckSeekWork = 64

// rangeCheckSink receives streamed checks. room is the work the current
// command has left; it is more than rangeCheckSeekWork whenever a check
// opens, so an open check can always take a row. emit hands over a check expecting rows rows;
// its bounds are valid during the call only.
type rangeCheckSink interface {
	room() int
	emit(check distributedtxn.RangeCheck, rows int) error
}

// rangeCheckPayloadRoom is the payload a packer fills before it flushes:
// room for one more largest check and the longest count prefix always
// remains below the payload bound.
const rangeCheckPayloadRoom = distributedtxn.MaxRangeCheckPayloadBytes -
	distributedtxn.MaxRangeCheckBytes - binary.MaxVarintLen64

// rangeCheckPacker packs streamed checks into commands of at most work
// rows of apply work and rangeCheckPayloadRoom payload bytes, calling flush
// for each full command and once more from finish.
type rangeCheckPacker struct {
	work, left, bytes int
	batch             rangeCheckBatch
	flush             func(*rangeCheckBatch) error
}

func newRangeCheckPacker(work int, flush func(*rangeCheckBatch) error) *rangeCheckPacker {
	work = max(work, rangeCheckSeekWork+1)
	return &rangeCheckPacker{work: work, left: work, flush: flush}
}

func (p *rangeCheckPacker) room() int { return p.left }

func (p *rangeCheckPacker) emit(check distributedtxn.RangeCheck, rows int) error {
	p.batch.add(check)
	p.left -= rangeCheckSeekWork + rows
	p.bytes += distributedtxn.RangeCheckBytes(check)
	if p.left <= rangeCheckSeekWork || p.bytes > rangeCheckPayloadRoom {
		return p.send()
	}
	return nil
}

func (p *rangeCheckPacker) send() error {
	if p.batch.len() == 0 {
		return nil
	}
	err := p.flush(&p.batch)
	p.batch.reset()
	p.left, p.bytes = p.work, 0
	return err
}

func (p *rangeCheckPacker) finish() error { return p.send() }

// rangeCheckOnePhase gathers a one-phase commit's checks: never cut, and
// stopped with errRangeChecksStop once they exceed one command's work or
// payload, which hands the commit to two phases.
type rangeCheckOnePhase struct {
	work, bytes int
	batch       rangeCheckBatch
}

func (p *rangeCheckOnePhase) room() int { return math.MaxInt }

func (p *rangeCheckOnePhase) emit(check distributedtxn.RangeCheck, rows int) error {
	p.work += rangeCheckSeekWork + rows
	p.bytes += distributedtxn.RangeCheckBytes(check)
	if p.work > rangeCheckCommandWork || p.bytes > rangeCheckPayloadRoom {
		return errRangeChecksStop
	}
	p.batch.add(check)
	return nil
}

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
	commitTS hlc.Timestamp,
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
	// rebuilds the same check sequence and resumes after them.
	validated := 0
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			return routeErr
		}
		command := 0
		packer := newRangeCheckPacker(rangeCheckCommandWork, func(batch *rangeCheckBatch) error {
			if command++; command <= validated {
				return nil
			}
			payload, encErr := batch.encode()
			if encErr != nil {
				return encErr
			}
			retry, pageErr := s.validateReadPage(authCtx, &snap, groupID, route, owner, baseID, validated, commitTS, nil, 0, nil, payload)
			if pageErr != nil {
				return pageErr
			}
			if retry {
				return errRangeChecksRefresh
			}
			validated++
			return nil
		})
		err := s.streamRangeChecks(snap, route, g, reads, spans, owner, written, packer)
		if err == nil {
			err = packer.finish()
		}
		switch {
		case err == nil:
			return nil
		case errors.Is(err, errRangeChecksRefresh):
			continue
		default:
			return err
		}
	}
	return ErrStaleGeneration
}

// errRangeChecksRefresh restarts span validation on a refreshed route.
var errRangeChecksRefresh = errors.New("gateway: range checks need a refreshed route")

// rangeCheckBatch owns the checks of one command: bounds are copied into
// one arena, so the stream that produced them may reuse its buffers.
type rangeCheckBatch struct {
	checks []distributedtxn.RangeCheck
	arena  []byte
	ends   []int
}

func (b *rangeCheckBatch) len() int { return len(b.checks) }

func (b *rangeCheckBatch) reset() {
	b.checks, b.arena, b.ends = b.checks[:0], b.arena[:0], b.ends[:0]
}

func (b *rangeCheckBatch) add(check distributedtxn.RangeCheck) {
	b.arena = append(b.arena, check.After...)
	b.ends = append(b.ends, len(b.arena))
	b.arena = append(b.arena, check.Through...)
	b.ends = append(b.ends, len(b.arena))
	b.checks = append(b.checks, check)
}

// encode resolves the copied bounds and returns the command payload.
func (b *rangeCheckBatch) encode() ([]byte, error) {
	start := 0
	bound := func(end int) []byte {
		v := b.arena[start:end:end]
		start = end
		if len(v) == 0 {
			return nil
		}
		return v
	}
	for i := range b.checks {
		b.checks[i].After = bound(b.ends[2*i])
		b.checks[i].Through = bound(b.ends[2*i+1])
	}
	return distributedtxn.AppendRangeChecks(nil, b.checks)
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

// readSpanBounds is one span while range checks are built.
type readSpanBounds struct {
	table          string
	relation       replication.RelationID
	after, through []byte
}

// errRangeChecksStop ends a range-check stream early; it is not an error.
var errRangeChecksStop = errors.New("gateway: stop range checks")

// streamRangeChecks turns spans into range checks and hands them to emit in
// a deterministic order: spans by (table, lower bound), each span's
// observed present rows, except the keys written reports, in key order,
// cut wherever the sink's current command fills (rangeCheckSink).
//
// Memory is bounded whatever the spans hold: the read log is visited once
// and each in-span row goes to a sorter that keeps one run of
// spanRowSortRunBytes in heap and spills sorted runs to a scratch file;
// checks are cut while the runs merge, folding each row into the check's
// digest, so no row list is ever held. Work is O(E log S) over E
// observations and S spans, plus the external sort of the rows in spans.
func (s *ReplicatedShardParticipantStore) streamRangeChecks(
	snap *Snapshot,
	route ReplicatedRoute,
	g *replicatedParticipantGroup,
	reads *txnReadLog,
	spans distributedtxn.ReadSpanSet,
	owner distributedtxn.ID,
	written func(key []byte, obs observedKeySnapshot) bool,
	sink rangeCheckSink,
) error {
	if err := reads.err(); err != nil {
		return err
	}
	type tableSpans struct {
		relation replication.RelationID
		spec     distribution.DistributionSpec
		manifest *distribution.Manifest
		// lo and hi delimit the table's spans in bounds once sorted.
		lo, hi int
	}
	tables := make(map[string]*tableSpans, 1)
	var bounds []readSpanBounds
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
		bounds = append(bounds, readSpanBounds{
			table:    table,
			relation: ts.relation,
			after:    bytes.Clone(span.After),
			through:  bytes.Clone(span.Through),
		})
		return nil
	})
	if err != nil {
		return err
	}
	// Spans of one prefix never overlap, so they sort by lower bound; the
	// table name orders the groups, so the check sequence is the same on
	// every build and a retry can resume by command ordinal.
	slices.SortFunc(bounds, func(a, b readSpanBounds) int {
		if c := strings.Compare(a.table, b.table); c != 0 {
			return c
		}
		if a.after == nil || b.after == nil {
			return boolCompare(a.after != nil, b.after != nil)
		}
		return bytes.Compare(a.after, b.after)
	})
	for i := range bounds {
		ts := tables[bounds[i].table]
		if i == 0 || bounds[i-1].table != bounds[i].table {
			ts.lo = i
		}
		ts.hi = i + 1
	}
	sorter := spanRowSorter{dir: s.scratchDir}
	defer sorter.close()
	var orderBuf [replication.MaxMutationKeyBytes]byte
	err = reads.forEach(func(key []byte, obs observedKeySnapshot) error {
		if !obs.found || written(key, obs) || isDistributedGlobalIndexKey(key) {
			return nil
		}
		table, raw, isOrdered, ok := splitDistributedKey(key)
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
		tableBounds := bounds[ts.lo:ts.hi]
		i, _ := slices.BinarySearchFunc(tableBounds, order, func(sp readSpanBounds, o []byte) int {
			if sp.after == nil {
				return -1
			}
			return bytes.Compare(sp.after, o)
		})
		if i == 0 {
			return nil
		}
		sp := &tableBounds[i-1]
		if sp.after != nil && bytes.Compare(order, sp.after) <= 0 ||
			sp.through != nil && bytes.Compare(order, sp.through) > 0 {
			return nil
		}
		return sorter.add(spanRowRecord{span: uint32(ts.lo + i - 1), order: order, length: obs.length, hash: obs.hash})
	})
	if err != nil {
		return err
	}
	// Cut checks while the rows stream out in (span, order) order. last is
	// the last row folded into the open check; low owns the lower bound of
	// a check that continues a cut span. They are separate buffers because
	// the open check's After aliases low while last moves on.
	var (
		check     distributedtxn.RangeCheck
		span      = -1
		rows      int
		last, low []byte
	)
	advance := func(to int) error {
		for span < to {
			if span >= 0 {
				check.Through = bounds[span].through
				if err := sink.emit(check, rows); err != nil {
					return err
				}
			}
			span++
			sp := &bounds[span]
			check = distributedtxn.RangeCheck{Relation: uint16(sp.relation), Owner: owner, After: sp.after}
			rows = 0
		}
		return nil
	}
	err = sorter.forEach(func(r spanRowRecord) error {
		if err := advance(int(r.span)); err != nil {
			return err
		}
		if rangeCheckSeekWork+rows+1 > sink.room() {
			check.Through = last
			if err := sink.emit(check, rows); err != nil {
				return err
			}
			low = append(low[:0], last...)
			check = distributedtxn.RangeCheck{Relation: check.Relation, Owner: owner, After: low}
			rows = 0
		}
		check.Rows.AddRow(r.order, r.length, r.hash)
		last = append(last[:0], r.order...)
		rows++
		return nil
	})
	if err != nil {
		return err
	}
	if err := advance(len(bounds) - 1); err != nil {
		return err
	}
	if span < 0 {
		return nil
	}
	check.Through = bounds[span].through
	return sink.emit(check, rows)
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
