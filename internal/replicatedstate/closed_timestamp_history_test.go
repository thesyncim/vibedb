package replicatedstate

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/histcheck"
)

// closureHistory records a participant group's transactions and the reads a
// replica serves from its applied state, for the step-1 history checker.
type closureHistory struct {
	t       *testing.T
	fixture relationBundleFixture
	history histcheck.History
	instant int64
	keys    []string
}

func (h *closureHistory) now() int64 {
	h.instant++
	return h.instant
}

// read records the replica's whole applied state as one snapshot read at T.
func (h *closureHistory) read(T hlc.Timestamp) {
	h.t.Helper()
	op := histcheck.Op{ID: uint64(len(h.history.Ops)), Kind: histcheck.KindSnapshotRead,
		Invoke: h.now(), Outcome: histcheck.OK, TS: histcheck.Timestamp{WallTime: T.WallTime, Logical: T.Logical}, HasTS: true}
	for _, key := range h.keys {
		_, found, err := h.fixture.base.Table.AppendRaw(nil, []byte(key))
		if err != nil {
			h.t.Fatal(err)
		}
		observation := histcheck.Observation{Key: key, Absent: !found}
		if found {
			observation.Value = "by-" + key
		}
		op.Reads = append(op.Reads, observation)
	}
	op.Complete = h.now()
	h.history.Ops = append(h.history.Ops, op)
}

func (h *closureHistory) check() histcheck.Result {
	h.t.Helper()
	result, err := histcheck.CheckHistory(&h.history, histcheck.Options{})
	if err != nil {
		h.t.Fatal(err)
	}
	return result
}

func (h *closureHistory) witness(result histcheck.Result) string {
	var lines strings.Builder
	for _, violation := range result.Violations {
		lines.WriteString(h.history.Witness(violation))
		lines.WriteByte('\n')
	}
	return lines.String()
}

// TestClosedTimestampReadsPassTheHistoryChecker records the reads a replica
// serves at its published closed timestamp while this group takes part in
// two transactions, one of which commits at another participant's later
// prepare timestamp, and has the step-1 history checker judge them:
//   - every read at the replicated closure is a consistent snapshot, while
//     a prepared transaction is undecided, after its decision, and after it
//     publishes;
//   - the same reads at the commit clock, which ignores the prepared hold,
//     miss a transaction committed below that clock: the checker names the
//     snapshot inconsistency.
func TestClosedTimestampReadsPassTheHistoryChecker(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	const base = int64(1_900_000_000_000_000_000)
	first, second := "closure-history-x", "closure-history-y"
	recorder := &closureHistory{t: t, fixture: fixture, keys: []string{first, second}}
	atClosure := &closureHistory{t: t, fixture: fixture, keys: recorder.keys}
	atClock := &closureHistory{t: t, fixture: fixture, keys: recorder.keys}
	readBoth := func() {
		atClosure.instant, atClock.instant = recorder.instant, recorder.instant
		atClosure.read(fixture.machine.ClosedTimestamp())
		atClock.read(fixture.machine.CommitClock())
		recorder.instant = atClosure.instant
	}

	x, y := transactionCodecID(170), transactionCodecID(171)
	writes := map[distributedtxn.ID]*histcheck.Op{
		x: {Kind: histcheck.KindWrite, Writes: []histcheck.Mutation{{Key: first, Value: "by-" + first}}},
		y: {Kind: histcheck.KindWrite, Writes: []histcheck.Mutation{{Key: second, Value: "by-" + second}}},
	}
	readBoth()
	writes[x].Invoke = recorder.now()
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(3, base), fusedBeginCommand(t, fixture, x, []byte(first)))
	readBoth()
	// An idle hour later a clock tick moves the commit clock past the
	// commit timestamp another participant's prepare will force on x.
	if _, err := fixture.machine.ApplyNormal(wallStampedMeta(4, base+commitTimestampHour), nil); err != nil {
		t.Fatal(err)
	}
	readBoth()
	writes[y].Invoke = recorder.now()
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(5, base+commitTimestampHour+1),
		fusedBeginCommand(t, fixture, y, []byte(second)))
	commitX := hlc.Timestamp{WallTime: base + commitTimestampHour/2}
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(6, base+commitTimestampHour+2),
		commitDecisionCommand(t, fixture, x, commitX))
	readBoth()
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(7, base+commitTimestampHour+3),
		applyReleaseCommand(t, fixture, x, commitX))
	writes[x].Complete, writes[x].TS = recorder.now(), histcheck.Timestamp{WallTime: commitX.WallTime, Logical: commitX.Logical}
	readBoth()
	prepareY := readTransactionControl(t, fixture, distributedtxn.ReplicatedRoleTarget, y).PrepareTimestamp
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(8, base+commitTimestampHour+4),
		commitDecisionCommand(t, fixture, y, prepareY))
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(9, base+commitTimestampHour+5),
		applyReleaseCommand(t, fixture, y, prepareY))
	writes[y].Complete, writes[y].TS = recorder.now(), histcheck.Timestamp{WallTime: prepareY.WallTime, Logical: prepareY.Logical}
	readBoth()

	next := uint64(len(atClosure.history.Ops))
	for _, id := range []distributedtxn.ID{x, y} {
		op := *writes[id]
		op.ID, op.Outcome, op.HasTS, op.Groups = next, histcheck.OK, true, []string{"participant"}
		next++
		atClosure.history.Ops = append(atClosure.history.Ops, op)
		atClock.history.Ops = append(atClock.history.Ops, op)
	}

	if result := atClosure.check(); len(result.Violations) != 0 || len(result.Inconclusive) != 0 {
		t.Fatalf("reads at the replicated closure:\n%s%v", atClosure.witness(result), result.Inconclusive)
	}
	result := atClock.check()
	if !result.Has(histcheck.SnapshotInconsistent) {
		t.Fatalf("reads at the commit clock passed the checker: %v", result.Violations)
	}
	t.Logf("a closure without the prepared hold is caught:\n%s", atClock.witness(result))
}

// asOfDriver applies plain writes and fused two-phase transactions to a
// relation bundle at injected wall times, serves as-of reads from the
// before-image window, and records everything for the history checker.
// Every write puts a base row and a global index entry, so a read observes
// both relations. Each entry is stamped one microsecond after the previous
// one unless a step says otherwise.
type asOfDriver struct {
	t        testing.TB
	fixture  relationBundleFixture
	index    uint64
	wall     int64
	ordinal  uint64
	txnSeed  uint64
	instant  int64
	history  histcheck.History
	applied  histcheck.History // the same reads answered from the applied state
	keys     []string          // base keys
	observed []string          // histcheck keys every read observes
	versions map[string]int
	intents  map[string]distributedtxn.ID
	pending  map[distributedtxn.ID]*asOfTransaction
	// batch applies plain writes through ApplyNormalBatch.
	batch bool
	// floor is the highest window floor seen; it must never fall while the
	// window stays armed.
	floor hlc.Timestamp
}

type asOfTransaction struct {
	op      histcheck.Op
	prepare hlc.Timestamp
	keys    []string
}

const asOfDriverBase = int64(1_950_000_000_000_000_000)

func newAsOfDriver(t testing.TB, keys int) *asOfDriver {
	t.Helper()
	d := &asOfDriver{
		t: t, fixture: newRelationBundleFixture(t, true), index: 3, wall: asOfDriverBase,
		versions: map[string]int{}, intents: map[string]distributedtxn.ID{},
		pending: map[distributedtxn.ID]*asOfTransaction{},
	}
	for i := range keys {
		d.keys = append(d.keys, fmt.Sprintf("asof-%d", i))
		d.observed = append(d.observed, d.keys[i])
	}
	return d
}

func (d *asOfDriver) now() int64 {
	d.instant++
	return d.instant
}

func (d *asOfDriver) meta() raftmodel.ApplyMeta {
	d.wall += 1000
	meta := wallStampedMeta(d.index, d.wall)
	d.index++
	return meta
}

// version names the next version of key: its base value and its index
// entry, both unique per key.
func (d *asOfDriver) version(key string) (value, indexKey, locator []byte) {
	d.versions[key]++
	n := d.versions[key]
	value = []byte(fmt.Sprintf(`{"email":"%s","v":%d}`, key, n))
	indexKey = append([]byte{0x91, 0x01}, fmt.Sprintf("%s#%d", key, n)...)
	locator = []byte(fmt.Sprintf(`[%q]`, key))
	d.observed = append(d.observed, "i:"+string(indexKey))
	return value, indexKey, locator
}

func (d *asOfDriver) mutations(keys []string) ([]replication.RelationMutationBatch, []histcheck.Mutation) {
	base := replication.RelationMutationBatch{Relation: 1}
	index := replication.RelationMutationBatch{Relation: 2}
	var writes []histcheck.Mutation
	for _, key := range keys {
		value, indexKey, locator := d.version(key)
		base.Mutations = append(base.Mutations, replication.Mutation{
			Kind: replication.MutationPut, Key: []byte(key), Value: value,
		})
		index.Mutations = append(index.Mutations, replication.Mutation{
			Kind: replication.MutationPutAbsentOrEqual, Key: indexKey, Value: locator,
		})
		writes = append(writes,
			histcheck.Mutation{Key: key, Value: string(value)},
			histcheck.Mutation{Key: "i:" + string(indexKey), Value: string(locator)})
	}
	return []replication.RelationMutationBatch{base, index}, writes
}

func (d *asOfDriver) record(op histcheck.Op) {
	op.ID = uint64(len(d.history.Ops))
	d.history.Ops = append(d.history.Ops, op)
	op.ID = uint64(len(d.applied.Ops))
	d.applied.Ops = append(d.applied.Ops, op)
}

// encodedPut encodes the next ordinary session command writing key, and its
// entry, without applying it.
func (d *asOfDriver) encodedPut(key string) (raftmodel.ApplyMeta, []byte) {
	encoded, _ := d.encodePut(key)
	return d.meta(), encoded
}

func (d *asOfDriver) encodePut(key string) ([]byte, []histcheck.Mutation) {
	batches, writes := d.mutations([]string{key})
	command := commandValue(d.fixture.binding, d.ordinal+1)
	command.Fingerprint = sha256.Sum256([]byte(fmt.Sprintf("asof-%d", d.ordinal)))
	command.AckThrough = command.ClientSequence - 1
	command.Batches = batches
	d.ordinal++
	return encodeCommand(d.t, command), writes
}

// put writes key through an ordinary session command.
func (d *asOfDriver) put(key string) {
	d.t.Helper()
	if _, held := d.intents[key]; held {
		d.t.Fatalf("plain write of %s under an intent", key)
	}
	encoded, writes := d.encodePut(key)
	op := histcheck.Op{Kind: histcheck.KindWrite, Invoke: d.now(), Writes: writes, Groups: []string{"g"}}
	meta := d.meta()
	applied := 0
	if d.batch {
		var err error
		applied, _, err = d.fixture.machine.ApplyNormalBatch(
			[]raftmodel.NormalApply{{Meta: meta, Data: encoded}}, make([][32]byte, 1),
		)
		if err != nil || applied != 1 {
			d.t.Fatalf("batch write of %s = %d, %v", key, applied, err)
		}
	}
	if applied == 0 {
		if _, err := d.fixture.machine.ApplyNormal(meta, encoded); err != nil {
			d.t.Fatal(err)
		}
	}
	if code := bundleCompletionResult(d.t, d.fixture.machine, encoded); code != ResultApplied {
		d.t.Fatalf("plain write of %s = %d", key, code)
	}
	commitTS := d.fixture.machine.CommitClock()
	op.Complete, op.Outcome, op.TS, op.HasTS = d.now(), histcheck.OK, histcheck.Timestamp{WallTime: commitTS.WallTime, Logical: commitTS.Logical}, true
	d.record(op)
}

// directBatch applies one ApplyNormalBatch of single-target direct
// transactions, one per key, each at its own entry's commit clock. Their
// keys live in planning scratch that the next transaction of the batch
// reuses.
func (d *asOfDriver) directBatch(keys ...string) {
	d.t.Helper()
	entries := make([]raftmodel.NormalApply, 0, len(keys))
	ops := make([]histcheck.Op, 0, len(keys))
	clock := d.fixture.machine.CommitClock()
	for _, key := range keys {
		if _, held := d.intents[key]; held {
			d.t.Fatalf("direct write of %s under an intent", key)
		}
		d.txnSeed++
		var id distributedtxn.ID
		binary.BigEndian.PutUint64(id[:8], d.txnSeed)
		id[15] = 0xd1
		batches, writes := d.mutations([]string{key})
		control := fusedTargetControl(d.t, d.fixture, id, distributedtxn.ReplicatedApplySingleTarget, 9, batches)
		meta := d.meta()
		clock = entryCommitClock(clock, meta)
		entries = append(entries, raftmodel.NormalApply{
			Meta: meta, Data: transactionCompletionCommand(d.t, d.fixture.binding, control, batches),
		})
		ops = append(ops, histcheck.Op{
			Kind: histcheck.KindWrite, Invoke: d.now(), Writes: writes, Groups: []string{"g"},
			TS: histcheck.Timestamp{WallTime: clock.WallTime, Logical: clock.Logical}, HasTS: true,
		})
	}
	applied, _, err := d.fixture.machine.ApplyNormalBatch(entries, make([][32]byte, len(entries)))
	if err != nil || applied != len(entries) || d.fixture.machine.CommitClock() != clock {
		d.t.Fatalf("direct batch = %d of %d, %v; clock %s, want %s",
			applied, len(entries), err, d.fixture.machine.CommitClock(), clock)
	}
	for _, op := range ops {
		op.Complete, op.Outcome = d.now(), histcheck.OK
		d.record(op)
	}
}

// prepare stages and prepares a fused transaction over keys and reports
// whether the participant voted yes.
func (d *asOfDriver) prepare(keys ...string) (distributedtxn.ID, bool) {
	d.t.Helper()
	d.txnSeed++
	var id distributedtxn.ID
	binary.BigEndian.PutUint64(id[:8], d.txnSeed)
	id[15] = 0x5a
	batches, writes := d.mutations(keys)
	control := fusedTargetControl(d.t, d.fixture, id, distributedtxn.ReplicatedStagePrepareTarget, 0, batches)
	transaction := &asOfTransaction{
		op:   histcheck.Op{Kind: histcheck.KindWrite, Invoke: d.now(), Writes: writes, Groups: []string{"g"}},
		keys: keys,
	}
	command := transactionCompletionCommand(d.t, d.fixture.binding, control, batches)
	if _, err := d.fixture.machine.ApplyNormal(d.meta(), command); err != nil {
		d.t.Fatal(err)
	}
	stored := readTransactionControl(d.t, d.fixture, distributedtxn.ReplicatedRoleTarget, id)
	if distributedtxn.TargetState(stored.State) != distributedtxn.TargetPrepared {
		transaction.op.Complete, transaction.op.Outcome = d.now(), histcheck.Fail
		d.record(transaction.op)
		return id, false
	}
	transaction.prepare = stored.PrepareTimestamp
	for _, key := range keys {
		d.intents[key] = id
	}
	d.pending[id] = transaction
	return id, true
}

// commit apply-releases a prepared transaction at commit timestamp s.
func (d *asOfDriver) commit(id distributedtxn.ID, s hlc.Timestamp) {
	d.t.Helper()
	transaction := d.pending[id]
	control := fusedTargetControl(d.t, d.fixture, id, distributedtxn.ReplicatedApplyReleaseTarget, 2, nil)
	control.CommitTimestamp = s
	command := transactionCompletionCommand(d.t, d.fixture.binding, control, nil)
	if _, err := d.fixture.machine.ApplyNormal(d.meta(), command); err != nil {
		d.t.Fatal(err)
	}
	stored := readTransactionControl(d.t, d.fixture, distributedtxn.ReplicatedRoleTarget, id)
	if distributedtxn.TargetState(stored.State) != distributedtxn.TargetReleased || stored.CommitTimestamp != s {
		d.t.Fatalf("release of %x = %+v", id, stored)
	}
	transaction.op.Complete, transaction.op.Outcome = d.now(), histcheck.OK
	transaction.op.TS, transaction.op.HasTS = histcheck.Timestamp{WallTime: s.WallTime, Logical: s.Logical}, true
	d.record(transaction.op)
	d.finish(id)
}

// abort releases a prepared transaction without publishing it.
func (d *asOfDriver) abort(id distributedtxn.ID) {
	d.t.Helper()
	transaction := d.pending[id]
	control := fusedTargetControl(d.t, d.fixture, id, distributedtxn.ReplicatedAbortReleaseTarget, 2, nil)
	command := transactionCompletionCommand(d.t, d.fixture.binding, control, nil)
	if _, err := d.fixture.machine.ApplyNormal(d.meta(), command); err != nil {
		d.t.Fatal(err)
	}
	transaction.op.Complete, transaction.op.Outcome = d.now(), histcheck.Fail
	d.record(transaction.op)
	d.finish(id)
}

func (d *asOfDriver) finish(id distributedtxn.ID) {
	for _, key := range d.pending[id].keys {
		delete(d.intents, key)
	}
	delete(d.pending, id)
}

// tick applies an empty entry stamped wallStep after the previous entry.
func (d *asOfDriver) tick(wallStep int64) {
	d.t.Helper()
	d.wall += wallStep - 1000
	if _, err := d.fixture.machine.ApplyNormal(d.meta(), nil); err != nil {
		d.t.Fatal(err)
	}
}

// read records an as-of read at T, and the same read answered from the
// applied state, which is what a replica served with the closed timestamp
// alone. A refusal below the floor is recorded as refused.
func (d *asOfDriver) read(T hlc.Timestamp) error {
	d.t.Helper()
	machine := d.fixture.machine
	if floor, armed := machine.AsOfFloor(); armed {
		if floor.Less(d.floor) {
			d.t.Fatalf("window floor fell from %s to %s", d.floor, floor)
		}
		d.floor = floor
	}
	op := histcheck.Op{Kind: histcheck.KindSnapshotRead, Invoke: d.now(), TS: histcheck.Timestamp{WallTime: T.WallTime, Logical: T.Logical}, HasTS: true}
	applied := op
	var cut AsOfReadCut
	err := machine.DataReadCutAsOfInto(nil, T, machine.Applied(), &cut)
	switch {
	case errors.Is(err, ErrAsOfHistoryUnavailable):
		var refusal *AsOfHistoryUnavailableError
		if !errors.As(err, &refusal) || !T.Less(refusal.Floor) {
			d.t.Fatalf("refusal of %s = %v", T, err)
		}
		op.Outcome, op.HasTS = histcheck.Refused, false
	case err != nil:
		return err
	default:
		op.Outcome = histcheck.OK
		for _, key := range d.observed {
			relation, raw := replication.RelationID(1), []byte(key)
			collection := d.fixture.base.Table
			if strings.HasPrefix(key, "i:") {
				relation, raw, collection = 2, []byte(key[2:]), d.fixture.global.Table
			}
			value, found, readErr := cut.AppendRaw(relation, raw, nil)
			if readErr != nil {
				_ = cut.Close()
				return readErr
			}
			op.Reads = append(op.Reads, histcheck.Observation{Key: key, Value: string(value), Absent: !found})
			current, present, currentErr := collection.AppendRaw(nil, raw)
			if currentErr != nil {
				d.t.Fatal(currentErr)
			}
			applied.Reads = append(applied.Reads, histcheck.Observation{
				Key: key, Value: string(current), Absent: !present,
			})
		}
		if err := cut.Close(); err != nil {
			d.t.Fatal(err)
		}
	}
	op.Complete = d.now()
	op.ID = uint64(len(d.history.Ops))
	d.history.Ops = append(d.history.Ops, op)
	if op.Outcome == histcheck.OK {
		applied.Outcome, applied.Complete = histcheck.OK, op.Complete
		applied.ID = uint64(len(d.applied.Ops))
		d.applied.Ops = append(d.applied.Ops, applied)
	}
	return nil
}

// readClosure reads at the published closed timestamp.
func (d *asOfDriver) readClosure() {
	d.t.Helper()
	if err := d.read(d.fixture.machine.ClosedTimestamp()); err != nil {
		d.t.Fatal(err)
	}
}

// readRandom reads at a random T between the window floor and the closure,
// or, one time in four, between the arming clock and the closure, where it
// may fall below the floor.
func (d *asOfDriver) readRandom(rng *rand.Rand, armed hlc.Timestamp) {
	d.t.Helper()
	floor, _ := d.fixture.machine.AsOfFloor()
	if rng.Intn(4) == 0 {
		floor = armed
	}
	closure := d.fixture.machine.ClosedTimestamp()
	if closure.Less(floor) {
		return
	}
	T := closure
	if span := closure.WallTime - floor.WallTime; span > 0 {
		T = hlc.Timestamp{WallTime: floor.WallTime + rng.Int63n(span+1)}
		if T.Less(floor) {
			T = floor
		}
		if closure.Less(T) {
			T = closure
		}
	}
	if err := d.read(T); err != nil {
		d.t.Fatal(err)
	}
}

func checkHistory(t *testing.T, history *histcheck.History) histcheck.Result {
	t.Helper()
	result, err := histcheck.CheckHistory(history, histcheck.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func historyWitness(history *histcheck.History, result histcheck.Result) string {
	var lines strings.Builder
	for _, violation := range result.Violations {
		lines.WriteString(history.Witness(violation))
		lines.WriteByte('\n')
	}
	return lines.String()
}

// runAsOfInterleaving drives the interleaving the closed timestamp alone
// cannot serve exactly:
//   - X prepares at p_X; Y prepares later at p_Y, then commits and releases
//     at s_Y = p_Y while X stays prepared, so y is applied above the closure
//     p_X.Prev();
//   - X then commits at s_X with p_X <= s_X < s_Y, as a timestamp carried
//     from another participant, so its entry's commit clock is above s_X;
//   - plain writes before, between and after, most of them rewriting one hot
//     key.
//
// After every step it reads at the closure and at random T up to the
// closure; after X's release it also reads at s_X, where a version stamped
// with the entry's commit clock instead of s_X would be undone. With a small
// pool the window evicts, and reads below the floor are refused.
func runAsOfInterleaving(t *testing.T, seed int64, pool *beforeImagePool, batch bool) *asOfDriver {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	d := newAsOfDriver(t, 4)
	d.batch = batch
	if pool != nil {
		d.fixture.machine.options.beforeImagePool = pool
	}
	armed, err := d.fixture.machine.ArmAsOf()
	if err != nil {
		t.Fatal(err)
	}
	reads := func() {
		d.readClosure()
		for range 3 {
			d.readRandom(rng, armed)
		}
	}
	x, y, other, hot := d.keys[0], d.keys[1], d.keys[2], d.keys[3]
	d.put(x)
	d.put(y)
	d.put(hot)
	reads()
	X, ok := d.prepare(x)
	if !ok {
		t.Fatal("X voted no")
	}
	reads()
	d.put(other)
	d.put(hot)
	reads()
	Y, ok := d.prepare(y)
	if !ok {
		t.Fatal("Y voted no")
	}
	reads()
	sY := d.pending[Y].prepare
	d.commit(Y, sY)
	reads()
	d.put(other)
	for range 6 {
		d.put(hot)
		reads()
	}
	d.directBatch(other, hot, y)
	reads()
	sX := d.pending[X].prepare.Next()
	if !sX.Less(sY) {
		t.Fatalf("s_X %s is not below s_Y %s", sX, sY)
	}
	d.commit(X, sX)
	reads()
	if err := d.read(sX); err != nil {
		t.Fatal(err)
	}
	d.put(x)
	d.put(hot)
	reads()
	// At the arming clock every key was absent; after eviction the answer
	// needs records the window no longer holds.
	if err := d.read(armed); err != nil {
		t.Fatal(err)
	}
	return d
}

// TestAsOfRandomSchedulesPassTheHistoryChecker drives seeded random
// schedules with the operation mix of internal/snapshotmodel's workload,
// reduced to one replica of one group: plain writes on the single-entry
// and batch paths, batches of direct single-target transactions, prepares,
// commits at a carried timestamp anywhere at or
// above the prepare (below or above the group's clock), aborts, idle ticks,
// reopens (the window is lost and the floor restarts at the commit clock),
// and as-of reads at the closure and at random T. Every history must pass
// the checker. snapshotmodel exports only whole-system runs, not a schedule
// a single Machine can replay, so the generator lives here.
func TestAsOfRandomSchedulesPassTheHistoryChecker(t *testing.T) {
	seeds := int64(12)
	if testing.Short() {
		seeds = 3
	}
	for seed := int64(1); seed <= seeds; seed++ {
		rng := rand.New(rand.NewSource(seed))
		d := newAsOfDriver(t, 5)
		pool := testBeforeImagePool()
		if seed%3 == 0 {
			pool = nil // the process pool: no eviction
		}
		d.fixture.machine.options.beforeImagePool = pool
		armed, err := d.fixture.machine.ArmAsOf()
		if err != nil {
			t.Fatal(err)
		}
		reopens := 0
		for step := 0; step < 120; step++ {
			free := make([]string, 0, len(d.keys))
			for _, key := range d.keys {
				if _, held := d.intents[key]; !held {
					free = append(free, key)
				}
			}
			switch choice := rng.Intn(20); {
			case choice < 7 && len(free) != 0:
				d.batch = rng.Intn(2) == 0
				d.put(free[rng.Intn(len(free))])
			case choice < 10 && len(free) != 0 && len(d.pending) < 3:
				keys := []string{free[rng.Intn(len(free))]}
				if other := free[rng.Intn(len(free))]; other != keys[0] && rng.Intn(2) == 0 {
					keys = append(keys, other)
				}
				d.prepare(keys...)
			case choice < 13 && len(d.pending) != 0:
				for id, transaction := range d.pending {
					if rng.Intn(6) == 0 {
						d.abort(id)
						break
					}
					// A carried commit timestamp at or above the prepare,
					// up to a few entries past the group's clock.
					clock := d.fixture.machine.CommitClock()
					span := clock.WallTime - transaction.prepare.WallTime + 5000
					s := hlc.Timestamp{WallTime: transaction.prepare.WallTime + rng.Int63n(span)}
					if s.Less(transaction.prepare) {
						s = transaction.prepare
					}
					d.commit(id, s)
					break
				}
			case choice < 14:
				d.tick(int64(1 + rng.Intn(200_000)))
			case choice < 16 && len(free) > 1:
				rng.Shuffle(len(free), func(i, j int) { free[i], free[j] = free[j], free[i] })
				d.directBatch(free[:2+rng.Intn(len(free)-1)]...)
			case choice < 15 && reopens < 2 && step > 20:
				reopens++
				reopened := reopenRelationBundleFixture(t, d.fixture)
				reopened.options.beforeImagePool = pool
				d.fixture.machine, d.floor = reopened, hlc.Timestamp{}
				armed, err = reopened.ArmAsOf()
				if err != nil {
					t.Fatal(err)
				}
			default:
				if rng.Intn(2) == 0 {
					d.readClosure()
				} else {
					d.readRandom(rng, armed)
				}
			}
		}
		for id := range d.pending {
			d.commit(id, d.pending[id].prepare)
		}
		d.readClosure()
		d.readRandom(rng, armed)
		result := checkHistory(t, &d.history)
		if len(result.Violations) != 0 || len(result.Inconclusive) != 0 {
			t.Fatalf("seed %d:\n%s%v", seed, historyWitness(&d.history, result), result.Inconclusive)
		}
	}
}

// TestAsOfMutationsAreCaught injects each named defect into the window and
// requires the history checker to catch it on the interleaving:
//   - versioning a release at its entry's commit clock instead of its
//     commit timestamp undoes x at T = s_X;
//   - leaving index relations unrecorded shows Y's index entry above the
//     closure;
//   - admitting reads below the floor answers from evicted history;
//   - answering without undo is the closed timestamp alone.
//
// Committing staging before persist cannot be observed by a read (the
// failed persist poisons the machine); TestAsOfRecordsOnlyAfterPersist
// catches it, as its own subtest here shows.
func TestAsOfMutationsAreCaught(t *testing.T) {
	for _, test := range []struct {
		name  string
		fault beforeImageFault
		pool  bool
	}{
		{"version timestamp is the entry commit clock", beforeImageFaultAfterCommitClock, false},
		{"index relations unrecorded", beforeImageFaultSkipIndexRelations, false},
		{"floor ignored", beforeImageFaultIgnoreFloor, true},
		{"undo disabled", beforeImageFaultNoUndo, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			beforeImageFaultInjected = test.fault
			defer func() { beforeImageFaultInjected = beforeImageFaultNone }()
			for _, batch := range []bool{false, true} {
				var pool *beforeImagePool
				if test.pool {
					pool = testBeforeImagePool()
				}
				d := runAsOfInterleaving(t, 1, pool, batch)
				result := checkHistory(t, &d.history)
				if !result.Has(histcheck.SnapshotInconsistent) {
					t.Fatalf("batch=%v: the checker missed the defect: %v", batch, result.Violations)
				}
			}
		})
	}
	t.Run("staging committed before persist", func(t *testing.T) {
		beforeImageFaultInjected = beforeImageFaultCommitBeforePersist
		defer func() { beforeImageFaultInjected = beforeImageFaultNone }()
		for _, batch := range []bool{false, true} {
			d := newAsOfDriver(t, 1)
			d.batch = batch
			machine := d.fixture.machine
			if _, err := machine.ArmAsOf(); err != nil {
				t.Fatal(err)
			}
			d.put("asof-0")
			records := machine.beforeImages.recordCount()
			meta, encoded := d.encodedPut("asof-0")
			restore := durable.InstallCheckpointGroupDecisionAppendFaultForFacadeTest()
			if batch {
				_, _, _ = machine.ApplyNormalBatch([]raftmodel.NormalApply{{Meta: meta, Data: encoded}}, make([][32]byte, 1))
			} else {
				_, _ = machine.ApplyNormal(meta, encoded)
			}
			restore()
			if machine.beforeImages.recordCount() == records {
				t.Fatalf("batch=%v: the defect left no record for TestAsOfRecordsOnlyAfterPersist to catch", batch)
			}
		}
	})
}

// TestAsOfReadsPassTheHistoryChecker is step 5's machine-level proof:
//   - as-of reads at the closure and at random T up to the closure, through
//     the interleaving above, on the single-entry and the batch apply paths,
//     pass the checker;
//   - the same reads answered from the applied state, as a replica answered
//     with the closed timestamp alone, show y above the closure, and the
//     checker names the snapshot inconsistency.
func TestAsOfReadsPassTheHistoryChecker(t *testing.T) {
	for _, batch := range []bool{false, true} {
		d := runAsOfInterleaving(t, 1, nil, batch)
		if result := checkHistory(t, &d.history); len(result.Violations) != 0 || len(result.Inconclusive) != 0 {
			t.Fatalf("as-of reads, batch=%v:\n%s%v", batch, historyWitness(&d.history, result), result.Inconclusive)
		}
		result := checkHistory(t, &d.applied)
		if !result.Has(histcheck.SnapshotInconsistent) {
			t.Fatalf("reads of the applied state passed the checker: %v", result.Violations)
		}
		if !batch {
			t.Logf("reads of the applied state are caught, first of %d:\n%s",
				len(result.Violations), d.applied.Witness(result.Violations[0]))
		}
	}
}

// testBeforeImagePool is a pool of three 512-byte segments: a handful of
// records each, so the interleaving evicts.
func testBeforeImagePool() *beforeImagePool {
	return newBeforeImagePool(3*(512+4*beforeImageIndexCapacity(512)), 512)
}

// TestAsOfReadsWithEvictionPassTheHistoryChecker runs the interleaving with
// a tiny pool, so the window evicts its oldest segments and raises its
// floor: reads below the floor are refused, never answered wrong, and the
// floor never falls.
func TestAsOfReadsWithEvictionPassTheHistoryChecker(t *testing.T) {
	refused := 0
	for seed := int64(1); seed <= 6; seed++ {
		d := runAsOfInterleaving(t, seed, testBeforeImagePool(), seed%2 == 0)
		for _, op := range d.history.Ops {
			if op.Outcome == histcheck.Refused {
				refused++
			}
		}
		if result := checkHistory(t, &d.history); len(result.Violations) != 0 || len(result.Inconclusive) != 0 {
			t.Fatalf("seed %d:\n%s%v", seed, historyWitness(&d.history, result), result.Inconclusive)
		}
	}
	if refused == 0 {
		t.Fatal("no read fell below the floor; the pool did not evict")
	}
}
