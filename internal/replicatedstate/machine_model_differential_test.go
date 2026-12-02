package replicatedstate

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// The differential harness drives one two-relation checkpoint bundle through
// a seeded mix of normal-path commands and compares every read lane with a
// plain map model after every step. The run is a pure function of the seed:
// the machine is deterministic and every random choice comes from the seeded
// source. A failure names the seed, the first step whose reads diverged, and
// the recent step log.
//
// Odd seeds run two JSON relations; even seeds run a JSON relation and a
// unique single-locator global index. Every entry carries a deterministic
// wall stamp, so commit and closed timestamps are functions of the log.
//
// Steps: data commands from several sessions (blind puts and deletes, and the
// conditional kinds; claims, digest replaces and deletes on the global
// index) over overlapping key windows, exact retries, empty entries, session
// opens, execution-pin acquire and release, fused single-group transactions
// (begin-prepare, commit decision at a carried timestamp below or above the
// prepare, apply-release, abort-release), all applied through randomly sized
// ApplyNormalBatch runs and single applies; explicit group checkpoints;
// snapshots and data cuts held open across later steps and compared with the
// model at their cut; close and reopen; a crash image (copy the files,
// recover the copy, compare at its recovered cut, replay the log suffix,
// compare); and a crash inside a checkpoint or an apply phase after which
// the run continues on the recovered copy.
//
// Read lanes: point reads (refused with ErrTransactionIntentActive on a key
// under a prepared intent), one batch point read and a current data cut
// (both refused while any intent is live), a snapshot, the base relation's
// local index, execution-pin lookups and the active-pin scan, and the point
// reads again. The closed timestamp never passes the commit clock, never
// regresses along the log, is the same whenever an index is reached again,
// stays below every live prepare, and lies below the commit timestamp of
// every transaction that applies later.
//
// VIBEDB_MACHINE_MODEL_SEEDS=<n> runs seeds 1..n (default 4; 2 with -short
// or -race), VIBEDB_MACHINE_MODEL_STEPS=<n> sets the steps per seed (default
// 120; 60 with -short or -race), and VIBEDB_MACHINE_MODEL_SEED=<s> runs only
// seed s.

const (
	machineModelKeys      = 48
	machineModelEmails    = 6
	machineModelRelations = 2
	machineModelPinTerm   = executionpin.MaxLeaseTermNanos / 2
)

type machineModelPinStatus uint8

const (
	machineModelPinActive machineModelPinStatus = iota + 1
	machineModelPinReleased
)

// machineModelState is the expected replicated contents at one applied index.
type machineModelState struct {
	rows [machineModelRelations]map[string]string
	pins map[executionpin.PinID]machineModelPinStatus
	// intents are the base-relation keys a prepared, not yet released
	// transaction holds.
	intents map[string]bool
}

func newMachineModelState() machineModelState {
	var state machineModelState
	for relation := range state.rows {
		state.rows[relation] = make(map[string]string)
	}
	state.pins = make(map[executionpin.PinID]machineModelPinStatus)
	state.intents = make(map[string]bool)
	return state
}

func (s machineModelState) clone() machineModelState {
	var out machineModelState
	for relation := range s.rows {
		out.rows[relation] = maps.Clone(s.rows[relation])
	}
	out.pins = maps.Clone(s.pins)
	out.intents = maps.Clone(s.intents)
	return out
}

// apply evaluates one data command. Every conditional mutation names a key
// that no other mutation of the same relation in the command touches, so the
// pre-command row is the row it compares against under any evaluation
// order. A failed condition rejects the whole command; codes lists the result
// codes of the failed conditions, one of which the rejection must report.
// global says relation 2 is a unique single-locator global index.
func (s machineModelState) apply(batches []replication.RelationMutationBatch, global bool) (
	next machineModelState, applied bool, codes []uint32,
) {
	for _, batch := range batches {
		for _, mutation := range batch.Mutations {
			if batch.Relation == 1 && s.intents[string(mutation.Key)] {
				// A prepared transaction's intent refuses the whole command.
				return s, false, []uint32{ResultIntentBusy}
			}
		}
	}
	next = s.clone()
	failed := false
	for _, batch := range batches {
		before := s.rows[batch.Relation-1]
		rows := next.rows[batch.Relation-1]
		for _, mutation := range batch.Mutations {
			key, value := string(mutation.Key), string(mutation.Value)
			current, present := before[key]
			matches := present && uint64(len(current)) == mutation.ExpectedValueLength &&
				sha256.Sum256([]byte(current)) == mutation.ExpectedValueDigest
			switch mutation.Kind {
			case replication.MutationPut:
				rows[key] = value
			case replication.MutationDelete:
				delete(rows, key)
			case replication.MutationPutAbsent:
				if present {
					failed, codes = true, append(codes, ResultKeyExists)
				} else {
					rows[key] = value
				}
			case replication.MutationPutPresent:
				if present {
					rows[key] = value
				}
			case replication.MutationPutIfAbsent:
				if !present {
					rows[key] = value
				}
			case replication.MutationPutAbsentOrEqual:
				if present && current != value {
					// On a unique global index another row owns the entry.
					code := ResultIndexConflict
					if global && batch.Relation == 2 {
						code = ResultUniqueIndexViolation
					}
					failed, codes = true, append(codes, code)
				} else {
					rows[key] = value
				}
			case replication.MutationPutDigestEqual:
				if !matches {
					failed, codes = true, append(codes, ResultIndexConflict)
				} else {
					rows[key] = value
				}
			case replication.MutationDeleteDigestEqual:
				// Deleting an absent row is an applied no-op whatever the
				// expected digest (apply.go: a missing row skips the compare).
				if present && !matches {
					failed, codes = true, append(codes, ResultIndexConflict)
				} else {
					delete(rows, key)
				}
			default:
				panic(fmt.Sprintf("machine model: unmodelled mutation kind %d", mutation.Kind))
			}
		}
	}
	if failed {
		return s, false, codes
	}
	return next, true, nil
}

type machineModelSession struct {
	prototype replication.Command
	next      uint64
	last      []byte
}

type machineModelPin struct {
	binding  executionpin.Binding
	id       executionpin.PinID
	acquire  []byte
	released bool
	// The release proof inputs, read from the acquire completion.
	certificate executionpin.Digest
	leaseExpiry uint64
	revision    uint64
}

// machineModelExpect is the completion a command must report once applied.
type machineModelExpect struct {
	command []byte
	applied bool
	codes   []uint32
	label   string
	// supersededAt is a later entry of the same transaction role, after
	// which the completion lookup answers for that entry instead.
	supersededAt uint64
}

type machineModelTxnState uint8

const (
	machineModelTxnPrepared machineModelTxnState = iota + 1
	machineModelTxnDecided
	machineModelTxnReleased
	machineModelTxnAborted
)

// machineModelTxn is one fused single-group transaction: this group is its
// coordinator and its only target.
type machineModelTxn struct {
	id    distributedtxn.ID
	key   string
	value string
	state machineModelTxnState
	// beginIndex is the entry that prepared it; prepare is learned from the
	// replicated target control once that entry applied.
	beginIndex uint64
	prepare    hlc.Timestamp
	carried    hlc.Timestamp
	// release is the entry that apply- or abort-released it.
	release uint64
}

type machineModelHeld struct {
	snapshot *ReadSnapshot
	cut      *DataReadCut
	applied  uint64
}

type machineModelDriver struct {
	t       *testing.T
	seed    int64
	random  *rand.Rand
	fixture relationBundleFixture
	closers []func()
	// global says relation 2 is a unique global index.
	global bool

	model    machineModelState
	history  map[uint64]machineModelState
	entries  map[uint64][]byte
	next     uint64
	sessions []*machineModelSession
	pinOwner *machineModelSession
	pins     []*machineModelPin
	expects  map[uint64]machineModelExpect
	held     []machineModelHeld
	txns     []*machineModelTxn
	// closures is the closed timestamp the machine published at each
	// applied index, the first time it was observed there.
	closures map[uint64]hlc.Timestamp

	step     int
	trace    []string
	pending  []string
	counters map[string]int
}

func machineModelEnvInt(t *testing.T, name string, fallback int) int {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 {
		t.Fatalf("%s=%q is not a positive integer", name, raw)
	}
	return value
}

func TestMachineBundleMatchesModelAcrossReadLanesAndRecovery(t *testing.T) {
	defaultSeeds, defaultSteps := 4, 120
	if testing.Short() || raceDetectorEnabled {
		defaultSeeds, defaultSteps = 2, 60
	}
	steps := machineModelEnvInt(t, "VIBEDB_MACHINE_MODEL_STEPS", defaultSteps)
	var seeds []int64
	if raw := os.Getenv("VIBEDB_MACHINE_MODEL_SEED"); raw != "" {
		seed, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			t.Fatalf("VIBEDB_MACHINE_MODEL_SEED=%q", raw)
		}
		seeds = []int64{seed}
	} else {
		for seed := 1; seed <= machineModelEnvInt(t, "VIBEDB_MACHINE_MODEL_SEEDS", defaultSeeds); seed++ {
			seeds = append(seeds, int64(seed))
		}
	}
	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			driver := newMachineModelDriver(t, seed)
			defer driver.closeHeld()
			for driver.step = 0; driver.step < steps; driver.step++ {
				driver.runStep()
				driver.verify("after step")
			}
			t.Logf("seed %d: %d steps, applied %d, counters %v",
				seed, steps, driver.fixture.machine.Applied(), driver.counters)
		})
	}
}

// machineModelBaseWall and machineModelTick stamp every generated entry with
// a deterministic wall time, so the commit clock, prepare and commit
// timestamps and the closed timestamp are functions of the log.
const (
	machineModelBaseWall = int64(1_900_000_000_000_000_000)
	machineModelTick     = int64(1_000_000)
)

// meta is the apply metadata of log entry index. The fixture applied the
// bootstrap and the first session open, at 1 and 2, unstamped.
func (d *machineModelDriver) meta(index uint64) raftmodel.ApplyMeta {
	if index <= 2 {
		return normalMeta(index)
	}
	return wallStampedMeta(index, machineModelBaseWall+int64(index)*machineModelTick)
}

// newMachineModelDriver runs odd seeds on two JSON relations and even seeds
// on a JSON relation plus a unique single-locator global index, the shape of
// newRelationBundleFixture.
func newMachineModelDriver(t *testing.T, seed int64) *machineModelDriver {
	global := seed%2 == 0
	fixture := newMultiJSONRelationBundleFixture(t, true)
	if global {
		fixture = newRelationBundleFixture(t, true)
	}
	driver := &machineModelDriver{
		t: t, seed: seed, random: rand.New(rand.NewSource(seed)), fixture: fixture, global: global,
		model: newMachineModelState(), history: make(map[uint64]machineModelState),
		entries: make(map[uint64][]byte), next: 3,
		expects: make(map[uint64]machineModelExpect), counters: make(map[string]int),
		closures: make(map[uint64]hlc.Timestamp),
	}
	driver.closers = append(driver.closers, driver.closeFixtureFunc(fixture))
	// The fixture installed the bootstrap at index 1 and opened the stable
	// session at index 2; both are part of the replayable log.
	initial := commandValue(fixture.binding, 1)
	driver.entries[2] = encodeCommand(t, sessionOpenFor(initial))
	driver.history[1] = driver.model.clone()
	driver.history[2] = driver.model.clone()
	driver.sessions = append(driver.sessions, &machineModelSession{prototype: initial, next: 2})
	// One more data session and the execution-pin controller session.
	driver.openSession(commandValue(fixture.binding, 1), 101)
	pinClient := id128(0xd0)
	driver.pinOwner = driver.openSession(executionPinSessionPrototype(fixture.binding, pinClient), 0)
	driver.applyPending(false)
	return driver
}

func (d *machineModelDriver) fatalf(format string, args ...any) {
	d.t.Helper()
	start := max(0, len(d.trace)-12)
	d.t.Fatalf("seed %d step %d: %s\nrecent steps (VIBEDB_MACHINE_MODEL_SEED=%d reproduces):\n  %s",
		d.seed, d.step, fmt.Sprintf(format, args...), d.seed, strings.Join(d.trace[start:], "\n  "))
}

func (d *machineModelDriver) note(format string, args ...any) {
	d.trace = append(d.trace, fmt.Sprintf("step %d: ", d.step)+fmt.Sprintf(format, args...))
}

// openSession appends one session open; data sessions get a distinct client.
func (d *machineModelDriver) openSession(prototype replication.Command, client byte) *machineModelSession {
	if client != 0 {
		prototype.ClientID = id128(client)
	}
	index := d.append(encodeCommand(d.t, sessionOpenFor(prototype)), machineModelExpect{})
	prototype.ClientEpoch = index
	session := &machineModelSession{prototype: prototype, next: 2}
	if prototype.AuthorityClass != replication.CommandAuthorityExecutionPin {
		d.sessions = append(d.sessions, session)
	}
	d.counters["session-open"]++
	return session
}

// append assigns the next Raft index to one entry and records the model at
// that index. Every entry's effect on the model is decided here, before it
// reaches the machine.
func (d *machineModelDriver) append(data []byte, expect machineModelExpect) uint64 {
	index := d.next
	d.next++
	d.entries[index] = data
	if expect.command != nil {
		d.expects[index] = expect
	}
	d.history[index] = d.model.clone()
	return index
}

func (d *machineModelDriver) dataCommand(session *machineModelSession, batches []replication.RelationMutationBatch) []byte {
	command := session.prototype
	command.ClientSequence = session.next
	command.Fingerprint = sha256.Sum256([]byte(fmt.Sprintf("model-%d-%d-%x", d.seed, d.next, session.prototype.ClientID)))
	command.Batches = batches
	session.next++
	encoded := encodeCommand(d.t, command)
	session.last = encoded
	return encoded
}

func (d *machineModelDriver) key(index int) []byte {
	return []byte(fmt.Sprintf("k-%03d", index%machineModelKeys))
}

func (d *machineModelDriver) document(relation int) []byte {
	// Canonical JSON: keys sorted, no whitespace. Padding moves rows across
	// inline, overflow, and overlay-absorb sizes.
	return []byte(fmt.Sprintf(`{"email":"e%d","n":%d,"p":"%s"}`,
		d.random.Intn(machineModelEmails), d.next*16+uint64(relation),
		strings.Repeat("x", d.random.Intn(300))))
}

// mutations draws one relation batch over a window of keys that overlaps the
// previous commands' windows. Blind puts and deletes may repeat a key inside
// the batch; a conditional mutation's key is touched by nothing else in it.
func (d *machineModelDriver) mutations(relation int, rows map[string]string) []replication.Mutation {
	const (
		untouched = iota
		blind
		conditional
	)
	touched := make(map[string]int)
	count := 1 + d.random.Intn(6)
	base := d.random.Intn(machineModelKeys)
	var out []replication.Mutation
	for i := 0; i < count; i++ {
		key := d.key(base + i*7)
		if d.random.Intn(5) == 0 && len(out) != 0 {
			// Revisit an earlier key of this batch.
			key = out[d.random.Intn(len(out))].Key
		}
		name := string(key)
		if touched[name] == conditional {
			continue
		}
		mutation := replication.Mutation{Key: key}
		if touched[name] == untouched && d.random.Intn(3) == 0 {
			current, present := rows[name]
			kinds := []replication.MutationKind{
				replication.MutationPutAbsent, replication.MutationPutPresent,
				replication.MutationPutIfAbsent, replication.MutationPutAbsentOrEqual,
				replication.MutationPutDigestEqual, replication.MutationDeleteDigestEqual,
			}
			mutation.Kind = kinds[d.random.Intn(len(kinds))]
			if mutation.Kind != replication.MutationDeleteDigestEqual {
				mutation.Value = d.document(relation)
			}
			if mutation.Kind == replication.MutationPutAbsentOrEqual && present && d.random.Intn(2) == 0 {
				mutation.Value = []byte(current)
			}
			if mutation.Kind == replication.MutationPutDigestEqual ||
				mutation.Kind == replication.MutationDeleteDigestEqual {
				expected := current
				if !present || d.random.Intn(4) == 0 {
					expected = `{"stale":true}`
				}
				mutation.ExpectedValueLength = uint64(len(expected))
				mutation.ExpectedValueDigest = sha256.Sum256([]byte(expected))
			}
			touched[name] = conditional
			out = append(out, mutation)
			continue
		}
		if d.random.Intn(4) == 0 {
			mutation.Kind = replication.MutationDelete
		} else {
			mutation.Kind = replication.MutationPut
			mutation.Value = d.document(relation)
		}
		touched[name] = blind
		out = append(out, mutation)
	}
	return out
}

// globalMutations draws one batch for a unique single-locator global index:
// claims, digest-compared replaces and deletes, each key at most once, with
// locators from a small set so equal and conflicting claims both occur.
func (d *machineModelDriver) globalMutations(rows map[string]string) []replication.Mutation {
	count := 1 + d.random.Intn(4)
	base := d.random.Intn(machineModelKeys)
	seen := make(map[string]bool)
	var out []replication.Mutation
	for i := 0; i < count; i++ {
		key := d.key(base + i*5)
		if seen[string(key)] {
			continue
		}
		seen[string(key)] = true
		current, present := rows[string(key)]
		locator := []byte(fmt.Sprintf(`["doc-%d"]`, d.random.Intn(3)))
		mutation := replication.Mutation{Key: key}
		switch d.random.Intn(3) {
		case 0:
			mutation.Kind, mutation.Value = replication.MutationPutAbsentOrEqual, locator
		case 1:
			mutation.Kind, mutation.Value = replication.MutationPutDigestEqual, locator
		default:
			mutation.Kind = replication.MutationDeleteDigestEqual
		}
		if mutation.Kind != replication.MutationPutAbsentOrEqual {
			expected := current
			if !present || d.random.Intn(4) == 0 {
				expected = `["stale"]`
			}
			mutation.ExpectedValueLength = uint64(len(expected))
			mutation.ExpectedValueDigest = sha256.Sum256([]byte(expected))
		}
		out = append(out, mutation)
	}
	return out
}

func (d *machineModelDriver) generateWrites() {
	count := 1 + d.random.Intn(6)
	for i := 0; i < count; i++ {
		switch roll := d.random.Intn(20); {
		case roll == 0:
			d.append(nil, machineModelExpect{})
			d.counters["empty"]++
			continue
		case roll == 1:
			session := d.sessions[d.random.Intn(len(d.sessions))]
			if session.last != nil {
				d.append(session.last, machineModelExpect{})
				d.counters["retry"]++
				continue
			}
		}
		session := d.sessions[d.random.Intn(len(d.sessions))]
		var batches []replication.RelationMutationBatch
		for relation := 1; relation <= machineModelRelations; relation++ {
			if len(batches) != 0 && d.random.Intn(2) == 0 {
				continue
			}
			var mutations []replication.Mutation
			if relation == 2 && d.global {
				mutations = d.globalMutations(d.model.rows[1])
			} else {
				mutations = d.mutations(relation, d.model.rows[relation-1])
			}
			if len(mutations) == 0 {
				continue
			}
			batches = append(batches, replication.RelationMutationBatch{
				Relation: replication.RelationID(relation), Mutations: mutations,
			})
		}
		if len(batches) == 0 {
			continue
		}
		next, applied, codes := d.model.apply(batches, d.global)
		d.model = next
		command := d.dataCommand(session, batches)
		d.append(command, machineModelExpect{command: command, applied: applied, codes: codes,
			label: fmt.Sprintf("data client=%x seq=%d %s", session.prototype.ClientID[:1], session.next-1,
				machineModelDescribe(batches, d.history[d.next-1]))})
		if applied {
			d.counters["applied"]++
		} else {
			d.counters["rejected"]++
		}
	}
}

// machineModelDescribe names each mutation's kind and key, and whether the
// key had a row before the command.
func machineModelDescribe(batches []replication.RelationMutationBatch, before machineModelState) string {
	var parts []string
	for _, batch := range batches {
		for _, mutation := range batch.Mutations {
			_, present := before.rows[batch.Relation-1][string(mutation.Key)]
			parts = append(parts, fmt.Sprintf("r%d:%s:kind%d:present=%v",
				batch.Relation, mutation.Key, mutation.Kind, present))
		}
	}
	return "[" + strings.Join(parts, " ") + "]"
}

func (d *machineModelDriver) pinBinding(ordinal int) executionpin.Binding {
	binding := executionPinTestBinding()
	binding.RequestKey = testExecutionPinRequestKey(byte(ordinal + 1))
	binding.RequestDigest[1] = byte(ordinal + 1)
	return binding
}

func (d *machineModelDriver) generatePin() {
	client := d.pinOwner.prototype.ClientID
	var active []*machineModelPin
	for _, pin := range d.pins {
		if !pin.released && pin.certificate != (executionpin.Digest{}) {
			active = append(active, pin)
		}
	}
	if len(active) != 0 && d.random.Intn(2) == 0 {
		pin := active[d.random.Intn(len(active))]
		release := executionpin.Command{
			Operation: executionpin.OperationRelease, Binding: pin.binding, PinID: pin.id,
			AuthorityNode: executionpin.ID(client), AuthorityGeneration: 7,
			ExpectedController: executionpin.ID(id128(0xe0)), ExpectedControllerEpoch: 1,
			ExpectedLeaseExpiry: pin.leaseExpiry, ExpectedLeaseRevision: pin.revision,
			PrepareTerminalDigest:    executionpin.Digest(sha256.Sum256([]byte(fmt.Sprintf("terminal-%x", pin.id)))),
			AcquireCertificateDigest: pin.certificate,
		}
		command := executionPinCommand(d.fixture.binding, client, d.pinOwner.prototype.ClientEpoch, d.pinOwner.next, release)
		d.pinOwner.next++
		pin.released = true
		d.model.pins[pin.id] = machineModelPinReleased
		d.append(command, machineModelExpect{command: command, applied: true, label: "pin release"})
		d.counters["pin-release"]++
		return
	}
	if len(d.pins) >= 32 {
		return
	}
	binding := d.pinBinding(len(d.pins))
	id, err := executionpin.DerivePinID(binding)
	if err != nil {
		d.fatalf("derive pin: %v", err)
	}
	acquire := executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: id,
		AuthorityNode: executionpin.ID(client), AuthorityGeneration: 7,
		NextController: executionpin.ID(id128(0xe0)), NextControllerEpoch: 1,
		// The expiry is on the replicated commit clock, read when the
		// command is generated: the run stays a function of the seed.
		NextLeaseExpiry: uint64(d.fixture.machine.CommitClock().WallTime) + machineModelPinTerm,
	}
	command := executionPinCommand(d.fixture.binding, client, d.pinOwner.prototype.ClientEpoch, d.pinOwner.next, acquire)
	d.pinOwner.next++
	d.pins = append(d.pins, &machineModelPin{binding: binding, id: id, acquire: command})
	d.model.pins[id] = machineModelPinActive
	d.append(command, machineModelExpect{command: command, applied: true, label: "pin acquire"})
	d.counters["pin-acquire"]++
}

// generateTxn advances one fused transaction a step: begin (prepare an
// intent on a base-relation key), commit decision at a carried timestamp,
// apply-release, or abort-release of a prepared one.
func (d *machineModelDriver) generateTxn() {
	fixture := d.fixture
	var prepared, decided []*machineModelTxn
	for _, txn := range d.txns {
		switch txn.state {
		case machineModelTxnPrepared:
			prepared = append(prepared, txn)
		case machineModelTxnDecided:
			decided = append(decided, txn)
		}
	}
	roll := d.random.Intn(4)
	switch {
	case roll == 0 && len(decided) != 0:
		txn := decided[d.random.Intn(len(decided))]
		command := applyReleaseCommand(d.t, fixture, txn.id, d.txnCommit(txn))
		txn.state = machineModelTxnReleased
		d.model.rows[0][txn.key] = txn.value
		delete(d.model.intents, txn.key)
		txn.release = d.append(command, machineModelExpect{command: command, applied: true,
			label: fmt.Sprintf("txn %x apply-release %s", txn.id[:2], txn.key)})
		d.counters["txn-release"]++
	case roll == 1 && len(prepared) != 0:
		txn := prepared[d.random.Intn(len(prepared))]
		command := transactionCompletionCommand(d.t, fixture.binding,
			fusedTargetControl(d.t, fixture, txn.id, distributedtxn.ReplicatedAbortReleaseTarget, 2, nil), nil)
		txn.state = machineModelTxnAborted
		delete(d.model.intents, txn.key)
		txn.release = d.append(command, machineModelExpect{command: command, applied: true,
			label: fmt.Sprintf("txn %x abort-release %s", txn.id[:2], txn.key)})
		d.counters["txn-abort"]++
	case roll == 2 && len(prepared) != 0:
		txn := prepared[d.random.Intn(len(prepared))]
		// The carried timestamp is another participant's prepare: below or
		// above this group's own.
		txn.carried = hlc.Timestamp{WallTime: txn.prepare.WallTime - machineModelTick +
			d.random.Int63n(4*machineModelTick)}
		command := commitDecisionCommand(d.t, fixture, txn.id, txn.carried)
		txn.state = machineModelTxnDecided
		decided := d.append(command, machineModelExpect{command: command, applied: true,
			label: fmt.Sprintf("txn %x commit %s", txn.id[:2], txn.key)})
		// The decision is the coordinator role's next command: the begin's
		// completion is no longer the one a lookup returns.
		begin := d.expects[txn.beginIndex]
		begin.supersededAt = decided
		d.expects[txn.beginIndex] = begin
		d.counters["txn-decide"]++
	default:
		if len(prepared)+len(decided) >= 3 {
			return
		}
		var free []string
		for index := 0; index < machineModelKeys; index++ {
			if key := string(d.key(index)); !d.model.intents[key] {
				free = append(free, key)
			}
		}
		txn := &machineModelTxn{
			id:    distributedtxn.ID{0x7a, byte(len(d.txns) >> 8), byte(len(d.txns)), byte(d.seed)},
			key:   free[d.random.Intn(len(free))],
			value: string(d.document(1)),
			state: machineModelTxnPrepared,
		}
		command := machineModelTxnBegin(d.t, fixture, txn.id, txn.key, txn.value)
		d.model.intents[txn.key] = true
		txn.beginIndex = d.append(command, machineModelExpect{command: command, applied: true,
			label: fmt.Sprintf("txn %x begin %s", txn.id[:2], txn.key)})
		d.txns = append(d.txns, txn)
		d.counters["txn-begin"]++
	}
}

// txnCommit is the timestamp the decision records: the carried timestamp
// raised to this group's own prepare.
func (d *machineModelDriver) txnCommit(txn *machineModelTxn) hlc.Timestamp {
	if txn.carried.Less(txn.prepare) {
		return txn.prepare
	}
	return txn.carried
}

// learnTxns records each newly prepared transaction's prepare timestamp
// and checks each decided one's recorded commit timestamp.
func (d *machineModelDriver) learnTxns() {
	for _, txn := range d.txns {
		if txn.prepare.IsEmpty() && txn.beginIndex <= d.fixture.machine.Applied() {
			txn.prepare = readTransactionControl(d.t, d.fixture, distributedtxn.ReplicatedRoleTarget, txn.id).PrepareTimestamp
			if txn.prepare.IsEmpty() {
				d.fatalf("txn %x prepared without a prepare timestamp", txn.id[:2])
			}
		}
	}
}

// machineModelTxnBegin is a fused begin-prepare that puts value at key in
// the base relation.
func machineModelTxnBegin(t *testing.T, fixture relationBundleFixture, id distributedtxn.ID, key, value string) []byte {
	t.Helper()
	batches := []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{{
		Kind: replication.MutationPut, Key: []byte(key), Value: []byte(value),
	}}}}
	digest, err := replication.TransactionMutationDigest(batches)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := distributedtxn.AppendCoordinator(nil, distributedtxn.CoordinatorRecord{
		ID: id, State: distributedtxn.CoordinatorStaging, Revision: 1,
		CatalogGeneration: fixture.binding.SchemaGeneration, RecoveryDeadline: 1,
		Targets: []distributedtxn.TransactionTargetRef{{
			Distribution:         []byte(fixture.binding.Distribution),
			Shard:                []byte(fixture.binding.Shard),
			RoutingVersion:       fixture.binding.RoutingVersion,
			AllocationGeneration: fixture.binding.AllocationGeneration,
			OwnershipEpoch:       fixture.binding.OwnershipEpoch,
			AuthorityWitness:     transactionRouteAuthorityWitness(fixture.binding, fixture.machine.manifestDigest),
			MutationDigest:       digest, State: distributedtxn.TargetStaged,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedBeginPrepareCoordinator,
		ID: id, PayloadKind: distributedtxn.ReplicatedPayloadCoordinator, Payload: payload,
		Target: distributedtxn.TransactionTargetStage{
			CoordinatorGroup:            distributedtxn.ID(fixture.binding.GroupID),
			CoordinatorShardIncarnation: distributedtxn.ID(fixture.binding.ShardIncarnation),
			CoordinatorAllocation:       fixture.binding.AllocationGeneration,
			BucketBits:                  8,
			IntentScopes:                []distributedtxn.IntentScope{{Start: 0, End: 256}},
			MutationDigest:              digest,
		},
	}, batches)
}

// checkClosure checks the closed timestamp published at applied: it never
// passes the commit clock, never moves backwards along the log, is the same
// whenever the same index is reached again, stays below every prepared
// transaction's prepare timestamp, and lies below the commit timestamp of
// every transaction that applies later.
func (d *machineModelDriver) checkClosure(check *machineModelCheck, machine *Machine, applied uint64) {
	closed, clock := machine.ClosedTimestamp(), machine.CommitClock()
	if clock.Less(closed) {
		check.fail("closed timestamp", "%s above the commit clock %s", closed, clock)
	}
	if recorded, ok := d.closures[applied]; ok && recorded != closed {
		check.fail("closed timestamp", "%s at %d, published %s there before", closed, applied, recorded)
	}
	d.closures[applied] = closed
	for index := applied - 1; index > 2; index-- {
		if earlier, ok := d.closures[index]; ok {
			if closed.Less(earlier) {
				check.fail("closed timestamp", "%s at %d regressed below %s at %d", closed, applied, earlier, index)
			}
			break
		}
	}
	for _, txn := range d.txns {
		live := txn.beginIndex <= applied && (txn.release == 0 || txn.release > applied)
		if live && !txn.prepare.IsEmpty() && !closed.Less(txn.prepare) {
			check.fail("closed timestamp", "%s at %d not below txn %x prepared at %s", closed, applied, txn.id[:2], txn.prepare)
		}
		if txn.release > applied && txn.state == machineModelTxnReleased && !closed.Less(d.txnCommit(txn)) {
			check.fail("closed timestamp", "%s at %d not below txn %x committing later at %s",
				closed, applied, txn.id[:2], d.txnCommit(txn))
		}
	}
}

// pendingRange returns the indices appended but not yet applied.
func (d *machineModelDriver) pendingRange() (uint64, uint64) {
	return d.fixture.machine.Applied() + 1, d.next
}

// applyRange applies entries [from, to) through randomly sized batches and
// single applies, resubmitting whatever suffix a batch did not accept.
func (d *machineModelDriver) applyRange(machine *Machine, from, to uint64, mayBatch bool) error {
	for from < to {
		size := uint64(1)
		if mayBatch && d.random.Intn(4) != 0 {
			size = uint64(1 + d.random.Intn(8))
		}
		end := min(to, from+size)
		if end-from == 1 && (!mayBatch || d.random.Intn(2) == 0) {
			if _, err := machine.ApplyNormal(d.meta(from), d.entries[from]); err != nil {
				return fmt.Errorf("apply %d: %w", from, err)
			}
			from++
			continue
		}
		var entries []raftmodel.NormalApply
		for index := from; index < end; index++ {
			entries = append(entries, raftmodel.NormalApply{Meta: d.meta(index), Data: d.entries[index]})
		}
		applied, _, err := machine.ApplyNormalBatch(entries, normalBatchWitnesses(entries))
		if err != nil {
			return fmt.Errorf("batch [%d,%d): %w", from, end, err)
		}
		if applied == 0 {
			if _, err := machine.ApplyNormal(d.meta(from), d.entries[from]); err != nil {
				return fmt.Errorf("apply %d after empty batch: %w", from, err)
			}
			applied = 1
		}
		d.counters["batched"] += applied
		from += uint64(applied)
	}
	if machine.Applied() != to-1 {
		return fmt.Errorf("applied %d after range ending at %d", machine.Applied(), to-1)
	}
	return nil
}

func (d *machineModelDriver) applyPending(mayBatch bool) {
	from, to := d.pendingRange()
	if err := d.applyRange(d.fixture.machine, from, to, mayBatch); err != nil {
		d.fatalf("%v", err)
	}
	d.checkCompletions(d.fixture.machine, from, to)
	d.learnPins()
	d.learnTxns()
}

// checkCompletions proves each newly applied command reports the modelled
// outcome.
func (d *machineModelDriver) checkCompletions(machine *Machine, from, to uint64) {
	for index := from; index < to; index++ {
		expect, ok := d.expects[index]
		if !ok || expect.supersededAt != 0 && expect.supersededAt < to {
			continue
		}
		lookup, err := machine.LookupCompletion(expect.command)
		if err != nil {
			d.fatalf("index %d %s: completion lookup: %v", index, expect.label, err)
		}
		completion, err := replication.OpenCompletion(lookup.Bytes)
		if err != nil {
			d.fatalf("index %d %s: open completion: %v", index, expect.label, err)
		}
		if completion.AppliedSequence != index {
			d.fatalf("index %d %s: completion applied sequence %d", index, expect.label, completion.AppliedSequence)
		}
		code := completion.ResultCode
		switch {
		case expect.applied && code != ResultApplied:
			d.fatalf("index %d %s: result %d, model applies it", index, expect.label, code)
		case !expect.applied && code == ResultApplied:
			d.fatalf("index %d %s: applied, model rejects it with one of %v", index, expect.label, expect.codes)
		case !expect.applied && expect.codes != nil && !slices.Contains(expect.codes, code):
			d.fatalf("index %d %s: rejected with %d, model expects one of %v", index, expect.label, code, expect.codes)
		}
	}
}

// learnPins records each acquired pin's release inputs once it applied.
func (d *machineModelDriver) learnPins() {
	for _, pin := range d.pins {
		if pin.certificate != (executionpin.Digest{}) {
			continue
		}
		_, proof := openExecutionPinProof(d.t, d.fixture.machine, pin.acquire)
		digest, err := executionpin.AcquireCertificateDigest(proof.Acquire)
		if err != nil {
			d.fatalf("pin certificate: %v", err)
		}
		record, found, err := d.fixture.machine.LookupExecutionPin(pin.id)
		if err != nil || !found {
			d.fatalf("pin %x lookup found=%v err=%v", pin.id[:4], found, err)
		}
		pin.certificate, pin.leaseExpiry, pin.revision = digest, record.LeaseExpiry, record.LeaseRevision
	}
}

func (d *machineModelDriver) runStep() {
	switch roll := d.random.Intn(100); {
	case roll < 45:
		d.generateWrites()
		from, to := d.pendingRange()
		d.note("writes [%d,%d)", from, to)
		d.applyPending(true)
	case roll < 55:
		d.generateTxn()
		d.note("transaction step at %d", d.next-1)
		d.applyPending(true)
	case roll < 58:
		d.openSession(commandValue(d.fixture.binding, 1), byte(102+len(d.sessions)))
		d.note("session open at %d", d.next-1)
		d.applyPending(false)
	case roll < 64:
		d.generatePin()
		d.note("pin command at %d", d.next-1)
		d.applyPending(true)
	case roll < 72:
		d.note("checkpoint at %d", d.fixture.machine.Applied())
		if err := d.fixture.group.Checkpoint(); err != nil {
			d.fatalf("checkpoint: %v", err)
		}
		d.counters["checkpoint"]++
	case roll < 80:
		d.toggleHeld()
	case roll < 83:
		d.note("close and reopen at %d", d.fixture.machine.Applied())
		d.reopenClean()
	case roll < 90:
		d.note("crash image at %d", d.fixture.machine.Applied())
		d.crashImage()
	case roll < 95:
		d.crashDuringCheckpoint()
	default:
		d.crashDuringApply()
	}
}

func (d *machineModelDriver) toggleHeld() {
	if len(d.held) != 0 && d.random.Intn(2) == 0 {
		index := d.random.Intn(len(d.held))
		d.note("release held cut at %d", d.held[index].applied)
		d.closeHeldAt(index)
		return
	}
	if len(d.held) >= 4 {
		return
	}
	applied := d.fixture.machine.Applied()
	held := machineModelHeld{applied: applied}
	// A data cut is refused while an intent is live; hold a snapshot then.
	if d.random.Intn(2) == 0 || len(d.model.intents) != 0 {
		snapshot, err := d.fixture.machine.Snapshot()
		if err != nil {
			d.fatalf("hold snapshot: %v", err)
		}
		held.snapshot = snapshot
		if got := snapshot.Publication().Applied; got != applied {
			d.fatalf("held snapshot at %d, machine applied %d", got, applied)
		}
	} else {
		held.cut = new(DataReadCut)
		if err := d.fixture.machine.DataReadCutInto(nil, applied, held.cut); err != nil {
			d.fatalf("hold data cut: %v", err)
		}
		if got := held.cut.Fence().Applied; got != applied {
			d.fatalf("held data cut at %d, machine applied %d", got, applied)
		}
	}
	d.held = append(d.held, held)
	d.note("hold %s cut at %d", map[bool]string{true: "snapshot", false: "data"}[held.snapshot != nil], applied)
	d.counters["held"]++
}

func (d *machineModelDriver) closeHeldAt(index int) {
	held := d.held[index]
	var err error
	if held.snapshot != nil {
		err = held.snapshot.Close()
	} else {
		err = held.cut.Close()
	}
	if err != nil {
		d.fatalf("close held cut at %d: %v", held.applied, err)
	}
	d.held = slices.Delete(d.held, index, index+1)
}

func (d *machineModelDriver) closeHeld() {
	for len(d.held) != 0 {
		d.closeHeldAt(len(d.held) - 1)
	}
}

// machineModelCheck collects the first mismatch of each read lane, so a
// failure shows which lanes agree with the model and which do not.
type machineModelCheck struct {
	lanes    []string
	problems map[string]string
}

func (c *machineModelCheck) fail(lane, format string, args ...any) {
	if c.problems == nil {
		c.problems = make(map[string]string)
	}
	if _, seen := c.problems[lane]; seen {
		return
	}
	c.lanes = append(c.lanes, lane)
	c.problems[lane] = fmt.Sprintf(format, args...)
}

func (c *machineModelCheck) scan(lane string, snapshot *durable.Snapshot, want map[string]string) {
	got := make(map[string]string, len(want))
	if err := snapshot.RangeRaw(func(key, value []byte) error {
		got[string(key)] = string(value)
		return nil
	}); err != nil {
		c.fail(lane, "scan: %v", err)
		return
	}
	if maps.Equal(got, want) {
		return
	}
	var diff []string
	for key, value := range want {
		if other, ok := got[key]; !ok || other != value {
			diff = append(diff, fmt.Sprintf("%s: got %.24q,%v want %.24q", key, other, ok, value))
		}
	}
	for key, value := range got {
		if _, ok := want[key]; !ok {
			diff = append(diff, fmt.Sprintf("%s: got %.24q, model has no row", key, value))
		}
	}
	slices.Sort(diff)
	c.fail(lane, "%d rows, model %d:\n      %s", len(got), len(want), strings.Join(diff, "\n      "))
}

func (d *machineModelDriver) report(when string, check *machineModelCheck) {
	d.t.Helper()
	if len(check.lanes) == 0 {
		return
	}
	var lines []string
	for _, lane := range check.lanes {
		lines = append(lines, lane+": "+check.problems[lane])
	}
	d.fatalf("%s: %d lanes differ from the model:\n    %s", when, len(lines), strings.Join(lines, "\n    "))
}

// verify compares every read lane of the live machine, and every held cut,
// with the model.
func (d *machineModelDriver) verify(when string) {
	d.t.Helper()
	machine := d.fixture.machine
	applied := machine.Applied()
	want, ok := d.history[applied]
	if !ok || applied != d.next-1 {
		d.fatalf("%s: machine applied %d, log ends at %d", when, applied, d.next-1)
	}
	check := d.checkMachine(d.fixture, want, applied)
	for _, held := range d.held {
		frozen := d.history[held.applied]
		for relation := 1; relation <= machineModelRelations; relation++ {
			id := replication.RelationID(relation)
			var snapshot *durable.Snapshot
			var ok bool
			kind := "snapshot"
			if held.snapshot != nil {
				snapshot, ok = held.snapshot.Relation(id)
			} else {
				kind = "data cut"
				snapshot, ok = held.cut.Relation(id)
			}
			lane := fmt.Sprintf("%s held at %d relation %d", kind, held.applied, relation)
			if !ok {
				check.fail(lane, "relation missing")
				continue
			}
			check.scan(lane, snapshot, frozen.rows[relation-1])
		}
	}
	d.report(fmt.Sprintf("%s (applied %d)", when, applied), &check)
}

func (d *machineModelDriver) verifyMachine(when string, fixture relationBundleFixture, want machineModelState, applied uint64) {
	d.t.Helper()
	check := d.checkMachine(fixture, want, applied)
	d.report(fmt.Sprintf("%s (applied %d)", when, applied), &check)
}

func (d *machineModelDriver) checkMachine(fixture relationBundleFixture, want machineModelState, applied uint64) machineModelCheck {
	d.t.Helper()
	var check machineModelCheck
	machine := fixture.machine
	d.checkClosure(&check, machine, applied)
	targets := [machineModelRelations]CollectionTarget{fixture.base, fixture.global}
	// Lane: single point reads of every key, present or not.
	var reads []PointRead
	for relation := 1; relation <= machineModelRelations; relation++ {
		maximum := targets[relation-1].Limits.MaxDocumentBytes
		lane := fmt.Sprintf("point read relation %d", relation)
		for index := 0; index < machineModelKeys; index++ {
			key := d.key(index)
			result, err := machine.PointReadInto(replication.RelationID(relation), key, applied, maximum, nil)
			wantValue, present := want.rows[relation-1][string(key)]
			reads = append(reads, PointRead{Relation: replication.RelationID(relation), Key: key})
			if relation == 1 && want.intents[string(key)] {
				// A prepared intent refuses the read rather than answer it.
				if !errors.Is(err, ErrTransactionIntentActive) {
					check.fail(lane, "%s under an intent = %.24q,%v err=%v; want ErrTransactionIntentActive",
						key, result.Value, result.Found, err)
				}
				continue
			}
			if err != nil || result.Found != present || string(result.Value) != wantValue ||
				result.Fence.Applied != applied {
				check.fail(lane, "%s = %.24q,%v fence=%d err=%v; model %.24q,%v",
					key, result.Value, result.Found, result.Fence.Applied, err, wantValue, present)
			}
		}
	}
	// Lane: one batch point read of every key of both relations.
	packed, err := AppendPointReadBatch(nil, reads)
	if err != nil {
		d.fatalf("pack point reads: %v", err)
	}
	batch, err := machine.PointReadBatchInto(packed, applied, 1<<20, nil)
	value, openErr := OpenPointReadBatchValue(batch.Data)
	switch {
	case len(want.intents) != 0:
		// Every key is in the batch, so an intent on any refuses it.
		if !errors.Is(err, ErrTransactionIntentActive) {
			check.fail("batch point read", "with %d intents err=%v; want ErrTransactionIntentActive", len(want.intents), err)
		}
	case err != nil || batch.Fence.Applied != applied:
		check.fail("batch point read", "fence=%d err=%v", batch.Fence.Applied, err)
	case openErr != nil || value.Count() != len(reads):
		check.fail("batch point read", "count=%d err=%v", value.Count(), openErr)
	default:
		for ordinal, read := range reads {
			raw, found, ok := value.Lookup(ordinal)
			wantValue, present := want.rows[read.Relation-1][string(read.Key)]
			if !ok || found != present || string(raw) != wantValue {
				check.fail("batch point read", "relation %d %s = %.24q,%v; model %.24q,%v",
					read.Relation, read.Key, raw, found, wantValue, present)
			}
		}
	}
	// Lane: a current data cut scan.
	var cut DataReadCut
	if err := machine.DataReadCutInto(nil, applied, &cut); len(want.intents) != 0 {
		// A data cut is refused at group granularity while any intent is live.
		if !errors.Is(err, ErrTransactionIntentActive) {
			check.fail("current data cut", "with %d intents err=%v; want ErrTransactionIntentActive", len(want.intents), err)
		}
		if err == nil {
			_ = cut.Close()
		}
	} else if err != nil {
		check.fail("current data cut", "open: %v", err)
	} else {
		for relation := 1; relation <= machineModelRelations; relation++ {
			lane := fmt.Sprintf("current data cut relation %d", relation)
			snapshot, ok := cut.Relation(replication.RelationID(relation))
			if !ok {
				check.fail(lane, "relation missing")
				continue
			}
			check.scan(lane, snapshot, want.rows[relation-1])
		}
		if err := cut.Close(); err != nil {
			d.fatalf("close data cut: %v", err)
		}
	}
	// Lane: a snapshot cut, with its publication.
	snapshot, err := machine.Snapshot()
	if err != nil {
		check.fail("snapshot", "open: %v", err)
	} else {
		if got := snapshot.Publication().Applied; got != applied {
			check.fail("snapshot", "publication at %d", got)
		}
		for relation := 1; relation <= machineModelRelations; relation++ {
			lane := fmt.Sprintf("snapshot relation %d", relation)
			relationSnapshot, ok := snapshot.Relation(replication.RelationID(relation))
			if !ok {
				check.fail(lane, "relation missing")
				continue
			}
			check.scan(lane, relationSnapshot, want.rows[relation-1])
		}
		if err := snapshot.Close(); err != nil {
			d.fatalf("close snapshot: %v", err)
		}
	}
	// Lane: the base relation's local exact index.
	for email := 0; email < machineModelEmails; email++ {
		needle := fmt.Sprintf(`"e%d"`, email)
		var wantKeys []string
		for key, document := range want.rows[0] {
			if strings.HasPrefix(document, `{"email":`+needle+`,`) {
				wantKeys = append(wantKeys, key)
			}
		}
		slices.Sort(wantKeys)
		var gotKeys []string
		for _, key := range exactIndexKeys(d.t, fixture.base.Collection, fixture.index.Name, []byte(needle)) {
			gotKeys = append(gotKeys, string(key))
		}
		slices.Sort(gotKeys)
		if !slices.Equal(gotKeys, wantKeys) {
			check.fail("local index", "%s = %q, model %q", needle, gotKeys, wantKeys)
		}
	}
	// Lane: execution pins.
	active := 0
	for id, status := range want.pins {
		record, found, err := machine.LookupExecutionPin(id)
		wantStatus := executionpin.StatusActive
		if status == machineModelPinReleased {
			wantStatus = executionpin.StatusReleased
		} else {
			active++
		}
		if err != nil || !found || record.Status != wantStatus {
			check.fail("execution pin", "%x = found %v status %d err %v; model status %d",
				id[:4], found, record.Status, err, wantStatus)
		}
	}
	if len(d.pins) != 0 {
		scan, err := machine.ScanActiveExecutionPins(d.pins[0].binding.LedgerHomeGroup,
			executionpin.PinID{}, len(d.pins)+1, applied)
		if err != nil || len(scan.Records) != active {
			check.fail("active pin scan", "%d records err %v; model %d active", len(scan.Records), err, active)
		}
	}
	// Lane: the point reads again. Opening and closing the cuts above must
	// not change what a live point read returns.
	for relation := 1; relation <= machineModelRelations; relation++ {
		lane := fmt.Sprintf("point read relation %d after the cuts", relation)
		for index := 0; index < machineModelKeys; index++ {
			key := d.key(index)
			raw, found, err := targets[relation-1].Collection.AppendRaw(nil, key)
			wantValue, present := want.rows[relation-1][string(key)]
			if err != nil || found != present || string(raw) != wantValue {
				check.fail(lane, "%s = %.24q,%v err=%v; model %.24q,%v", key, raw, found, err, wantValue, present)
			}
		}
	}
	return check
}

// closeFixtureFunc releases one bundle's checkpoint group, collections and
// log. Repeated calls are harmless; test cleanups call Close again.
func (d *machineModelDriver) closeFixtureFunc(fixture relationBundleFixture) func() {
	return func() {
		if fixture.group != nil {
			_ = fixture.group.Close()
		}
		for _, target := range []CollectionTarget{fixture.system, fixture.base, fixture.global} {
			if target.Collection != nil {
				_ = target.Collection.Close()
			}
		}
		_ = fixture.log.Close()
	}
}

// openMachineModelBundle opens the multi-JSON bundle's files in dir with the
// creating fixture's options; only the checkpoint group is new.
func openMachineModelBundle(t testing.TB, template relationBundleFixture, dir string) (relationBundleFixture, error) {
	t.Helper()
	open := func(name string) *os.File {
		file, err := os.OpenFile(filepath.Join(dir, name+".vdb"), os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		return file
	}
	collections, log, group, err := durable.OpenCollectionsWithCheckpointGroup(
		dir, durable.TxnLogOptions{},
		[]durable.TransactionCollectionOpen{
			{File: open("system"), Options: durable.Options{OpaqueValues: true, MaxBatchDocuments: 32}},
			{File: open("base"), Options: durable.Options{Indexes: []store.IndexDefinition{template.index}}},
			{File: open("global"), Options: durable.Options{}},
		},
		[]string{systemCollectionName, "base", "global"},
		durable.CheckpointGroupOptions{CheckpointEvery: 1024},
	)
	if err != nil {
		return relationBundleFixture{}, err
	}
	options := template.options
	options.CheckpointGroup = group
	system := systemTargetOf(collections[0])
	base, global := targetOf(collections[1]), targetOf(collections[2])
	reopened := relationBundleFixture{
		binding: template.binding, system: system, base: base, global: global,
		log: log, group: group, index: template.index, second: template.second,
		dir: dir, options: options,
	}
	machine, err := OpenBundle(template.binding, testBootstrap(), system,
		relationBundleCollections(base, global, template.index, template.second), log, options)
	if err != nil {
		_ = group.Close()
		for _, collection := range collections {
			_ = collection.Close()
		}
		_ = log.Close()
		return relationBundleFixture{}, err
	}
	reopened.machine = machine
	return reopened, nil
}

func (d *machineModelDriver) closeLive() {
	d.closeHeld()
	for _, closer := range d.closers {
		closer()
	}
	d.closers = nil
}

// reopenClean closes the live bundle and reopens the same files.
func (d *machineModelDriver) reopenClean() {
	applied := d.fixture.machine.Applied()
	d.closeLive()
	reopened, err := openMachineModelBundle(d.t, d.fixture, d.fixture.dir)
	if err != nil {
		d.fatalf("reopen: %v", err)
	}
	d.adopt(reopened, applied, "clean reopen")
	d.counters["reopen"]++
}

// adopt makes a recovered bundle the live one: it must hold exactly the model
// at its recovered cut, which lies between the checkpoint floor and the log
// end, and replaying the rest of the log must reach the full model.
func (d *machineModelDriver) adopt(recovered relationBundleFixture, floor uint64, label string) {
	d.fixture = recovered
	d.closers = append(d.closers, d.closeFixtureFunc(recovered))
	d.recoverAndReplay(recovered, floor, label)
}

func (d *machineModelDriver) recoverAndReplay(recovered relationBundleFixture, floor uint64, label string) {
	machine := recovered.machine
	if machine.Applied() == 0 {
		if _, err := machine.InstallSnapshot(testBootstrap()); err != nil {
			d.fatalf("%s: install bootstrap: %v", label, err)
		}
	}
	cut := machine.Applied()
	if cut < floor || cut >= d.next {
		d.fatalf("%s: recovered applied %d outside [checkpoint floor %d, log end %d]", label, cut, floor, d.next-1)
	}
	if cut < d.next-1 {
		d.counters[label+" behind"]++
	}
	d.verifyMachine(label+" at recovered cut", recovered, d.history[cut], cut)
	// Replay in short segments and check each segment's completions before
	// the next: a session's retry window keeps only its newest completions.
	for from := cut + 1; from < d.next; {
		to := min(d.next, from+4)
		if err := d.applyRange(machine, from, to, true); err != nil {
			d.fatalf("%s: replay [%d,%d) after cut %d: %v", label, from, to, cut, err)
		}
		d.checkCompletions(machine, from, to)
		from = to
	}
	d.verifyMachine(label+" after replay", recovered, d.history[d.next-1], d.next-1)
}

// crashImage copies the live files, recovers the copy, compares, replays the
// suffix and compares again, then discards the copy. The live bundle goes on.
//
// Writes are applied in the same step, with no read lane in between, so the
// image holds entries no checkpoint has covered yet.
func (d *machineModelDriver) crashImage() {
	d.generateWrites()
	d.applyPending(true)
	floor := d.fixture.machine.CheckpointAppliedIndex()
	if floor < d.fixture.machine.Applied() {
		d.counters["crash-image-uncheckpointed"]++
	}
	ok := d.t.Run(fmt.Sprintf("crash-image-step-%d", d.step), func(t *testing.T) {
		outer := d.t
		d.t = t
		defer func() { d.t = outer }()
		dir := copyRelationBundleCrashDirectory(t, d.fixture.dir)
		recovered, err := openMachineModelBundle(t, d.fixture, dir)
		if err != nil {
			d.fatalf("open crash image: %v", err)
		}
		defer d.closeFixtureFunc(recovered)()
		d.recoverAndReplay(recovered, floor, "crash image")
	})
	if !ok {
		d.t.FailNow()
	}
	d.counters["crash-image"]++
}

var machineModelCheckpointPhases = []durable.CheckpointGroupFaultPhaseForFacadeTest{
	durable.CheckpointGroupFaultAfterJournalSyncForFacadeTest,
	durable.CheckpointGroupFaultAfterMarkerSyncForFacadeTest,
	durable.CheckpointGroupFaultAfterCertificateWriteForFacadeTest,
	durable.CheckpointGroupFaultAfterCertificateSyncForFacadeTest,
	durable.CheckpointGroupFaultAfterPhysicalCheckpointForFacadeTest,
}

// crashDuringCheckpoint fails one checkpoint after a durable phase, takes
// the files as the crash image, and continues on the recovered copy. Writes
// applied in the same step, with no read lane in between, give the
// checkpoint work to do.
func (d *machineModelDriver) crashDuringCheckpoint() {
	phase := machineModelCheckpointPhases[d.random.Intn(len(machineModelCheckpointPhases))]
	d.generateWrites()
	d.applyPending(true)
	floor := d.fixture.machine.CheckpointAppliedIndex()
	if floor < d.fixture.machine.Applied() {
		d.counters["checkpoint-crash-uncheckpointed"]++
	}
	d.note("crash in checkpoint phase %d at %d", phase, d.fixture.machine.Applied())
	fired, restore := durable.InstallCheckpointGroupFaultForFacadeTest(phase)
	err := d.fixture.group.Checkpoint()
	restore()
	if fired() != (err != nil) {
		d.fatalf("checkpoint fault phase %d fired=%v err=%v", phase, fired(), err)
	}
	d.crashAndContinue(floor, fmt.Sprintf("checkpoint crash phase %d", phase))
	if fired() {
		d.counters["checkpoint-crash-fired"]++
	}
}

var machineModelApplyPhases = []durable.CheckpointGroupFaultPhaseForFacadeTest{
	durable.CheckpointGroupFaultAfterPrepareAppendForFacadeTest,
	durable.CheckpointGroupFaultAfterDecisionAppendForFacadeTest,
}

// crashDuringApply fails the apply of freshly generated writes after a
// journal phase. The entries are committed in the log, so recovery replays
// them.
func (d *machineModelDriver) crashDuringApply() {
	phase := machineModelApplyPhases[d.random.Intn(len(machineModelApplyPhases))]
	floor := d.fixture.machine.CheckpointAppliedIndex()
	d.generateWrites()
	from, to := d.pendingRange()
	d.note("crash in apply phase %d over [%d,%d)", phase, from, to)
	fired, restore := durable.InstallCheckpointGroupFaultForFacadeTest(phase)
	err := d.applyRange(d.fixture.machine, from, to, true)
	restore()
	if fired() != (err != nil) {
		d.fatalf("apply fault phase %d fired=%v err=%v", phase, fired(), err)
	}
	if !fired() {
		d.checkCompletions(d.fixture.machine, from, to)
	}
	d.crashAndContinue(floor, fmt.Sprintf("apply crash phase %d", phase))
	if fired() {
		d.counters["apply-crash-fired"]++
	}
}

func (d *machineModelDriver) crashAndContinue(floor uint64, label string) {
	dir := copyRelationBundleCrashDirectory(d.t, d.fixture.dir)
	d.closeLive()
	recovered, err := openMachineModelBundle(d.t, d.fixture, dir)
	if err != nil {
		d.fatalf("%s: open crash image: %v", label, err)
	}
	d.adopt(recovered, floor, label)
	d.learnPins()
	d.learnTxns()
	d.counters["crash-continue"]++
}
