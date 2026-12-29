package replicatedstate

import (
	"bytes"
	"cmp"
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
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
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
// opens, execution-pin acquires each after its request's ledger Create (the
// bundle is a request-ledger home group) through a fresh execution session
// that becomes the holder, takeovers (the clock passes the lease and a
// Recover through a fresh session reclaims the holder), refused pin-session
// releases, refused acquires of requests never created and refused acquires
// of a second pin through a session that holds one, data identity churn
// (open, retire, release), fused single-group transactions
// (begin-prepare, commit decision at a carried timestamp below or above the
// prepare, apply-release, abort-release), ownership transitions from voter 1
// to voter 2 (after a membership change at the start) and schema transitions
// activated by reopening at the target generation, each after every
// transaction is retired, all applied through randomly sized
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
// local index, execution-pin lookups (every acquired pin active, every refused
// one absent), the pin record counters and the active-pin scan, the serving
// binding and replica-set version, and the point reads again. The closed
// timestamp never passes the commit clock, never regresses along the log, is
// the same whenever an index is reached again, stays below every live
// prepare, and lies below the commit timestamp of every transaction that
// applies later.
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

// machineModelState is the expected replicated contents at one applied index.
type machineModelState struct {
	rows [machineModelRelations]map[string]string
	// pins are the held execution pins: a pin record lives only while its
	// pin is held, and the driver never reaches a terminal release.
	pins map[executionpin.PinID]bool
	// intents are the base-relation keys a prepared, not yet released
	// transaction holds.
	intents map[string]bool
	// binding and replicaSetVersion are the serving fence commands carry.
	binding           Binding
	replicaSetVersion uint64
	// sessions counts the live sessions; orphans are the execution sessions
	// opened and never used, which lapse on the replicated clock.
	sessions uint64
	orphans  []machineModelOrphan
}

// machineModelOrphan is an execution session that holds no pin.
type machineModelOrphan struct {
	digest   [sha256.Size]byte
	deadline int64
}

func newMachineModelState() machineModelState {
	var state machineModelState
	for relation := range state.rows {
		state.rows[relation] = make(map[string]string)
	}
	state.pins = make(map[executionpin.PinID]bool)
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
	out.binding, out.replicaSetVersion = s.binding, s.replicaSetVersion
	out.sessions, out.orphans = s.sessions, slices.Clone(s.orphans)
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
	binding executionpin.Binding
	id      executionpin.PinID
	acquire []byte
	// holder is the execution session the lease was installed through, one
	// per pin as a gateway opens it.
	holder *machineModelSession
	// The transition inputs: the acquire certificate, read from the
	// acquire completion, and the current lease, read from the record.
	certificate     executionpin.Digest
	controller      executionpin.ID
	controllerEpoch uint64
	leaseExpiry     uint64
	revision        uint64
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
	// ledgerCreate says the command is a request-ledger Create, whose
	// completion is recomputed against the cut the lookup reads.
	ledgerCreate bool
	// reclaimable says the command's execution session may already be
	// reclaimed (it lapsed or was taken over) when the completion is read;
	// its lookup is then refused as retry-retired.
	reclaimable bool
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
	// coordinator is its latest coordinator-role entry; retired says the
	// coordinator retired.
	coordinator uint64
	retired     bool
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
	// jumps are the entries from which the clock jumps forward by one
	// execution-session lapse and a margin; pinClient is the last client
	// byte given to a pin session.
	jumps     []uint64
	orphanID  byte
	pinClient byte
	// churnID numbers the data identities churnDataIdentity opened and
	// released.
	churnID byte
	pins    []*machineModelPin
	// refusedPins are the pins whose acquire named a request never created;
	// no record of them may exist.
	refusedPins []executionpin.PinID
	expects     map[uint64]machineModelExpect
	held        []machineModelHeld
	txns        []*machineModelTxn
	// closures is the closed timestamp the machine published at each
	// applied index, the first time it was observed there.
	closures map[uint64]hlc.Timestamp
	// contents is the content index observed at each applied index.
	contents map[uint64]uint64
	// confs are the membership-change entries of the log, by index.
	confs map[uint64]*pb.ConfState
	// schemas are the schema generations the bundle has been at, oldest
	// first.
	schemas []machineModelSchema

	step     int
	trace    []string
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
	// machineModelJump is one execution-session lapse and a margin: a
	// session opened, or returned to the clock, before a jump has lapsed at
	// every entry after it even where a transaction commit raised the commit
	// clock a few ticks above the stamps.
	machineModelJump = ExecutionSessionLapse + 64*machineModelTick
)

// meta is the apply metadata of log entry index. The fixture applied the
// bootstrap and the first session open, at 1 and 2, unstamped.
func (d *machineModelDriver) meta(index uint64) raftmodel.ApplyMeta {
	if index <= 2 {
		return normalMeta(index)
	}
	return wallStampedMeta(index, d.wall(index))
}

// wall is the leader stamp of entry index: one tick per entry plus every
// clock jump taken at or before it.
func (d *machineModelDriver) wall(index uint64) int64 {
	wall := machineModelBaseWall + int64(index)*machineModelTick
	for _, jump := range d.jumps {
		if jump <= index {
			wall += machineModelJump
		}
	}
	return wall
}

// newMachineModelDriver runs odd seeds on two JSON relations and even seeds
// on a JSON relation plus a unique single-locator global index, the shape of
// newRelationBundleFixture.
func newMachineModelDriver(t *testing.T, seed int64) *machineModelDriver {
	global := seed%2 == 0
	second := RelationJSON
	if global {
		second = RelationGlobalIndex
	}
	fixture := newMachineModelBundle(t, second)
	driver := &machineModelDriver{
		t: t, seed: seed, random: rand.New(rand.NewSource(seed)), fixture: fixture, global: global,
		model: newMachineModelState(), history: make(map[uint64]machineModelState),
		entries: make(map[uint64][]byte), next: 3,
		expects: make(map[uint64]machineModelExpect), counters: make(map[string]int),
		closures: make(map[uint64]hlc.Timestamp), contents: make(map[uint64]uint64), confs: make(map[uint64]*pb.ConfState),
	}
	driver.closers = append(driver.closers, driver.closeFixtureFunc(fixture))
	// The fixture installed the bootstrap at index 1 and opened the stable
	// session at index 2; both are part of the replayable log.
	driver.model.binding, driver.model.replicaSetVersion = fixture.binding, 1
	driver.schemas = []machineModelSchema{{binding: fixture.binding, options: fixture.options}}
	initial := commandValue(fixture.binding, 1)
	driver.entries[2] = encodeCommand(t, sessionOpenFor(initial))
	driver.history[1] = driver.model.clone()
	driver.model.sessions = 1
	driver.history[2] = driver.model.clone()
	// A second voter, so ownership transitions have a source and a target.
	driver.appendConf(&pb.ConfState{Voters: []uint64{1, 2}})
	initial.ReplicaSetVersion = driver.model.replicaSetVersion
	driver.sessions = append(driver.sessions, &machineModelSession{prototype: initial, next: 2})
	// One more data session. Each pin gets its own execution session.
	driver.openSession(commandValue(fixture.binding, 1), 101)
	driver.pinClient = 0x8f
	driver.applyPending(false)
	return driver
}

// pinCommand is executionPinCommand at the current fence.
func (d *machineModelDriver) pinCommand(session *machineModelSession, nested executionpin.Command) []byte {
	raw, err := executionpin.AppendCommand(nil, nested)
	if err != nil {
		d.fatalf("pin command: %v", err)
	}
	command := d.fence(session.prototype)
	command.Kind = replication.CommandExecutionPin
	command.ClientSequence = session.next
	command.Fingerprint = sha256.Sum256(append([]byte("execution-pin-test"), raw...))
	command.ExecutionPin = raw
	session.next++
	return encodeCommand(d.t, command)
}

// txnCommand is transactionCompletionCommand at the current fence.
func (d *machineModelDriver) txnCommand(
	control distributedtxn.ReplicatedCommand, batches []replication.RelationMutationBatch,
) []byte {
	if control.ControllerEpoch == 0 {
		control.ControllerEpoch = 7
	}
	if control.ExecutionPinDigest == (distributedtxn.Digest{}) {
		control.ExecutionPinDigest = transactionCodecDigest(19)
	}
	transaction, err := distributedtxn.AppendReplicatedCommand(nil, control)
	if err != nil {
		d.fatalf("transaction command: %v", err)
	}
	sequence, err := replication.TransactionClientSequence(transaction)
	if err != nil {
		d.fatalf("transaction sequence: %v", err)
	}
	command := d.fence(commandValue(d.model.binding, 1))
	command.Kind = replication.CommandTransaction
	command.ClientID, command.ClientEpoch = replication.ID128(control.ID), uint64(control.Role)
	command.ClientSequence, command.Fingerprint = sequence, sha256.Sum256(transaction)
	command.Transaction, command.Batches = transaction, batches
	return encodeCommand(d.t, command)
}

// routeWitness is transactionRouteAuthorityWitness at the current fence.
func (d *machineModelDriver) routeWitness() distributedtxn.AuthorityWitness {
	binding := d.model.binding
	digest := replication.RouteAuthorityDigest(replication.RouteAuthority{
		ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
		ShardIncarnation:      binding.ShardIncarnation, GroupID: binding.GroupID,
		AllocationGeneration: binding.AllocationGeneration, ReplicaSetVersion: d.model.replicaSetVersion,
		ActivePolicyGeneration: binding.ActivePolicyGeneration,
		ProtectionEpoch:        binding.ProtectionEpoch, OwnershipEpoch: binding.OwnershipEpoch,
		SchemaGeneration:       binding.SchemaGeneration,
		RelationManifestDigest: replication.Digest(d.fixture.machine.manifestDigest),
		RoutingVersion:         binding.RoutingVersion, RouteGeneration: binding.RouteGeneration,
	})
	var witness distributedtxn.AuthorityWitness
	copy(witness[:], digest[:len(witness)])
	return witness
}

// generateOwnership appends an ownership transition from member 1 to member
// 2 over the whole range: the ownership epoch, routing version and route
// generation move on, and every later command carries them. Live
// transactions are first released (decided) or aborted (prepared) in the
// same range: transactions across a transition are not modelled.
func (d *machineModelDriver) generateOwnership() bool {
	if !d.retireTxns() {
		return false
	}
	from := d.model.binding
	transition := OwnershipTransition{
		From: from, ExpectedReplicaSetVersion: d.model.replicaSetVersion,
		SourceMember: 1, TargetMember: 2,
		ToOwnershipEpoch: from.OwnershipEpoch + 1, ToRoutingVersion: from.RoutingVersion + 1,
		ToRouteGeneration: from.RouteGeneration + 1, ToOwnedRange: from.OwnedRange,
	}
	encoded, err := AppendOwnershipTransition(nil, transition)
	if err != nil {
		d.fatalf("ownership transition: %v", err)
	}
	next := from
	next.OwnershipEpoch, next.RoutingVersion, next.RouteGeneration =
		transition.ToOwnershipEpoch, transition.ToRoutingVersion, transition.ToRouteGeneration
	d.model.binding = next
	d.append(encoded, machineModelExpect{})
	d.counters["ownership"]++
	return true
}

// machineModelSchema is one schema generation the bundle can be opened at:
// the binding and options, and the transition entry that introduced it.
type machineModelSchema struct {
	binding Binding
	options Options
	from    uint64
}

// generateSchema commits a schema transition to the next schema generation
// over the same relations, then activates it by reopening the bundle at the
// target, as a shard does. The data, sessions and pins carry over; every
// later command carries the new schema generation.
func (d *machineModelDriver) generateSchema() bool {
	if !d.retireTxns() {
		return false
	}
	d.applyPending(true)
	machine := d.fixture.machine
	// The image audit reads the relation images: make them current.
	if err := d.fixture.group.Checkpoint(); err != nil {
		d.fatalf("checkpoint before schema audit: %v", err)
	}
	from := d.model.binding
	to := from
	to.SchemaGeneration++
	specs := relationBundleTables(d.fixture.base, d.fixture.global, d.fixture.index, d.fixture.second)
	audit, err := AuditSchemaImages(to, specs)
	if err != nil {
		d.fatalf("schema image audit: %v", err)
	}
	proof := audit.Certificate()
	contract, err := RelationBundleApplyContractDigest(to, specs, BundleApplyContractOptions{
		MaxSessions: d.fixture.options.MaxSessions, RetryWindow: d.fixture.options.RetryWindow,
		RequestLedgerCapacityBytes:       d.fixture.options.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: d.fixture.options.RequestLedgerCleanupReserveBytes,
		RequestLedgerRange:               d.fixture.options.RequestLedgerRange,
	})
	if err != nil {
		d.fatalf("schema apply contract: %v", err)
	}
	transition := testSchemaTransition(from, machine.manifestDigest, machine.applyContract,
		proof.ManifestDigest, contract, d.model.replicaSetVersion)
	transition.FromPlacementDigest = machine.state.RelationPlacementDigest
	transition.SourceApplied = machine.state.Applied
	transition.ToPlacementDigest = proof.PlacementDigest
	encoded, err := AppendSchemaTransition(nil, transition)
	if err != nil {
		d.fatalf("schema transition: %v", err)
	}
	d.model.binding = to
	index := d.append(encoded, machineModelExpect{})
	d.note("schema transition at %d", index)
	d.applyPending(false)
	options := d.fixture.options
	options.SchemaTransition = encoded
	options.SchemaMembershipWitness = durable.CheckpointMembershipWitness{
		Sequence: transition.MembershipSequence,
		Source:   transition.MembershipSource, Target: transition.MembershipTarget,
	}
	options.SchemaAuthorizationDigest = transition.AuthorizationDigest
	options.SchemaCatalogCASDigest = transition.CatalogCASDigest
	d.schemas = append(d.schemas, machineModelSchema{binding: to, options: options, from: index})
	d.closeLive()
	activated, err := d.openAt(d.t, d.fixture.dir)
	if err != nil {
		d.fatalf("activate schema generation %d: %v", to.SchemaGeneration, err)
	}
	d.adopt(activated, index, "schema activation")
	d.counters["schema"]++
	return true
}

// openAt opens the bundle files in dir at the newest schema generation
// whose activation the files accept; a crash image can predate the newest
// transition.
func (d *machineModelDriver) openAt(t testing.TB, dir string) (relationBundleFixture, error) {
	var errs []error
	for index := len(d.schemas) - 1; index >= 0; index-- {
		template := d.fixture
		template.binding, template.options = d.schemas[index].binding, d.schemas[index].options
		opened, err := openMachineModelBundle(t, template, dir)
		if err == nil {
			return opened, nil
		}
		errs = append(errs, err)
	}
	return relationBundleFixture{}, errors.Join(errs...)
}

// retireTxns brings every transaction to its decision and retires its
// coordinator: transitions are refused while any coordinator is active, and
// transactions across a transition are not modelled. It reports false, and
// does nothing, while a begin has not applied yet.
func (d *machineModelDriver) retireTxns() bool {
	for _, txn := range d.txns {
		if txn.state == machineModelTxnPrepared && txn.prepare.IsEmpty() {
			return false
		}
	}
	for _, txn := range d.txns {
		if txn.retired {
			continue
		}
		switch txn.state {
		case machineModelTxnDecided:
			d.txnRelease(txn)
		case machineModelTxnPrepared:
			d.txnAbort(txn)
		}
		if txn.state == machineModelTxnAborted {
			d.txnCoordinator(txn, distributedtxn.ReplicatedCommand{
				Operation: distributedtxn.ReplicatedAbortCoordinator, ExpectedRevision: 1,
				PayloadKind: distributedtxn.ReplicatedPayloadNone,
			}, "abort")
		}
		var summary distributedtxn.ReplicatedRetirementSummary
		if txn.state == machineModelTxnReleased {
			summary.AffectedRows, summary.AffectedRowsValid = 1, true
		}
		payload, err := distributedtxn.AppendReplicatedRetirementSummary(nil, summary)
		if err != nil {
			d.fatalf("retirement summary: %v", err)
		}
		d.txnCoordinator(txn, distributedtxn.ReplicatedCommand{
			Operation: distributedtxn.ReplicatedRetireCoordinator, ExpectedRevision: 2,
			PayloadKind: distributedtxn.ReplicatedPayloadRetirement, Payload: payload,
		}, "retire")
		txn.retired = true
	}
	return true
}

// appendConf appends one membership change. The replica-set version every
// later command must carry becomes the change's log index.
func (d *machineModelDriver) appendConf(conf *pb.ConfState) uint64 {
	d.model.replicaSetVersion = d.next
	index := d.append(nil, machineModelExpect{})
	d.confs[index] = conf
	d.counters["conf-change"]++
	return index
}

// fence stamps a command prototype with the current binding and replica-set
// version, keeping its session identity.
func (d *machineModelDriver) fence(command replication.Command) replication.Command {
	binding := d.model.binding
	command.OwnershipEpoch, command.RoutingVersion = binding.OwnershipEpoch, binding.RoutingVersion
	command.RouteGeneration, command.SchemaGeneration = binding.RouteGeneration, binding.SchemaGeneration
	command.ReplicaSetVersion = d.model.replicaSetVersion
	return command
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
	prototype = d.fence(prototype)
	// Every Open first reclaims up to two lapsed execution sessions, in
	// (deadline, digest) order, at its own entry's clock.
	wall := d.wall(d.next)
	digest := SessionKey(prototype.AuthorityClass, prototype.Tenant, prototype.ClientID)
	slices.SortFunc(d.model.orphans, func(left, right machineModelOrphan) int {
		if left.deadline != right.deadline {
			return cmp.Compare(left.deadline, right.deadline)
		}
		return bytes.Compare(left.digest[:], right.digest[:])
	})
	reaped := 0
	d.model.orphans = slices.DeleteFunc(d.model.orphans, func(orphan machineModelOrphan) bool {
		if reaped == maxLapsedReclaimsPerOpen || orphan.deadline > wall || orphan.digest == digest {
			return false
		}
		reaped++
		return true
	})
	d.model.sessions = d.model.sessions - uint64(reaped) + 1
	if prototype.AuthorityClass == replication.CommandAuthorityExecutionSession && client != 0 {
		d.model.orphans = append(d.model.orphans, machineModelOrphan{
			digest: digest, deadline: wall + ExecutionSessionLapse,
		})
	}
	index := d.append(encodeCommand(d.t, sessionOpenFor(prototype)), machineModelExpect{})
	prototype.ClientEpoch = index
	session := &machineModelSession{prototype: prototype, next: 2}
	if prototype.AuthorityClass != replication.CommandAuthorityExecutionSession {
		d.sessions = append(d.sessions, session)
	}
	if reaped != 0 {
		d.counters["session-lapse-reclaim"] += reaped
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
	command := d.fence(session.prototype)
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

// pinBinding is the binding of the pin for request ordinal, homed on this
// group's request ledger. Acquired pins use ordinals below
// machineModelRefusedPinBase, refused ones at and above it.
func (d *machineModelDriver) pinBinding(ordinal int) executionpin.Binding {
	binding := executionPinTestBinding()
	binding.RequestKey = testExecutionPinRequestKey(byte(ordinal + 1))
	binding.RequestDigest[1] = byte(ordinal + 1)
	binding.LedgerHomeGroup = executionpin.ID(d.model.binding.GroupID)
	return binding
}

const (
	machineModelMaxPins        = 32
	machineModelRefusedPinBase = 0x80
)

// ledgerCreate is the request-ledger Create, at the current fence, of a
// Sealed inline head for binding's request: the request an execution-pin
// acquire of binding requires on its ledger-home group.
func (d *machineModelDriver) ledgerCreate(binding executionpin.Binding, seed byte) []byte {
	key, _, err := replication.ExecutionPinRequestKey(binding)
	if err != nil {
		d.fatalf("pin request key: %v", err)
	}
	head := inlineSealedPinHead(d.t, key, requestledger.Digest(binding.RequestDigest), binding, seed)
	headRaw, err := requestledger.AppendHead(nil, head)
	if err != nil {
		d.fatalf("ledger head: %v", err)
	}
	home, err := requestledger.Home(head.Key)
	if err != nil {
		d.fatalf("ledger home: %v", err)
	}
	inner, err := requestledger.AppendCommand(nil, requestledger.Command{
		Operation: requestledger.OperationCreate, Revision: 1,
		SubjectDigest: head.TerminalContractDigest, Payload: headRaw,
		KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot,
		ExpectedRangeIdentity: d.fixture.options.RequestLedgerRange.Identity, Home: home,
	})
	if err != nil {
		d.fatalf("ledger create: %v", err)
	}
	command := d.fence(commandValue(d.model.binding, d.next))
	command.ClientID = id128(0x5e)
	command.Kind, command.AuthorityClass, command.Batches, command.RequestLedger =
		replication.CommandRequestLedger, replication.CommandAuthorityRequestLedger, nil, inner
	command.Fingerprint = sha256.Sum256(inner)
	return encodeCommand(d.t, command)
}

// pinSession opens a fresh execution session for one pin transition, as a
// gateway opens one per request and controller. It lapses like any other
// until a lease it installs names it holder.
func (d *machineModelDriver) pinSession() (*machineModelSession, bool) {
	if d.pinClient == 0xff {
		return nil, false
	}
	d.pinClient++
	prototype := executionPinSessionPrototype(d.fixture.binding, id128(0))
	prototype.AuthorityClass = replication.CommandAuthorityExecutionSession
	return d.openSession(prototype, d.pinClient), true
}

func (session *machineModelSession) digest() [sha256.Size]byte {
	prototype := session.prototype
	return SessionKey(prototype.AuthorityClass, prototype.Tenant, prototype.ClientID)
}

// holds records that a lease session installed names it holder: it no
// longer lapses.
func (d *machineModelDriver) holds(session *machineModelSession) {
	digest := session.digest()
	d.model.orphans = slices.DeleteFunc(d.model.orphans, func(orphan machineModelOrphan) bool {
		return orphan.digest == digest
	})
}

// pinAcquire is an acquire of binding through session, which names itself
// controller, at the entry's commit clock.
func (d *machineModelDriver) pinAcquire(session *machineModelSession, binding executionpin.Binding) (executionpin.PinID, []byte) {
	id, err := executionpin.DerivePinID(binding)
	if err != nil {
		d.fatalf("derive pin: %v", err)
	}
	client := executionpin.ID(session.prototype.ClientID)
	return id, d.pinCommand(session, executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: id,
		AuthorityNode: client, AuthorityGeneration: 7,
		NextController: client, NextControllerEpoch: 1,
		// The expiry is on the replicated commit clock at the entry's stamp:
		// the run stays a function of the seed.
		NextLeaseExpiry: uint64(d.wall(d.next)) + machineModelPinTerm,
	})
}

// generatePin takes one execution-pin step. On an active pin: a takeover
// (the clock passes the lease, and a Recover through a fresh session
// reclaims the holder and becomes it), or a Release through its holder,
// refused because only the terminal ledger entry ends a pin. Otherwise a new
// pin: its request's ledger Create, then sometimes a refused Acquire of it
// through another pin's holder, which holds a pin already, then the Acquire
// through a fresh session that becomes the holder. Or an Acquire of a
// request never created, refused. A pin is held from its Acquire on: a
// terminal release needs request waves the driver does not produce.
func (d *machineModelDriver) generatePin() {
	var active []*machineModelPin
	for _, pin := range d.pins {
		if pin.certificate != (executionpin.Digest{}) {
			active = append(active, pin)
		}
	}
	refused := []uint32{ResultIndexConflict}
	switch roll := d.random.Intn(5); {
	case roll < 2 && len(active) != 0:
		pin := active[d.random.Intn(len(active))]
		if roll == 0 {
			d.takeOverPin(pin)
			return
		}
		command := d.pinCommand(pin.holder, executionpin.Command{
			Operation: executionpin.OperationRelease, Binding: pin.binding, PinID: pin.id,
			AuthorityNode: pin.controller, AuthorityGeneration: 7,
			ExpectedController: pin.controller, ExpectedControllerEpoch: pin.controllerEpoch,
			ExpectedLeaseExpiry: pin.leaseExpiry, ExpectedLeaseRevision: pin.revision,
			PrepareTerminalDigest:    executionpin.Digest(sha256.Sum256([]byte(fmt.Sprintf("terminal-%x", pin.id)))),
			AcquireCertificateDigest: pin.certificate,
		})
		d.append(command, machineModelExpect{command: command, codes: refused, reclaimable: true,
			label: fmt.Sprintf("pin %x release through its holder", pin.id[:4])})
		d.counters["pin-release-refused"]++
	case roll == 2 && len(d.refusedPins) < machineModelMaxPins:
		session, ok := d.pinSession()
		if !ok {
			return
		}
		id, command := d.pinAcquire(session, d.pinBinding(machineModelRefusedPinBase+len(d.refusedPins)))
		d.refusedPins = append(d.refusedPins, id)
		d.append(command, machineModelExpect{command: command, codes: refused, reclaimable: true,
			label: fmt.Sprintf("pin %x acquire without a request", id[:4])})
		d.counters["pin-acquire-refused"]++
	case len(d.pins) < machineModelMaxPins:
		session, ok := d.pinSession()
		if !ok {
			return
		}
		binding := d.pinBinding(len(d.pins))
		create := d.ledgerCreate(binding, byte(len(d.pins)+1))
		label := fmt.Sprintf("ledger create of pin request %d", len(d.pins))
		d.append(create, machineModelExpect{command: create, applied: true, ledgerCreate: true, label: label})
		if len(active) != 0 && d.random.Intn(2) == 0 {
			// A session that holds a pin commands only that pin.
			other := active[d.random.Intn(len(active))]
			id, second := d.pinAcquire(other.holder, binding)
			d.append(second, machineModelExpect{command: second, codes: refused, reclaimable: true,
				label: fmt.Sprintf("pin %x acquire through pin %x's holder", id[:4], other.id[:4])})
			d.counters["pin-second-acquire-refused"]++
		}
		id, command := d.pinAcquire(session, binding)
		d.holds(session)
		d.pins = append(d.pins, &machineModelPin{binding: binding, id: id, acquire: command, holder: session})
		d.model.pins[id] = true
		d.append(command, machineModelExpect{command: command, applied: true,
			label: fmt.Sprintf("pin %x acquire", id[:4])})
		d.counters["pin-acquire"]++
		if d.random.Intn(3) == 0 {
			// The exact Create again, as a retried proposal: an exact
			// duplicate that changes nothing.
			d.append(create, machineModelExpect{command: create, applied: true, ledgerCreate: true,
				label: label + " retried"})
			d.counters["ledger-create-retry"]++
		}
	}
}

// takeOverPin moves the clock past pin's lease and recovers it through a
// fresh session: that entry reclaims the previous holder.
func (d *machineModelDriver) takeOverPin(pin *machineModelPin) {
	if d.pinClient == 0xff {
		return
	}
	d.jumps = append(d.jumps, d.next)
	d.counters["clock-jump"]++
	taker, _ := d.pinSession()
	client := executionpin.ID(taker.prototype.ClientID)
	recover := executionpin.Command{
		Operation: executionpin.OperationRecover, Binding: pin.binding, PinID: pin.id,
		AuthorityNode: client, AuthorityGeneration: 7,
		ExpectedController: pin.controller, ExpectedControllerEpoch: pin.controllerEpoch,
		ExpectedLeaseExpiry: pin.leaseExpiry, ExpectedLeaseRevision: pin.revision,
		NextController: client, NextControllerEpoch: pin.controllerEpoch + 1,
		NextLeaseExpiry:          uint64(d.wall(d.next)) + machineModelPinTerm,
		AcquireCertificateDigest: pin.certificate,
	}
	command := d.pinCommand(taker, recover)
	d.holds(taker)
	d.model.sessions--
	pin.holder = taker
	pin.controller, pin.controllerEpoch = recover.NextController, recover.NextControllerEpoch
	pin.leaseExpiry, pin.revision = recover.NextLeaseExpiry, pin.revision+1
	d.append(command, machineModelExpect{command: command, applied: true, label: "pin takeover"})
	d.counters["pin-takeover"]++
}

// generateTxn advances one fused transaction a step: begin (prepare an
// intent on a base-relation key), commit decision at a carried timestamp,
// apply-release, or abort-release of a prepared one.
func (d *machineModelDriver) generateTxn() {
	var prepared, decided []*machineModelTxn
	for _, txn := range d.txns {
		switch txn.state {
		case machineModelTxnPrepared:
			if !txn.prepare.IsEmpty() {
				prepared = append(prepared, txn)
			}
		case machineModelTxnDecided:
			decided = append(decided, txn)
		}
	}
	roll := d.random.Intn(4)
	switch {
	case roll == 0 && len(decided) != 0:
		d.txnRelease(decided[d.random.Intn(len(decided))])
	case roll == 1 && len(prepared) != 0:
		d.txnAbort(prepared[d.random.Intn(len(prepared))])
	case roll == 2 && len(prepared) != 0:
		txn := prepared[d.random.Intn(len(prepared))]
		// The carried timestamp is another participant's prepare: below or
		// above this group's own.
		txn.carried = hlc.Timestamp{WallTime: txn.prepare.WallTime - machineModelTick +
			d.random.Int63n(4*machineModelTick)}
		command := d.txnCommand(distributedtxn.ReplicatedCommand{
			Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedCommitCoordinator,
			ID: txn.id, ExpectedRevision: 1, PayloadKind: distributedtxn.ReplicatedPayloadNone,
			CommitTimestamp: txn.carried,
		}, nil)
		txn.state = machineModelTxnDecided
		decided := d.append(command, machineModelExpect{command: command, applied: true,
			label: fmt.Sprintf("txn %x commit %s", txn.id[:2], txn.key)})
		// The decision is the coordinator role's next command: the begin's
		// completion is no longer the one a lookup returns.
		d.supersede(txn.coordinator, decided)
		txn.coordinator = decided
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
		command := d.txnBegin(txn.id, txn.key, txn.value)
		d.model.intents[txn.key] = true
		txn.beginIndex = d.append(command, machineModelExpect{command: command, applied: true,
			label: fmt.Sprintf("txn %x begin %s", txn.id[:2], txn.key)})
		txn.coordinator = txn.beginIndex
		d.txns = append(d.txns, txn)
		d.counters["txn-begin"]++
	}
}

// txnCoordinator appends one coordinator-role command. Its completion
// replaces the previous coordinator-role command's in a lookup.
func (d *machineModelDriver) txnCoordinator(txn *machineModelTxn, control distributedtxn.ReplicatedCommand, label string) {
	control.Role, control.ID = distributedtxn.ReplicatedRoleCoordinator, txn.id
	command := d.txnCommand(control, nil)
	index := d.append(command, machineModelExpect{command: command, applied: true,
		label: fmt.Sprintf("txn %x coordinator %s", txn.id[:2], label)})
	d.supersede(txn.coordinator, index)
	txn.coordinator = index
	d.counters["txn-"+label]++
}

// supersede marks the completion at index as answered for by a later entry.
func (d *machineModelDriver) supersede(index, by uint64) {
	if expect, ok := d.expects[index]; ok {
		expect.supersededAt = by
		d.expects[index] = expect
	}
}

// txnRelease appends the apply-release of a decided transaction; its row
// becomes visible.
func (d *machineModelDriver) txnRelease(txn *machineModelTxn) {
	control := fusedTargetControl(d.t, d.fixture, txn.id, distributedtxn.ReplicatedApplyReleaseTarget, 2, nil)
	control.CommitTimestamp = d.txnCommit(txn)
	command := d.txnCommand(control, nil)
	txn.state = machineModelTxnReleased
	d.model.rows[0][txn.key] = txn.value
	delete(d.model.intents, txn.key)
	txn.release = d.append(command, machineModelExpect{command: command, applied: true,
		label: fmt.Sprintf("txn %x apply-release %s", txn.id[:2], txn.key)})
	d.counters["txn-release"]++
}

// txnAbort appends the abort-release of a prepared, undecided transaction.
func (d *machineModelDriver) txnAbort(txn *machineModelTxn) {
	command := d.txnCommand(
		fusedTargetControl(d.t, d.fixture, txn.id, distributedtxn.ReplicatedAbortReleaseTarget, 2, nil), nil)
	txn.state = machineModelTxnAborted
	delete(d.model.intents, txn.key)
	txn.release = d.append(command, machineModelExpect{command: command, applied: true,
		label: fmt.Sprintf("txn %x abort-release %s", txn.id[:2], txn.key)})
	d.counters["txn-abort"]++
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

// txnBegin is a fused begin-prepare, at the current fence, that puts value
// at key in the base relation.
func (d *machineModelDriver) txnBegin(id distributedtxn.ID, key, value string) []byte {
	binding := d.model.binding
	batches := []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{{
		Kind: replication.MutationPut, Key: []byte(key), Value: []byte(value),
	}}}}
	digest, err := replication.TransactionMutationDigest(batches)
	if err != nil {
		d.fatalf("transaction digest: %v", err)
	}
	payload, err := distributedtxn.AppendCoordinator(nil, distributedtxn.CoordinatorRecord{
		ID: id, State: distributedtxn.CoordinatorStaging, Revision: 1,
		CatalogGeneration: binding.SchemaGeneration, RecoveryLease: 1,
		Targets: []distributedtxn.TransactionTargetRef{{
			Distribution:         []byte(binding.Distribution),
			Shard:                []byte(binding.Shard),
			RoutingVersion:       binding.RoutingVersion,
			AllocationGeneration: binding.AllocationGeneration,
			OwnershipEpoch:       binding.OwnershipEpoch,
			AuthorityWitness:     d.routeWitness(),
			MutationDigest:       digest, State: distributedtxn.TargetStaged,
		}},
	})
	if err != nil {
		d.fatalf("transaction coordinator: %v", err)
	}
	return d.txnCommand(distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedBeginPrepareCoordinator,
		ID: id, PayloadKind: distributedtxn.ReplicatedPayloadCoordinator, Payload: payload,
		Target: distributedtxn.TransactionTargetStage{
			CoordinatorGroup:            distributedtxn.ID(binding.GroupID),
			CoordinatorShardIncarnation: distributedtxn.ID(binding.ShardIncarnation),
			CoordinatorAllocation:       binding.AllocationGeneration,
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
		if conf := d.confs[from]; conf != nil {
			// A membership change is its own entry type and never batched.
			if _, err := machine.ApplyConfiguration(raftmodel.ApplyMeta{
				Index: from, Term: 2, Type: pb.EntryConfChange,
			}, conf); err != nil {
				return fmt.Errorf("configuration %d: %w", from, err)
			}
			from++
			continue
		}
		for index := from + 1; index < end; index++ {
			if d.confs[index] != nil {
				end = index
				break
			}
		}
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
		if expect.reclaimable && errors.Is(err, ErrRetryRetired) {
			continue
		}
		if err != nil {
			d.fatalf("index %d %s: completion lookup: %v", index, expect.label, err)
		}
		completion, err := replication.OpenCompletion(lookup.Bytes)
		if err != nil {
			d.fatalf("index %d %s: open completion: %v", index, expect.label, err)
		}
		if expect.ledgerCreate {
			// A ledger completion is the command's answer against the current
			// cut: an applied Create answers as an exact duplicate there.
			result, err := OpenRequestLedgerCompletionResult(completion.ResultCode, completion.InlineResult)
			if err != nil || completion.AppliedSequence != machine.Applied() ||
				result.ResultCode != ResultApplied || result.Operation != requestledger.OperationCreate ||
				result.Phase != requestledger.PhaseSealed || !result.ExactDuplicate {
				d.fatalf("index %d %s: completion at %d result %+v err %v; model applied it",
					index, expect.label, completion.AppliedSequence, result, err)
			}
		} else if completion.AppliedSequence != index {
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
		pin.certificate = digest
		record, found, err := d.fixture.machine.LookupExecutionPin(pin.id)
		if err != nil || !found {
			d.fatalf("pin %x lookup found=%v err=%v", pin.id[:4], found, err)
		}
		pin.controller, pin.controllerEpoch = record.Controller, record.ControllerEpoch
		pin.leaseExpiry, pin.revision = record.LeaseExpiry, record.LeaseRevision
	}
}

// churnDataIdentity opens a data session under a fresh client identity,
// retires it and releases it: the release deletes the session and its
// authority binding, so the identity leaves nothing behind.
func (d *machineModelDriver) churnDataIdentity() {
	if d.churnID == 50 {
		return
	}
	d.churnID++
	session := d.openSession(commandValue(d.fixture.binding, 1), 200+d.churnID)
	d.sessions = d.sessions[:len(d.sessions)-1]
	retirement := sessionRetirement(session.prototype)
	retirement.ClientSequence, retirement.AckThrough = 2, 1
	d.append(encodeCommand(d.t, retirement), machineModelExpect{})
	d.model.sessions--
	d.append(encodeCommand(d.t, sessionRelease(retirement)), machineModelExpect{})
	d.counters["identity-churn"]++
	d.note("data identity churn ending at %d", d.next-1)
	d.applyPending(false)
}

// abandonExecutionSession opens an execution session that never proposes,
// as a gateway lost right after opening one, and sometimes first moves the
// clock one lapse forward so the Open reclaims the lapsed ones.
func (d *machineModelDriver) abandonExecutionSession() {
	if d.orphanID == 64 {
		return
	}
	if len(d.model.orphans) != 0 && d.random.Intn(2) == 0 {
		d.jumps = append(d.jumps, d.next)
		d.counters["clock-jump"]++
	}
	prototype := executionPinSessionPrototype(d.fixture.binding, id128(0))
	prototype.AuthorityClass = replication.CommandAuthorityExecutionSession
	d.orphanID++
	d.openSession(prototype, 0x40+d.orphanID)
	d.note("abandoned execution session open at %d", d.next-1)
	d.applyPending(false)
}

func (d *machineModelDriver) runStep() {
	switch roll := d.random.Intn(100); {
	case roll < 40:
		d.generateWrites()
		from, to := d.pendingRange()
		d.note("writes [%d,%d)", from, to)
		d.applyPending(true)
	case roll < 55:
		// Several transaction steps, mixed with writes in one apply range.
		for count := 1 + d.random.Intn(3); count > 0; count-- {
			d.generateTxn()
		}
		if d.random.Intn(2) == 0 {
			d.generateWrites()
		}
		from, to := d.pendingRange()
		d.note("transaction steps and writes [%d,%d)", from, to)
		d.applyPending(true)
	case roll == 56 || roll == 57:
		if d.random.Intn(2) == 0 {
			d.generateSchema()
		} else if d.generateOwnership() {
			d.note("ownership transition at %d", d.next-1)
			d.applyPending(true)
		}
		if refusal := d.fixture.machine.LastTransitionRefusal(); d.fixture.machine.state.Binding != d.model.binding {
			d.fatalf("transition did not apply: refusal %+v", refusal)
		}
	case roll < 56:
		d.openSession(commandValue(d.fixture.binding, 1), byte(102+len(d.sessions)))
		d.note("session open at %d", d.next-1)
		d.applyPending(false)
	case roll == 58:
		d.abandonExecutionSession()
	case roll == 59:
		d.churnDataIdentity()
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

// checkContent holds State.ContentApplied to its two promises: every machine
// at one applied index reports the same value, live, recovered or replayed,
// and no row or schema changed after the entry it names.
func (d *machineModelDriver) checkContent(check *machineModelCheck, machine *Machine, want machineModelState, applied uint64) {
	content := machine.ContentApplied()
	if first, seen := d.contents[applied]; seen && first != content {
		check.fail("content index", "machine %d; first observed %d", content, first)
	}
	d.contents[applied] = content
	at, ok := d.history[content]
	if !ok || content > applied {
		check.fail("content index", "machine %d is not an entry of the log", content)
		return
	}
	if at.binding.SchemaGeneration != want.binding.SchemaGeneration {
		check.fail("content index", "schema changed after entry %d", content)
	}
	for relation := range want.rows {
		if !maps.Equal(at.rows[relation], want.rows[relation]) {
			check.fail("content index", "relation %d changed after entry %d", relation+1, content)
		}
	}
}

func (d *machineModelDriver) checkMachine(fixture relationBundleFixture, want machineModelState, applied uint64) machineModelCheck {
	d.t.Helper()
	var check machineModelCheck
	machine := fixture.machine
	d.checkClosure(&check, machine, applied)
	d.checkContent(&check, machine, want, applied)
	// Lane: live sessions, after every lapse reclaim.
	if machine.state.SessionCount != want.sessions {
		check.fail("sessions", "machine %d live sessions; model %d (%d lapsing)",
			machine.state.SessionCount, want.sessions, len(want.orphans))
	}
	// Lane: authority bindings, one per live session.
	if machine.state.AuthorityBindingCount != want.sessions {
		check.fail("authority bindings", "machine %d bindings; model %d live sessions",
			machine.state.AuthorityBindingCount, want.sessions)
	}
	// Lane: the serving fence.
	if machine.state.Binding != want.binding || machine.Published().ReplicaSetVersion != want.replicaSetVersion {
		check.fail("serving fence", "binding ownership %d routing %d route %d, replica set %d; model %d %d %d, %d",
			machine.state.Binding.OwnershipEpoch, machine.state.Binding.RoutingVersion,
			machine.state.Binding.RouteGeneration, machine.Published().ReplicaSetVersion,
			want.binding.OwnershipEpoch, want.binding.RoutingVersion, want.binding.RouteGeneration,
			want.replicaSetVersion)
	}
	targets := [machineModelRelations]TableTarget{fixture.base, fixture.global}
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
		for _, key := range exactIndexKeys(d.t, fixture.base.Table, fixture.index.Name, []byte(needle)) {
			gotKeys = append(gotKeys, string(key))
		}
		slices.Sort(gotKeys)
		if !slices.Equal(gotKeys, wantKeys) {
			check.fail("local index", "%s = %q, model %q", needle, gotKeys, wantKeys)
		}
	}
	// Lane: execution pins. A record lives only while its pin is held: every
	// model pin is active, nothing else has a record, and the record and
	// active counters both equal the model's pin count.
	for id := range want.pins {
		record, found, err := machine.LookupExecutionPin(id)
		if err != nil || !found || record.Status != executionpin.StatusActive {
			check.fail("execution pin", "%x = found %v status %d err %v; model holds it",
				id[:4], found, record.Status, err)
		}
	}
	for _, pin := range d.pins {
		if want.pins[pin.id] {
			continue
		}
		// Acquired later in the log than this cut.
		if _, found, err := machine.LookupExecutionPin(pin.id); err != nil || found {
			check.fail("execution pin", "%x = found %v err %v; model has not acquired it yet", pin.id[:4], found, err)
		}
	}
	for _, id := range d.refusedPins {
		if _, found, err := machine.LookupExecutionPin(id); err != nil || found {
			check.fail("refused execution pin", "%x = found %v err %v; its acquire was refused", id[:4], found, err)
		}
	}
	if records, active := machine.state.ExecutionPinRecordCount, machine.state.ActiveExecutionPinCount; records != uint64(len(want.pins)) || active != records {
		check.fail("execution pin counts", "%d records, %d active; model %d pins", records, active, len(want.pins))
	}
	scan, err := machine.ScanActiveExecutionPins(executionpin.ID(want.binding.GroupID),
		executionpin.PinID{}, machineModelMaxPins+1, applied)
	scanned := make(map[executionpin.PinID]bool, len(scan.Records))
	for _, record := range scan.Records {
		scanned[record.PinID] = record.Status == executionpin.StatusActive
	}
	if err != nil || !maps.Equal(scanned, want.pins) {
		check.fail("active pin scan", "%d records err %v; model %d pins", len(scan.Records), err, len(want.pins))
	}
	// Lane: the point reads again. Opening and closing the cuts above must
	// not change what a live point read returns.
	for relation := 1; relation <= machineModelRelations; relation++ {
		lane := fmt.Sprintf("point read relation %d after the cuts", relation)
		for index := 0; index < machineModelKeys; index++ {
			key := d.key(index)
			raw, found, err := targets[relation-1].Table.AppendRaw(nil, key)
			wantValue, present := want.rows[relation-1][string(key)]
			if err != nil || found != present || string(raw) != wantValue {
				check.fail(lane, "%s = %.24q,%v err=%v; model %.24q,%v", key, raw, found, err, wantValue, present)
			}
		}
	}
	return check
}

// closeFixtureFunc releases one bundle's checkpoint group, tables and
// log. Repeated calls are harmless; test cleanups call Close again.
func (d *machineModelDriver) closeFixtureFunc(fixture relationBundleFixture) func() {
	return func() {
		if fixture.group != nil {
			_ = fixture.group.Close()
		}
		for _, target := range []TableTarget{fixture.system, fixture.base, fixture.global} {
			if target.Table != nil {
				_ = target.Table.Close()
			}
		}
		_ = fixture.log.Close()
	}
}

// machineModelSystemOptions are the system table's options: a request
// ledger needs room for its largest command and its widest delete batch.
var machineModelSystemOptions = durable.Options{
	OpaqueValues: true, MaxDocumentBytes: requestledger.MaxCommandBytes,
	MaxBatchDocuments: requestledger.MaxAckGCDeleteRows + 8,
	MaxBatchBytes:     128 << 20, ResidentBytes: 192 << 20,
}

// newMachineModelBundle is the checkpointed relation bundle fixture with
// relation 2 of kind second, on a request-ledger home group: the ledger is
// part of the apply contract, so it is enabled when the bundle is created.
// It installs the bootstrap at index 1 and opens the stable session at 2.
func newMachineModelBundle(t *testing.T, second RelationKind) relationBundleFixture {
	t.Helper()
	dir := t.TempDir()
	create := func(name string, options durable.Options) TableTarget {
		file, err := os.OpenFile(filepath.Join(dir, name+".vdb"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		collection, err := durable.Create(file, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = collection.Close() })
		return targetOf(collection)
	}
	index := store.IndexDefinition{Name: "by_email", Paths: []string{"/email"}}
	system := systemTargetOf(create("system", machineModelSystemOptions).Table)
	base := create("base", durable.Options{Indexes: []store.IndexDefinition{index}})
	global := create("global", durable.Options{})
	log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	group, err := durable.NewCheckpointGroup(log, []durable.NamedTable{
		{Name: systemTableName, Table: system.Table},
		{Name: "base", Table: base.Table},
		{Name: "global", Table: global.Table},
	}, durable.CheckpointGroupOptions{CheckpointEvery: 1024, WALBacked: true, WALBackedAdoptExisting: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Close() })
	documents, err := RequiredBundleTransactionDocuments(min(
		base.Limits.MaxDistinctMutations+global.Limits.MaxDistinctMutations, replication.MaxMutations,
	), 8, false)
	if err != nil {
		t.Fatal(err)
	}
	options := Options{
		TxnLimits: durable.TxnLimits{
			MaxTables: 3, MaxDocuments: max(documents, system.Limits.MaxDistinctMutations),
			MaxBytes: 128 << 20,
		},
		MaxSessions: 128, RetryWindow: 8, CheckpointGroup: group,
		RequestLedgerCapacityBytes: 1 << 40, RequestLedgerCleanupReserveBytes: 1 << 20,
		RequestLedgerRange: RequestLedgerRange{Identity: requestledger.Digest{0x91}},
	}
	binding := testBinding()
	machine, err := OpenBundle(binding, testBootstrap(), system,
		relationBundleTables(base, global, index, second), log, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := machine.InstallSnapshot(testBootstrap()); err != nil {
		t.Fatal(err)
	}
	applySessionOpen(t, machine, 2, commandValue(binding, 1))
	return relationBundleFixture{
		machine: machine, binding: binding, system: system, base: base, global: global,
		log: log, group: group, index: index, second: second, dir: dir, options: options,
	}
}

// openMachineModelBundle opens the bundle's files in dir with the creating
// fixture's options; only the checkpoint group is new.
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
	collections, log, group, err := durable.OpenTablesWithCheckpointGroup(
		dir, durable.TxnLogOptions{},
		[]durable.TransactionTableOpen{
			{File: open("system"), Options: machineModelSystemOptions},
			{File: open("base"), Options: durable.Options{Indexes: []store.IndexDefinition{template.index}}},
			{File: open("global"), Options: durable.Options{}},
		},
		[]string{systemTableName, "base", "global"},
		durable.CheckpointGroupOptions{CheckpointEvery: 1024, WALBacked: true, WALBackedAdoptExisting: true},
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
		relationBundleTables(base, global, template.index, template.second), log, options)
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
	reopened, err := d.openAt(d.t, d.fixture.dir)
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
		recovered, err := d.openAt(t, dir)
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
	recovered, err := d.openAt(d.t, dir)
	if err != nil {
		d.fatalf("%s: open crash image: %v", label, err)
	}
	d.adopt(recovered, floor, label)
	d.learnPins()
	d.learnTxns()
	d.counters["crash-continue"]++
}
