package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replication"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	interactiveCommitDigestDomain = "vibedb/interactive-commit/request/1\x00"
	// interactiveCommitClass selects the profile whose deadline bounds one
	// COMMIT, the same class the autocommit PostgreSQL path uses.
	interactiveCommitClass = ClassBatch
)

// InteractiveCommitterOptions configures the commit side of interactive
// transactions on an RF3 cluster.
type InteractiveCommitterOptions struct {
	Requests *DurableSQLRequestExecutor
	Reader   InteractiveReader
	// Tenant is the request-ledger tenant every lane is bound to.
	Tenant   []byte
	OpenLane InteractiveCommitLaneOpener
	Lanes    int
	// ReclaimEvery is how many admissions a lane accumulates before its
	// reclamation pass; zero selects DefaultInteractiveLaneReclaimEvery.
	ReclaimEvery int
	// PinnedTail is a lane's unreclaimed-tail bound; zero selects
	// DefaultInteractiveLanePinnedTail.
	PinnedTail int
	// Logf receives one line when a lane becomes pinned.
	Logf func(string, ...any)
}

// InteractiveCommitter lowers an interactive transaction's buffered writes and
// validated reads to one durable request and commits it through the
// replicated request ledger. It holds no decision state of its own: the
// ledger terminal is the outcome, and any gateway's recovery driver finishes
// a request whose coordinator stopped.
type InteractiveCommitter struct {
	planner  *Executor
	executor *DurableSQLRequestExecutor
	reader   InteractiveReader
	tenant   []byte
	lanes    *interactiveCommitLanes
	live     sync.Map // requestledger.RequestKey of COMMITs past admission
	// routes interns the routes every block's limit tracker references.
	routes interactiveRouteCache

	// apply replaces the ledger path in package tests that run on an
	// in-memory store. It is nil in every shipped composition.
	apply func(context.Context, []ReplicatedTransactionTarget) error
}

// InteractiveReader is the read side of interactive transactions: the latest
// committed row of one key and the primary keys of one table.
type InteractiveReader interface {
	distributedtxn.KeyReader
	ScanTableKeys(ctx context.Context, table string) ([][]byte, error)
}

// NewInteractiveCommitter constructs the commit side of interactive transactions.
func NewInteractiveCommitter(options InteractiveCommitterOptions) (*InteractiveCommitter, error) {
	if options.Requests == nil || options.Requests.planner == nil || options.Reader == nil ||
		options.OpenLane == nil || len(options.Tenant) == 0 || len(options.Tenant) > replication.MaxIdentityBytes {
		return nil, distributedtxn.ErrInvalidConfig
	}
	if _, ok := options.Requests.planner.profiles[interactiveCommitClass]; !ok {
		return nil, distributedtxn.ErrInvalidConfig
	}
	count := options.Lanes
	if count <= 0 {
		count = DefaultInteractiveCommitLanes
	}
	committer := &InteractiveCommitter{
		planner: options.Requests.planner, executor: options.Requests, reader: options.Reader,
		tenant: append([]byte(nil), options.Tenant...),
		lanes:  newInteractiveCommitLanes(count, options.OpenLane, options.ReclaimEvery),
	}
	if options.PinnedTail > 0 {
		committer.lanes.pinnedTail = uint64(options.PinnedTail)
	}
	committer.lanes.logf = options.Logf
	return committer, nil
}

// Reader returns the read side shared by every transaction of this committer.
func (c *InteractiveCommitter) Reader() InteractiveReader { return c.reader }

func (c *InteractiveCommitter) profile() Profile {
	return c.planner.profiles[interactiveCommitClass]
}

// interactiveLimitError reports an interactive transaction that no longer fits
// one durable request. PostgreSQL clients see SQLSTATE 54000.
func interactiveLimitError(err error) error {
	return errors.Join(driver.ErrTransactionTooLarge, distributedtxn.ErrTxnLimitExceeded, err)
}

func interactiveSizeError(err error) bool {
	return errors.Is(err, ErrTransactionMutationLimit) || errors.Is(err, ErrTransactionByteLimit) ||
		errors.Is(err, ErrDurableRequestBound) || errors.Is(err, replication.ErrEnvelopeTooLarge)
}

// CheckLimits lowers entries against the current catalog without any I/O and
// reports whether they still fit one durable request: at most
// replicatedstate.MaxDistinctMutations distinct keys per relation per group,
// counting writes, validated reads and global-index entries, and every wave
// of the request within replication.MaxCommandBytes.
func (c *InteractiveCommitter) CheckLimits(entries []distributedtxn.CommitEntry) error {
	if len(entries) == 0 {
		return nil
	}
	snapshot := c.planner.catalog.Current()
	if snapshot == nil {
		return ErrNoCatalog
	}
	targets, err := lowerInteractiveCommit(snapshot, entries, c.profile())
	if err == nil {
		_, err = interactiveCommitPayloadBound(c.tenant, targets)
	}
	if err != nil && interactiveSizeError(err) {
		return interactiveLimitError(err)
	}
	return err
}

// Commit lowers entries at the COMMIT-time catalog and commits them as one
// durable request. It returns nil only when the ledger terminal says
// committed. A durable abort on a changed guarded or validated row is a
// serialization failure (SQLSTATE 40001); a duplicate key or a unique-index
// entry another row owns is a unique violation (SQLSTATE 23505);
// an outcome the gateway could not settle is durable.ErrCommitOutcomeUnknown
// (SQLSTATE 40003).
func (c *InteractiveCommitter) Commit(ctx context.Context, entries []distributedtxn.CommitEntry) error {
	if len(entries) == 0 {
		return nil
	}
	profile := c.profile()
	opctx, cancel := tightenTimeout(ctx, profile.GlobalDeadline)
	defer cancel()
	if guard := c.planner.resourceGuard; guard != nil {
		if err := guard.AdmitWrite(); err != nil {
			return err
		}
	}
	if c.apply != nil {
		return c.applyInMemory(opctx, entries, profile)
	}
	for attempt := 0; ; attempt++ {
		retry, err := c.commitOnce(opctx, entries, profile)
		if !retry || attempt >= defaultMaxRetries {
			return err
		}
		if refreshErr := c.planner.refreshAfterCatalogMiss(opctx, c.planner.catalog.Current().Generation()); refreshErr != nil {
			return errors.Join(err, refreshErr)
		}
	}
}

func (c *InteractiveCommitter) applyInMemory(
	ctx context.Context, entries []distributedtxn.CommitEntry, profile Profile,
) error {
	snapshot := c.planner.catalog.Current()
	if snapshot == nil {
		return ErrNoCatalog
	}
	targets, err := lowerInteractiveCommit(snapshot, entries, profile)
	if err == nil {
		_, err = interactiveCommitPayloadBound(c.tenant, targets)
	}
	if err != nil {
		if interactiveSizeError(err) {
			return interactiveLimitError(err)
		}
		return err
	}
	if err := c.apply(ctx, targets); err != nil {
		if errors.Is(err, ErrDurableSQLAborted) {
			return interactiveCommitAbort(err, snapshot, entries)
		}
		return err
	}
	return nil
}

// interactiveCommitAbort maps a durable abort of an interactive COMMIT to its
// client error. A data refusal the shard reported while this invocation drove
// the request (a present primary key under PutAbsent, a unique-index entry
// another row owns, NOT NULL, type) is that constraint's SQLSTATE; any other
// abort, a failed digest compare of a written or validated row, is a
// serialization failure.
func interactiveCommitAbort(err error, snapshot *Snapshot, entries []distributedtxn.CommitEntry) error {
	if refusal := replicatedDataRefusal(err, snapshot, interactiveWrittenTable(entries)); refusal != nil {
		return refusal
	}
	return errors.Join(driver.ErrTransactionConflict, distributedtxn.ErrWriteConflict, err)
}

// interactiveWrittenTable is the one table entries write, or "" when they
// write none or several.
func interactiveWrittenTable(entries []distributedtxn.CommitEntry) string {
	table := ""
	for index := range entries {
		if entries[index].Op == distributedtxn.WriteOpNone {
			continue
		}
		name, _, ok := decodeInteractiveKey(entries[index].Key)
		if !ok || table != "" && name != table {
			return ""
		}
		table = name
	}
	return table
}

func (c *InteractiveCommitter) commitOnce(
	ctx context.Context, entries []distributedtxn.CommitEntry, profile Profile,
) (retry bool, err error) {
	executor := c.executor
	lease := executor.planner.catalog.pinCurrent()
	defer lease.release()
	if lease.snapshot == nil || lease.generation == 0 {
		return false, ErrNoCatalog
	}
	targets, err := lowerInteractiveCommit(lease.snapshot, entries, profile)
	var activeBytes uint64
	if err == nil {
		activeBytes, err = interactiveCommitPayloadBound(c.tenant, targets)
	}
	if err != nil {
		if interactiveSizeError(err) {
			return false, interactiveLimitError(err)
		}
		return false, err
	}
	digest := interactiveCommitRequestDigest(targets)
	// The request's execution memory is reserved before its Create, so a
	// COMMIT that waits out its deadline for it was never admitted (53200),
	// instead of being admitted and then left unknown (40003).
	grant, err := acquireDurableRequestStreamBytes(ctx, durableRequestStreamDemand(activeBytes))
	if err != nil {
		return false, interactiveBudgetRefusal(err)
	}
	defer grant.Release()
	lane, err := c.acquireUnpinned(ctx)
	if err != nil {
		return false, err
	}
	var (
		key     DurableRequestLedgerKey
		request DurableRequest
		begin   DurableRequestBeginResult
	)
	for attempt := 0; ; attempt++ {
		if err := c.prepareLane(ctx, lane); err != nil {
			c.releaseLane(lane, false)
			if errors.Is(err, ErrInteractiveLaneUnusable) {
				// Deterministic: a retry of the transaction meets it again.
				return false, errors.Join(err, ErrDurableSQLNotAdmitted)
			}
			return false, interactiveNotAdmitted(err)
		}
		if !c.laneAdmits(lane) {
			// Reading the lane's status found its tail at the bound after
			// acquireUnpinned accepted it; admitting here would pass the
			// bound. Reclaim it and take another lane.
			c.reclaimInBackground(lane)
			if lane, err = c.acquireUnpinned(ctx); err != nil {
				return false, err
			}
			attempt--
			continue
		}
		key, err = NewDurableRequestLedgerKey(lane.keyFor(lane.next), digest)
		if err == nil {
			request, err = executor.targetsRequest(key, c.tenant, lease.generation, targets)
		}
		if err != nil {
			c.releaseLane(lane, false)
			// A catalog generation that moved past the ledger topology is the
			// only retryable pre-admission refusal; it is re-lowered at the
			// new one.
			if errors.Is(err, errDurableTargetsGeneration) {
				return true, err
			}
			return false, interactiveNotAdmitted(err)
		}
		var settlement durableBeginSettlement
		begin, settlement, err = beginDurableTargets(ctx, executor.requests.Begin, request)
		switch settlement {
		case durableBeginAdmitted:
			lane.next++
			lane.sinceReclaim++
			c.lanes.setTail(lane, lane.tail+1)
		case durableBeginExpired:
			// Settled as not executed; the sequence was admitted.
			lane.next++
			lane.sinceReclaim++
			c.lanes.setTail(lane, lane.tail+1)
			c.releaseLane(lane, false)
			return false, err
		case durableBeginCapacity:
			// Nothing was admitted. Reclaiming the lane's own residue is the
			// part of the ledger's budget this gateway can return.
			c.releaseLane(lane, true)
			return false, err
		case durableBeginRefused:
			// The sequence was not the lane's next one; re-read the lane and
			// try its actual next sequence.
			lane.known = false
			if attempt+1 < interactiveCommitSequenceAttempts {
				continue
			}
			c.releaseLane(lane, false)
			return false, interactiveNotAdmitted(err)
		case durableBeginNotProposed:
			c.releaseLane(lane, false)
			return false, interactiveNotAdmitted(err)
		default:
			// The Create may still apply: the next use of this lane reads
			// the lane's actual next sequence from the ledger.
			lane.known = false
			c.releaseLane(lane, false)
			return false, errors.Join(durable.ErrCommitOutcomeUnknown, err)
		}
		break
	}
	// The request is live until its COMMIT returns: a reclamation pass on
	// this lane must not acknowledge its terminal first.
	c.live.Store(key.RequestKey, struct{}{})
	defer c.live.Delete(key.RequestKey)
	c.releaseLane(lane, false)
	if begin.Created {
		executor.observeMutationPressure(lease.snapshot, targets)
	}
	result, err := executor.finishTargets(ctx, request, begin)
	switch {
	case err == nil:
		c.acknowledge(ctx, key, result)
		return false, nil
	case errors.Is(err, ErrDurableSQLAborted):
		c.acknowledge(ctx, key, result)
		return false, interactiveCommitAbort(err, lease.snapshot, entries)
	case errors.Is(err, ErrDurableSQLExpired):
		return false, err
	default:
		return false, errors.Join(durable.ErrCommitOutcomeUnknown, err)
	}
}

// acknowledge acknowledges a COMMIT's terminal within a short bound of its
// own, detached from the statement's cancellation. A failed or cut-short ACK
// is harmless: the lane's reclamation pass acknowledges the terminal later.
func (c *InteractiveCommitter) acknowledge(ctx context.Context, key DurableRequestLedgerKey, result DurableSQLRequestResult) {
	ackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), interactiveCommitAckTimeout)
	defer cancel()
	_, _ = c.executor.Acknowledge(ackCtx, key, result.TerminalRevision, result.ResultDigest, result.AckToken)
}

// ErrInteractiveCommitNotAdmitted reports a COMMIT the request ledger
// definitely did not admit: refused before any proposal (the ledger home or
// the lane is unavailable) or refused by the ledger with no head written.
// Nothing was written and retrying the whole block is the client's correct
// action, so PostgreSQL clients see SQLSTATE 40001 (serialization_failure).
// A capacity refusal is ErrDurableSQLAdmissionBackpressure (53000) instead.
var ErrInteractiveCommitNotAdmitted error = &durableSQLStateError{
	message: "gateway: the request ledger did not admit the COMMIT; nothing was written, retry the transaction",
	state:   "40001",
}

// interactiveBudgetRefusal reports a COMMIT that could not reserve its
// execution memory before its Create: nothing was admitted, and its SQLSTATE
// is the refusal's (53200), not a serialization failure.
func interactiveBudgetRefusal(err error) error {
	return errors.Join(err, ErrDurableSQLNotAdmitted)
}

func interactiveNotAdmitted(err error) error {
	return errors.Join(ErrInteractiveCommitNotAdmitted, ErrDurableSQLNotAdmitted, err)
}

// interactiveCommitRequestDigest is the request digest of a lowered commit: a
// pure function of its canonical targets, so a retried Create of the same key
// carries the identical digest.
func interactiveCommitRequestDigest(targets []ReplicatedTransactionTarget) replication.Digest {
	hash := sha256.New()
	_, _ = hash.Write([]byte(interactiveCommitDigestDomain))
	var scratch [8]byte
	binary.LittleEndian.PutUint64(scratch[:], uint64(len(targets)))
	_, _ = hash.Write(scratch[:])
	for index := range targets {
		target := &targets[index]
		writeFramed := func(b []byte) {
			binary.LittleEndian.PutUint64(scratch[:], uint64(len(b)))
			_, _ = hash.Write(scratch[:])
			_, _ = hash.Write(b)
		}
		writeFramed([]byte(target.Route.Distribution))
		writeFramed([]byte(target.Route.Shard))
		_, _ = hash.Write(target.Route.Group.GroupID[:])
		mutations, err := replication.TransactionMutationDigest(target.Batches)
		if err != nil {
			// Lowering already validated every batch; a failure here would
			// surface again, deterministically, when the program is built.
			continue
		}
		_, _ = hash.Write(mutations[:])
	}
	var digest replication.Digest
	copy(digest[:], hash.Sum(nil))
	return digest
}

// interactiveCommitPayloadBound applies the durable request's per-wave byte
// bound to lowered targets, in the canonical order the program builder uses.
func interactiveCommitPayloadBound(tenant []byte, targets []ReplicatedTransactionTarget) (uint64, error) {
	if len(targets) == 0 {
		return 0, nil
	}
	logical := make([]DurableRequestLogicalTarget, len(targets))
	for index := range targets {
		target := &targets[index]
		logical[index] = DurableRequestLogicalTarget{
			Distribution: target.Route.Distribution, Shard: target.Route.Shard,
			RangeIdentity: target.Route.RangeIdentity, Group: target.Route.Group,
			SchemaGeneration:       target.Route.Command.SchemaGeneration,
			RelationManifestDigest: target.Route.Command.RelationManifestDigest,
			LineageDigest:          target.Route.LineageDigest,
			ForwardingRuleDigest:   target.Route.ForwardingRuleDigest,
			BucketBits:             target.BucketBits,
			IntentScopes:           target.IntentScopes,
			Batches:                target.Batches,
		}
	}
	slices.SortFunc(logical, compareDurableRequestLogicalTarget)
	activeBytes, _, err := durableRequestProgramActivePayload(tenant, 0, logical)
	return activeBytes, err
}

// interactiveIndexOp is the net effect of one transaction on one global-index
// entry key: the locator it removes (the old row's) and the one it installs.
type interactiveIndexOp struct {
	route      ReplicatedRoute
	profile    ReplicatedTableProfile
	bucketBits uint8
	scope      distributedtxn.IntentScope
	entryKey   []byte
	oldLocator []byte
	newLocator []byte
	hasOld     bool
	hasNew     bool
}

type interactiveTableIndexes struct {
	programs []GlobalIndexProgram
}

// lowerInteractiveCommit routes every entry against snapshot and builds one
// target per group. A written row is guarded by a digest compare-and-swap on
// its preimage (PutDigestEqual / DeleteDigestEqual), or by PutAbsent /
// CheckAbsent when the preimage is absent. A validated read becomes
// CheckDigestEqual or CheckAbsent. Every maintained global index of a written
// table receives the net change of its entries across the whole transaction.
func lowerInteractiveCommit(
	snapshot *Snapshot,
	entries []distributedtxn.CommitEntry,
	profile Profile,
) ([]ReplicatedTransactionTarget, error) {
	if snapshot == nil {
		return nil, ErrNoCatalog
	}
	var (
		targets       []ReplicatedTransactionTarget
		byGroup       map[raftmember.GroupKey]int
		slab          replicatedSQLTargetSlab
		mutationCount uint64
		mutationBytes uint64
	)
	lowerer := newInteractiveLowerer(snapshot)
	indexOps := make(map[string]*interactiveIndexOp)
	var indexOrder []string

	appendMutation := func(route ReplicatedRoute, bits uint8, scope distributedtxn.IntentScope,
		relation replication.RelationID, mutation replication.Mutation,
	) error {
		if _, err := appendReplicatedSQLMutation(&targets, &byGroup, &slab, route, bits, scope,
			relation, mutation, 1); err != nil {
			return err
		}
		return admitReplicatedSQLMutation(profile, &mutationCount, &mutationBytes, mutation)
	}

	for index := range entries {
		base, sides, err := lowerer.entry(&entries[index])
		if err != nil {
			return nil, err
		}
		if err := appendMutation(base.route, base.bits, base.scope, base.relation, base.mutation); err != nil {
			return nil, err
		}
		for _, side := range sides {
			if err := snapshot.addInteractiveIndexOp(indexOps, &indexOrder, side.program, side.route, side.install); err != nil {
				return nil, err
			}
		}
	}

	slices.Sort(indexOrder)
	for _, name := range indexOrder {
		op := indexOps[name]
		var mutation replication.Mutation
		switch {
		case op.hasOld && op.hasNew:
			if bytes.Equal(op.oldLocator, op.newLocator) {
				continue
			}
			mutation = replication.Mutation{
				Kind: replication.MutationPutDigestEqual, Key: op.entryKey, Value: op.newLocator,
				ExpectedValueLength: uint64(len(op.oldLocator)),
				ExpectedValueDigest: replication.Digest(sha256.Sum256(op.oldLocator)),
			}
		case op.hasNew:
			mutation = replication.Mutation{
				Kind: replication.MutationPutAbsentOrEqual, Key: op.entryKey, Value: op.newLocator,
			}
		default:
			mutation = replication.Mutation{
				Kind: replication.MutationDeleteDigestEqual, Key: op.entryKey,
				ExpectedValueLength: uint64(len(op.oldLocator)),
				ExpectedValueDigest: replication.Digest(sha256.Sum256(op.oldLocator)),
			}
		}
		if len(op.entryKey) == 0 || len(op.entryKey) > int(op.profile.MaxKeyBytes) ||
			len(op.newLocator) > int(op.profile.MaxDocumentBytes) || len(op.oldLocator) > int(op.profile.MaxDocumentBytes) {
			return nil, ErrTransactionByteLimit
		}
		if err := appendMutation(op.route, op.bucketBits, op.scope, op.profile.Relation, mutation); err != nil {
			return nil, err
		}
	}

	for index := range targets {
		target := &targets[index]
		for batch := range target.Batches {
			slices.SortFunc(target.Batches[batch].Mutations, func(left, right replication.Mutation) int {
				return bytes.Compare(left.Key, right.Key)
			})
		}
		slices.SortFunc(target.Batches, func(left, right replication.RelationMutationBatch) int {
			return int(left.Relation) - int(right.Relation)
		})
		slices.SortFunc(target.IntentScopes, func(left, right distributedtxn.IntentScope) int {
			if left.Start != right.Start {
				return int(left.Start) - int(right.Start)
			}
			return int(left.End) - int(right.End)
		})
		target.IntentScopes = coalesceIntentScopes(target.IntentScopes)
		if len(target.IntentScopes) == 0 {
			return nil, ErrReplicatedSQLTransactionUnsupported
		}
		if len(target.IntentScopes) > distributedtxn.MaxIntentScopes {
			return nil, ErrTransactionMutationLimit
		}
	}
	slices.SortFunc(targets, func(left, right ReplicatedTransactionTarget) int {
		if order := bytes.Compare([]byte(left.Route.Distribution), []byte(right.Route.Distribution)); order != 0 {
			return order
		}
		return bytes.Compare([]byte(left.Route.Shard), []byte(right.Route.Shard))
	})
	return targets, nil
}

// interactiveBase is the lowered base-row mutation of one commit entry.
type interactiveBase struct {
	route    ReplicatedRoute
	bits     uint8
	scope    distributedtxn.IntentScope
	relation replication.RelationID
	mutation replication.Mutation
}

// interactiveIndexSide is one global-index entry a commit entry removes (its
// preimage's) or installs (its new row's), before netting across entries.
type interactiveIndexSide struct {
	program GlobalIndexProgram
	route   GlobalIndexRoute
	install bool
}

// interactiveLowerer lowers commit entries one at a time against one catalog
// snapshot. The COMMIT lowering and the per-statement limit tracker share it,
// so both see the same mutations.
type interactiveLowerer struct {
	snapshot      *Snapshot
	tableIndexes  map[string]*interactiveTableIndexes
	scalarScratch [replication.MaxMutationKeyBytes + 16]byte
	replicas      [ServingReplicaCount]ReplicatedEndpoint
	oldWorkspace  GlobalIndexWorkspace
	newWorkspace  GlobalIndexWorkspace
	// sides and arena own one entry's index sides: a route's byte slices
	// alias the workspace that routed it only until that workspace routes
	// the next index, so each side's entry key and locator are copied here.
	sides []interactiveIndexSide
	arena []byte
	spans []interactiveSideSpan
}

// interactiveSideSpan locates one side's entry key and locator in the arena.
type interactiveSideSpan struct {
	keyStart, keyEnd, locatorEnd int
}

func newInteractiveLowerer(snapshot *Snapshot) *interactiveLowerer {
	return &interactiveLowerer{snapshot: snapshot, tableIndexes: make(map[string]*interactiveTableIndexes)}
}

// entry routes one commit entry and returns its base-row mutation and the
// global-index entries it changes. The returned mutation aliases entry; the
// sides and their entry keys and locators are owned by the lowerer and are
// valid until its next call.
func (lowerer *interactiveLowerer) entry(
	entry *distributedtxn.CommitEntry,
) (interactiveBase, []interactiveIndexSide, error) {
	snapshot := lowerer.snapshot
	table, ordered, ok := decodeInteractiveKey(entry.Key)
	if !ok {
		return interactiveBase{}, nil, fmt.Errorf("gateway: invalid interactive key %q", entry.Key)
	}
	prep, prepOK := snapshot.replicatedTableResolvePrepFor([]byte(table))
	if !prepOK {
		return interactiveBase{}, nil, &CatalogError{Reason: fmt.Sprintf("table %q is not placed in catalog generation %d", table, snapshot.Generation())}
	}
	resolved, resolvedOK := snapshot.resolveReplicatedTableKeyPrepared(
		&prep, ordered, lowerer.scalarScratch[:0], lowerer.replicas[:0], false, ReplicatedRoute{}, false,
	)
	if !resolvedOK {
		return interactiveBase{}, nil, &CatalogError{Reason: fmt.Sprintf("table %q key does not resolve in catalog generation %d", table, snapshot.Generation())}
	}
	bits := prep.mapper.VirtualBucketBits()
	bucket, bucketOK := distribution.VirtualBucketForPoint(resolved.Point, bits)
	owner, ownerOK := prep.manifest.ResolveVirtualBucket(bucket, bits)
	if !bucketOK || !ownerOK || owner.Shard != resolved.Route.Shard ||
		uint64(owner.AllocationGeneration) != resolved.Route.AllocationGeneration {
		return interactiveBase{}, nil, ErrReplicatedSQLTransactionUnsupported
	}
	mutation, err := interactiveBaseMutation(entry, ordered, resolved.Profile)
	if err != nil {
		return interactiveBase{}, nil, err
	}
	base := interactiveBase{
		route: resolved.Route, bits: bits,
		scope:    distributedtxn.IntentScope{Start: uint32(bucket), End: uint32(bucket) + 1},
		relation: resolved.Profile.Relation, mutation: mutation,
	}
	if entry.Op == distributedtxn.WriteOpNone {
		return base, nil, nil
	}
	indexes, err := snapshot.interactiveTableIndexes(table, lowerer.tableIndexes)
	if err != nil {
		return interactiveBase{}, nil, err
	}
	lowerer.sides, lowerer.arena, lowerer.spans = lowerer.sides[:0], lowerer.arena[:0], lowerer.spans[:0]
	own := func(route GlobalIndexRoute) {
		start := len(lowerer.arena)
		lowerer.arena = append(lowerer.arena, route.EntryKey...)
		keyEnd := len(lowerer.arena)
		lowerer.arena = append(lowerer.arena, route.LocatorValue...)
		lowerer.spans = append(lowerer.spans, interactiveSideSpan{keyStart: start, keyEnd: keyEnd, locatorEnd: len(lowerer.arena)})
	}
	for programIndex := range indexes.programs {
		program := indexes.programs[programIndex]
		var oldRoute, newRoute GlobalIndexRoute
		hasOld := entry.Preimage.Found
		hasNew := entry.Op == distributedtxn.WriteOpPut
		if hasOld {
			oldIndex, indexErr := lowerer.oldWorkspace.indexDocument(entry.Preimage.Value)
			if indexErr != nil {
				return interactiveBase{}, nil, indexErr
			}
			oldRoute, err = program.routeIndexedDocument(oldIndex, len(entry.Preimage.Value), &lowerer.oldWorkspace)
			if err != nil {
				return interactiveBase{}, nil, fmt.Errorf("global index %s preimage: %w", program.metadata.Name, err)
			}
			if !bytes.Equal(oldRoute.BasePrimaryKey, ordered) {
				return interactiveBase{}, nil, &CatalogError{Reason: "global index locator does not identify the written base row"}
			}
		}
		if hasNew {
			newIndex, indexErr := lowerer.newWorkspace.indexDocument(entry.Value)
			if indexErr != nil {
				return interactiveBase{}, nil, indexErr
			}
			newRoute, err = program.routeIndexedDocument(newIndex, len(entry.Value), &lowerer.newWorkspace)
			if err != nil {
				return interactiveBase{}, nil, fmt.Errorf("global index %s row: %w", program.metadata.Name, err)
			}
			if !bytes.Equal(newRoute.BasePrimaryKey, ordered) {
				return interactiveBase{}, nil, &CatalogError{Reason: "global index locator does not identify the written base row"}
			}
		}
		if hasOld && hasNew && bytes.Equal(oldRoute.EntryKey, newRoute.EntryKey) &&
			bytes.Equal(oldRoute.LocatorValue, newRoute.LocatorValue) {
			continue
		}
		// The next program routes through the same workspaces: own this
		// program's bytes before it does.
		if hasOld {
			own(oldRoute)
			lowerer.sides = append(lowerer.sides, interactiveIndexSide{program: program, route: oldRoute})
		}
		if hasNew {
			own(newRoute)
			lowerer.sides = append(lowerer.sides, interactiveIndexSide{program: program, route: newRoute, install: true})
		}
	}
	for index := range lowerer.sides {
		span := lowerer.spans[index]
		route := &lowerer.sides[index].route
		route.EntryKey = lowerer.arena[span.keyStart:span.keyEnd:span.keyEnd]
		route.LocatorValue = lowerer.arena[span.keyEnd:span.locatorEnd:span.locatorEnd]
		route.KeyTuple, route.LocatorTuple, route.BasePrimaryKey = nil, nil, nil
	}
	return base, lowerer.sides, nil
}

func interactiveBaseMutation(
	entry *distributedtxn.CommitEntry, ordered []byte, profile ReplicatedTableProfile,
) (replication.Mutation, error) {
	compare := func(kind replication.MutationKind, length uint64, digest [sha256.Size]byte) replication.Mutation {
		return replication.Mutation{
			Kind: kind, Key: ordered,
			ExpectedValueLength: length, ExpectedValueDigest: replication.Digest(digest),
		}
	}
	switch entry.Op {
	case distributedtxn.WriteOpNone:
		if !entry.Validated {
			return replication.Mutation{}, ErrReplicatedSQLTransactionUnsupported
		}
		if !entry.Token.Found {
			return replication.Mutation{Kind: replication.MutationCheckAbsent, Key: ordered}, nil
		}
		return compare(replication.MutationCheckDigestEqual, entry.Token.Length, entry.Token.Digest), nil
	case distributedtxn.WriteOpPut:
		if len(entry.Value) == 0 || len(entry.Value) > int(profile.MaxDocumentBytes) {
			return replication.Mutation{}, ErrTransactionByteLimit
		}
		if !entry.Preimage.Found {
			return replication.Mutation{Kind: replication.MutationPutAbsent, Key: ordered, Value: entry.Value}, nil
		}
		mutation := compare(replication.MutationPutDigestEqual,
			uint64(len(entry.Preimage.Value)), sha256.Sum256(entry.Preimage.Value))
		mutation.Value = entry.Value
		return mutation, nil
	case distributedtxn.WriteOpDelete:
		if !entry.Preimage.Found {
			// Inserted and deleted again inside the transaction: nothing
			// changes, but the insert's guard still holds the key absent.
			return replication.Mutation{Kind: replication.MutationCheckAbsent, Key: ordered}, nil
		}
		return compare(replication.MutationDeleteDigestEqual,
			uint64(len(entry.Preimage.Value)), sha256.Sum256(entry.Preimage.Value)), nil
	default:
		return replication.Mutation{}, ErrReplicatedSQLTransactionUnsupported
	}
}

func (snapshot *Snapshot) interactiveTableIndexes(
	table string, cache map[string]*interactiveTableIndexes,
) (*interactiveTableIndexes, error) {
	if cached, ok := cache[table]; ok {
		return cached, nil
	}
	result := &interactiveTableIndexes{}
	indexes := snapshot.Indexes(table)
	for ordinal := 0; ordinal < indexes.Len(); ordinal++ {
		metadata, _ := indexes.At(ordinal)
		if !metadata.Global() {
			continue
		}
		program, err := snapshot.compileGlobalIndex(table, metadata.Name, false)
		if err != nil {
			return nil, err
		}
		result.programs = append(result.programs, program)
	}
	cache[table] = result
	return result, nil
}

// interactiveIndexTarget resolves the index relation one global-index entry
// lives in and names the entry: index identity, incarnation, and entry key.
func (snapshot *Snapshot) interactiveIndexTarget(
	program GlobalIndexProgram, route GlobalIndexRoute,
) (string, ReplicatedRoute, ReplicatedTableProfile, error) {
	bound := boundGlobalIndexMutation{
		metadata: program.metadata, distribution: program.indexSpec.Name,
		target: route.IndexTarget, address: route.IndexAddress,
		routingVersion: program.indexManifest.Version(),
		bucketBits:     route.IndexBucketBits, scope: route.IndexScope,
	}
	indexRoute, indexProfile, err := snapshot.resolveReplicatedSQLGlobalIndex(&bound)
	if err != nil {
		return "", ReplicatedRoute{}, ReplicatedTableProfile{}, err
	}
	name := make([]byte, 0, 16+len(route.EntryKey))
	name = binary.LittleEndian.AppendUint64(name, uint64(program.metadata.IndexID))
	name = binary.LittleEndian.AppendUint64(name, uint64(program.metadata.Incarnation))
	name = append(name, route.EntryKey...)
	return string(name), indexRoute, indexProfile, nil
}

func (snapshot *Snapshot) addInteractiveIndexOp(
	ops map[string]*interactiveIndexOp,
	order *[]string,
	program GlobalIndexProgram,
	route GlobalIndexRoute,
	install bool,
) error {
	name, indexRoute, indexProfile, err := snapshot.interactiveIndexTarget(program, route)
	if err != nil {
		return err
	}
	op := ops[name]
	if op == nil {
		op = &interactiveIndexOp{
			route: indexRoute, profile: indexProfile, bucketBits: route.IndexBucketBits,
			scope: route.IndexScope, entryKey: bytes.Clone(route.EntryKey),
		}
		ops[name] = op
		*order = append(*order, name)
	} else if !sameReplicatedSQLRoute(op.route, indexRoute) {
		return ErrReplicatedSQLTransactionUnsupported
	}
	if install {
		if op.hasNew {
			// Two rows of this transaction claim one unique entry.
			return errors.Join(driver.ErrUniqueConstraint,
				fmt.Errorf("gateway: transaction writes two rows with the same entry of unique index %s", program.metadata.Name))
		}
		op.hasNew, op.newLocator = true, bytes.Clone(route.LocatorValue)
		return nil
	}
	if op.hasOld {
		return ErrReplicatedSQLTransactionDuplicate
	}
	op.hasOld, op.oldLocator = true, bytes.Clone(route.LocatorValue)
	return nil
}
