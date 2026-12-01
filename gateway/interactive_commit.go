package gateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

// DefaultInteractiveCommitLanes is the number of request-ledger issuer lanes
// one gateway process opens for interactive COMMITs. A lane is held only
// across one ledger Create, so this bounds concurrent admissions, not
// concurrent transactions.
const DefaultInteractiveCommitLanes = 8

const (
	interactiveCommitDigestDomain = "vibedb/interactive-commit/request/1\x00"
	// interactiveCommitBeginAttempts bounds how often COMMIT retries an
	// ambiguous ledger Create under the same request key before it reports an
	// unknown outcome and abandons the lane.
	interactiveCommitBeginAttempts = 4
	interactiveCommitBeginBackoff  = 25 * time.Millisecond
	// interactiveCommitClass selects the profile whose deadline bounds one
	// COMMIT, the same class the autocommit PostgreSQL path uses.
	interactiveCommitClass = ClassBatch
)

// InteractiveCommitLaneIdentity is one opened request-ledger issuer lane. Its
// sequence counter starts at one and lives only in this process.
type InteractiveCommitLaneIdentity struct {
	Scope        requestledger.ScopeKind
	TenantDigest requestledger.Digest
	Principal    requestledger.PrincipalID
	IssuerEpoch  uint64
	IssuerLane   requestledger.IssuerLane
}

// InteractiveCommitLaneOpener opens one fresh issuer lane, normally under a
// new random installation identity. It is called lazily, the first time a
// lane slot is used and again after a lane is abandoned.
type InteractiveCommitLaneOpener func(ctx context.Context) (InteractiveCommitLaneIdentity, error)

// InteractiveCommitterOptions configures the commit side of interactive
// transactions on an RF3 cluster.
type InteractiveCommitterOptions struct {
	Requests *DurableSQLRequestExecutor
	Reader   InteractiveReader
	// Tenant is the request-ledger tenant every lane is bound to.
	Tenant   []byte
	OpenLane InteractiveCommitLaneOpener
	Lanes    int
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

	// apply replaces the ledger path in package tests that run on an
	// in-memory store. It is nil in every shipped composition.
	apply func(context.Context, []ReplicatedTransactionTarget) error
	// afterCreate is a test seam invoked after the ledger Create settles and
	// before the request executes.
	afterCreate func(DurableRequestLedgerKey)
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
	return &InteractiveCommitter{
		planner: options.Requests.planner, executor: options.Requests, reader: options.Reader,
		tenant: append([]byte(nil), options.Tenant...),
		lanes:  newInteractiveCommitLanes(count, options.OpenLane),
	}, nil
}

// Reader returns the read side shared by every transaction of this committer.
func (c *InteractiveCommitter) Reader() InteractiveReader { return c.reader }

func (c *InteractiveCommitter) profile() Profile {
	return c.planner.profiles[interactiveCommitClass]
}

// interactiveCommitLane is one issuer lane and its next unused sequence.
type interactiveCommitLane struct {
	identity InteractiveCommitLaneIdentity
	next     uint64
}

// interactiveCommitLanes is a fixed pool of lane slots. A slot is either idle
// (holding an opened lane), free (no lane opened yet, or its lane was
// abandoned), or held by one COMMIT across its ledger Create.
type interactiveCommitLanes struct {
	open  InteractiveCommitLaneOpener
	idle  chan *interactiveCommitLane
	slots chan struct{}
}

func newInteractiveCommitLanes(count int, open InteractiveCommitLaneOpener) *interactiveCommitLanes {
	lanes := &interactiveCommitLanes{
		open: open, idle: make(chan *interactiveCommitLane, count), slots: make(chan struct{}, count),
	}
	for range count {
		lanes.slots <- struct{}{}
	}
	return lanes
}

func (lanes *interactiveCommitLanes) acquire(ctx context.Context) (*interactiveCommitLane, error) {
	select {
	case lane := <-lanes.idle:
		return lane, nil
	default:
	}
	select {
	case lane := <-lanes.idle:
		return lane, nil
	case <-lanes.slots:
		identity, err := lanes.open(ctx)
		if err != nil {
			lanes.slots <- struct{}{}
			return nil, fmt.Errorf("gateway: open interactive commit issuer lane: %w", err)
		}
		return &interactiveCommitLane{identity: identity, next: 1}, nil
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
}

// release returns a lane whose sequence is definitely known: consumed when
// admitted, unchanged when the Create was definitely refused.
func (lanes *interactiveCommitLanes) release(lane *interactiveCommitLane, admitted bool) {
	if admitted {
		lane.next++
	}
	lanes.idle <- lane
}

// abandon drops a lane whose last Create has an unknown outcome. The slot
// opens a fresh lane on its next use; nothing ever issues on the old lane
// again, so its sequence can never be reused.
func (lanes *interactiveCommitLanes) abandon(*interactiveCommitLane) {
	lanes.slots <- struct{}{}
}

func (lane *interactiveCommitLane) key() (requestledger.RequestKey, error) {
	key := requestledger.RequestKey{
		Scope: lane.identity.Scope, Principal: lane.identity.Principal,
		TenantDigest: lane.identity.TenantDigest, IssuerEpoch: lane.identity.IssuerEpoch,
		IssuerSequence: lane.next, IssuerLane: lane.identity.IssuerLane,
	}
	if _, err := rand.Read(key.Request[:]); err != nil {
		return requestledger.RequestKey{}, err
	}
	if !key.Valid() {
		return requestledger.RequestKey{}, ErrDurableSQLRequest
	}
	return key, nil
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
		err = interactiveCommitPayloadBound(c.tenant, targets)
	}
	if err != nil && interactiveSizeError(err) {
		return interactiveLimitError(err)
	}
	return err
}

// Commit lowers entries at the COMMIT-time catalog and commits them as one
// durable request. It returns nil only when the ledger terminal says
// committed. A durable abort, including a changed guarded or validated row
// and a unique-index collision, is a serialization failure (SQLSTATE 40001);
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
		err = interactiveCommitPayloadBound(c.tenant, targets)
	}
	if err != nil {
		if interactiveSizeError(err) {
			return interactiveLimitError(err)
		}
		return err
	}
	return c.apply(ctx, targets)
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
	if err == nil {
		err = interactiveCommitPayloadBound(c.tenant, targets)
	}
	if err != nil {
		if interactiveSizeError(err) {
			return false, interactiveLimitError(err)
		}
		return false, err
	}
	lane, err := c.lanes.acquire(ctx)
	if err != nil {
		return false, err
	}
	requestKey, err := lane.key()
	if err != nil {
		c.lanes.release(lane, false)
		return false, err
	}
	key, err := NewDurableRequestLedgerKey(requestKey, interactiveCommitRequestDigest(targets))
	if err != nil {
		c.lanes.release(lane, false)
		return false, err
	}
	request, err := executor.targetsRequest(key, c.tenant, lease.generation, targets)
	if err != nil {
		c.lanes.release(lane, false)
		// A catalog generation that moved past the ledger topology is the only
		// retryable pre-admission refusal; it is re-lowered at the new one.
		return errors.Is(err, errDurableTargetsGeneration), err
	}
	begin, err := executor.beginTargets(ctx, request)
	switch {
	case err == nil:
		c.lanes.release(lane, true)
	case errors.Is(err, ErrDurableSQLAdmissionBackpressure):
		// The ledger proved no head exists for this key; the sequence is free.
		c.lanes.release(lane, false)
		return false, err
	case errors.Is(err, ErrDurableSQLExpired):
		// Settled as not executed; the sequence was admitted.
		c.lanes.release(lane, true)
		return false, err
	default:
		c.lanes.abandon(lane)
		return false, errors.Join(durable.ErrCommitOutcomeUnknown, err)
	}
	if begin.Created {
		executor.observeMutationPressure(lease.snapshot, targets)
	}
	if c.afterCreate != nil {
		c.afterCreate(key)
	}
	result, err := executor.finishTargets(ctx, request, begin)
	switch {
	case err == nil:
		_, _ = executor.Acknowledge(context.WithoutCancel(ctx), key, result.TerminalRevision,
			result.ResultDigest, result.AckToken)
		return false, nil
	case errors.Is(err, ErrDurableSQLAborted):
		_, _ = executor.Acknowledge(context.WithoutCancel(ctx), key, result.TerminalRevision,
			result.ResultDigest, result.AckToken)
		return false, errors.Join(driver.ErrTransactionConflict, distributedtxn.ErrWriteConflict, err)
	case errors.Is(err, ErrDurableSQLExpired):
		return false, err
	default:
		return false, errors.Join(durable.ErrCommitOutcomeUnknown, err)
	}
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
func interactiveCommitPayloadBound(tenant []byte, targets []ReplicatedTransactionTarget) error {
	if len(targets) == 0 {
		return nil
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
	_, _, err := durableRequestProgramActivePayload(tenant, 0, logical)
	return err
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
		scalarScratch [replication.MaxMutationKeyBytes + 16]byte
		replicas      [ServingReplicaCount]ReplicatedEndpoint
		oldWorkspace  GlobalIndexWorkspace
		newWorkspace  GlobalIndexWorkspace
	)
	tableIndexes := make(map[string]*interactiveTableIndexes)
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
		entry := &entries[index]
		table, ordered, ok := decodeInteractiveKey(entry.Key)
		if !ok {
			return nil, fmt.Errorf("gateway: invalid interactive key %q", entry.Key)
		}
		prep, prepOK := snapshot.replicatedTableResolvePrepFor([]byte(table))
		if !prepOK {
			return nil, &CatalogError{Reason: fmt.Sprintf("table %q is not placed in catalog generation %d", table, snapshot.Generation())}
		}
		resolved, resolvedOK := snapshot.resolveReplicatedTableKeyPrepared(
			&prep, ordered, scalarScratch[:0], replicas[:0], false, ReplicatedRoute{}, false,
		)
		if !resolvedOK {
			return nil, &CatalogError{Reason: fmt.Sprintf("table %q key does not resolve in catalog generation %d", table, snapshot.Generation())}
		}
		bits := prep.mapper.VirtualBucketBits()
		bucket, bucketOK := distribution.VirtualBucketForPoint(resolved.Point, bits)
		owner, ownerOK := prep.manifest.ResolveVirtualBucket(bucket, bits)
		if !bucketOK || !ownerOK || owner.Shard != resolved.Route.Shard ||
			uint64(owner.AllocationGeneration) != resolved.Route.AllocationGeneration {
			return nil, ErrReplicatedSQLTransactionUnsupported
		}
		scope := distributedtxn.IntentScope{Start: uint32(bucket), End: uint32(bucket) + 1}
		mutation, err := interactiveBaseMutation(entry, ordered, resolved.Profile)
		if err != nil {
			return nil, err
		}
		if err := appendMutation(resolved.Route, bits, scope, resolved.Profile.Relation, mutation); err != nil {
			return nil, err
		}
		if entry.Op == distributedtxn.WriteOpNone {
			continue
		}
		indexes, err := snapshot.interactiveTableIndexes(table, tableIndexes)
		if err != nil {
			return nil, err
		}
		for programIndex := range indexes.programs {
			program := indexes.programs[programIndex]
			var oldRoute, newRoute GlobalIndexRoute
			hasOld := entry.Preimage.Found
			hasNew := entry.Op == distributedtxn.WriteOpPut
			if hasOld {
				oldIndex, indexErr := oldWorkspace.indexDocument(entry.Preimage.Value)
				if indexErr != nil {
					return nil, indexErr
				}
				oldRoute, err = program.routeIndexedDocument(oldIndex, len(entry.Preimage.Value), &oldWorkspace)
				if err != nil {
					return nil, fmt.Errorf("global index %s preimage: %w", program.metadata.Name, err)
				}
				if !bytes.Equal(oldRoute.BasePrimaryKey, ordered) {
					return nil, &CatalogError{Reason: "global index locator does not identify the written base row"}
				}
			}
			if hasNew {
				newIndex, indexErr := newWorkspace.indexDocument(entry.Value)
				if indexErr != nil {
					return nil, indexErr
				}
				newRoute, err = program.routeIndexedDocument(newIndex, len(entry.Value), &newWorkspace)
				if err != nil {
					return nil, fmt.Errorf("global index %s row: %w", program.metadata.Name, err)
				}
				if !bytes.Equal(newRoute.BasePrimaryKey, ordered) {
					return nil, &CatalogError{Reason: "global index locator does not identify the written base row"}
				}
			}
			if hasOld && hasNew && bytes.Equal(oldRoute.EntryKey, newRoute.EntryKey) &&
				bytes.Equal(oldRoute.LocatorValue, newRoute.LocatorValue) {
				continue
			}
			if hasOld {
				if err := snapshot.addInteractiveIndexOp(indexOps, &indexOrder, program, oldRoute, false); err != nil {
					return nil, err
				}
			}
			if hasNew {
				if err := snapshot.addInteractiveIndexOp(indexOps, &indexOrder, program, newRoute, true); err != nil {
					return nil, err
				}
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

func (snapshot *Snapshot) addInteractiveIndexOp(
	ops map[string]*interactiveIndexOp,
	order *[]string,
	program GlobalIndexProgram,
	route GlobalIndexRoute,
	install bool,
) error {
	bound := boundGlobalIndexMutation{
		metadata: program.metadata, distribution: program.indexSpec.Name,
		target: route.IndexTarget, address: route.IndexAddress,
		routingVersion: program.indexManifest.Version(),
		bucketBits:     route.IndexBucketBits, scope: route.IndexScope,
	}
	indexRoute, indexProfile, err := snapshot.resolveReplicatedSQLGlobalIndex(&bound)
	if err != nil {
		return err
	}
	var name []byte
	name = binary.LittleEndian.AppendUint64(name, uint64(program.metadata.IndexID))
	name = binary.LittleEndian.AppendUint64(name, uint64(program.metadata.Incarnation))
	name = append(name, route.EntryKey...)
	op := ops[string(name)]
	if op == nil {
		op = &interactiveIndexOp{
			route: indexRoute, profile: indexProfile, bucketBits: route.IndexBucketBits,
			scope: route.IndexScope, entryKey: bytes.Clone(route.EntryKey),
		}
		ops[string(name)] = op
		*order = append(*order, string(name))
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
